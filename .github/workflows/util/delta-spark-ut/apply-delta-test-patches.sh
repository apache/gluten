#!/usr/bin/env bash

# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

#
# Applies temporary Gluten compatibility patches to a delta-io/delta checkout.
#
# Usage:
#   apply-delta-test-patches.sh <delta_ref> <delta_dir>
#
# Remove each patch group when DELTA_REF contains the corresponding upstream
# fix or Gluten no longer needs the workaround.
#

set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "Usage: $0 <delta_ref> <delta_dir>" >&2
  exit 1
fi

DELTA_REF="$1"
DELTA_DIR="$2"
PATCH_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/patches"

# Delta's tests collect file-source scans by matching the concrete
# `FileSourceScanExec` case class; Gluten offloads the scan to
# DeltaScanTransformer, a `FileSourceScanLike` sibling, so those matches miss
# (`scala.MatchError: List()`, empty partition filters, broken column-pruning /
# scan-metric checks across many suites). delta-io/delta#7104 and #7105 widen the
# matches to the shared `FileSourceScanLike` interface that both the vanilla and
# Gluten scans implement (behavior-preserving for vanilla). Delta v4.4.0 and
# later contain both scan fixes. They stay for older refs.
#
# Delta v4.4.1's data-skipping and stats recomputation tests rely on
# repartition assigning specific IDs to each file. The fixes partition the
# ranges directly. Remove each cherry-pick and its layout check once the
# pinned DELTA_REF contains that fix.
#
# Depth-2 fetch brings each fix commit and its parent, which cherry-pick needs to
# diff against (a depth-1 fetch grafts the parent away); `-n` stages the change
# without requiring a committer identity.
cherry_pick_delta_fix() {
  local sha="$1" pr="$2"
  git -C "$DELTA_DIR" fetch --quiet --depth 2 origin "$sha"
  echo "Cherry-picking delta-io/delta${pr}"
  if git -C "$DELTA_DIR" cherry-pick -n "$sha"; then
    return 0
  fi
  # A shallow clone can't reliably distinguish an existing fix from a real
  # conflict by ancestry. Restore only this fix's paths to preserve earlier
  # setup changes. Check the required fixture layouts separately below.
  echo "Cherry-pick of delta-io/delta${pr} did not apply cleanly to ${DELTA_REF}; skipping it."
  local f
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    git -C "$DELTA_DIR" reset -q -- "$f" 2>/dev/null || true
    git -C "$DELTA_DIR" checkout -q -- "$f" 2>/dev/null || true
  done < <(git -C "$DELTA_DIR" diff-tree --no-commit-id --name-only -r "$sha")
  # Clear any leftover sequencer state (harmless if none exists).
  git -C "$DELTA_DIR" cherry-pick --quit 2>/dev/null || true
  return 0
}

echo "::group::Cherry-picking upstream Delta test fixes"
cherry_pick_delta_fix 46bd45d57eadd7e528002a0ae7bd36ce5a456eca "#7104 (ScanReportHelper.collectScans)"
cherry_pick_delta_fix 959e00e15f41f56afc1c9bb95d160c55c6dc7068 "#7105 (9 more test suites)"
cherry_pick_delta_fix 06e0f9299f8dee1ac2a15555dfe1084735a29274 "#8356 (data-skipping file layout)"
cherry_pick_delta_fix e157d233961d58c3f9bb1d635602c2f1a47fda2b "#8569 (stats recomputation file layout)"
echo "::endgroup::"

check_stats_layout() {
  local suite="$1" expected="$2" input="$3"
  local file="spark/src/test/scala/org/apache/spark/sql/delta/stats/${suite}.scala"
  # A modify/delete conflict can leave an untracked copy of the picked file.
  if [ ! -f "$DELTA_DIR/$file" ] ||
     ! git -C "$DELTA_DIR" ls-files --error-unmatch -- "$file" >/dev/null 2>&1; then
    echo "Expected tracked file not found in Delta ref '${DELTA_REF}': $file" >&2
    exit 1
  fi
  local count
  count=$(awk -v input="$input" '
    { sub(/^[[:space:]]*/, "") }
    $0 == input { count++ }
    END { print count + 0 }
  ' "$DELTA_DIR/$file")
  if [ "$count" != "$expected" ]; then
    echo "ERROR: expected $expected deterministic range(s) in $suite for Delta ref" \
      "'${DELTA_REF}', found $count: $input" >&2
    exit 1
  fi
}

echo "::group::Checking Delta statistics fixture layouts"
check_stats_layout DataSkippingDeltaTests 2 \
  'val data = spark.range(0, 11, 1, numPartitions = 2)'
check_stats_layout StatsCollectionSuite 1 \
  "val df = spark.range(10, 20, 1, numPartitions = 3).withColumn(\"x\", 'id + 10)"
echo "Verified deterministic file layouts for data skipping and stats recomputation."
echo "::endgroup::"

echo "::group::Applying temporary Delta test patches"
# Keep local patches after the cherry-picks, which require an unmodified worktree
# for the files they touch. Patch paths are relative to this script, not Delta.
for patch in \
  cdf-pushed-filter-assertions.patch \
  mock-s3-fixture-writer.patch \
  parquet-fixture-row-groups.patch \
  dv-predicate-pushdown-row-groups.patch \
  merge-delete-duplicate-file-layout.patch \
  dv-2b-row-fail-fast.patch; do
  echo "Applying $patch"
  if ! git -C "$DELTA_DIR" apply "$PATCH_DIR/$patch"; then
    echo "ERROR: Delta test patch '$patch' did not apply." >&2
    echo "The patch expects Delta v4.4.1 test sources;" \
      "ref '${DELTA_REF}' must remain source-compatible." >&2
    exit 1
  fi
done
echo "::endgroup::"

echo "::group::Checking DeltaParquetFileFormat fixture row groups"
DPFFS="$DELTA_DIR/spark/src/test/scala/org/apache/spark/sql/delta/DeltaParquetFileFormatSuite.scala"
if [ ! -f "$DPFFS" ]; then
  echo "Expected file not found in Delta clone: $DPFFS" >&2
  echo "The Delta directory layout for ref '${DELTA_REF}' may have changed." >&2
  exit 1
fi
ROW_CAP_SCOPES=$(
  grep -Fxc \
    '    withSQLConf("spark.gluten.sql.native.parquet.write.blockRows" -> "10000") {' \
    "$DPFFS" || true
)
if [ "$ROW_CAP_SCOPES" -ne 1 ]; then
  echo "ERROR: expected exactly one native Parquet row-count scope;" \
    "found ${ROW_CAP_SCOPES}." >&2
  echo "DeltaParquetFileFormatSuite may have changed in Delta ref '${DELTA_REF}'." >&2
  exit 1
fi
echo "Capped DeltaParquetFileFormat fixture row groups at 10,000 rows."
git -C "$DELTA_DIR" --no-pager diff -- \
  "spark/src/test/scala/org/apache/spark/sql/delta/DeltaParquetFileFormatSuite.scala" || true
echo "::endgroup::"

echo "::group::Checking predicate-pushdown DV fixture row groups"
DV_SUITE="$DELTA_DIR/spark/src/test/scala/org/apache/spark/sql/delta/deletionvectors/DeletionVectorsSuite.scala"
if [ ! -f "$DV_SUITE" ]; then
  echo "Expected file not found in Delta clone: $DV_SUITE" >&2
  echo "The Delta directory layout for ref '${DELTA_REF}' may have changed." >&2
  exit 1
fi
DV_ROW_CAP_SCOPES=$(
  grep -Fxc \
    '    withSQLConf("spark.gluten.sql.native.parquet.write.blockRows" -> "500000") {' \
    "$DV_SUITE" || true
)
if [ "$DV_ROW_CAP_SCOPES" -ne 1 ]; then
  echo "ERROR: expected exactly one predicate-pushdown DV row-count scope;" \
    "found ${DV_ROW_CAP_SCOPES}." >&2
  echo "DeletionVectorsSuite may have changed in Delta ref '${DELTA_REF}'." >&2
  exit 1
fi
echo "Capped predicate-pushdown DV fixture row groups at 500,000 rows."
git -C "$DELTA_DIR" --no-pager diff -- \
  "spark/src/test/scala/org/apache/spark/sql/delta/deletionvectors/DeletionVectorsSuite.scala" || true
echo "::endgroup::"

echo "::group::Checking duplicate-delete MERGE fixture scan packing"
MERGE_METRICS="$DELTA_DIR/spark/src/test/scala/org/apache/spark/sql/delta/MergeIntoMetricsBase.scala"
if [ ! -f "$MERGE_METRICS" ]; then
  echo "Expected file not found in Delta clone: $MERGE_METRICS" >&2
  echo "The Delta directory layout for ref '${DELTA_REF}' may have changed." >&2
  exit 1
fi
MERGE_SCAN_GUARDS=$(
  grep -Fxc \
    '    val scanConf = if (!testConfig.partitioned && !testConfig.cdfEnabled) {' \
    "$MERGE_METRICS" || true
)
MERGE_SCAN_SETTINGS=$(
  grep -Fxc '      Seq("spark.sql.files.minPartitionNum" -> "1")' "$MERGE_METRICS" || true
)
MERGE_SCAN_SCOPES=$(
  grep -Fxc '    withSQLConf(scanConf: _*) {' "$MERGE_METRICS" || true
)
if [ "$MERGE_SCAN_GUARDS" -ne 1 ] || [ "$MERGE_SCAN_SETTINGS" -ne 1 ] || \
   [ "$MERGE_SCAN_SCOPES" -ne 1 ]; then
  echo "ERROR: expected one guarded duplicate-delete MERGE scan scope;" \
    "found ${MERGE_SCAN_GUARDS} guards, ${MERGE_SCAN_SETTINGS} settings," \
    "and ${MERGE_SCAN_SCOPES} scopes." >&2
  echo "MergeIntoMetricsBase may have changed in Delta ref '${DELTA_REF}'." >&2
  exit 1
fi
echo "Scoped the duplicate-delete scan setting to the unpartitioned, CDF-disabled case."
echo "::endgroup::"

echo "::group::Checking DeletionVectorsSuite 2B-row fail-fast guards"
DVS="$DELTA_DIR/spark/src/test/scala/org/apache/spark/sql/delta/deletionvectors/DeletionVectorsSuite.scala"
if [ ! -f "$DVS" ]; then
  echo "Expected file not found in Delta clone: $DVS" >&2
  echo "The Delta directory layout for ref '${DELTA_REF}' may have changed." >&2
  exit 1
fi
INJECTED=$(grep -c "Gluten CI] Force-failed" "$DVS" || true)
if [ "$INJECTED" -ne 2 ]; then
  echo "ERROR: expected to force-fail 2 DeletionVectorsSuite tests but injected ${INJECTED}." >&2
  echo "Their test names likely changed in Delta ref '${DELTA_REF}'; update dv-2b-row-fail-fast.patch." >&2
  exit 1
fi
echo "Force-failed 2 DeletionVectorsSuite 2B-row tests (read + delete)."
git -C "$DELTA_DIR" --no-pager diff -- "spark/src/test/scala/org/apache/spark/sql/delta/deletionvectors/DeletionVectorsSuite.scala" || true
echo "::endgroup::"

echo "::group::Resulting temporary Delta test source diff"
git -C "$DELTA_DIR" --no-pager diff HEAD -- "spark/src/test"
echo "::endgroup::"
