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

# Verifies an Apache Gluten release candidate the way a voter would, and prints
# a PASS / WARN / FAIL report against the checklist in HowToRelease.md.
#
# Everything is downloaded and extracted into a fresh temporary directory, and
# signatures are checked in a throwaway GPG keyring, so your own keyring is not
# touched. Nothing from the archives is executed.

set -euo pipefail

DIST_DEV="https://dist.apache.org/repos/dist/dev/gluten"
KEYS_URL="https://downloads.apache.org/gluten/KEYS"
RAT_VERSION="0.16.1"
RAT_URL="https://repo1.maven.org/maven2/org/apache/rat/apache-rat/${RAT_VERSION}/apache-rat-${RAT_VERSION}.jar"

usage() {
  cat <<EOF
Usage: $0 <version> <rc> [options]

  <version>        release version, e.g. 1.8.0
  <rc>             release candidate number, e.g. 0 for ${DIST_DEV}/1.8.0-rc0/

Options:
  --dir <path>     verify tarballs already in <path> instead of downloading them
  --repo <path>    Gluten git checkout used to compare the source tarball with
                   tag v<version>-rc<rc> (default: the checkout holding this
                   script, if it has the tag; run 'git fetch --tags' first)
  --rat            also run Apache RAT ${RAT_VERSION} on the source (needs java)
  --keep           keep the working directory instead of deleting it

Example: $0 1.8.0 1 --rat
EOF
  exit 1
}

VERSION=""; RC=""; LOCAL_DIR=""; REPO=""; RUN_RAT=false; KEEP=false
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dir) LOCAL_DIR="${2:?}"; shift 2 ;;
    --repo) REPO="${2:?}"; shift 2 ;;
    --rat) RUN_RAT=true; shift ;;
    --keep) KEEP=true; shift ;;
    -h|--help) usage ;;
    -*) echo "Unknown option: $1"; usage ;;
    *)
      if [[ -z "$VERSION" ]]; then VERSION="$1"
      elif [[ -z "$RC" ]]; then RC="$1"
      else usage
      fi
      shift ;;
  esac
done
[[ -n "$VERSION" && -n "$RC" ]] || usage

TAG="v${VERSION}-rc${RC}"
RC_URL="${DIST_DEV}/${VERSION}-rc${RC}"
SRC="apache-gluten-${VERSION}-src.tar.gz"
SRC_TOP="gluten-${VERSION}"
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

if command -v sha512sum >/dev/null 2>&1; then
  sha512() { sha512sum "$1" | awk '{print $1}'; }
else
  sha512() { shasum -a 512 "$1" | awk '{print $1}'; }
fi

N_PASS=0; N_WARN=0; N_FAIL=0
pass() { echo "  [PASS] $*"; N_PASS=$((N_PASS + 1)); }
warn() { echo "  [WARN] $*"; N_WARN=$((N_WARN + 1)); }
fail() { echo "  [FAIL] $*"; N_FAIL=$((N_FAIL + 1)); }
section() { echo; echo "== $*"; }

for cmd in curl gpg tar unzip git; do
  command -v "$cmd" >/dev/null 2>&1 || { echo "ERROR: $cmd not found" >&2; exit 1; }
done

WORK=$(mktemp -d "${TMPDIR:-/tmp}/gluten-verify-${VERSION}-rc${RC}.XXXXXX")
# Throwaway keyring. Kept on a short path: gpg-agent's socket lives inside it,
# and a long $TMPDIR (as on macOS) exceeds the Unix socket path limit.
export GNUPGHOME=$(mktemp -d /tmp/gnupg.XXXXXX)
chmod 700 "$GNUPGHOME"
cleanup() {
  gpgconf --kill gpg-agent >/dev/null 2>&1 || true
  rm -rf "$GNUPGHOME"
  $KEEP || rm -rf "$WORK"
}
trap cleanup EXIT
$KEEP && echo "Working directory (kept): $WORK"
ART="$WORK/artifacts"; mkdir -p "$ART" "$WORK/bin" "$WORK/src"

# ---------------------------------------------------------------------------
section "1. Artifacts ($( [[ -n "$LOCAL_DIR" ]] && echo "$LOCAL_DIR" || echo "$RC_URL/" ))"
if [[ -n "$LOCAL_DIR" ]]; then
  cp "$LOCAL_DIR"/*.tar.gz* "$ART"/
else
  LISTING=$(curl -sfL "$RC_URL/") || { fail "cannot fetch $RC_URL/"; exit 1; }
  FILES=$(printf '%s\n' "$LISTING" | grep -oE 'href="[^"/?][^"]*"' | sed 's/^href="//; s/"$//' | grep -v '^\.\./$' || true)
  [[ -n "$FILES" ]] || { fail "no files listed at $RC_URL/"; exit 1; }
  for f in $FILES; do
    curl -sfL -o "$ART/$f" "$RC_URL/$f" || fail "download failed: $f"
  done
fi
cd "$ART"

shopt -s nullglob
TARBALLS=(*.tar.gz)
BINS=(apache-gluten-"${VERSION}"-bin-spark-*.tar.gz)
shopt -u nullglob

[[ -f "$SRC" ]] && pass "source tarball $SRC" || fail "missing $SRC"
EXPECTED_BINS=(
  "apache-gluten-${VERSION}-bin-spark-3.4.tar.gz"
  "apache-gluten-${VERSION}-bin-spark-3.5.tar.gz"
  "apache-gluten-${VERSION}-bin-spark-4.0.tar.gz"
  "apache-gluten-${VERSION}-bin-spark-4.1.tar.gz"
  "apache-gluten-${VERSION}-bin-spark-4.2.tar.gz"
)
for expected in "${EXPECTED_BINS[@]}"; do
  [[ -f "$expected" ]] && pass "$expected" || fail "missing $expected"
done
for t in "${TARBALLS[@]}"; do
  [[ "$t" == "$SRC" || "$t" == apache-gluten-"${VERSION}"-bin-spark-*.tar.gz ]] || warn "unexpected tarball: $t"
  [[ "$t" == *-rc* ]] && fail "file name carries an rc suffix: $t"
  [[ -f "$t.asc" ]] || fail "missing $t.asc"
  [[ -f "$t.sha512" ]] || fail "missing $t.sha512"
done
for f in *; do
  case "$f" in *.tar.gz|*.tar.gz.asc|*.tar.gz.sha512) ;; *) warn "unexpected file: $f" ;; esac
done

# ---------------------------------------------------------------------------
section "2. Signatures (against $KEYS_URL)"
if curl -sfL "$KEYS_URL" -o "$WORK/KEYS" && gpg --batch --quiet --import "$WORK/KEYS" 2>/dev/null; then
  for t in "${TARBALLS[@]}"; do
    [[ -f "$t.asc" ]] || continue
    STATUS=$(gpg --batch --status-fd 1 --verify "$t.asc" "$t" 2>/dev/null || true)
    if grep -q '^\[GNUPG:\] VALIDSIG' <<<"$STATUS"; then
      FPR=$(awk '/^\[GNUPG:\] VALIDSIG/ {print $3; exit}' <<<"$STATUS")
      UID_STR=$(sed -n 's/^\[GNUPG:\] GOODSIG [0-9A-F]* //p' <<<"$STATUS" | head -1)
      if [[ "$UID_STR" == *@apache.org* ]]; then
        pass "$t: good signature, $UID_STR"
      else
        warn "$t: good signature, but signer '$UID_STR' has no @apache.org UID"
      fi
    else
      fail "$t: signature does not verify against KEYS"
    fi
  done
  [[ -n "${FPR:-}" ]] && echo "  signing key fingerprint: $FPR"
else
  fail "cannot download or import $KEYS_URL"
fi

# ---------------------------------------------------------------------------
section "3. Checksums"
for t in "${TARBALLS[@]}"; do
  [[ -f "$t.sha512" ]] || continue
  EXPECTED=$(awk '{print tolower($1); exit}' "$t.sha512")
  if [[ "$(sha512 "$t")" == "$EXPECTED" ]]; then pass "$t"; else fail "$t: SHA-512 mismatch"; fi
done

# ---------------------------------------------------------------------------
section "4. Binary tarballs"
# Non-Apache code that is known to end up in the bundle JAR: a class-path
# pattern, the license, and the component's copyright line, which must then
# appear in the tarball's LICENSE file or in the licenses-binary/ texts it
# points to. MIT and BSD require the copyright notice itself to be reproduced,
# not only the component's name.
BUNDLED_LICENSES=(
  "^org/checkerframework/|MIT (Checker Framework)|Copyright 2004-present by the Checker Framework developers"
  "^org/slf4j/|MIT (SLF4J)|QOS.ch"
  "/com/google/protobuf/|BSD-3-Clause (protobuf)|Neither the name of Google Inc."
)
for b in "${BINS[@]}"; do
  SPARK=${b#apache-gluten-${VERSION}-bin-spark-}; SPARK=${SPARK%.tar.gz}
  TOP="apache-gluten-${VERSION}-bin-spark-${SPARK}"
  TOPS=$(tar -tzf "$b" | cut -d/ -f1 | sort -u)
  if [[ "$TOPS" != "$TOP" ]]; then
    fail "$b: expected a single top-level directory $TOP/, found: $(echo $TOPS)"
    continue
  fi
  tar -xzf "$b" -C "$WORK/bin"
  D="$WORK/bin/$TOP"
  JARS=$(cd "$D" && ls -1 gluten-velox-bundle-spark"${SPARK}"_*-linux_amd64-"${VERSION}".jar 2>/dev/null || true)
  [[ -f "$D/LICENSE" && -f "$D/NOTICE" ]] && pass "spark-$SPARK: LICENSE and NOTICE present" || fail "spark-$SPARK: LICENSE or NOTICE missing"
  [[ -n "$JARS" ]] && pass "spark-$SPARK: $JARS" || { fail "spark-$SPARK: bundle JAR gluten-velox-bundle-spark${SPARK}_*-linux_amd64-${VERSION}.jar missing"; continue; }
  if [[ -f "$D/LICENSE" ]] && grep -q 'licenses-binary/' "$D/LICENSE" && [[ ! -d "$D/licenses-binary" ]]; then
    fail "spark-$SPARK: LICENSE refers to licenses-binary/, which is not in the tarball"
  fi
  ENTRIES=$(unzip -Z1 "$D/$JARS")
  for spec in "${BUNDLED_LICENSES[@]}"; do
    IFS='|' read -r pattern name phrase <<<"$spec"
    if grep -qE "$pattern" <<<"$ENTRIES"; then
      if grep -rqF "$phrase" "$D/LICENSE" "$D/licenses-binary" 2>/dev/null; then
        pass "spark-$SPARK: bundles $name code; its copyright notice is in LICENSE or licenses-binary/"
      else
        fail "spark-$SPARK: bundles $name code, but neither LICENSE nor licenses-binary/ has its copyright notice and license text"
      fi
    fi
  done
  if ! grep -q '^gluten-build-info.properties$' <<<"$ENTRIES"; then
    warn "spark-$SPARK: no gluten-build-info.properties in the JAR"
  fi
done

# ---------------------------------------------------------------------------
section "5. Source tarball"
if [[ -f "$SRC" ]]; then
  TOPS=$(tar -tzf "$SRC" | cut -d/ -f1 | sort -u)
  if [[ "$TOPS" == "$SRC_TOP" ]]; then pass "single top-level directory $SRC_TOP/"; else fail "unexpected top-level entries: $(echo $TOPS)"; fi
  tar -xzf "$SRC" -C "$WORK/src"
  S="$WORK/src/$SRC_TOP"

  [[ -f "$S/LICENSE" && -f "$S/NOTICE" ]] && pass "LICENSE and NOTICE present" || fail "LICENSE or NOTICE missing"

  DOT=$(cd "$S" && find . -maxdepth 1 \( -name .git -o -name .github -o -name .idea \) | sed 's|^\./||')
  [[ -z "$DOT" ]] && pass "no .git/.github/.idea" || fail "unwanted directories: $(echo $DOT)"

  COMPILED=$(cd "$S" && find . -type f \( -name '*.jar' -o -name '*.class' -o -name '*.so' -o -name '*.dylib' \
    -o -name '*.dll' -o -name '*.exe' -o -name '*.zip' -o -name '*.whl' -o -name '*.tar.gz' -o -name '*.tgz' \) | sed 's|^\./||')
  if [[ -z "$COMPILED" ]]; then
    pass "no compiled archives"
  else
    while read -r f; do warn "compiled file in source: $f"; done <<<"$COMPILED"
  fi

  POM_VERSION=$(awk '/<artifactId>gluten-parent<\/artifactId>/ {f=1} f && /<version>/ {gsub(/.*<version>|<\/version>.*/, ""); print; exit}' "$S/pom.xml")
  [[ "$POM_VERSION" == "$VERSION" ]] && pass "root pom version $POM_VERSION" || fail "root pom version is '$POM_VERSION', expected $VERSION"

  # Third-party snapshot versions (e.g. velox4j) are expected; only Gluten's own count.
  SNAP=$(cd "$S" && grep -rnI --include=pom.xml -E '<version>[0-9]+\.[0-9]+\.[0-9]+-SNAPSHOT</version>' . | grep -vi velox4j || true)
  [[ -z "$SNAP" ]] && pass "no -SNAPSHOT versions in POMs" || { fail "-SNAPSHOT versions in POMs:"; echo "$SNAP" | head -10 | sed 's/^/         /'; }

  # Compare against the git tag.
  REPO=${REPO:-$(git -C "$SCRIPT_DIR" rev-parse --show-toplevel 2>/dev/null || true)}
  if [[ -n "$REPO" ]] && git -C "$REPO" rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then
    mkdir -p "$WORK/git"
    git -C "$REPO" archive --prefix="$SRC_TOP/" "$TAG" | tar -x -C "$WORK/git"
    # Files that package-release.sh removes on purpose.
    for p in .github .gitattributes .gitignore .gitmodules .idea dev/vcpkg/.gitignore \
             gluten-uniffle/.gitkeep tools/qualification-tool/.gitignore; do
      rm -rf "$WORK/git/$SRC_TOP/$p"
    done
    DIFF=$(diff -rq "$WORK/git/$SRC_TOP" "$S" 2>&1 | grep -v 'Directory loop detected' || true)
    [[ -z "$DIFF" ]] && pass "matches git tag $TAG ($(git -C "$REPO" rev-parse --short "$TAG^{commit}"))" \
      || { fail "differs from git tag $TAG:"; echo "$DIFF" | head -20 | sed 's/^/         /'; }
  else
    warn "tag $TAG not found locally; skipped the comparison with git (git fetch --tags, or --repo)"
  fi

  # Apache RAT.
  if $RUN_RAT; then
    if command -v java >/dev/null 2>&1; then
      CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/gluten-release"; mkdir -p "$CACHE"
      RAT_JAR="$CACHE/apache-rat-${RAT_VERSION}.jar"
      if [[ ! -f "$RAT_JAR" ]]; then
        curl -sfL -o "$RAT_JAR.tmp" "$RAT_URL" && SHA1=$(curl -sfL "$RAT_URL.sha1" | awk '{print $1}')
        if [[ -n "${SHA1:-}" ]] && [[ "$( (sha1sum "$RAT_JAR.tmp" 2>/dev/null || shasum -a 1 "$RAT_JAR.tmp") | awk '{print $1}')" == "$SHA1" ]]; then
          mv "$RAT_JAR.tmp" "$RAT_JAR"
        else
          rm -f "$RAT_JAR.tmp"; fail "could not download a verified Apache RAT jar"
        fi
      fi
      if [[ -f "$RAT_JAR" ]]; then
        EXCLUDES=()
        [[ -f "$S/.rat-excludes" ]] && EXCLUDES=(-E "$S/.rat-excludes")
        (cd "$S" && java -jar "$RAT_JAR" "${EXCLUDES[@]}" -d . > "$WORK/rat.txt" 2>&1) || true
        UNKNOWN=$(sed -nE 's/^([0-9]+) Unknown Licenses.*/\1/p' "$WORK/rat.txt" | head -1)
        if [[ "$UNKNOWN" == "0" ]]; then
          pass "Apache RAT: 0 unknown licenses"
        else
          fail "Apache RAT: ${UNKNOWN:-?} unknown licenses (see $WORK/rat.txt; use --keep)"
          grep -E '^ +!\?\?\?\?\?' "$WORK/rat.txt" | head -20 | sed 's/^/         /' || true
        fi
      fi
    else
      warn "java not found; skipped Apache RAT"
    fi
  fi
fi

# ---------------------------------------------------------------------------
echo
echo "Summary for $TAG: $N_PASS passed, $N_WARN warnings, $N_FAIL failed"
if [[ $N_FAIL -gt 0 ]]; then
  echo "Failures found: these usually justify a -1. Explain them in your vote."
  exit 1
fi
echo "No failures. Review the warnings, then also check NOTICE content and anything this script cannot judge."
