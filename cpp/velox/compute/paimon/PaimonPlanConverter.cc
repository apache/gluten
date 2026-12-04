/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "PaimonPlanConverter.h"

#include <google/protobuf/util/message_differencer.h>
#include <type_traits>
#include <unordered_set>

#include "substrait/SubstraitParser.h"
#include "velox/connectors/paimon/PaimonColumnHandle.h"

namespace gluten {
namespace {
using namespace facebook::velox;
using namespace facebook::velox::connector::paimon;

// Lookup semantics and optional delete counts are both required for safe PK/DV merge reads.
template <typename T, typename = void>
struct HasLookupMerge : std::false_type {};
template <typename T>
struct HasLookupMerge<T, std::void_t<decltype(std::declval<typename T::MergeOptions>().needLookup)>> : std::true_type {
};

constexpr bool supportsPaimonMerge() {
  return HasLookupMerge<PaimonTableHandle>::value &&
      std::is_same_v<decltype(PaimonDataFile{}.deleteRowCount), std::optional<int64_t>>;
}

RowTypePtr tableType(const NativePaimonTable& table) {
  auto types = SubstraitParser::parseNamedStruct(table.schema(), false);
  return ROW(std::vector<std::string>(table.schema().names().begin(), table.schema().names().end()), std::move(types));
}

template <typename Handle>
std::shared_ptr<Handle> createHandle(const std::string& id, const NativePaimonTable& table, core::TypedExprPtr filter) {
  auto type = tableType(table);
  std::vector<int32_t> fieldIds(table.field_ids().begin(), table.field_ids().end());
  std::vector<std::string> partitions(table.partition_keys().begin(), table.partition_keys().end());
  std::unordered_map<std::string, std::string> options(table.options().begin(), table.options().end());
  const auto kind = table.primary_keys().empty() ? PaimonTableType::kAppendOnly : PaimonTableType::kPrimaryKey;
  if constexpr (HasLookupMerge<Handle>::value) {
    return std::make_shared<Handle>(
        id,
        table.table_name(),
        table.schema_id(),
        type,
        fieldIds,
        kind,
        partitions,
        options,
        common::SubfieldFilters{},
        filter,
        std::vector<connector::FileColumnHandlePtr>{},
        1.0,
        "",
        std::vector<std::string>(table.primary_keys().begin(), table.primary_keys().end()));
  } else {
    VELOX_USER_CHECK(table.primary_keys().empty(), "This Velox baseline lacks qualified Paimon merge-on-read support");
    return std::make_shared<Handle>(
        id,
        table.table_name(),
        table.schema_id(),
        type,
        fieldIds,
        kind,
        partitions,
        options,
        common::SubfieldFilters{},
        filter);
  }
}

// The baseline before upstream #20678 cannot represent unknown counts. Never coerce them to zero for PK files.
template <typename File, typename Meta>
void setDeleteCount(File& file, const Meta& meta, bool primaryKey) {
  if constexpr (std::is_same_v<decltype(file.deleteRowCount), std::optional<int64_t>>) {
    file.deleteRowCount = meta.has_delete_row_count() ? std::optional<int64_t>(meta.delete_row_count()) : std::nullopt;
  } else {
    VELOX_USER_CHECK(
        meta.has_delete_row_count() || !primaryKey, "Unknown Paimon delete count requires upstream #20678");
    file.deleteRowCount = meta.has_delete_row_count() ? meta.delete_row_count() : 0;
  }
}
} // namespace

bool samePaimonTable(const NativePaimonTable& left, const NativePaimonTable& right) {
  return google::protobuf::util::MessageDifferencer::Equals(left, right);
}

void validatePaimonTable(const NativePaimonTable& table) {
  VELOX_USER_CHECK_EQ(table.version(), 1, "Unsupported Paimon scan protocol version");
  VELOX_USER_CHECK(!table.table_name().empty(), "Missing Paimon table path");
  VELOX_USER_CHECK_GE(table.schema_id(), 0, "Invalid Paimon schema ID");
  auto type = tableType(table);
  for (const auto& child : type->children()) {
    VELOX_USER_CHECK(
        child->kind() != TypeKind::ROW && child->kind() != TypeKind::ARRAY && child->kind() != TypeKind::MAP,
        "Native Paimon initially requires atomic column types");
  }
  VELOX_USER_CHECK_EQ(type->size(), table.field_ids_size(), "Paimon field IDs must match the full schema");
  std::unordered_set<int32_t> ids;
  for (auto id : table.field_ids()) {
    VELOX_USER_CHECK_GE(id, 0);
    VELOX_USER_CHECK(ids.insert(id).second, "Duplicate Paimon field ID");
  }
  if (!table.primary_keys().empty()) {
    VELOX_USER_CHECK(
        supportsPaimonMerge(),
        "This Velox baseline requires Paimon MOR, unknown delete counts and lookup merge updates");
    const auto merge = table.options().find("merge-engine");
    VELOX_USER_CHECK(
        merge == table.options().end() || merge->second == "deduplicate", "Only deduplicate PK scans are qualified");
    for (const auto& key : table.primary_keys()) {
      VELOX_USER_CHECK(type->containsChild(key), "Unknown Paimon primary key: {}", key);
      const auto k = type->findChild(key)->kind();
      VELOX_USER_CHECK(
          k == TypeKind::TINYINT || k == TypeKind::SMALLINT || k == TypeKind::INTEGER || k == TypeKind::BIGINT ||
              k == TypeKind::VARCHAR,
          "Unqualified Paimon primary key type");
    }
    const auto sequence = table.options().find("sequence.field");
    VELOX_USER_CHECK(
        sequence == table.options().end() || sequence->second.empty(),
        "Paimon sequence fields require separate qualification");
    const auto snapshotOrder = table.options().find("sequence.snapshot-ordering");
    VELOX_USER_CHECK(
        snapshotOrder == table.options().end() || snapshotOrder->second == "false",
        "Paimon snapshot sequence ordering is not qualified");
  }
}

std::shared_ptr<PaimonTableHandle>
makePaimonTableHandle(const std::string& id, const NativePaimonTable& table, core::TypedExprPtr filter) {
  validatePaimonTable(table);
  return createHandle<PaimonTableHandle>(id, table, std::move(filter));
}

std::shared_ptr<PaimonConnectorSplit> makePaimonConnectorSplit(const std::string& id, const NativePaimonRead& read) {
  validatePaimonTable(read.table());
  VELOX_USER_CHECK_GT(read.snapshot_id(), 0, "Paimon scan requires a fixed snapshot");
  VELOX_USER_CHECK_GT(read.data_files_size(), 0, "Paimon split has no data files");
  std::vector<PaimonDataFile> dataFiles;
  for (const auto& meta : read.data_files()) {
    VELOX_USER_CHECK_EQ(meta.schema_id(), read.table().schema_id(), "Mixed-schema Paimon reads are not qualified");
    PaimonDataFile file;
    file.path = meta.path();
    VELOX_USER_CHECK(!file.path.empty(), "Missing Paimon data file path");
    VELOX_USER_CHECK(meta.format() == "parquet" || meta.format() == "orc", "Unsupported Paimon file format");
    file.fileFormat = meta.format() == "parquet" ? dwio::common::FileFormat::PARQUET : dwio::common::FileFormat::ORC;
    file.size = meta.size();
    file.rowCount = meta.row_count();
    file.level = meta.level();
    file.minSequenceNumber = meta.min_sequence_number();
    file.maxSequenceNumber = meta.max_sequence_number();
    file.creationTimeMs = meta.creation_time_ms();
    file.source = PaimonDataFile::sourceFromString(meta.source());
    setDeleteCount(file, meta, !read.table().primary_keys().empty());
    if (meta.has_deletion_file()) {
      const auto& dv = meta.deletion_file();
      file.deletionFile.emplace(
          dv.path(),
          dv.offset(),
          dv.length(),
          dv.has_cardinality() ? std::optional<uint64_t>(dv.cardinality()) : std::nullopt);
    }
    dataFiles.push_back(std::move(file));
  }
  std::unordered_map<std::string, std::optional<std::string>> partitions;
  for (const auto& [key, value] : read.partition_values())
    partitions.emplace(key, value);
  for (const auto& key : read.null_partition_keys()) {
    VELOX_USER_CHECK(partitions.find(key) == partitions.end(), "Conflicting null Paimon partition value");
    partitions.emplace(key, std::nullopt);
  }
  return std::make_shared<PaimonConnectorSplit>(
      id,
      read.snapshot_id(),
      read.table().primary_keys().empty() ? PaimonTableType::kAppendOnly : PaimonTableType::kPrimaryKey,
      dataFiles,
      std::move(partitions),
      std::optional<int32_t>(read.bucket()),
      read.raw_convertible());
}

std::shared_ptr<PaimonSplitInfo> parsePaimonSplitInfo(const ::substrait::ReadRel_LocalFiles& files) {
  auto result = std::make_shared<PaimonSplitInfo>();
  result->leafType = SplitInfo::LeafType::TABLE_SCAN;
  if (files.has_advanced_extension() && files.advanced_extension().enhancement().Is<NativePaimonTable>()) {
    VELOX_USER_CHECK(files.advanced_extension().enhancement().UnpackTo(&result->table), "Invalid Paimon split table");
    validatePaimonTable(result->table);
  }
  for (const auto& file : files.items()) {
    VELOX_USER_CHECK(
        file.has_paimon() && file.paimon().has_native_read(), "Cannot mix Paimon and ordinary file splits");
    const auto& read = file.paimon().native_read();
    validatePaimonTable(read.table());
    if (!result->table.has_schema())
      result->table = read.table();
    VELOX_USER_CHECK(samePaimonTable(result->table, read.table()), "Inconsistent Paimon table metadata");
    if (!result->reads.empty()) {
      VELOX_USER_CHECK_EQ(result->reads.front().snapshot_id(), read.snapshot_id(), "Cannot mix Paimon snapshots");
    }
    result->reads.push_back(read);
  }
  return result;
}
} // namespace gluten
