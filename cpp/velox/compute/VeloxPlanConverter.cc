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

#include "VeloxPlanConverter.h"
#include <filesystem>
#include <limits>
#include <optional>

#include <google/protobuf/any.pb.h>
#include <google/protobuf/wrappers.pb.h>
#include "compute/ProtobufUtils.h"
#include "config/GlutenConfig.h"
#include "delta/DeltaSplitInfo.h"
#ifdef ENABLE_PAIMON_CPP
#include "compute/paimon/PaimonSplit.h"
#endif
#include "iceberg/IcebergPlanConverter.h"
#include "operators/plannodes/IteratorSplit.h"
#ifdef ENABLE_KAFKA
#include "operators/reader/KafkaSplitInfo.h"
#endif

namespace gluten {

using namespace facebook;

VeloxPlanConverter::VeloxPlanConverter(
    velox::memory::MemoryPool* veloxPool,
    const facebook::velox::config::ConfigBase* veloxCfg,
    const std::vector<std::shared_ptr<ResultIterator>>& rowVectors,
    VeloxConnectorIds connectorIds,
    const std::optional<std::string> writeFilesTempPath,
    const std::optional<std::string> writeFileName,
    bool validationMode)
    : validationMode_(validationMode),
      veloxCfg_(veloxCfg),
      substraitVeloxPlanConverter_(
          veloxPool,
          veloxCfg,
          rowVectors,
          std::move(connectorIds),
          writeFilesTempPath,
          writeFileName,
          validationMode) {
  VELOX_USER_CHECK_NOT_NULL(veloxCfg_);
}

namespace {
// Keep this key in sync with the JVM-side constant
// LocalFilesNode.COLUMN_MAPPING_MODE_METADATA_KEY.
constexpr std::string_view kColumnMappingModeMetadataKey = "__gluten.column_mapping_mode";

std::optional<std::string> unpackMetadataValue(const google::protobuf::Any& value) {
  google::protobuf::BytesValue bytesValue;
  if (value.UnpackTo(&bytesValue)) {
    return bytesValue.value();
  }

  google::protobuf::StringValue stringValue;
  if (value.UnpackTo(&stringValue)) {
    return stringValue.value();
  }

  google::protobuf::Int32Value int32Value;
  if (value.UnpackTo(&int32Value)) {
    return std::to_string(int32Value.value());
  }

  google::protobuf::Int64Value int64Value;
  if (value.UnpackTo(&int64Value)) {
    return std::to_string(int64Value.value());
  }

  google::protobuf::DoubleValue doubleValue;
  if (value.UnpackTo(&doubleValue)) {
    return std::to_string(doubleValue.value());
  }

  // Matches the string encoding the JVM side uses for booleans, which are
  // packed through SubstraitUtil.convertJavaObjectToAny's toString fallback
  // rather than as BoolValue.
  google::protobuf::BoolValue boolValue;
  if (value.UnpackTo(&boolValue)) {
    return boolValue.value() ? "true" : "false";
  }

  return std::nullopt;
}

std::optional<velox::dwio::common::ColumnMappingMode> parseColumnMappingMode(const google::protobuf::Any& value) {
  auto unpacked = unpackMetadataValue(value);
  if (!unpacked.has_value()) {
    return std::nullopt;
  }
  return velox::dwio::common::ColumnMappingModeName::tryToColumnMappingMode(*unpacked);
}

delta::DeltaRowIndexFilterType parseDeltaRowIndexFilterType(int filterType) {
  switch (filterType) {
    case 1:
      return delta::DeltaRowIndexFilterType::kIfContained;
    case 2:
      return delta::DeltaRowIndexFilterType::kIfNotContained;
    case 0:
    default:
      return delta::DeltaRowIndexFilterType::kKeepAll;
  }
}

std::shared_ptr<DeltaSplitInfo> parseDeltaSplitInfo(
    const substrait::ReadRel_LocalFiles_FileOrFiles& file,
    std::shared_ptr<SplitInfo> splitInfo) {
  auto deltaSplitInfo = std::dynamic_pointer_cast<DeltaSplitInfo>(splitInfo);
  if (!deltaSplitInfo) {
    deltaSplitInfo = std::make_shared<DeltaSplitInfo>(*splitInfo);
  }

  deltaSplitInfo->format = dwio::common::FileFormat::PARQUET;
  const auto& deltaReadOptions = file.delta();
  deltaSplitInfo->rowIndexFilterTypes.emplace_back(
      parseDeltaRowIndexFilterType(deltaReadOptions.row_index_filter_type()));

  if (!deltaReadOptions.has_deletion_vector()) {
    deltaSplitInfo->deletionVectors.emplace_back(std::nullopt);
    return deltaSplitInfo;
  }

  const auto& serializedPayload = deltaReadOptions.serialized_deletion_vector();
  VELOX_USER_CHECK(!serializedPayload.empty(), "Delta split has a deletion vector without a serialized payload");
  VELOX_USER_CHECK_LE(
      serializedPayload.size(),
      static_cast<size_t>(std::numeric_limits<int32_t>::max()),
      "Delta deletion vector serialized payload is too large");
  const auto cardinality = static_cast<uint64_t>(deltaReadOptions.deletion_vector_cardinality());
  auto payload = std::make_shared<std::string>(serializedPayload);
  const SplitPayloadBufferView payloadView{
      reinterpret_cast<const uint8_t*>(payload->data()), static_cast<int32_t>(payload->size())};
  deltaSplitInfo->deletionVectors.emplace_back(
      delta::DeltaDeletionVectorDescriptor::serialized(cardinality, payloadView));
  deltaSplitInfo->deletionVectorPayloads.emplace_back(std::move(payload));
  return deltaSplitInfo;
}

} // namespace

std::shared_ptr<SplitInfo> VeloxPlanConverter::parseScanSplitInfo(
    const facebook::velox::config::ConfigBase* veloxCfg,
    const substrait::ReadRel_LocalFiles& localFiles) {
  using SubstraitFileFormatCase = ::substrait::ReadRel_LocalFiles_FileOrFiles::FileFormatCase;

  const auto& fileList = localFiles.items();
  auto splitInfo = std::make_shared<SplitInfo>();
  splitInfo->leafType = SplitInfo::LeafType::TABLE_SCAN;
  splitInfo->paths.reserve(fileList.size());
  splitInfo->starts.reserve(fileList.size());
  splitInfo->lengths.reserve(fileList.size());
  splitInfo->partitionColumns.reserve(fileList.size());
  splitInfo->properties.reserve(fileList.size());
  splitInfo->metadataColumns.reserve(fileList.size());
  for (const auto& file : fileList) {
    // Expect all Partitions share the same index.
    splitInfo->partitionIndex = file.partition_index();

    std::unordered_map<std::string, std::string> partitionColumnMap;
    for (const auto& partitionColumn : file.partition_columns()) {
      partitionColumnMap[partitionColumn.key()] = partitionColumn.value();
    }
    splitInfo->partitionColumns.emplace_back(partitionColumnMap);

    std::unordered_map<std::string, std::string> metadataColumnMap;
    for (const auto& metadataColumn : file.metadata_columns()) {
      metadataColumnMap[metadataColumn.key()] = metadataColumn.value();
    }
    for (const auto& otherMetadataColumn : file.other_const_metadata_columns()) {
      if (otherMetadataColumn.key() == kColumnMappingModeMetadataKey) {
        auto mode = parseColumnMappingMode(otherMetadataColumn.value());
        VELOX_CHECK(mode.has_value(), "Invalid column mapping mode metadata for key {}", kColumnMappingModeMetadataKey);
        if (splitInfo->columnMappingMode.has_value()) {
          VELOX_CHECK_EQ(*splitInfo->columnMappingMode, *mode, "A single SplitInfo cannot mix column mapping modes");
        }
        splitInfo->columnMappingMode = *mode;
        continue;
      }
      if (auto unpackedValue = unpackMetadataValue(otherMetadataColumn.value())) {
        metadataColumnMap[otherMetadataColumn.key()] = std::move(*unpackedValue);
      }
    }
    splitInfo->metadataColumns.emplace_back(metadataColumnMap);

    splitInfo->paths.emplace_back(file.uri_file());
    splitInfo->starts.emplace_back(file.start());
    splitInfo->lengths.emplace_back(file.length());

    facebook::velox::FileProperties fileProps;
    if (file.has_properties()) {
      fileProps.fileSize = file.properties().filesize();
      fileProps.modificationTime = file.properties().modificationtime();
    }
    splitInfo->properties.emplace_back(fileProps);
    switch (file.file_format_case()) {
      case SubstraitFileFormatCase::kOrc:
        splitInfo->format = dwio::common::FileFormat::ORC;
        break;
      case SubstraitFileFormatCase::kDwrf:
        splitInfo->format = dwio::common::FileFormat::DWRF;
        break;
      case SubstraitFileFormatCase::kParquet:
        splitInfo->format = dwio::common::FileFormat::PARQUET;
        break;
      case SubstraitFileFormatCase::kText:
        splitInfo->format = dwio::common::FileFormat::TEXT;
        // All files of a Hive table scan share the table's properties.
        if (splitInfo->hiveSerdeProperties.empty()) {
          for (const auto& [key, value] : file.text().hive_serde_properties()) {
            splitInfo->hiveSerdeProperties.emplace(key, value);
          }
        }
        break;
      case SubstraitFileFormatCase::kIceberg:
        splitInfo =
            IcebergPlanConverter::parseIcebergSplitInfo(file, localFiles.advanced_extension(), std::move(splitInfo));
        break;
      case SubstraitFileFormatCase::kPaimon:
#ifdef ENABLE_PAIMON_CPP
        splitInfo = PaimonSplitInfo::fromProtobuf(file.paimon(), localFiles.paimon_scan(), std::move(splitInfo));
        break;
#else
        VELOX_USER_FAIL("Gluten was built without ENABLE_PAIMON_CPP");
#endif
      case SubstraitFileFormatCase::kDelta:
        splitInfo = parseDeltaSplitInfo(file, std::move(splitInfo));
        break;
      default:
        splitInfo->format = dwio::common::FileFormat::UNKNOWN;
        break;
    }

    // The schema in file represents the table schema, it is set when the TableScan requires the
    // table schema to be present, currently when the option is set to map columns by index rather
    // than by name in Parquet or ORC files. Since the table schema should be the same for all
    // files, we set it in the SplitInfo based on the first file we encounter with the schema set.
    if (!splitInfo->tableSchema && file.has_schema()) {
      const auto& schema = file.schema();

      std::vector<std::string> names;
      std::vector<TypePtr> types;
      names.reserve(schema.names().size());

      const bool asLowerCase = !veloxCfg->get<bool>(kCaseSensitive, false);
      for (const auto& name : schema.names()) {
        std::string fieldName = name;
        if (asLowerCase) {
          folly::toLowerAscii(fieldName);
        }
        names.emplace_back(std::move(fieldName));
      }
      types = SubstraitParser::parseNamedStruct(schema, asLowerCase);

      splitInfo->tableSchema = ROW(std::move(names), std::move(types));
    }
  }
  return splitInfo;
}

std::shared_ptr<SplitInfo> VeloxPlanConverter::parseSplitInfo(
    const facebook::velox::config::ConfigBase* veloxCfg,
    const uint8_t* data,
    int32_t size) {
#ifdef ENABLE_KAFKA
  // Kafka splits carry an explicit Any type URL. Parsing success alone cannot distinguish an
  // ExtensionTable from LocalFiles because both messages use field 1 for an embedded message.
  ::substrait::ReadRel_ExtensionTable extensionTable;
  if (parseProtobuf(data, size, &extensionTable) && extensionTable.detail().Is<StreamKafka>()) {
    auto splitInfo = std::make_shared<KafkaSplitInfo>();
    splitInfo->leafType = SplitInfo::LeafType::TABLE_SCAN;
    VELOX_CHECK(
        extensionTable.detail().UnpackTo(&splitInfo->streamKafka),
        "Kafka split info must contain a gluten.StreamKafka payload");
    return splitInfo;
  }
#endif
  ::substrait::ReadRel_LocalFiles localFiles;
  VELOX_CHECK(parseProtobuf(data, size, &localFiles), "Parse split info failed");
  return parseScanSplitInfo(veloxCfg, localFiles);
}

std::shared_ptr<const facebook::velox::core::PlanNode> VeloxPlanConverter::toVeloxPlan(
    const ::substrait::Plan& substraitPlan,
    std::vector<::substrait::ReadRel_LocalFiles> localFiles) {
  std::vector<std::shared_ptr<SplitInfo>> splitInfos;
  if (!validationMode_) {
    splitInfos.reserve(localFiles.size());
    for (const auto& localFile : localFiles) {
      splitInfos.push_back(parseScanSplitInfo(veloxCfg_, localFile));
    }
  }
  return toVeloxPlanWithSplitInfos(substraitPlan, std::move(splitInfos));
}

std::shared_ptr<const facebook::velox::core::PlanNode> VeloxPlanConverter::toVeloxPlanWithSplitInfos(
    const ::substrait::Plan& substraitPlan,
    std::vector<std::shared_ptr<SplitInfo>> splitInfos) {
  if (!validationMode_) {
    // Runtime splits are already decoded as file or Kafka SplitInfo objects in scan traversal order.
    // Transfer the shared pointers without copying their payloads; each physical scan consumes one.
    substraitVeloxPlanConverter_.setSplitInfos(std::move(splitInfos));
  }

  return substraitVeloxPlanConverter_.toVeloxPlan(substraitPlan);
}

} // namespace gluten
