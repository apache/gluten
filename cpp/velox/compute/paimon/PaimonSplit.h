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

#pragma once

#include "substrait/SubstraitToVeloxPlan.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/connectors/paimon/PaimonDeletionFile.h"

namespace gluten {

using PaimonSplitReadSpec = ::substrait::ReadRel_LocalFiles_FileOrFiles_PaimonReadOptions_PaimonSplitReadSpec;

inline const std::string& paimonScanFieldName(const PaimonSplitReadSpec& spec, const std::string& sdkName) {
  const auto& names = spec.normalized_field_names();
  auto it = names.find(sdkName);
  return it == names.end() ? sdkName : it->second;
}

inline constexpr char kPaimonDeletionFile[] = "paimon.deletion-file";

// The remaining indices are clean file ranges read directly by Hive.
struct PaimonSplitInfo : SplitInfo {
  explicit PaimonSplitInfo(const SplitInfo& info) : SplitInfo(info) {}
  static std::shared_ptr<PaimonSplitInfo> fromProtobuf(
      const ::substrait::ReadRel_LocalFiles_FileOrFiles_PaimonReadOptions& options,
      std::shared_ptr<SplitInfo> splitInfo);

  std::unordered_map<size_t, PaimonSplitReadSpec> sdkSplits;
  std::unordered_map<size_t, facebook::velox::connector::paimon::PaimonDeletionFile> deletionFiles;
};

struct PaimonConnectorSplit : facebook::velox::connector::hive::HiveConnectorSplit {
  PaimonConnectorSplit(const std::string& id, const PaimonSplitReadSpec& spec)
      : HiveConnectorSplit(id, spec.table_path(), facebook::velox::dwio::common::FileFormat::UNKNOWN), readSpec(spec) {}

  folly::dynamic serialize() const override;
  static void registerSerDe();

  const PaimonSplitReadSpec readSpec;
};

} // namespace gluten
