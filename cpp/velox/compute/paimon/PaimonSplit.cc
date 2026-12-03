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

#include "compute/paimon/PaimonSplit.h"

#include "velox/common/encode/Base64.h"

namespace gluten {

std::shared_ptr<PaimonSplitInfo> PaimonSplitInfo::fromProtobuf(
    const ::substrait::ReadRel_LocalFiles_FileOrFiles_PaimonReadOptions& options,
    std::shared_ptr<SplitInfo> splitInfo) {
  using facebook::velox::dwio::common::FileFormat;
  VELOX_USER_CHECK(options.has_split_read_spec() != options.has_deletion_file(), "Invalid Paimon split descriptor");
  auto paimon = std::dynamic_pointer_cast<PaimonSplitInfo>(splitInfo);
  if (!paimon) {
    paimon = std::make_shared<PaimonSplitInfo>(*splitInfo);
  }
  const auto index = paimon->paths.size() - 1;
  if (options.has_split_read_spec()) {
    const auto& spec = options.split_read_spec();
    VELOX_USER_CHECK(!spec.table_path().empty() && !spec.serialized_data_split().empty(), "Incomplete Paimon split");
    paimon->sdkSplits.emplace(index, spec);
  } else {
    VELOX_USER_CHECK(options.has_parquet() || options.has_orc(), "Expected a Parquet or ORC file with Paimon deletes");
    paimon->format = options.has_parquet() ? FileFormat::PARQUET : FileFormat::ORC;
    const auto& d = options.deletion_file();
    VELOX_USER_CHECK(
        !d.path().empty() && d.offset() >= 0 && d.length() > 0 && (!d.has_cardinality() || d.cardinality() > 0),
        "Invalid Paimon deletion file");
    paimon->deletionFiles.try_emplace(
        index,
        d.path(),
        d.offset(),
        d.length(),
        d.has_cardinality() ? std::optional<uint64_t>(d.cardinality()) : std::nullopt);
  }
  return paimon;
}

folly::dynamic PaimonConnectorSplit::serialize() const {
  return folly::dynamic::object("name", "GlutenPaimonConnectorSplit")("connectorId", connectorId)(
      "readSpec", facebook::velox::encoding::Base64::encode(readSpec.SerializeAsString()));
}

void PaimonConnectorSplit::registerSerDe() {
  facebook::velox::DeserializationRegistryForSharedPtr().Register(
      "GlutenPaimonConnectorSplit", [](const folly::dynamic& obj) -> std::shared_ptr<facebook::velox::ISerializable> {
        PaimonSplitReadSpec spec;
        VELOX_USER_CHECK(
            spec.ParseFromString(facebook::velox::encoding::Base64::decode(obj["readSpec"].asString())),
            "Invalid serialized Paimon split");
        return std::make_shared<PaimonConnectorSplit>(obj["connectorId"].asString(), spec);
      });
}

} // namespace gluten
