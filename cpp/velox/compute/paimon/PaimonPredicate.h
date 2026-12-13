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

#include "paimon/predicate/predicate.h"
#include "substrait/algebra.pb.h"
#include "velox/dwio/common/ScanSpec.h"

namespace gluten {

using PaimonScanSpec = ::substrait::ReadRel_LocalFiles_PaimonScanSpec;

inline const std::string& paimonScanFieldName(const PaimonScanSpec& spec, const std::string& sdkName) {
  const auto& names = spec.normalized_field_names();
  auto it = names.find(sdkName);
  return it == names.end() ? sdkName : it->second;
}

using PaimonPredicates = std::vector<std::shared_ptr<::paimon::Predicate>>;

// Shared by all SDK splits for one scan in a task. Only immutable pruning hints are
// shared. Dynamic filters and the set of hints accepted by a reader are split-local.
struct PaimonScan {
  explicit PaimonScan(PaimonScanSpec spec);

  PaimonPredicates predicatesFor(const facebook::velox::common::ScanSpec& scan) const;

  const PaimonScanSpec spec;
  std::vector<std::string> fieldNames;

 private:
  PaimonPredicates staticPredicates_;
};

} // namespace gluten
