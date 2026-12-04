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
#include "velox/connectors/paimon/PaimonConnectorSplit.h"
#include "velox/connectors/paimon/PaimonTableHandle.h"

namespace gluten {

using NativePaimonTable = ::substrait::ReadRel_LocalFiles_FileOrFiles_PaimonReadOptions_NativeTableSpec;
using NativePaimonRead = ::substrait::ReadRel_LocalFiles_FileOrFiles_PaimonReadOptions_NativeReadSpec;

struct PaimonSplitInfo final : SplitInfo {
  NativePaimonTable table;
  std::vector<NativePaimonRead> reads;
};

bool samePaimonTable(const NativePaimonTable& left, const NativePaimonTable& right);

// Rejects unsupported table semantics during native plan validation, before any row is read.
void validatePaimonTable(const NativePaimonTable& table);

std::shared_ptr<facebook::velox::connector::paimon::PaimonTableHandle> makePaimonTableHandle(
    const std::string& connectorId,
    const NativePaimonTable& table,
    facebook::velox::core::TypedExprPtr remainingFilter);

std::shared_ptr<facebook::velox::connector::paimon::PaimonConnectorSplit> makePaimonConnectorSplit(
    const std::string& connectorId,
    const NativePaimonRead& read);

std::shared_ptr<PaimonSplitInfo> parsePaimonSplitInfo(const ::substrait::ReadRel_LocalFiles& files);

} // namespace gluten
