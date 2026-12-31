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

#include "shuffle/PartitionIdPassThroughPartitioner.h"

namespace gluten {

namespace {
// Branch-free so the loop vectorizes; a per-row early return costs several times the copy itself.
arrow::Status checkPids(const int32_t* pidArr, int64_t numRows, int32_t numPartitions) {
  uint32_t outOfRange = 0;
  for (int64_t i = 0; i < numRows; ++i) {
    outOfRange |= static_cast<uint32_t>(pidArr[i]) >= static_cast<uint32_t>(numPartitions);
  }
  if (outOfRange == 0) {
    return arrow::Status::OK();
  }
  for (int64_t i = 0; i < numRows; ++i) {
    if (pidArr[i] < 0 || pidArr[i] >= numPartitions) {
      return arrow::Status::Invalid(
          "Partition id ", pidArr[i], " at row ", i, " is out of range [0, ", numPartitions, ")");
    }
  }
  return arrow::Status::OK();
}
} // namespace

arrow::Status PartitionIdPassThroughPartitioner::compute(
    const int32_t* pidArr,
    const int64_t numRows,
    std::vector<uint32_t>& row2partition) {
  ARROW_RETURN_NOT_OK(checkPids(pidArr, numRows, numPartitions_));
  row2partition.resize(numRows);
  for (int64_t i = 0; i < numRows; ++i) {
    row2partition[i] = pidArr[i];
  }
  return arrow::Status::OK();
}

arrow::Status PartitionIdPassThroughPartitioner::compute(
    const int32_t* pidArr,
    const int64_t numRows,
    const int32_t vectorIndex,
    std::unordered_map<int32_t, std::vector<int64_t>>& rowVectorIndexMap) {
  ARROW_RETURN_NOT_OK(checkPids(pidArr, numRows, numPartitions_));
  auto index = static_cast<int64_t>(vectorIndex) << 32;
  for (int64_t i = 0; i < numRows; ++i) {
    int64_t combined = index | (static_cast<int64_t>(i) & 0xFFFFFFFFLL);
    rowVectorIndexMap[pidArr[i]].push_back(combined);
  }
  return arrow::Status::OK();
}

} // namespace gluten
