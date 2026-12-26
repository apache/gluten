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
#include "shuffle/Partitioning.h"

#include <gtest/gtest.h>

namespace gluten {

TEST(PartitionIdPassThroughPartitionerTest, parsesName) {
  ASSERT_EQ(toPartitioning("pid"), Partitioning::kPartitionIdPassThrough);
  auto partitioner = Partitioner::make(Partitioning::kPartitionIdPassThrough, 4, 0);
  ASSERT_NE(std::dynamic_pointer_cast<PartitionIdPassThroughPartitioner>(partitioner), nullptr);
  ASSERT_TRUE(partitioner->hasPid());
}

TEST(PartitionIdPassThroughPartitionerTest, passesIdsThrough) {
  PartitionIdPassThroughPartitioner partitioner(5);
  const std::vector<int32_t> pids{4, 0, 3, 3, 1, 0, 2};
  std::vector<uint32_t> row2Partition;
  ASSERT_TRUE(partitioner.compute(pids.data(), pids.size(), row2Partition).ok());
  ASSERT_EQ(row2Partition, (std::vector<uint32_t>{4, 0, 3, 3, 1, 0, 2}));
}

TEST(PartitionIdPassThroughPartitionerTest, groupsRowsByVector) {
  PartitionIdPassThroughPartitioner partitioner(3);
  const std::vector<int32_t> pids{2, 0, 2};
  std::unordered_map<int32_t, std::vector<int64_t>> rowVectorIndexMap;
  ASSERT_TRUE(partitioner.compute(pids.data(), pids.size(), 1, rowVectorIndexMap).ok());
  ASSERT_TRUE(partitioner.compute(pids.data(), 1, 2, rowVectorIndexMap).ok());
  const int64_t v1 = int64_t{1} << 32;
  const int64_t v2 = int64_t{2} << 32;
  ASSERT_EQ(rowVectorIndexMap.size(), 2);
  ASSERT_EQ(rowVectorIndexMap[2], (std::vector<int64_t>{v1 | 0, v1 | 2, v2 | 0}));
  ASSERT_EQ(rowVectorIndexMap[0], (std::vector<int64_t>{v1 | 1}));
}

TEST(PartitionIdPassThroughPartitionerTest, rejectsOutOfRangeIds) {
  PartitionIdPassThroughPartitioner partitioner(4);
  std::vector<uint32_t> row2Partition;
  std::unordered_map<int32_t, std::vector<int64_t>> rowVectorIndexMap;
  for (const int32_t bad : {-1, 4, 100}) {
    const std::vector<int32_t> pids{0, bad};
    auto status = partitioner.compute(pids.data(), pids.size(), row2Partition);
    ASSERT_TRUE(status.IsInvalid()) << status.ToString();
    ASSERT_NE(status.message().find("row 1"), std::string::npos) << status.message();
    ASSERT_TRUE(partitioner.compute(pids.data(), pids.size(), 0, rowVectorIndexMap).IsInvalid());
  }
}

} // namespace gluten
