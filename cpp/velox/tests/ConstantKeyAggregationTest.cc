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

#include <gtest/gtest.h>
#include <map>

#include "velox/exec/Task.h"
#include "velox/functions/prestosql/aggregates/CountAggregate.h"
#include "velox/functions/sparksql/aggregates/Register.h"
#include "velox/vector/FlatVector.h"

namespace gluten {
namespace {
using namespace facebook::velox;

class ConstantKeyAggregationTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance({});
    functions::aggregate::sparksql::registerAggregateFunctions("");
    aggregate::prestosql::registerCountAggregate({"count"}, true, true);
  }

  RowVectorPtr batch(int64_t key, vector_size_t size, bool constant) {
    auto rows = BaseVector::create<RowVector>(ROW({"a", "b"}, {BIGINT(), BIGINT()}), size, pool_.get());
    if (constant) {
      rows->childAt(0) = BaseVector::createConstant(BIGINT(), key, size, pool_.get());
    } else {
      auto* keys = rows->childAt(0)->asFlatVector<int64_t>();
      for (vector_size_t i = 0; i < size; ++i) {
        keys->set(i, key + i % 2);
      }
    }
    auto* values = rows->childAt(1)->asFlatVector<int64_t>();
    values->setNull(0, true);
    for (vector_size_t i = 1; i < size; ++i) {
      values->set(i, 2);
    }
    return rows;
  }

  std::shared_ptr<memory::MemoryPool> pool_ = memory::memoryManager()->addLeafPool();
};

TEST_F(ConstantKeyAggregationTest, mixedBatchesAndRevisitedKeys) {
  auto source = std::make_shared<core::ValuesNode>(
      "0", std::vector<RowVectorPtr>{batch(1, 1024, true), batch(2, 1024, false), batch(1, 3, true)});
  auto key = std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "a");
  auto value = std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), "b");
  auto sum = std::make_shared<core::CallTypedExpr>(BIGINT(), "sum_partial", value);
  auto count = std::make_shared<core::CallTypedExpr>(BIGINT(), "count_partial", value);
  auto plan = std::make_shared<core::AggregationNode>(
      "1",
      core::AggregationNode::Step::kPartial,
      std::vector<core::FieldAccessTypedExprPtr>{key},
      std::vector<core::FieldAccessTypedExprPtr>{},
      std::vector<std::string>{"s", "n"},
      std::vector<core::AggregationNode::Aggregate>{{sum, {BIGINT()}}, {count, {BIGINT()}}},
      false,
      false,
      source);

  for (bool enabled : {false, true}) {
    SCOPED_TRACE(enabled);
    std::unordered_map<std::string, std::string> properties;
    if (enabled) {
      properties["constantKeyAggregation.enabled"] = "true";
    }
    auto ctx = core::QueryCtx::create(nullptr, core::QueryConfig(std::move(properties)));
    auto task =
        exec::Task::create("constant-key", core::PlanFragment(plan), 0, ctx, exec::Task::ExecutionMode::kSerial);
    std::map<int64_t, std::pair<int64_t, int64_t>> actual;
    while (auto rows = task->next()) {
      for (vector_size_t i = 0; i < rows->size(); ++i) {
        auto read = [&](int channel) { return rows->childAt(channel)->as<SimpleVector<int64_t>>()->valueAt(i); };
        ASSERT_TRUE(actual.emplace(read(0), std::make_pair(read(1), read(2))).second);
      }
    }
    const decltype(actual) expected{{1, {2050, 1025}}, {2, {1022, 511}}, {3, {1024, 512}}};
    EXPECT_EQ(actual, expected);
    auto stats = task->taskStats();
    auto& metrics = stats.pipelineStats.at(0).operatorStats.at(1).runtimeStats;
    // Only the first batch has both constant encoding and at least 1024 rows.
    EXPECT_EQ(metrics["constantKeySkippedProbeRows"].sum, enabled ? 1023 : 0);
  }
}
} // namespace
} // namespace gluten
