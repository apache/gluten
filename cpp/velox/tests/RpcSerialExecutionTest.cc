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

// Runs Velox's RPCOperator under serial execution, the mode Gluten's
// WholeStageResultIterator always uses (SingleThreadedTaskCursor, one driver,
// the caller thread blocks on the operator's futures).

#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include "rpc/RpcRegistration.h"
#include "velox/exec/PlanNodeStats.h"
#include "velox/exec/rpc/RPCOperatorStatNames.h"
#include "velox/exec/rpc/tests/DemoBatchRPCFunction.h"
#include "velox/exec/rpc/tests/DemoRPCFunction.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"

using namespace facebook::velox;
using namespace facebook::velox::exec::test;
using facebook::velox::exec::rpc::AsyncRPCFunctionRegistry;
using facebook::velox::exec::rpc::DemoAsyncRPCFunction;
using facebook::velox::exec::rpc::DemoBatchRPCFunction;
using facebook::velox::exec::rpc::RPCOperatorStatNames;

namespace gluten {

class RpcSerialExecutionTest : public OperatorTestBase {
 protected:
  static void SetUpTestCase() {
    OperatorTestBase::SetUpTestCase();
    registerRpcSupport();
    // A second call must be harmless: the backend and tests may both call it.
    registerRpcSupport();
    // DemoRPCFunctionRegistration.cpp registers demo_rpc statically; the batch
    // function has no static registration.
    AsyncRPCFunctionRegistry::registerFunction(
        "demo_batch_rpc",
        []() { return std::make_shared<DemoBatchRPCFunction>(); },
        DemoBatchRPCFunction::signatures());
  }

  static void TearDownTestCase() {
    OperatorTestBase::TearDownTestCase();
    memory::MemoryManager::testingSetInstance({});
  }

  core::PlanNodePtr makeRpcNode(
      const core::PlanNodePtr& source,
      std::vector<core::TypedExprPtr> callInputs,
      const std::string& functionName,
      facebook::velox::rpc::RPCStreamingMode mode,
      int32_t dispatchBatchSize) {
    auto sourceType = source->outputType();
    auto call = std::make_shared<core::CallTypedExpr>(VARCHAR(), std::move(callInputs), functionName);
    auto names = sourceType->names();
    auto types = sourceType->children();
    names.emplace_back("__rpc_result");
    types.push_back(VARCHAR());
    return std::make_shared<core::RPCNode>(
        "rpc-0",
        source,
        std::move(call),
        "__rpc_result",
        ROW(std::move(names), std::move(types)),
        mode,
        dispatchBatchSize);
  }

  // Values -> Project(concat(prefix, c0) AS prompt, c0) -> RPCNode(prompt).
  core::PlanNodePtr makePromptPlan(
      const std::vector<RowVectorPtr>& input,
      const std::string& functionName,
      facebook::velox::rpc::RPCStreamingMode mode,
      int32_t dispatchBatchSize = 0) {
    auto project = PlanBuilder().values(input).project({"c0", "concat('q: ', c0) AS prompt"}).planNode();
    return makeRpcNode(
        project,
        {std::make_shared<core::FieldAccessTypedExpr>(VARCHAR(), "prompt")},
        functionName,
        mode,
        dispatchBatchSize);
  }

  std::vector<RowVectorPtr> makeInput(int32_t numVectors, int32_t rowsPerVector) {
    std::vector<RowVectorPtr> vectors;
    for (int32_t v = 0; v < numVectors; ++v) {
      vectors.push_back(makeRowVector({makeFlatVector<std::string>(
          rowsPerVector, [&](auto row) { return fmt::format("row {}", v * rowsPerVector + row); })}));
    }
    return vectors;
  }

  // Checks every row: the RPC result is '<responsePrefix>q: <c0>', so a row
  // whose result came from another row's request is caught.
  void assertResults(const RowVectorPtr& result, int64_t expectedRows, const std::string& responsePrefix) {
    ASSERT_EQ(result->size(), expectedRows);
    ASSERT_EQ(result->childrenSize(), 3);
    auto* inputs = result->childAt(0)->asFlatVector<StringView>();
    auto* responses = result->childAt(2)->asFlatVector<StringView>();
    std::unordered_set<std::string> seen;
    for (vector_size_t i = 0; i < result->size(); ++i) {
      ASSERT_FALSE(responses->isNullAt(i)) << "row " << i;
      const auto input = inputs->valueAt(i).str();
      EXPECT_EQ(responses->valueAt(i).str(), responsePrefix + "q: " + input);
      seen.insert(input);
    }
    EXPECT_EQ(seen.size(), expectedRows);
  }

  static int64_t statSum(const std::shared_ptr<exec::Task>& task, const std::string& name) {
    const auto planStats = exec::toPlanStats(task->taskStats());
    const auto& stats = planStats.at("rpc-0").customStats;
    auto it = stats.find(name);
    return it == stats.end() ? -1 : it->second.sum;
  }
};

TEST_F(RpcSerialExecutionTest, perRow) {
  auto plan = makePromptPlan(makeInput(3, 10), "demo_rpc", facebook::velox::rpc::RPCStreamingMode::kPerRow);
  std::shared_ptr<exec::Task> task;
  auto result = AssertQueryBuilder(plan).serialExecution(true).copyResults(pool(), task);
  assertResults(result, 30, "demo: ");
  EXPECT_EQ(statSum(task, RPCOperatorStatNames::kRpcRequestsDispatched), 30);
}

TEST_F(RpcSerialExecutionTest, perRowNullInput) {
  auto input = makeRowVector({makeNullableFlatVector<std::string>({"a", std::nullopt, "c"})});
  auto plan = makeRpcNode(
      PlanBuilder().values({input}).planNode(),
      {std::make_shared<core::FieldAccessTypedExpr>(VARCHAR(), "c0")},
      "demo_rpc",
      facebook::velox::rpc::RPCStreamingMode::kPerRow,
      0);
  auto result = AssertQueryBuilder(plan).serialExecution(true).copyResults(pool());
  ASSERT_EQ(result->size(), 3);
  auto* inputs = result->childAt(0)->asFlatVector<StringView>();
  auto* responses = result->childAt(1)->asFlatVector<StringView>();
  for (vector_size_t i = 0; i < result->size(); ++i) {
    if (inputs->isNullAt(i)) {
      EXPECT_TRUE(responses->isNullAt(i));
    } else {
      EXPECT_EQ(responses->valueAt(i).str(), "demo: " + inputs->valueAt(i).str());
    }
  }
}

TEST_F(RpcSerialExecutionTest, batchWholeInput) {
  auto plan = makePromptPlan(makeInput(4, 25), "demo_batch_rpc", facebook::velox::rpc::RPCStreamingMode::kBatch, 0);
  auto result = AssertQueryBuilder(plan).serialExecution(true).copyResults(pool());
  assertResults(result, 100, "Batch response for: ");
}

TEST_F(RpcSerialExecutionTest, batchOfSeven) {
  auto plan = makePromptPlan(makeInput(4, 25), "demo_batch_rpc", facebook::velox::rpc::RPCStreamingMode::kBatch, 7);
  auto result = AssertQueryBuilder(plan).serialExecution(true).copyResults(pool());
  assertResults(result, 100, "Batch response for: ");
}

// DemoAsyncRPCFunction reports overload for any response containing "OVERLOAD";
// the operator must back off and still finish every row.
TEST_F(RpcSerialExecutionTest, overloadShrinksWindowAndCompletes) {
  auto input = makeRowVector({makeFlatVector<std::string>(
      200, [](auto row) { return row % 4 == 0 ? fmt::format("OVERLOAD {}", row) : fmt::format("ok {}", row); })});
  auto plan = makePromptPlan({input}, "demo_rpc", facebook::velox::rpc::RPCStreamingMode::kPerRow);
  std::shared_ptr<exec::Task> task;
  auto result = AssertQueryBuilder(plan)
                    .serialExecution(true)
                    .config(core::QueryConfig::kPreferredOutputBatchRows, "8")
                    .copyResults(pool(), task);
  assertResults(result, 200, "demo: ");
  EXPECT_GT(statSum(task, RPCOperatorStatNames::kRpcCongestionShrinks), 0);
}

TEST_F(RpcSerialExecutionTest, constantArgumentsOnly) {
  auto input = makeRowVector({makeFlatVector<int64_t>({1})});
  auto plan = makeRpcNode(
      PlanBuilder().values({input}).planNode(),
      {std::make_shared<core::ConstantTypedExpr>(VARCHAR(), variant("hello"))},
      "demo_rpc",
      facebook::velox::rpc::RPCStreamingMode::kPerRow,
      0);
  auto result = AssertQueryBuilder(plan).serialExecution(true).copyResults(pool());
  ASSERT_EQ(result->size(), 1);
  EXPECT_EQ(result->childAt(1)->asFlatVector<StringView>()->valueAt(0).str(), "demo: hello");
}

TEST_F(RpcSerialExecutionTest, manyRowsPerRow) {
  auto plan = makePromptPlan(makeInput(100, 1'000), "demo_rpc", facebook::velox::rpc::RPCStreamingMode::kPerRow);
  auto result = AssertQueryBuilder(plan).serialExecution(true).copyResults(pool());
  assertResults(result, 100'000, "demo: ");
}

TEST_F(RpcSerialExecutionTest, manyRowsBatch) {
  auto plan =
      makePromptPlan(makeInput(100, 1'000), "demo_batch_rpc", facebook::velox::rpc::RPCStreamingMode::kBatch, 64);
  auto result = AssertQueryBuilder(plan).serialExecution(true).copyResults(pool());
  assertResults(result, 100'000, "Batch response for: ");
}

} // namespace gluten

// RPC functions time their calls with folly's global Timekeeper, a singleton,
// and a standalone binary must call folly::Init before any singleton is used.
// (A JVM process gets a relaxed singleton vault, so Spark needs no such call.)
int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::Init init(&argc, &argv, false);
  return RUN_ALL_TESTS();
}
