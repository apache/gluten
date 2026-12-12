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

// Runs an RPCNode plan through WholeStageResultIterator, the driver a Spark
// task uses. The test registers no translator: VeloxBackend::init must.

#include <folly/Singleton.h>
#include <gtest/gtest.h>

#include "compute/VeloxBackend.h"
#include "compute/WholeStageResultIterator.h"
#include "config/VeloxConfig.h"
#include "memory/VeloxColumnarBatch.h"
#include "memory/VeloxMemoryManager.h"
#include "velox/exec/rpc/tests/DemoBatchRPCFunction.h"
#include "velox/exec/rpc/tests/DemoRPCFunction.h"
#include "velox/exec/tests/utils/TempDirectoryPath.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"

using namespace facebook::velox;
using namespace facebook::velox::exec::test;
using facebook::velox::exec::rpc::AsyncRPCFunctionRegistry;
using facebook::velox::exec::rpc::DemoAsyncRPCFunction;
using facebook::velox::exec::rpc::DemoBatchRPCFunction;

namespace gluten {

class RpcWholeStageTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    VeloxBackend::create(AllocationListener::noop(), {{kNumTaskSlotsPerExecutor, "1"}, {kSessionTimezone, "UTC"}});
    AsyncRPCFunctionRegistry::registerFunction(
        "demo_rpc", []() { return std::make_shared<DemoAsyncRPCFunction>(); }, DemoAsyncRPCFunction::signatures());
    AsyncRPCFunctionRegistry::registerFunction(
        "demo_batch_rpc",
        []() { return std::make_shared<DemoBatchRPCFunction>(); },
        DemoBatchRPCFunction::signatures());
  }

  static void TearDownTestSuite() {
    VeloxBackend::get()->tearDown();
  }

  int64_t runThroughIterator(
      facebook::velox::rpc::RPCStreamingMode mode,
      const std::string& functionName,
      const std::string& prefix) {
    auto* backend = VeloxBackend::get();
    auto config = backend->getBackendConf();
    VeloxMemoryManager mm(kVeloxBackendKind, AllocationListener::noop(), *config);
    auto* leaf = mm.getLeafMemoryPool().get();
    std::vector<RowVectorPtr> input;
    for (int v = 0; v < 5; ++v) {
      auto column = BaseVector::create<FlatVector<StringView>>(VARCHAR(), 50, leaf);
      for (int row = 0; row < 50; ++row) {
        const auto value = fmt::format("row {}", v * 50 + row);
        column->set(row, StringView(value));
      }
      input.push_back(
          std::make_shared<RowVector>(leaf, ROW({"c0"}, {VARCHAR()}), nullptr, 50, std::vector<VectorPtr>{column}));
    }
    auto values = std::make_shared<core::ValuesNode>("values", input);
    auto call = std::make_shared<core::CallTypedExpr>(
        VARCHAR(),
        std::vector<core::TypedExprPtr>{std::make_shared<core::FieldAccessTypedExpr>(VARCHAR(), "c0")},
        functionName);
    auto plan =
        std::make_shared<core::RPCNode>("rpc-0", values, call, "r", ROW({"c0", "r"}, {VARCHAR(), VARCHAR()}), mode, 16);

    auto spill = TempDirectoryPath::create();
    WholeStageResultIterator iter(
        &mm, plan, {}, {}, {}, backend->executor(), backend->spillExecutor(), {}, spill->getPath(), config, {});
    iter.noMoreSplits();
    int64_t numRows = 0;
    while (auto batch = iter.next()) {
      auto rows = std::dynamic_pointer_cast<VeloxColumnarBatch>(batch)->getFlattenedRowVector();
      auto* inputs = rows->childAt(0)->asFlatVector<StringView>();
      auto* results = rows->childAt(1)->asFlatVector<StringView>();
      for (vector_size_t i = 0; i < rows->size(); ++i) {
        EXPECT_EQ(results->valueAt(i).str(), prefix + inputs->valueAt(i).str());
      }
      numRows += rows->size();
    }
    return numRows;
  }
};

TEST_F(RpcWholeStageTest, perRow) {
  EXPECT_EQ(runThroughIterator(facebook::velox::rpc::RPCStreamingMode::kPerRow, "demo_rpc", "demo: "), 250);
}

TEST_F(RpcWholeStageTest, batch) {
  EXPECT_EQ(
      runThroughIterator(facebook::velox::rpc::RPCStreamingMode::kBatch, "demo_batch_rpc", "Batch response for: "),
      250);
}

// The ten Velox rpc.* query configs are set from Spark confs by the backend
// prefix strip (spark.gluten.sql.columnar.backend.velox.rpc.<key> ->
// rpc.<key>), with no RPC-specific forwarding code.
TEST_F(RpcWholeStageTest, rpcQueryConfigsAreForwarded) {
  using QC = core::QueryConfig;
  const std::string prefix = "spark.gluten.sql.columnar.backend.velox.";
  const std::unordered_map<std::string, std::string> rpcConfs{
      {QC::kRpcCongestionBatchStartWindow, "3"},
      {QC::kRpcCongestionMinWindow, "4"},
      {QC::kRpcCongestionStepCoef, "1.5"},
      {QC::kRpcCongestionMaxWindow, "2400"},
      {QC::kRpcCongestionAsyncGrowthMaxWindow, "77"},
      {QC::kRpcRateLimiterAdaptiveEnabled, "false"},
      {QC::kRpcRateLimiterMinLimit, "0"},
      {QC::kRpcRateLimiterDecreaseFactor, "0.25"},
      {QC::kRpcRateLimiterMaxLimit, "4096"},
      {QC::kRpcRateLimiterHardLimit, "5000"}};
  ASSERT_EQ(rpcConfs.size(), 10);
  auto* backend = VeloxBackend::get();
  auto confs = backend->getBackendConf()->rawConfigsCopy();
  for (const auto& [key, value] : rpcConfs) {
    ASSERT_TRUE(key.starts_with("rpc.")) << key;
    confs[prefix + key] = value;
  }
  auto config = std::make_shared<config::ConfigBase>(std::move(confs));
  VeloxMemoryManager mm(kVeloxBackendKind, AllocationListener::noop(), *config);
  auto values = std::make_shared<core::ValuesNode>("values", std::vector<RowVectorPtr>{});
  auto spill = TempDirectoryPath::create();
  WholeStageResultIterator iter(
      &mm, values, {}, {}, {}, backend->executor(), backend->spillExecutor(), {}, spill->getPath(), config, {});
  const auto& queryConfig = iter.task()->queryCtx()->queryConfig();
  EXPECT_EQ(queryConfig.rpcCongestionBatchStartWindow(), 3);
  EXPECT_EQ(queryConfig.rpcCongestionMinWindow(), 4);
  EXPECT_DOUBLE_EQ(queryConfig.rpcCongestionStepCoef(), 1.5);
  EXPECT_EQ(queryConfig.rpcCongestionMaxWindow(), 2400);
  EXPECT_EQ(queryConfig.rpcCongestionAsyncGrowthMaxWindow(), 77);
  EXPECT_FALSE(queryConfig.rpcRateLimiterAdaptiveEnabled());
  EXPECT_EQ(queryConfig.rpcRateLimiterMinLimit(), 0);
  EXPECT_DOUBLE_EQ(queryConfig.rpcRateLimiterDecreaseFactor(), 0.25);
  EXPECT_EQ(queryConfig.rpcRateLimiterMaxLimit(), 4096);
  EXPECT_EQ(queryConfig.rpcRateLimiterHardLimit(), 5000);
  iter.noMoreSplits();
  while (iter.next()) {
  }
}

} // namespace gluten

// RPC functions time their calls with folly's global Timekeeper, a singleton.
// A standalone binary gets a strict singleton vault, so complete its
// registration as folly::Init would. VeloxBackend initializes glog itself, so
// folly::Init cannot be used here. (A JVM process gets a relaxed vault, so
// Spark needs neither.)
int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::SingletonVault::singleton()->registrationComplete();
  return RUN_ALL_TESTS();
}
