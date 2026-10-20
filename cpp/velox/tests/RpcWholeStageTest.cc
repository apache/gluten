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
