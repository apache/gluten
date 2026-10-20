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

// Loads RPC function libraries into a process that holds libvelox.so, the way
// Gluten loads them, and checks what they register.
//
// The demo plugin is always tested. Any other library is tested when
// GLUTEN_RPC_TEST_PLUGIN names it; the names it must register are given as
// comma-separated lists in GLUTEN_RPC_TEST_EXPECT_RPC (RPC registry),
// GLUTEN_RPC_TEST_EXPECT_SCALAR (vector functions) and
// GLUTEN_RPC_TEST_EXPECT_AGGREGATE (aggregate functions). With
// GLUTEN_RPC_TEST_EXPECT_LOAD_FAILURE=1 the library must instead fail to
// register, with a message containing that variable's companion
// GLUTEN_RPC_TEST_EXPECT_LOAD_FAILURE_MESSAGE.
//
// GLUTEN_RPC_TEST_QUERY names a JSON query spec to run against the external
// plugin: {"input": ["text", ...], "project": [{"name": n, "expr": <typed
// expression>}, ...], "call": <typed expression>, "runs": [{"mode":
// "PER_ROW"|"BATCH", "dispatchBatchSize": n}, ...], "expected": ["result",
// ...]}. Expressions use Velox's own typed-expression JSON (ITypedExpr
// serialize()); "input" is the varchar column c0; "expected" is the RPC result
// per input row, compared as text. The plan is Values(c0) -> Project -> RPCNode,
// and every run is repeated GLUTEN_RPC_TEST_REPEAT times (default 1).
//
// Queries run serially through TaskCursor, as WholeStageResultIterator runs
// them, entirely inside libvelox.so: this binary links nothing else of Velox.

#include <dlfcn.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <fstream>
#include <map>
#include <sstream>
#include <string>
#include <vector>

#include <folly/Singleton.h>
#include <folly/json.h>

#include "compute/VeloxBackend.h"
#include "config/GlutenConfig.h"
#include "velox/common/memory/Memory.h"
#include "velox/core/PlanNode.h"
#include "velox/core/QueryCtx.h"
#include "velox/exec/Aggregate.h"
#include "velox/exec/Cursor.h"
#include "velox/expression/VectorFunction.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/vector/FlatVector.h"

namespace gluten {
namespace {

using namespace facebook::velox;
using facebook::velox::exec::rpc::AsyncRPCFunctionRegistry;

std::string env(const char* name) {
  const char* value = std::getenv(name);
  return value == nullptr ? "" : value;
}

std::vector<std::string> splitNames(const std::string& list) {
  std::vector<std::string> names;
  std::stringstream stream(list);
  std::string name;
  while (std::getline(stream, name, ',')) {
    if (!name.empty()) {
      names.push_back(name);
    }
  }
  return names;
}

// Opens the library and runs its registerExtensions(), if it has one. Returns
// the error text, or an empty string on success.
std::string loadLibrary(const std::string& path) {
  void* handle = dlopen(path.c_str(), RTLD_NOW | RTLD_GLOBAL);
  if (handle == nullptr) {
    const char* error = dlerror();
    return std::string("dlopen failed: ") + (error != nullptr ? error : "unknown error");
  }
  dlerror();
  auto* registerExtensions = reinterpret_cast<void (*)()>(dlsym(handle, "registerExtensions"));
  if (registerExtensions == nullptr) {
    return "";
  }
  try {
    registerExtensions();
  } catch (const std::exception& e) {
    return std::string("registerExtensions failed: ") + e.what();
  }
  return "";
}

void expectRegistered(const std::string& rpcNames, const std::string& scalarNames, const std::string& aggregateNames) {
  for (const auto& name : splitNames(rpcNames)) {
    EXPECT_TRUE(AsyncRPCFunctionRegistry::isRegistered(name)) << "RPC function: " << name;
    auto entry = AsyncRPCFunctionRegistry::find(name);
    if (entry.has_value()) {
      EXPECT_FALSE(entry->signatures.empty()) << "RPC function without signatures: " << name;
    }
  }
  for (const auto& name : splitNames(scalarNames)) {
    EXPECT_TRUE(facebook::velox::exec::getVectorFunctionSignatures(name).has_value()) << "vector function: " << name;
  }
  for (const auto& name : splitNames(aggregateNames)) {
    EXPECT_TRUE(facebook::velox::exec::getAggregateFunctionSignatures(name).has_value())
        << "aggregate function: " << name;
  }
}

std::shared_ptr<memory::MemoryPool>& pool() {
  static auto pool = memory::memoryManager()->addLeafPool("rpc_plugin_load_test");
  return pool;
}

RowVectorPtr makeVarcharInput(const std::vector<std::string>& values) {
  auto column = BaseVector::create<FlatVector<StringView>>(VARCHAR(), values.size(), pool().get());
  for (vector_size_t i = 0; i < values.size(); ++i) {
    column->set(i, StringView(values[i]));
  }
  return std::make_shared<RowVector>(
      pool().get(), ROW({"c0"}, {VARCHAR()}), nullptr, values.size(), std::vector<VectorPtr>{column});
}

// Values(input) -> RPCNode(functionName(c0)).
core::PlanNodePtr makeRpcPlan(
    const RowVectorPtr& input,
    const std::string& functionName,
    rpc::RPCStreamingMode mode,
    int32_t dispatchBatchSize) {
  auto values = std::make_shared<core::ValuesNode>("values", std::vector<RowVectorPtr>{input});
  auto call = std::make_shared<core::CallTypedExpr>(
      VARCHAR(),
      std::vector<core::TypedExprPtr>{std::make_shared<core::FieldAccessTypedExpr>(VARCHAR(), "c0")},
      functionName);
  return std::make_shared<core::RPCNode>(
      "rpc", values, call, "result", ROW({"c0", "result"}, {VARCHAR(), VARCHAR()}), mode, dispatchBatchSize);
}

// Reads a varchar value through the vector's own virtual methods (this binary
// and libvelox.so each have their own libstdc++, so no dynamic_cast).
std::string valueAt(const VectorPtr& vector, vector_size_t row) {
  const auto* base = vector->wrappedVector();
  const auto index = vector->wrappedIndex(row);
  return base->isNullAt(index) ? "<null>" : static_cast<const SimpleVector<StringView>*>(base)->valueAt(index).str();
}

// Renders any value as text, through the flat base vector so that dictionary
// wrapping does not show. Varchar comes out bare, null as "<null>".
std::string textAt(const VectorPtr& vector, vector_size_t row) {
  const auto* base = vector->wrappedVector();
  const auto index = vector->wrappedIndex(row);
  if (base->isNullAt(index)) {
    return "<null>";
  }
  return base->typeKind() == TypeKind::VARCHAR ? valueAt(vector, row) : base->toString(index);
}

// Runs the plan serially and returns, per value of the input column c0, the
// text of the last (RPC result) column, read while the task, which owns the
// vectors' memory, is still alive. Input values must be distinct.
std::map<std::string, std::string> runSerially(const core::PlanNodePtr& plan) {
  exec::CursorParameters params;
  params.planNode = plan;
  params.serialExecution = true;
  params.queryCtx = core::QueryCtx::create();
  auto cursor = exec::TaskCursor::create(params);
  std::map<std::string, std::string> rows;
  while (cursor->moveNext()) {
    const auto& vector = cursor->current();
    const auto key = vector->type()->asRow().getChildIdx("c0");
    const auto last = vector->childrenSize() - 1;
    for (vector_size_t i = 0; i < vector->size(); ++i) {
      rows[valueAt(vector->childAt(key), i)] = textAt(vector->childAt(last), i);
    }
  }
  return rows;
}

// Values(input as c0) -> Project(c0, spec.project...) -> RPCNode(spec.call).
core::PlanNodePtr makeSpecPlan(
    const folly::dynamic& spec,
    const std::vector<std::string>& input,
    rpc::RPCStreamingMode mode,
    int32_t dispatchBatchSize) {
  auto values = std::make_shared<core::ValuesNode>("values", std::vector<RowVectorPtr>{makeVarcharInput(input)});
  std::vector<std::string> names{"c0"};
  std::vector<core::TypedExprPtr> projections{std::make_shared<core::FieldAccessTypedExpr>(VARCHAR(), "c0")};
  for (const auto& column : spec["project"]) {
    names.push_back(column["name"].asString());
    projections.push_back(ISerializable::deserialize<core::ITypedExpr>(column["expr"], pool().get()));
  }
  auto project = std::make_shared<core::ProjectNode>("project", names, projections, values);
  auto call = std::dynamic_pointer_cast<const core::CallTypedExpr>(
      ISerializable::deserialize<core::ITypedExpr>(spec["call"], pool().get()));
  VELOX_CHECK_NOT_NULL(call, "the spec's call must be a call expression");
  auto outputNames = project->outputType()->names();
  auto outputTypes = project->outputType()->children();
  outputNames.push_back("result");
  outputTypes.push_back(call->type());
  return std::make_shared<core::RPCNode>(
      "rpc", project, call, "result", ROW(std::move(outputNames), std::move(outputTypes)), mode, dispatchBatchSize);
}

} // namespace

class RpcPluginLoadTest : public ::testing::Test {
 protected:
  // Starts the backend as an executor does: VeloxBackend::init sets up
  // memory, registers Velox's functions and the RPC operator. The test adds no
  // registration of its own.
  static void SetUpTestSuite() {
    VeloxBackend::create(AllocationListener::noop(), {{kSessionTimezone, "UTC"}});
    Type::registerSerDe();
    core::ITypedExpr::registerSerDe();
  }

  static void TearDownTestSuite() {
    VeloxBackend::get()->tearDown();
  }
};

TEST_F(RpcPluginLoadTest, demoPlugin) {
  ASSERT_EQ(loadLibrary(RPC_DEMO_PLUGIN_PATH), "");
  // Loading twice reuses the handle and must not fail.
  ASSERT_EQ(loadLibrary(RPC_DEMO_PLUGIN_PATH), "");
  expectRegistered("demo_rpc,demo_batch_rpc,demo_failing_batch_rpc", "", "");
}

// A plugin's functions run under the operator in libvelox.so.
TEST_F(RpcPluginLoadTest, demoPluginQuery) {
  ASSERT_EQ(loadLibrary(RPC_DEMO_PLUGIN_PATH), "");
  auto input = makeVarcharInput({"a", "b", "c"});
  for (const auto& [name, mode, prefix] : std::vector<std::tuple<std::string, rpc::RPCStreamingMode, std::string>>{
           {"demo_rpc", rpc::RPCStreamingMode::kPerRow, "demo: "},
           {"demo_batch_rpc", rpc::RPCStreamingMode::kBatch, "Batch response for: "}}) {
    EXPECT_EQ(
        runSerially(makeRpcPlan(input, name, mode, 0)),
        (std::map<std::string, std::string>{{"a", prefix + "a"}, {"b", prefix + "b"}, {"c", prefix + "c"}}))
        << name;
  }
}

// An error raised in plugin code must reach the caller as a Velox exception,
// not abort the process: each library carries its own static libstdc++ and
// unwinder (-static-libstdc++ -static-libgcc), so this is not a given.
TEST_F(RpcPluginLoadTest, pluginErrorReachesTheCaller) {
  ASSERT_EQ(loadLibrary(RPC_DEMO_PLUGIN_PATH), "");
  auto plan = makeRpcPlan(makeVarcharInput({"a", "b"}), "demo_failing_batch_rpc", rpc::RPCStreamingMode::kBatch, 0);
  try {
    runSerially(plan);
    FAIL() << "expected the query to fail";
  } catch (const VeloxUserError& e) {
    EXPECT_NE(std::string(e.what()).find("RPC call failed for row"), std::string::npos) << e.what();
  }
}

TEST_F(RpcPluginLoadTest, missingLibrary) {
  EXPECT_NE(loadLibrary("/nonexistent/librpc_missing.so").find("dlopen failed"), std::string::npos);
}

TEST_F(RpcPluginLoadTest, externalPluginQuery) {
  const auto path = env("GLUTEN_RPC_TEST_PLUGIN");
  const auto specPath = env("GLUTEN_RPC_TEST_QUERY");
  if (path.empty() || specPath.empty()) {
    GTEST_SKIP() << "GLUTEN_RPC_TEST_PLUGIN or GLUTEN_RPC_TEST_QUERY is not set";
  }
  ASSERT_EQ(loadLibrary(path), "");
  std::ifstream file(specPath);
  ASSERT_TRUE(file.good()) << specPath;
  const auto spec = folly::parseJson(std::string(std::istreambuf_iterator<char>(file), {}));
  std::vector<std::string> input;
  std::map<std::string, std::string> expected;
  for (size_t i = 0; i < spec["input"].size(); ++i) {
    input.push_back(spec["input"][i].asString());
    expected[input.back()] = spec["expected"][i].asString();
  }
  const int repeat = env("GLUTEN_RPC_TEST_REPEAT").empty() ? 1 : std::stoi(env("GLUTEN_RPC_TEST_REPEAT"));
  for (const auto& run : spec["runs"]) {
    const auto mode =
        run["mode"].asString() == "BATCH" ? rpc::RPCStreamingMode::kBatch : rpc::RPCStreamingMode::kPerRow;
    const auto batchSize = static_cast<int32_t>(run.getDefault("dispatchBatchSize", 0).asInt());
    const auto plan = makeSpecPlan(spec, input, mode, batchSize);
    for (int i = 0; i < repeat; ++i) {
      ASSERT_EQ(runSerially(plan), expected) << run["mode"].asString() << " batch " << batchSize << " run " << i;
    }
    std::cout << "query: " << run["mode"].asString() << " dispatchBatchSize=" << batchSize << ": " << input.size()
              << " rows x " << repeat << " runs match" << std::endl;
  }
}

TEST_F(RpcPluginLoadTest, externalPlugin) {
  const auto path = env("GLUTEN_RPC_TEST_PLUGIN");
  if (path.empty()) {
    GTEST_SKIP() << "GLUTEN_RPC_TEST_PLUGIN is not set";
  }
  const auto error = loadLibrary(path);
  if (env("GLUTEN_RPC_TEST_EXPECT_LOAD_FAILURE") == "1") {
    ASSERT_NE(error, "") << "expected " << path << " to fail to register";
    EXPECT_NE(error.find(env("GLUTEN_RPC_TEST_EXPECT_LOAD_FAILURE_MESSAGE")), std::string::npos) << error;
    std::cout << "load failure: " << error << std::endl;
    return;
  }
  ASSERT_EQ(error, "");
  expectRegistered(
      env("GLUTEN_RPC_TEST_EXPECT_RPC"), env("GLUTEN_RPC_TEST_EXPECT_SCALAR"), env("GLUTEN_RPC_TEST_EXPECT_AGGREGATE"));
  std::cout << "RPC registry:";
  for (const auto& entry : AsyncRPCFunctionRegistry::functions()) {
    std::cout << " " << entry.name << "(" << entry.signatures.size() << ")";
  }
  std::cout << std::endl;
}

} // namespace gluten

// A standalone binary gets a strict folly singleton vault; complete it as
// folly::Init would (a JVM process gets a relaxed vault).
int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::SingletonVault::singleton()->registrationComplete();
  // This binary has its own unwinder too (see registerRpcSupport()), and a
  // query error is rethrown into it from libvelox.so.
  try {
    throw std::runtime_error("initialize the unwinder");
  } catch (const std::runtime_error&) {
  }
  return RUN_ALL_TESTS();
}
