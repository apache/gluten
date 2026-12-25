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

// Substrait RPCRel: conversion to core::RPCNode, validation, and serial
// execution through WholeStageResultIterator, with its metrics payload.
//
// Like velox_rpc_plugin_load_test, this binary links only libvelox.so and
// libgluten.so, so RPC function libraries loaded at runtime share its
// registries. The demo plugin is loaded by VeloxBackend::init. With
// GLUTEN_RPC_TEST_PLUGIN and GLUTEN_RPC_TEST_SUBSTRAIT_QUERY set, the
// externalPluginSubstraitQuery test also runs a plan against that library:
// {"plan": <substrait.Plan JSON>, "expected": {"<c0>": "<result>", ...},
// "runs": [{"mode": "PER_ROW"|"BATCH", "dispatchBatchSize": n}, ...]}. Each run
// overrides the RPCRel's streaming mode and batch size; "expected" maps each
// value of the first input column to the RPC result, compared as text.

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <map>
#include <set>
#include <sstream>
#include <string>

#include <folly/Singleton.h>
#include <folly/json.h>

#include "compute/ProtobufUtils.h"
#include "compute/VeloxBackend.h"
#include "compute/WholeStageResultIterator.h"
#include "config/GlutenConfig.h"
#include "config/VeloxConfig.h"
#include "memory/VeloxColumnarBatch.h"
#include "memory/VeloxMemoryManager.h"
#include "rpc/RpcJni.h"
#include "rpc/RpcLibraryLoader.h"
#include "substrait/SubstraitParser.h"
#include "substrait/SubstraitToVeloxPlan.h"
#include "substrait/SubstraitToVeloxPlanValidator.h"
#include "substrait/algebra.pb.h"
#include "substrait/plan.pb.h"
#include "utils/Exception.h"
#include "velox/core/PlanNode.h"
#include "velox/expression/FunctionSignature.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"

namespace gluten {
namespace {

using namespace facebook::velox;
using facebook::velox::exec::rpc::AsyncRPCFunctionRegistry;

std::string env(const char* name) {
  const char* value = std::getenv(name);
  return value == nullptr ? "" : value;
}

std::string readFile(const std::string& path) {
  std::ifstream file(path);
  GLUTEN_CHECK(file.good(), "cannot read " + path);
  return std::string(std::istreambuf_iterator<char>(file), {});
}

::substrait::Plan parsePlan(const std::string& json) {
  ::substrait::Plan plan;
  const auto bytes = substraitFromJsonToPb("Plan", json);
  GLUTEN_CHECK(plan.ParseFromString(bytes), "cannot parse the Substrait plan");
  return plan;
}

::substrait::Plan readPlan(const std::string& name) {
  return parsePlan(readFile(std::string(GLUTEN_VELOX_TEST_DATA_DIR) + "/" + name));
}

::substrait::RPCRel& rpcRelOf(::substrait::Plan& plan) {
  return *plan.mutable_relations(0)->mutable_root()->mutable_input()->mutable_rpc();
}

// Reads any value as text, through the flat base vector. Varchar comes out
// bare, null as "<null>". (This binary and libvelox.so each have their own
// libstdc++, so no dynamic_cast of vectors.)
std::string textAt(const VectorPtr& vector, vector_size_t row) {
  const auto* base = vector->wrappedVector();
  const auto index = vector->wrappedIndex(row);
  if (base->isNullAt(index)) {
    return "<null>";
  }
  if (base->typeKind() == TypeKind::VARCHAR) {
    return static_cast<const SimpleVector<StringView>*>(base)->valueAt(index).str();
  }
  return base->toString(index);
}

struct RunResult {
  // First input column -> RPC result column, as text.
  std::map<std::string, std::string> rows;
  folly::dynamic metrics;
};

} // namespace

class RpcSubstraitTest : public ::testing::Test {
 protected:
  // As an executor starts: VeloxBackend::init registers the RPC operator and
  // loads the demo plugin (demo_rpc, demo_batch_rpc).
  static void SetUpTestSuite() {
    VeloxBackend::create(
        AllocationListener::noop(),
        {{kNumTaskSlotsPerExecutor, "1"}, {kSessionTimezone, "UTC"}, {kVeloxRpcLibraryPaths, RPC_DEMO_PLUGIN_PATH}});
  }

  static void TearDownTestSuite() {
    VeloxBackend::get()->tearDown();
  }

  void SetUp() override {
    config_ = VeloxBackend::get()->getBackendConf();
    memoryManager_ = std::make_unique<VeloxMemoryManager>(kVeloxBackendKind, AllocationListener::noop(), *config_);
  }

  void TearDown() override {
    memoryManager_.reset();
  }

  core::PlanNodePtr convert(const ::substrait::Plan& plan) {
    SubstraitToVeloxPlanConverter converter(
        memoryManager_->getLeafMemoryPool().get(), config_.get(), {}, VeloxConnectorIds{});
    // The plans read one virtual table, which needs no splits.
    converter.setSplitInfos({std::make_shared<SplitInfo>()});
    return converter.toVeloxPlan(plan);
  }

  // Validates as the driver does; returns the validator's log, or "" when the
  // plan passes.
  std::string validationFailure(const ::substrait::Plan& plan) {
    SubstraitToVeloxPlanValidator validator(memoryManager_->getLeafMemoryPool().get());
    if (validator.validate(plan)) {
      return "";
    }
    std::string log;
    for (const auto& line : validator.getValidateLog()) {
      log += line + "\n";
    }
    return log.empty() ? "<no reason logged>" : log;
  }

  // Converts and runs the plan through WholeStageResultIterator, the serial
  // driver of a Spark task, and returns its rows and metrics payload.
  RunResult run(const ::substrait::Plan& plan) {
    auto veloxPlan = convert(plan);
    char spillDir[] = "/tmp/rpc_substrait_test_XXXXXX";
    GLUTEN_CHECK(mkdtemp(spillDir) != nullptr, "cannot create a spill directory");
    auto* backend = VeloxBackend::get();
    WholeStageResultIterator iter(
        memoryManager_.get(),
        veloxPlan,
        {},
        {},
        {},
        backend->executor(),
        backend->spillExecutor(),
        {},
        spillDir,
        config_,
        {});
    iter.noMoreSplits();
    RunResult result;
    while (auto batch = iter.next()) {
      auto rows = std::dynamic_pointer_cast<VeloxColumnarBatch>(batch)->getFlattenedRowVector();
      const auto last = rows->childrenSize() - 1;
      for (vector_size_t i = 0; i < rows->size(); ++i) {
        result.rows[textAt(rows->childAt(0), i)] = textAt(rows->childAt(last), i);
      }
    }
    std::filesystem::remove_all(spillDir);
    auto* metrics = iter.getMetrics();
    GLUTEN_CHECK(metrics != nullptr, "no metrics collected");
    result.metrics = folly::parseJson(metrics->json);
    return result;
  }

  std::shared_ptr<config::ConfigBase> config_;
  std::unique_ptr<VeloxMemoryManager> memoryManager_;
};

namespace {

std::map<std::string, std::string> expectedDemo(const std::string& prefix) {
  std::map<std::string, std::string> rows;
  for (int i = 0; i < 6; ++i) {
    const auto value = fmt::format("row {}", i);
    rows[value] = prefix + "q " + value;
  }
  return rows;
}

} // namespace

// Read(virtual table) -> Project(concat('q ', c0)) -> RPCRel(demo_rpc).
TEST_F(RpcSubstraitTest, perRowPlanShape) {
  auto plan = convert(readPlan("rpc_project.json"));
  auto rpc = std::dynamic_pointer_cast<const core::RPCNode>(plan);
  ASSERT_NE(rpc, nullptr) << plan->toString(true, true);
  EXPECT_EQ(rpc->id(), "2");
  EXPECT_EQ(rpc->functionName(), "demo_rpc");
  EXPECT_EQ(rpc->streamingMode(), rpc::RPCStreamingMode::kPerRow);
  EXPECT_EQ(rpc->dispatchBatchSize(), 0);
  // An RPCRel always runs its call inline, under the operator name the metrics read.
  EXPECT_EQ(rpc->executionPhase(), "INLINE");
  EXPECT_EQ(rpc->name(), "RPC");
  EXPECT_EQ(rpc->rpcResultType()->toString(), "VARCHAR");
  // The result column is the input columns' successor, named as a ProjectRel
  // names its expressions.
  EXPECT_EQ(rpc->outputColumn(), "n2_2");
  EXPECT_EQ(rpc->outputType()->toString(), "ROW<n0_0:VARCHAR,n1_1:VARCHAR,n2_2:VARCHAR>");
  ASSERT_EQ(rpc->call()->inputs().size(), 1);
  auto arg = std::dynamic_pointer_cast<const core::FieldAccessTypedExpr>(rpc->call()->inputs()[0]);
  ASSERT_NE(arg, nullptr);
  EXPECT_EQ(arg->name(), "n1_1");
  // No emit projection: the rel maps to exactly one node, over the Project.
  auto project = std::dynamic_pointer_cast<const core::ProjectNode>(rpc->source());
  ASSERT_NE(project, nullptr);
  EXPECT_EQ(project->id(), "1");
  EXPECT_EQ(project->sources()[0]->id(), "0");
}

// An emit mapping selects and orders the RPC node's output columns, through a
// Project above it, as for the other rels.
TEST_F(RpcSubstraitTest, emitSelectsOutputColumns) {
  auto substraitPlan = readPlan("rpc_project.json");
  auto* mapping = rpcRelOf(substraitPlan).mutable_common()->mutable_emit()->mutable_output_mapping();
  // The RPC result, then the first input column.
  mapping->Add(2);
  mapping->Add(0);
  auto plan = convert(substraitPlan);
  auto project = std::dynamic_pointer_cast<const core::ProjectNode>(plan);
  ASSERT_NE(project, nullptr) << plan->toString(true, true);
  auto rpc = std::dynamic_pointer_cast<const core::RPCNode>(project->sources()[0]);
  ASSERT_NE(rpc, nullptr) << plan->toString(true, true);
  ASSERT_EQ(project->outputType()->size(), 2);
  EXPECT_EQ(project->outputType()->childAt(0)->toString(), "VARCHAR");
  // run() keys its rows by the first column: here the RPC result.
  std::map<std::string, std::string> expected;
  for (const auto& [input, output] : expectedDemo("demo: ")) {
    expected[output] = input;
  }
  EXPECT_EQ(run(substraitPlan).rows, expected);
}

TEST_F(RpcSubstraitTest, batchPlanShape) {
  auto plan = convert(readPlan("rpc_project_batch.json"));
  auto rpc = std::dynamic_pointer_cast<const core::RPCNode>(plan);
  ASSERT_NE(rpc, nullptr);
  EXPECT_EQ(rpc->functionName(), "demo_batch_rpc");
  EXPECT_EQ(rpc->streamingMode(), rpc::RPCStreamingMode::kBatch);
  EXPECT_EQ(rpc->dispatchBatchSize(), 4);
  EXPECT_EQ(rpc->executionPhase(), "INLINE");
  EXPECT_EQ(rpc->name(), "RPC");
}

TEST_F(RpcSubstraitTest, unspecifiedModeIsPerRow) {
  auto substraitPlan = readPlan("rpc_project.json");
  rpcRelOf(substraitPlan).set_streaming_mode(::substrait::RPCRel::STREAMING_MODE_UNSPECIFIED);
  auto rpc = std::dynamic_pointer_cast<const core::RPCNode>(convert(substraitPlan));
  ASSERT_NE(rpc, nullptr);
  EXPECT_EQ(rpc->streamingMode(), rpc::RPCStreamingMode::kPerRow);
}

TEST_F(RpcSubstraitTest, unknownModeFailsConversion) {
  auto substraitPlan = readPlan("rpc_project.json");
  rpcRelOf(substraitPlan).set_streaming_mode(static_cast<::substrait::RPCRel::StreamingMode>(7));
  try {
    convert(substraitPlan);
    FAIL() << "expected a conversion error";
  } catch (const VeloxUserError& e) {
    EXPECT_NE(std::string(e.message()).find("streaming_mode 7 is not supported"), std::string::npos) << e.message();
  }
}

TEST_F(RpcSubstraitTest, literalArgumentConverts) {
  auto substraitPlan = readPlan("rpc_project.json");
  rpcRelOf(substraitPlan).mutable_arguments(0)->mutable_literal()->set_string("constant");
  auto rpc = std::dynamic_pointer_cast<const core::RPCNode>(convert(substraitPlan));
  ASSERT_NE(rpc, nullptr);
  EXPECT_TRUE(rpc->call()->inputs()[0]->isConstantKind());
  auto result = run(substraitPlan);
  ASSERT_EQ(result.rows.size(), 6);
  for (const auto& [input, output] : result.rows) {
    EXPECT_EQ(output, "demo: constant") << input;
  }
}

TEST_F(RpcSubstraitTest, expressionArgumentFailsConversion) {
  auto substraitPlan = readPlan("rpc_project.json");
  auto& rpcRel = rpcRelOf(substraitPlan);
  // The Project's concat expression, used directly as the RPC argument.
  *rpcRel.mutable_arguments(0) = rpcRel.input().project().expressions(0);
  try {
    convert(substraitPlan);
    FAIL() << "expected a conversion error";
  } catch (const VeloxUserError& e) {
    EXPECT_NE(std::string(e.message()).find("RPCRel argument must be an input column or a literal"), std::string::npos)
        << e.message();
  }
}

TEST_F(RpcSubstraitTest, negativeBatchSizeFailsConversion) {
  // Native validation can be turned off; the converter rejects the size itself.
  auto substraitPlan = readPlan("rpc_project_batch.json");
  rpcRelOf(substraitPlan).set_dispatch_batch_size(-1);
  try {
    convert(substraitPlan);
    FAIL() << "expected a conversion error";
  } catch (const VeloxUserError& e) {
    EXPECT_NE(std::string(e.message()).find("dispatch_batch_size must not be negative"), std::string::npos)
        << e.message();
  }
}

TEST_F(RpcSubstraitTest, perRowRuns) {
  auto result = run(readPlan("rpc_project.json"));
  EXPECT_EQ(result.rows, expectedDemo("demo: "));
}

TEST_F(RpcSubstraitTest, batchRuns) {
  auto result = run(readPlan("rpc_project_batch.json"));
  EXPECT_EQ(result.rows, expectedDemo("Batch response for: "));
}

// The RPC node's operator stats reach the metrics payload the JVM decodes,
// in post order after its sources.
TEST_F(RpcSubstraitTest, metricsPayloadHasRpcNode) {
  for (const auto* file : {"rpc_project.json", "rpc_project_batch.json"}) {
    SCOPED_TRACE(file);
    auto result = run(readPlan(file));
    const auto& ids = result.metrics["orderedNodeIds"];
    ASSERT_EQ(ids.size(), 3) << folly::toJson(ids);
    EXPECT_EQ(ids[0].asString(), "0");
    EXPECT_EQ(ids[1].asString(), "1");
    EXPECT_EQ(ids[2].asString(), "2");
    EXPECT_TRUE(result.metrics["omittedNodeIds"].empty());
    const auto& operators = result.metrics["nodeStats"]["2"]["operatorStats"];
    ASSERT_EQ(operators.size(), 1);
    const auto& stats = operators[0];
    EXPECT_EQ(stats["inputRows"].asInt(), 6);
    EXPECT_EQ(stats["outputRows"].asInt(), 6);
    const auto& custom = stats["customStats"];
    for (const auto* name : {"rpcRequestsDispatched", "rpcStreamingMode", "rpcErrorCount"}) {
      EXPECT_TRUE(custom.count(name)) << name << " missing from " << folly::toJson(custom);
    }
    std::vector<std::string> names;
    for (const auto& item : custom.items()) {
      names.push_back(item.first.asString());
    }
    std::sort(names.begin(), names.end());
    std::cout << file << " RPC node customStats: " << folly::join(", ", names) << std::endl;
  }
}

// Validation.

TEST_F(RpcSubstraitTest, validPlansPass) {
  EXPECT_EQ(validationFailure(readPlan("rpc_project.json")), "");
  EXPECT_EQ(validationFailure(readPlan("rpc_project_batch.json")), "");
}

TEST_F(RpcSubstraitTest, validationRejectsUnknownFunction) {
  auto plan = readPlan("rpc_project.json");
  rpcRelOf(plan).set_function_name("no_such_rpc");
  const auto failure = validationFailure(plan);
  EXPECT_NE(failure.find("RPC function is not registered: no_such_rpc"), std::string::npos) << failure;
}

TEST_F(RpcSubstraitTest, validationRejectsExpressionArgument) {
  auto plan = readPlan("rpc_project.json");
  auto& rpcRel = rpcRelOf(plan);
  *rpcRel.mutable_arguments(0) = rpcRel.input().project().expressions(0);
  const auto failure = validationFailure(plan);
  EXPECT_NE(failure.find("must be an input column or a literal"), std::string::npos) << failure;
}

TEST_F(RpcSubstraitTest, validationRejectsArgumentTypeMismatch) {
  auto plan = readPlan("rpc_project.json");
  rpcRelOf(plan).mutable_arguments(0)->mutable_literal()->set_i64(7);
  const auto failure = validationFailure(plan);
  EXPECT_NE(failure.find("No signature of RPC function demo_rpc binds arguments (BIGINT)"), std::string::npos)
      << failure;
}

TEST_F(RpcSubstraitTest, validationRejectsWrongOutputType) {
  auto plan = readPlan("rpc_project.json");
  rpcRelOf(plan).mutable_output_type()->mutable_i64();
  const auto failure = validationFailure(plan);
  EXPECT_NE(failure.find("with result type BIGINT"), std::string::npos) << failure;
}

TEST_F(RpcSubstraitTest, validationRejectsNegativeBatchSize) {
  auto plan = readPlan("rpc_project_batch.json");
  rpcRelOf(plan).set_dispatch_batch_size(-1);
  const auto failure = validationFailure(plan);
  EXPECT_NE(failure.find("dispatch_batch_size must not be negative"), std::string::npos) << failure;
}

TEST_F(RpcSubstraitTest, validationRejectsUnknownMode) {
  auto plan = readPlan("rpc_project.json");
  rpcRelOf(plan).set_streaming_mode(static_cast<::substrait::RPCRel::StreamingMode>(7));
  const auto failure = validationFailure(plan);
  EXPECT_NE(failure.find("streaming_mode 7 is not supported"), std::string::npos) << failure;
}

TEST_F(RpcSubstraitTest, validationNeedsInputTypes) {
  auto plan = readPlan("rpc_project.json");
  rpcRelOf(plan).clear_advanced_extension();
  const auto failure = validationFailure(plan);
  EXPECT_NE(failure.find("Input types are expected in RPCRel"), std::string::npos) << failure;
}

// A transformer validates alone: its input is a bare iterator read, and the
// input row type comes from the advanced extension.
TEST_F(RpcSubstraitTest, validationOfTransformerAlone) {
  auto plan = readPlan("rpc_project.json");
  auto& rpcRel = rpcRelOf(plan);
  auto* read = rpcRel.mutable_input()->mutable_read();
  read->mutable_common()->mutable_direct();
  auto* schema = read->mutable_base_schema();
  schema->add_names("c0");
  schema->add_names("arg");
  for (int i = 0; i < 2; ++i) {
    schema->mutable_struct_()->add_types()->mutable_string()->set_nullability(
        ::substrait::Type_Nullability_NULLABILITY_NULLABLE);
  }
  read->mutable_local_files()->add_items()->set_uri_file("iterator:0");
  EXPECT_EQ(validationFailure(plan), "");
}

// Type variables bind from the argument types, and the bound return type is
// what output_type is checked against. The function is registered here with
// signatures shaped like a typical prompt function's: (P, O) and
// (P, array(E), O) returning E, with P and O free.
TEST_F(RpcSubstraitTest, validationBindsTypeVariables) {
  static const bool registered = [] {
    using exec::FunctionSignatureBuilder;
    return AsyncRPCFunctionRegistry::registerFunction(
        "typevar_rpc",
        []() { return AsyncRPCFunctionRegistry::create("demo_rpc"); },
        {FunctionSignatureBuilder()
             .typeVariable("P")
             .typeVariable("O")
             .returnType("boolean")
             .argumentType("P")
             .argumentType("O")
             .build(),
         FunctionSignatureBuilder()
             .typeVariable("P")
             .typeVariable("E")
             .typeVariable("O")
             .returnType("E")
             .argumentType("P")
             .argumentType("array(E)")
             .argumentType("O")
             .build()});
  }();
  ASSERT_TRUE(registered);

  auto plan = readPlan("rpc_project.json");
  auto& rpcRel = rpcRelOf(plan);
  rpcRel.set_function_name("typevar_rpc");
  // (varchar column, varchar literal) binds P = O = varchar; returns boolean.
  rpcRel.add_arguments()->mutable_literal()->set_string("{}");
  rpcRel.mutable_output_type()->mutable_bool_()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
  EXPECT_EQ(validationFailure(plan), "");
  rpcRel.mutable_output_type()->mutable_string();
  EXPECT_NE(validationFailure(plan).find("No signature of RPC function typevar_rpc"), std::string::npos);

  // (varchar, array(bigint), varchar) binds E = bigint, so the result is bigint.
  auto* options = rpcRel.mutable_arguments(1);
  auto saved = *options;
  *options = ::substrait::Expression();
  options->mutable_literal()->mutable_empty_list()->mutable_type()->mutable_i64()->set_nullability(
      ::substrait::Type_Nullability_NULLABILITY_NULLABLE);
  *rpcRel.add_arguments() = saved;
  rpcRel.mutable_output_type()->mutable_i64()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
  EXPECT_EQ(validationFailure(plan), "");
  rpcRel.mutable_output_type()->mutable_bool_();
  EXPECT_NE(validationFailure(plan).find("with result type BOOLEAN"), std::string::npos);
}

// The JVM learns each signature's arity and return type; argument types travel
// only when concrete, and a signature whose result is a type variable is not sent.
TEST_F(RpcSubstraitTest, signatureExport) {
  using exec::FunctionSignatureBuilder;
  auto parse = [](const std::string& bytes) {
    ::substrait::Type type;
    EXPECT_TRUE(type.ParseFromString(bytes));
    return SubstraitParser::parseType(type);
  };

  auto concrete = toRpcSignatureExport(
      "f", *FunctionSignatureBuilder().returnType("varchar").argumentType("varchar").build(), true);
  ASSERT_TRUE(concrete.has_value());
  EXPECT_EQ(parse(concrete->returnType)->toString(), "VARCHAR");
  EXPECT_EQ(parse(concrete->concreteArgTypes)->toString(), "ROW<\"\":VARCHAR>");
  EXPECT_EQ(concrete->argIsConcrete, std::vector<bool>{true});
  EXPECT_FALSE(concrete->variableArity);
  EXPECT_TRUE(concrete->deterministic);

  auto generic = toRpcSignatureExport(
      "g",
      *FunctionSignatureBuilder()
           .typeVariable("P")
           .typeVariable("E")
           .returnType("boolean")
           .argumentType("P")
           .argumentType("array(E)")
           .argumentType("bigint")
           .build(),
      false);
  ASSERT_TRUE(generic.has_value());
  EXPECT_EQ(parse(generic->returnType)->toString(), "BOOLEAN");
  EXPECT_EQ(parse(generic->concreteArgTypes)->toString(), "ROW<\"\":BIGINT>");
  EXPECT_EQ(generic->argIsConcrete, (std::vector<bool>{false, false, true}));
  EXPECT_FALSE(generic->deterministic);

  EXPECT_FALSE(
      toRpcSignatureExport(
          "h", *FunctionSignatureBuilder().typeVariable("E").returnType("E").argumentType("array(E)").build(), true)
          .has_value());

  // The demo plugin's functions are all exported.
  std::set<std::string> names;
  for (const auto& exported : rpcSignatureExports()) {
    names.insert(exported.name);
  }
  for (const auto* name : {"demo_rpc", "demo_batch_rpc", "demo_failing_batch_rpc"}) {
    EXPECT_EQ(names.count(name), 1) << name;
  }
}

// An RPC function library named by GLUTEN_RPC_TEST_PLUGIN, run through a
// Substrait plan from GLUTEN_RPC_TEST_SUBSTRAIT_QUERY (see the file comment).
TEST_F(RpcSubstraitTest, externalPluginSubstraitQuery) {
  const auto path = env("GLUTEN_RPC_TEST_PLUGIN");
  const auto specPath = env("GLUTEN_RPC_TEST_SUBSTRAIT_QUERY");
  if (path.empty() || specPath.empty()) {
    GTEST_SKIP() << "GLUTEN_RPC_TEST_PLUGIN or GLUTEN_RPC_TEST_SUBSTRAIT_QUERY is not set";
  }
  RpcLibraryLoader::instance().load(path);
  const auto spec = folly::parseJson(readFile(specPath));
  auto plan = parsePlan(folly::toJson(spec["plan"]));
  std::map<std::string, std::string> expected;
  for (const auto& item : spec["expected"].items()) {
    expected[item.first.asString()] = item.second.asString();
  }
  const int repeat = env("GLUTEN_RPC_TEST_REPEAT").empty() ? 1 : std::stoi(env("GLUTEN_RPC_TEST_REPEAT"));
  for (const auto& runSpec : spec["runs"]) {
    const auto mode = runSpec["mode"].asString();
    const auto batchSize = static_cast<int32_t>(runSpec.getDefault("dispatchBatchSize", 0).asInt());
    auto& rpcRel = rpcRelOf(plan);
    rpcRel.set_streaming_mode(mode == "BATCH" ? ::substrait::RPCRel::BATCH : ::substrait::RPCRel::PER_ROW);
    rpcRel.set_dispatch_batch_size(batchSize);
    ASSERT_EQ(validationFailure(plan), "") << mode;
    auto rpc = std::dynamic_pointer_cast<const core::RPCNode>(convert(plan));
    ASSERT_NE(rpc, nullptr);
    std::cout << "RPC node: " << rpc->toString(true, false) << std::endl;
    for (int i = 0; i < repeat; ++i) {
      auto result = run(plan);
      ASSERT_EQ(result.rows, expected) << mode << " batch " << batchSize << " run " << i;
      if (i == 0) {
        const auto& stats = result.metrics["nodeStats"][rpc->id()]["operatorStats"][0];
        std::cout << "  " << mode << " dispatchBatchSize=" << batchSize
                  << ": rpcRequestsDispatched sum=" << stats["customStats"]["rpcRequestsDispatched"]["sum"].asInt()
                  << ", outputRows=" << stats["outputRows"].asInt() << std::endl;
      }
    }
    std::cout << "query: " << mode << " dispatchBatchSize=" << batchSize << ": " << expected.size() << " rows x "
              << repeat << " runs match" << std::endl;
  }
}

} // namespace gluten

// See RpcPluginLoadTest.cc: complete folly's strict singleton vault, and
// initialize this binary's own unwinder before an error crosses into it.
int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  folly::SingletonVault::singleton()->registrationComplete();
  try {
    throw std::runtime_error("initialize the unwinder");
  } catch (const std::runtime_error&) {
  }
  return RUN_ALL_TESTS();
}
