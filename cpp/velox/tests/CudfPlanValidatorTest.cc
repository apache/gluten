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

#include "cudf/CudfPlanValidator.h"
#include "operators/plannodes/CudfVectorStream.h"
#include "velox/exec/Task.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/cudf/exec/ToCudf.h"
#include "velox/functions/Macros.h"
#include "velox/functions/Registerer.h"

using namespace facebook::velox;
using namespace facebook::velox::exec;
using namespace facebook::velox::exec::test;

namespace gluten {
namespace {

// A function cudf does not know, so the projection that calls it stays on CPU.
constexpr const char* kCpuOnlyFunction = "gluten_cudf_validator_test_cpu_only";

template <typename T>
struct CpuOnlyFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  void call(int64_t& result, const int64_t& input) {
    result = input;
  }
};

class CudfPlanValidatorTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    cudf_velox::registerCudf();
    Operator::registerOperator(std::make_unique<CudfVectorStreamOperatorTranslator>());
    registerFunction<CpuOnlyFunction, int64_t, int64_t>({kCpuOnlyFunction});
  }

  static void TearDownTestSuite() {
    cudf_velox::unregisterCudf();
    Operator::unregisterAllOperators();
  }

  // A source like the one the plan converter builds for a stage input.
  static PlanBuilder& stream(PlanBuilder& builder, const RowTypePtr& type) {
    return builder.addNode([&](std::string id, core::PlanNodePtr /*source*/) {
      return std::make_shared<CudfValueStreamNode>(id, type, nullptr);
    });
  }

  // Projects the first column through the CPU-only function, keeping its name.
  static PlanBuilder& cpuOnlyProject(PlanBuilder& builder) {
    return builder.addNode([](std::string id, core::PlanNodePtr source) {
      const auto& name = source->outputType()->nameOf(0);
      core::TypedExprPtr input = std::make_shared<core::FieldAccessTypedExpr>(BIGINT(), name);
      core::TypedExprPtr call =
          std::make_shared<core::CallTypedExpr>(BIGINT(), std::vector<core::TypedExprPtr>{input}, kCpuOnlyFunction);
      return std::make_shared<core::ProjectNode>(
          id, std::vector<std::string>{name}, std::vector<core::TypedExprPtr>{call}, source);
    });
  }

  // probe join build, with the CPU-only projection either above the join or on the build side.
  static core::PlanNodePtr joinPlan(bool cpuOnlyAboveJoin, bool cpuOnlyOnBuildSide) {
    auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    PlanBuilder build(idGenerator);
    stream(build, ROW({"b0"}, {BIGINT()}));
    if (cpuOnlyOnBuildSide) {
      cpuOnlyProject(build);
    }

    PlanBuilder probe(idGenerator);
    stream(probe, ROW({"p0"}, {BIGINT()}));
    probe.hashJoin({"p0"}, {"b0"}, build.planNode(), "", {"p0"});
    if (cpuOnlyAboveJoin) {
      cpuOnlyProject(probe);
    }
    return probe.planNode();
  }

  // A native union: a gather LocalPartition over two inputs, with the CPU-only projection on one of them.
  static core::PlanNodePtr unionPlan(bool cpuOnlyOnInput) {
    auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    const auto type = ROW({"c0"}, {BIGINT()});
    PlanBuilder left(idGenerator);
    stream(left, type);
    PlanBuilder right(idGenerator);
    stream(right, type);
    if (cpuOnlyOnInput) {
      cpuOnlyProject(right);
    }
    return PlanBuilder(idGenerator)
        .localPartition(std::vector<std::string>{}, {left.planNode(), right.planNode()})
        .planNode();
  }

  static bool validate(const core::PlanNodePtr& plan) {
    auto task = Task::create(
        "cudf-plan-validator-test",
        core::PlanFragment{plan},
        0,
        core::QueryCtx::create(),
        Task::ExecutionMode::kSerial);
    const bool supported = CudfPlanValidator::allOperatorsSupported(*task);
    task->requestCancel().wait();
    return supported;
  }
};

TEST_F(CudfPlanValidatorTest, acceptsJoinOnGpu) {
  EXPECT_TRUE(validate(joinPlan(false, false)));
}

TEST_F(CudfPlanValidatorTest, rejectsCpuOperatorAboveJoin) {
  EXPECT_FALSE(validate(joinPlan(true, false)));
}

TEST_F(CudfPlanValidatorTest, rejectsCpuOperatorOnBuildSide) {
  EXPECT_FALSE(validate(joinPlan(false, true)));
}

TEST_F(CudfPlanValidatorTest, acceptsUnionOnGpu) {
  EXPECT_TRUE(validate(unionPlan(false)));
}

TEST_F(CudfPlanValidatorTest, rejectsCpuOperatorBelowUnion) {
  EXPECT_FALSE(validate(unionPlan(true)));
}

} // namespace
} // namespace gluten
