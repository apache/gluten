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

#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "operators/functions/RegistrationAllFunctions.h"
#include "substrait/SubstraitToVeloxPlanValidator.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/Expressions.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"
#include "velox/functions/sparksql/tests/SparkFunctionBaseTest.h"

using namespace facebook::velox::functions::sparksql::test;
using namespace facebook::velox;

namespace {
constexpr const char* kSparkAnsiCast = "spark_ansi_cast";
constexpr const char* kSparkLegacyCast = "spark_legacy_cast";

std::string sparkAnsiEnabledConfigKey() {
  return functions::sparksql::SparkQueryConfig::qualify(functions::sparksql::SparkQueryConfig::kAnsiEnabled);
}
} // namespace

class SparkFunctionTest : public SparkFunctionBaseTest {
 public:
  SparkFunctionTest() {
    gluten::registerAllFunctions();
  }

 protected:
  template <typename T>
  void runRoundTest(const std::vector<std::tuple<T, T>>& data) {
    auto result = evaluate<SimpleVector<T>>("round(c0)", makeRowVector({makeFlatVector<T, 0>(data)}));
    for (int32_t i = 0; i < data.size(); ++i) {
      ASSERT_EQ(result->valueAt(i), std::get<1>(data[i]));
    }
  }

  template <typename T>
  void runRoundWithDecimalTest(const std::vector<std::tuple<T, int32_t, T>>& data) {
    auto result = evaluate<SimpleVector<T>>(
        "round(c0, c1)", makeRowVector({makeFlatVector<T, 0>(data), makeFlatVector<int32_t, 1>(data)}));
    for (int32_t i = 0; i < data.size(); ++i) {
      ASSERT_EQ(result->valueAt(i), std::get<2>(data[i]));
    }
  }

  template <typename T>
  std::vector<std::tuple<T, T>> testRoundFloatData() {
    return {
        {1.0, 1.0},
        {1.9, 2.0},
        {1.3, 1.0},
        {0.0, 0.0},
        {0.9999, 1.0},
        {-0.9999, -1.0},
        {1.0 / 9999999, 0},
        {123123123.0 / 9999999, 12.0}};
  }

  template <typename T>
  std::vector<std::tuple<T, T>> testRoundIntegralData() {
    return {{1, 1}, {0, 0}, {-1, -1}};
  }

  template <typename T>
  std::vector<std::tuple<T, int32_t, T>> testRoundWithDecFloatAndDoubleData() {
    return {{1.122112, 0, 1},       {1.129, 1, 1.1},        {1.129, 2, 1.13},         {1.0 / 3, 0, 0.0},
            {1.0 / 3, 1, 0.3},      {1.0 / 3, 2, 0.33},     {1.0 / 3, 6, 0.333333},   {-1.122112, 0, -1},
            {-1.129, 1, -1.1},      {-1.129, 2, -1.13},     {-1.129, 2, -1.13},       {-1.0 / 3, 0, 0.0},
            {-1.0 / 3, 1, -0.3},    {-1.0 / 3, 2, -0.33},   {-1.0 / 3, 6, -0.333333}, {1.0, -1, 0.0},
            {0.0, -2, 0.0},         {-1.0, -3, 0.0},        {11111.0, -1, 11110.0},   {11111.0, -2, 11100.0},
            {11111.0, -3, 11000.0}, {11111.0, -4, 10000.0}, {0.575, 2, 0.58},         {0.574, 2, 0.57},
            {-0.575, 2, -0.58},     {-0.574, 2, -0.57}};
  }

  template <typename T>
  std::vector<std::tuple<T, int32_t, T>> testRoundWithDecIntegralData() {
    return {
        {1, 0, 1},
        {0, 0, 0},
        {-1, 0, -1},
        {1, 1, 1},
        {0, 1, 0},
        {-1, 1, -1},
        {1, 10, 1},
        {0, 10, 0},
        {-1, 10, -1},
        {1, -1, 0},
        {0, -2, 0},
        {-1, -3, 0}};
  }
};

TEST_F(SparkFunctionTest, round) {
  runRoundTest<float>(testRoundFloatData<float>());
  runRoundTest<double>(testRoundFloatData<double>());
  runRoundTest<int64_t>(testRoundIntegralData<int64_t>());
  runRoundTest<int32_t>(testRoundIntegralData<int32_t>());
  runRoundTest<int16_t>(testRoundIntegralData<int16_t>());
  runRoundTest<int8_t>(testRoundIntegralData<int8_t>());
}

TEST_F(SparkFunctionTest, roundWithDecimal) {
  runRoundWithDecimalTest<float>(testRoundWithDecFloatAndDoubleData<float>());
  runRoundWithDecimalTest<double>(testRoundWithDecFloatAndDoubleData<double>());
  runRoundWithDecimalTest<int64_t>(testRoundWithDecIntegralData<int64_t>());
  runRoundWithDecimalTest<int32_t>(testRoundWithDecIntegralData<int32_t>());
  runRoundWithDecimalTest<int16_t>(testRoundWithDecIntegralData<int16_t>());
  runRoundWithDecimalTest<int8_t>(testRoundWithDecIntegralData<int8_t>());
}

TEST_F(SparkFunctionTest, decimalRoundScaleValidation) {
  const auto validate = [&](std::optional<int32_t> scale, bool castInput) {
    ::substrait::Expression expression;
    auto* function = expression.mutable_scalar_function();
    function->set_function_reference(1);
    auto* value = function->add_arguments()->mutable_value();
    if (castInput) {
      auto* cast = value->mutable_cast();
      auto* type = cast->mutable_type()->mutable_decimal();
      type->set_precision(38);
      type->set_scale(0);
      type->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
      value = cast->mutable_input();
    }
    value->mutable_selection()->mutable_direct_reference()->mutable_struct_field()->set_field(0);
    auto* literal = function->add_arguments()->mutable_value()->mutable_literal();
    if (scale.has_value()) {
      literal->set_i32(scale.value());
    } else {
      literal->mutable_null()->mutable_i32()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    }
    auto* output = function->mutable_output_type()->mutable_decimal();
    output->set_precision(38);
    output->set_scale(0);
    output->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    gluten::SubstraitToVeloxPlanValidator validator(pool());
    return validator.validate(
        expression, ROW({"value"}, {castInput ? VARCHAR() : DECIMAL(38, 0)}), {{1, "round:opt_dec<38,0>_i32"}});
  };
  for (const auto scale :
       {std::numeric_limits<int32_t>::min() + 2,
        -401,
        -400,
        -39,
        -38,
        -1,
        0,
        38,
        400,
        401,
        std::numeric_limits<int32_t>::max()}) {
    SCOPED_TRACE(scale);
    EXPECT_TRUE(validate(scale, false));
  }
  EXPECT_TRUE(validate(std::nullopt, false));
  EXPECT_TRUE(validate(-1, true));
  EXPECT_TRUE(validate(std::nullopt, true));
  for (const auto scale : {std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::min() + 1}) {
    SCOPED_TRACE(scale);
    EXPECT_FALSE(validate(scale, false));
  }
}

TEST_F(SparkFunctionTest, integralRoundUsesSessionAnsi) {
  const auto input = makeRowVector({makeNullableFlatVector<int8_t>({127, -128, 25, -25, std::nullopt})});
  for (const auto ansi : {false, true}) {
    queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), ansi ? "true" : "false"}});
    const auto expression = "round(c0, cast(-1 as integer))";
    if (ansi) {
      VELOX_ASSERT_USER_THROW(evaluate(expression, input), "Arithmetic overflow: round(");
      facebook::velox::test::assertEqualVectors(
          makeNullableFlatVector<int8_t>({std::nullopt, std::nullopt, 30, -30, std::nullopt}),
          evaluate("try(round(c0, cast(-1 as integer)))", input));
    } else {
      facebook::velox::test::assertEqualVectors(
          makeNullableFlatVector<int8_t>({-126, 126, 30, -30, std::nullopt}), evaluate(expression, input));
    }
  }
}

TEST_F(SparkFunctionTest, integralRoundNullScaleSkipsChild) {
  queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), "true"}});
  const auto input = makeRowVector({makeNullableFlatVector<int8_t>({127, -128, 25, std::nullopt})});
  facebook::velox::test::assertEqualVectors(
      makeNullableFlatVector<int8_t>({std::nullopt, std::nullopt, std::nullopt, std::nullopt}),
      evaluate("round(round(c0, cast(-1 as integer)), cast(null as integer))", input));
}

TEST_F(SparkFunctionTest, integralRoundUsesSessionAnsi) {
  const auto input = makeRowVector({makeNullableFlatVector<int8_t>({127, -128, 25, -25, std::nullopt})});
  for (const auto ansi : {false, true}) {
    queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), ansi ? "true" : "false"}});
    const auto expression = "round(c0, cast(-1 as integer))";
    if (ansi) {
      VELOX_ASSERT_USER_THROW(evaluate(expression, input), "overflow");
      facebook::velox::test::assertEqualVectors(
          makeNullableFlatVector<int8_t>({std::nullopt, std::nullopt, 30, -30, std::nullopt}),
          evaluate("try(round(c0, cast(-1 as integer)))", input));
    } else {
      facebook::velox::test::assertEqualVectors(
          makeNullableFlatVector<int8_t>({-126, 126, 30, -30, std::nullopt}), evaluate(expression, input));
    }
  }
}

TEST_F(SparkFunctionTest, integralRoundNullScaleSkipsChild) {
  queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), "true"}});
  const auto input = makeRowVector({makeNullableFlatVector<int8_t>({127, -128, 25, std::nullopt})});
  facebook::velox::test::assertEqualVectors(
      makeNullableFlatVector<int8_t>({std::nullopt, std::nullopt, std::nullopt, std::nullopt}),
      evaluate("round(round(c0, cast(-1 as integer)), cast(null as integer))", input));
}

TEST_F(SparkFunctionTest, integralRoundScaleValidation) {
  const auto validate = [&](std::optional<int32_t> scale, bool castInput, const char* expectedReason = nullptr) {
    ::substrait::Expression expression;
    auto* function = expression.mutable_scalar_function();
    function->set_function_reference(1);
    auto* value = function->add_arguments()->mutable_value();
    if (castInput) {
      auto* cast = value->mutable_cast();
      cast->mutable_type()->mutable_i8()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
      value = cast->mutable_input();
    }
    value->mutable_selection()->mutable_direct_reference()->mutable_struct_field()->set_field(0);
    auto* literal = function->add_arguments()->mutable_value()->mutable_literal();
    if (scale.has_value()) {
      literal->set_i32(scale.value());
    } else {
      literal->mutable_null()->mutable_i32()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    }
    function->mutable_output_type()->mutable_i8()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    gluten::SubstraitToVeloxPlanValidator validator(pool());
    TypePtr inputType = TINYINT();
    if (castInput) {
      inputType = VARCHAR();
    }
    const auto supported = validator.validate(expression, ROW({"value"}, {inputType}), {{1, "round:opt_i8_i32"}});
TEST_F(SparkFunctionTest, integralRoundUsesSessionAnsi) {
  const auto input = makeRowVector({makeNullableFlatVector<int8_t>({127, -128, 25, -25, std::nullopt})});
  for (const auto ansi : {false, true}) {
    queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), ansi ? "true" : "false"}});
    const auto expression = "round(c0, cast(-1 as integer))";
    if (ansi) {
      VELOX_ASSERT_USER_THROW(evaluate(expression, input), "overflow");
      facebook::velox::test::assertEqualVectors(
          makeNullableFlatVector<int8_t>({std::nullopt, std::nullopt, 30, -30, std::nullopt}),
          evaluate("try(round(c0, cast(-1 as integer)))", input));
    } else {
      facebook::velox::test::assertEqualVectors(
          makeNullableFlatVector<int8_t>({-126, 126, 30, -30, std::nullopt}), evaluate(expression, input));
    }
  }
}

TEST_F(SparkFunctionTest, integralRoundNullScaleSkipsChild) {
  queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), "true"}});
  const auto input = makeRowVector({makeNullableFlatVector<int8_t>({127, -128, 25, std::nullopt})});
  facebook::velox::test::assertEqualVectors(
      makeNullableFlatVector<int8_t>({std::nullopt, std::nullopt, std::nullopt, std::nullopt}),
      evaluate("round(round(c0, cast(-1 as integer)), cast(null as integer))", input));
}

TEST_F(SparkFunctionTest, integralRoundScaleValidation) {
  const auto validate = [&](std::optional<int32_t> scale, bool castInput) {
    ::substrait::Expression expression;
    auto* function = expression.mutable_scalar_function();
    function->set_function_reference(1);
    auto* value = function->add_arguments()->mutable_value();
    if (castInput) {
      auto* cast = value->mutable_cast();
      cast->mutable_type()->mutable_i8()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
      value = cast->mutable_input();
    }
    value->mutable_selection()->mutable_direct_reference()->mutable_struct_field()->set_field(0);
    auto* literal = function->add_arguments()->mutable_value()->mutable_literal();
    if (scale.has_value()) {
      literal->set_i32(scale.value());
    } else {
      literal->mutable_null()->mutable_i32()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    }
    function->mutable_output_type()->mutable_i8()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    gluten::SubstraitToVeloxPlanValidator validator(pool());
    TypePtr inputType = TINYINT();
    if (castInput) {
      inputType = VARCHAR();
    }
    const auto supported = validator.validate(expression, ROW({"value"}, {inputType}), {{1, "round:opt_i8_i32"}});
    return supported;
  };

  for (const auto scale : {0, 1, 400, 401, std::numeric_limits<int32_t>::max()}) {
    SCOPED_TRACE(scale);
    EXPECT_TRUE(validate(scale, false));
  }
  EXPECT_TRUE(validate(std::nullopt, false));
  EXPECT_TRUE(validate(std::nullopt, true));
  for (const auto scale : {std::numeric_limits<int32_t>::min(), -401, -400, -1}) {
    SCOPED_TRACE(scale);
    EXPECT_FALSE(validate(scale, false));
  }

  {
    ::substrait::Expression expression;
    auto* function = expression.mutable_scalar_function();
    function->set_function_reference(1);
    function->add_arguments()
        ->mutable_value()
        ->mutable_selection()
        ->mutable_direct_reference()
        ->mutable_struct_field()
        ->set_field(0);
    function->add_arguments()
        ->mutable_value()
        ->mutable_selection()
        ->mutable_direct_reference()
        ->mutable_struct_field()
        ->set_field(1);
    function->mutable_output_type()->mutable_i8()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    gluten::SubstraitToVeloxPlanValidator validator(pool());
    EXPECT_FALSE(
        validator.validate(expression, ROW({{"value", TINYINT()}, {"scale", INTEGER()}}), {{1, "round:opt_i8_i32"}}));
    ASSERT_FALSE(validator.getValidateLog().empty());
    EXPECT_NE(
        validator.getValidateLog().back().find("Round scale must be a literal integer for native execution."),
        std::string::npos);
  }

  const auto validateMissingValue = [&](std::optional<int32_t> scale) {
    ::substrait::Expression expression;
    auto* function = expression.mutable_scalar_function();
    function->set_function_reference(1);
    function->add_arguments();
    auto* literal = function->add_arguments()->mutable_value()->mutable_literal();
    if (scale.has_value()) {
      literal->set_i32(scale.value());
    } else {
      literal->mutable_null()->mutable_i32()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    }
    function->mutable_output_type()->mutable_i8()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    gluten::SubstraitToVeloxPlanValidator validator(pool());
    return validator.validate(expression, ROW({"value"}, {TINYINT()}), {{1, "round:opt_i8_i32"}});
  };
  EXPECT_FALSE(validateMissingValue(std::nullopt));
  EXPECT_FALSE(validateMissingValue(0));
}

    return supported;
  };

  for (const auto scale : {0, 1, 400}) {
    SCOPED_TRACE(scale);
    EXPECT_TRUE(validate(scale, false));
  }
  EXPECT_TRUE(validate(std::nullopt, false));
  EXPECT_TRUE(validate(std::nullopt, true));
  for (const auto scale : {std::numeric_limits<int32_t>::min(), -401, -400, -1}) {
    SCOPED_TRACE(scale);
    EXPECT_FALSE(validate(scale, false));
  }
  EXPECT_FALSE(validate(401, false, "Integral ROUND scale must be in [0, 400]"));
  EXPECT_FALSE(validate(std::numeric_limits<int32_t>::max(), false));

  {
    ::substrait::Expression expression;
    auto* function = expression.mutable_scalar_function();
    function->set_function_reference(1);
    function->add_arguments()
        ->mutable_value()
        ->mutable_selection()
        ->mutable_direct_reference()
        ->mutable_struct_field()
        ->set_field(0);
    function->add_arguments()
        ->mutable_value()
        ->mutable_selection()
        ->mutable_direct_reference()
        ->mutable_struct_field()
        ->set_field(1);
    function->mutable_output_type()->mutable_i8()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    gluten::SubstraitToVeloxPlanValidator validator(pool());
    EXPECT_FALSE(
        validator.validate(expression, ROW({{"value", TINYINT()}, {"scale", INTEGER()}}), {{1, "round:opt_i8_i32"}}));
    ASSERT_FALSE(validator.getValidateLog().empty());
    EXPECT_NE(
        validator.getValidateLog().back().find("Round scale must be a literal integer for native execution."),
        std::string::npos);
  }

  const auto validateMissingValue = [&](std::optional<int32_t> scale) {
    ::substrait::Expression expression;
    auto* function = expression.mutable_scalar_function();
    function->set_function_reference(1);
    function->add_arguments();
    auto* literal = function->add_arguments()->mutable_value()->mutable_literal();
    if (scale.has_value()) {
      literal->set_i32(scale.value());
    } else {
      literal->mutable_null()->mutable_i32()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    }
    function->mutable_output_type()->mutable_i8()->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    gluten::SubstraitToVeloxPlanValidator validator(pool());
    return validator.validate(expression, ROW({"value"}, {TINYINT()}), {{1, "round:opt_i8_i32"}});
  };
  EXPECT_FALSE(validateMissingValue(std::nullopt));
  EXPECT_FALSE(validateMissingValue(0));
}

}

TEST_F(SparkFunctionTest, expressionLevelAnsiCastIgnoresSessionAnsiOff) {
  queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), "false"}});
  auto input = makeRowVector({makeFlatVector<std::string>({"2147483648"})});
  core::TypedExprPtr field = std::make_shared<const core::FieldAccessTypedExpr>(VARCHAR(), "c0");
  auto ansiCast =
      std::make_shared<const core::CallTypedExpr>(INTEGER(), std::vector<core::TypedExprPtr>{field}, kSparkAnsiCast);

  VELOX_ASSERT_THROW(evaluate(ansiCast, input), "Cannot cast");
}

TEST_F(SparkFunctionTest, expressionLevelLegacyCastIgnoresSessionAnsiOn) {
  queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), "true"}});
  auto input = makeRowVector({makeFlatVector<int32_t>({1234567})});
  core::TypedExprPtr field = std::make_shared<const core::FieldAccessTypedExpr>(INTEGER(), "c0");
  auto legacyCast =
      std::make_shared<const core::CallTypedExpr>(TINYINT(), std::vector<core::TypedExprPtr>{field}, kSparkLegacyCast);

  facebook::velox::test::assertEqualVectors(makeFlatVector<int8_t>({-121}), evaluate(legacyCast, input));
}

// Spark GetMapValue is emitted as get_map_value and registered through the
// function overlay as a map-only, pushdown-capable subscript, so that
// Expr::extractSubfields() yields m["k"] instead of the bare column path. This
// keeps map-key pruning declared via HiveColumnHandle::requiredSubfields
// effective when the remaining filter references the map.
TEST_F(SparkFunctionTest, getMapValueSubfieldExtraction) {
  // Spark function names throughout: the test base registers only the Spark
  // functions, so the parser's `>` (gt) does not resolve.
  auto mapRow = ROW({"m"}, {MAP(VARCHAR(), BIGINT())});
  auto exprSet = compileExpression("greaterthan(get_map_value(m, 'k'), 0)", mapRow);
  auto subfields = exprSet->expr(0)->extractSubfields();
  ASSERT_EQ(subfields.size(), 1);
  EXPECT_EQ(subfields[0].toString(), "m[\"k\"]");

  // Velox's element_at stays non-pushdown: it also serves arrays, and a
  // Subfield path cannot express a negative array index.
  exprSet = compileExpression("greaterthan(element_at(m, 'k'), 0)", mapRow);
  subfields = exprSet->expr(0)->extractSubfields();
  ASSERT_EQ(subfields.size(), 1);
  EXPECT_EQ(subfields[0].toString(), "m");
}

TEST_F(SparkFunctionTest, getMapValueSemantics) {
  auto maps = makeMapVector<std::string, int64_t>({{{"k", 1}}, {{"x", 2}}, {}});
  auto result = evaluate("get_map_value(c0, 'k')", makeRowVector({maps}));
  facebook::velox::test::assertEqualVectors(makeNullableFlatVector<int64_t>({1, std::nullopt, std::nullopt}), result);

  // Integer literals parse as BIGINT, and the key must match the map's key type exactly.
  auto intKeyed = makeMapVector<int64_t, std::string>({{{1, "a"}, {2, "b"}}, {{3, "c"}}});
  result = evaluate("get_map_value(c0, 2)", makeRowVector({intKeyed}));
  facebook::velox::test::assertEqualVectors(makeNullableFlatVector<std::string>({"b", std::nullopt}), result);
}
