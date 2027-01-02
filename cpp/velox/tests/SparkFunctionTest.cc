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
#include <tuple>
#include <vector>

#include "jni/VeloxErrorMetadata.h"
#include "jni/VeloxJavaException.h"
#include "operators/functions/RegistrationAllFunctions.h"
#include "operators/functions/RowConstructorWithNull.h"
#include "substrait/SubstraitToVeloxPlanValidator.h"
#include "tests/utils/TestJniEnvironment.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/Expressions.h"
#include "velox/expression/ExpressionExceptionProperties.h"
#include "velox/expression/SignatureBinder.h"
#include "velox/expression/SpecialFormRegistry.h"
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

TEST_F(SparkFunctionTest, rowConstructorWithNullSignatures) {
  for (const auto* name :
       {gluten::RowConstructorWithNullCallToSpecialForm::kRowConstructorWithNull,
        gluten::RowConstructorWithNullCallToSpecialForm::kRowConstructorWithAllNull}) {
    SCOPED_TRACE(name);
    const auto* specialForm = exec::specialFormRegistry().getSpecialForm(name);
    ASSERT_NE(specialForm, nullptr);
    const auto signatures = specialForm->signatures();
    EXPECT_FALSE(signatures.complete);
    ASSERT_EQ(signatures.signatures.size(), 1);
    for (const auto& type : std::vector<TypePtr>{BIGINT(), VARCHAR()}) {
      const std::vector<TypePtr> argumentTypes{type};
      exec::SignatureBinder binder(*signatures.signatures.front(), argumentTypes, TypeCoercer::defaults());
      ASSERT_TRUE(binder.tryBind());
      const auto returnType = binder.tryResolveReturnType();
      ASSERT_NE(returnType, nullptr);
      EXPECT_TRUE(returnType->equivalent(*ROW({type})));
    }
  }
}

TEST_F(SparkFunctionTest, rowConstructorWithNull) {
  const auto input = makeRowVector(
      {makeNullableFlatVector<int64_t>({1, std::nullopt, 3, std::nullopt}),
       makeNullableFlatVector<std::string>({"a", "b", std::nullopt, std::nullopt})});
  for (const auto* name :
       {gluten::RowConstructorWithNullCallToSpecialForm::kRowConstructorWithNull,
        gluten::RowConstructorWithNullCallToSpecialForm::kRowConstructorWithAllNull}) {
    SCOPED_TRACE(name);
    const auto result = evaluate<RowVector>(fmt::format("{}(c0, c1)", name), input);
    const auto expected = makeRowVector({"c1", "c2"}, input->children());
    expected->setNull(3, true);
    if (std::string(name) == gluten::RowConstructorWithNullCallToSpecialForm::kRowConstructorWithNull) {
      expected->setNull(1, true);
      expected->setNull(2, true);
    }
    EXPECT_EQ(result->type()->asRow().names(), expected->type()->asRow().names());
    test::assertEqualVectors(expected, result);
  }
}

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

TEST_F(SparkFunctionTest, nativeCastExceptionAttribution) {
  queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), "true"}});
  const auto maxInt = std::numeric_limits<int32_t>::max();
  const auto maxLong = std::numeric_limits<int64_t>::max();
  const std::vector<std::tuple<VectorPtr, TypePtr, std::string>> cases = {
      {makeFlatVector<int32_t>({maxInt}),
       TINYINT(),
       "Cannot cast INTEGER '2147483647' to TINYINT. Overflow during arithmetic conversion: "},
      {makeFlatVector<int32_t>({-129}),
       TINYINT(),
       "Cannot cast INTEGER '-129' to TINYINT. Negative overflow during arithmetic conversion: "},
      {makeFlatVector<int32_t>({maxInt}),
       SMALLINT(),
       "Cannot cast INTEGER '2147483647' to SMALLINT. Overflow during arithmetic conversion: "},
      {makeFlatVector<int64_t>({maxLong}),
       INTEGER(),
       "Cannot cast BIGINT '9223372036854775807' to INTEGER. Overflow during arithmetic conversion: "},
      {makeFlatVector<double>({1.2345678901234567e19}),
       BIGINT(),
       "Cannot cast DOUBLE '1.2345678901234567e+19' to BIGINT. "
       "Cannot cast floating-point value to an integral value due to overflow."},
      {makeFlatVector<double>({std::numeric_limits<double>::quiet_NaN()}),
       BIGINT(),
       "Cannot cast DOUBLE 'NaN' to BIGINT. Cannot cast NaN to an integral value."},
      {makeFlatVector<std::string>({""}), BIGINT(), "Cannot cast VARCHAR '' to BIGINT. Empty string"},
      {makeFlatVector<std::string>({"bad"}),
       TINYINT(),
       "Cannot cast VARCHAR 'bad' to TINYINT. Invalid leading character: \"\""},
      {makeFlatVector<std::string>({"-"}),
       INTEGER(),
       "Cannot cast VARCHAR '-' to INTEGER. No digits found in input string: \"\""},
      {makeFlatVector<std::string>({"+x"}),
       INTEGER(),
       "Cannot cast VARCHAR '+x' to INTEGER. Non-digit character found: \"\""},
      {makeFlatVector<std::string>({"1a"}),
       SMALLINT(),
       "Cannot cast VARCHAR '1a' to SMALLINT. Non-whitespace character found after end of conversion: \"\""},
      {makeFlatVector<std::string>({"9223372036854775807"}),
       INTEGER(),
       "Cannot cast VARCHAR '9223372036854775807' to INTEGER. Overflow during conversion: \"\""},
      {makeFlatVector<std::string>({"-129"}),
       TINYINT(),
       "Cannot cast VARCHAR '-129' to TINYINT. Negative overflow during conversion: \"\""},
      {makeFlatVector<int64_t>({123456789}, DECIMAL(10, 2)),
       TINYINT(),
       "Cannot cast DECIMAL(10, 2) '1234567.89' to TINYINT. Out of bounds."},
      {makeFlatVector<double>({12345.678}),
       DECIMAL(5, 2),
       "Cannot cast DOUBLE '12345.678' to DECIMAL(5, 2). Result cannot fit in the given precision 5."},
      {makeFlatVector<double>({1e20}), DECIMAL(5, 2), "Cannot cast DOUBLE '1e+20' to DECIMAL(5, 2). Result overflows."},
      {makeFlatVector<int64_t>({maxLong}), DECIMAL(7, 2), "Cannot cast BIGINT '9223372036854775807' to DECIMAL(7, 2)"},
      {makeFlatVector<int64_t>({123}, DECIMAL(3, 1)), DECIMAL(3, 2), "Cannot cast DECIMAL '12.3' to DECIMAL(3, 2)"}};
  for (const auto& [values, target, reason] : cases) {
    SCOPED_TRACE(reason);
    core::TypedExprPtr field = std::make_shared<const core::FieldAccessTypedExpr>(values->type(), "c0");
    auto cast =
        std::make_shared<const core::CallTypedExpr>(target, std::vector<core::TypedExprPtr>{field}, kSparkAnsiCast);
    try {
      evaluate(cast, makeRowVector({values}));
      FAIL() << "Expected a native cast failure";
    } catch (const VeloxException& error) {
      auto metadata = gluten::describeVeloxError(error);
      ASSERT_TRUE(metadata.has_value()) << error.what();
      EXPECT_EQ(metadata->functionName, "cast");
      if (error.errorCode() == error_code::kInvalidArgument) {
        EXPECT_TRUE(metadata->errorCondition.empty());
      } else {
        // Velox can tag integral targets, but decimal precision errors remain INVALID_ARGUMENT.
        EXPECT_TRUE(target->isIntegral());
        EXPECT_EQ(metadata->errorCondition, values->type()->isVarchar() ? "CAST_INVALID_INPUT" : "CAST_OVERFLOW");
        EXPECT_EQ(error.errorCode(), "SPARK:" + metadata->errorCondition);
      }
      EXPECT_EQ(metadata->reason, reason);
    }
  }

  auto input = makeRowVector({makeRowVector({"value"}, {makeFlatVector<int64_t>({maxLong})})});
  try {
    evaluate("cast(c0.value as integer)", input);
    FAIL() << "Expected a scalar member cast failure";
  } catch (const VeloxException& error) {
    auto metadata = gluten::describeVeloxError(error);
    ASSERT_TRUE(metadata.has_value()) << error.what();
    EXPECT_EQ(
        metadata->reason,
        "Cannot cast BIGINT '9223372036854775807' to INTEGER. Overflow during arithmetic conversion: ");
  }
}

TEST_F(SparkFunctionTest, nativeCastAttributionRejectsUnrelatedErrors) {
  const std::string reason = "Cannot cast INTEGER '2147483647' to TINYINT. Overflow during arithmetic conversion: ";
  auto error = [&](const std::string& source, const std::string& code) {
    return VeloxException(__FILE__, __LINE__, __FUNCTION__, "", reason, source, code, false);
  };
  EXPECT_FALSE(gluten::describeVeloxError(error("USER", "INVALID_ARGUMENT")));

  ExpressionExceptionProperties properties;
  properties.functionName = "cast";
  ExceptionContext context;
  context.arg = &properties;
  context.propertiesFunc = [](VeloxException::Type, void* arg) -> std::shared_ptr<const ExceptionContextProperties> {
    return std::make_shared<ExpressionExceptionProperties>(*static_cast<ExpressionExceptionProperties*>(arg));
  };
  ExceptionContextSetter scopedContext(context);
  EXPECT_TRUE(gluten::describeVeloxError(error("USER", "INVALID_ARGUMENT")));
  const auto tagged = gluten::describeVeloxError(error("USER", "SPARK:CAST_OVERFLOW"));
  ASSERT_TRUE(tagged.has_value());
  EXPECT_EQ(tagged->functionName, "cast");
  EXPECT_EQ(tagged->errorCondition, "CAST_OVERFLOW");
  // For example, a reader error while the cast lazily loads its input.
  EXPECT_FALSE(gluten::describeVeloxError(VeloxException(
      __FILE__, __LINE__, __FUNCTION__, "", "Not a valid type for reader", "USER", "INVALID_ARGUMENT", false)));
  const gluten::JniExceptionUnwrapperRegistration registration(gluten::unwrapVeloxException);
  const gluten::JniExceptionMetadataRegistration metadata(gluten::describeVeloxError);
  gluten::TestJniEnvironment jni;
  try {
    throw VeloxRuntimeError(
        std::make_exception_ptr(gluten::JavaException(jni.env(), &jni.original)), "Java callback", false);
  } catch (...) {
    try {
      std::throw_with_nested(error("USER", "INVALID_ARGUMENT"));
    } catch (const VeloxException& wrapped) {
      // The outer error qualifies for metadata, but the shared boundary must restore the original.
      ASSERT_TRUE(gluten::describeVeloxError(wrapped));
      gluten::handleJniException(jni.env(), wrapped);
      EXPECT_EQ(jni.pending, &jni.original);
    }
  }
  EXPECT_FALSE(gluten::describeVeloxError(error("SYSTEM", "INVALID_ARGUMENT")));
  EXPECT_FALSE(gluten::describeVeloxError(error("USER", "UNSUPPORTED")));
  properties.functionName = "plus";
  EXPECT_FALSE(gluten::describeVeloxError(error("USER", "INVALID_ARGUMENT")));
  properties.functionName = "try_cast";
  EXPECT_FALSE(gluten::describeVeloxError(error("USER", "INVALID_ARGUMENT")));
  properties.functionName = "cast";
  properties.owner = "user-defined-function";
  EXPECT_FALSE(gluten::describeVeloxError(error("USER", "INVALID_ARGUMENT")));
}

TEST_F(SparkFunctionTest, nativeCastErrorsDoNotChangeLegacyOrTryCast) {
  auto input = makeRowVector({makeFlatVector<std::string>({"9223372036854775807", "invalid"})});
  auto expected = makeNullableFlatVector<int32_t>({std::nullopt, std::nullopt});
  queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), "false"}});
  facebook::velox::test::assertEqualVectors(expected, evaluate("cast(c0 as integer)", input));
  facebook::velox::test::assertEqualVectors(expected, evaluate("try_cast(c0 as integer)", input));
  queryCtx_->testingOverrideConfigUnsafe({{sparkAnsiEnabledConfigKey(), "true"}});
  facebook::velox::test::assertEqualVectors(expected, evaluate("try_cast(c0 as integer)", input));
}
