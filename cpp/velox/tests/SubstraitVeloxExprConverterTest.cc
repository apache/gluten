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

#include "substrait/SubstraitToVeloxExpr.h"
#include "substrait/VeloxToSubstraitExpr.h"

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/tests/utils/AssertQueryBuilder.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/type/Type.h"

using namespace facebook::velox;

namespace gluten {

class SubstraitVeloxExprConverterExecutionTest : public exec::test::OperatorTestBase {};

TEST(SubstraitVeloxExprConverterTest, emptyStructLiteral) {
  memory::MemoryManager::testingSetInstance({});
  auto pool = memory::memoryManager()->addLeafPool();
  const std::unordered_map<uint64_t, std::string> functionMap;
  SubstraitVeloxExprConverter converter(pool.get(), functionMap);
  ::substrait::Expression expression;
  expression.mutable_literal()->mutable_struct_();

  auto result =
      std::dynamic_pointer_cast<const core::ConstantTypedExpr>(converter.toVeloxExpr(expression, ROW({}, {})));
  ASSERT_NE(result, nullptr);
  EXPECT_TRUE(result->type()->equivalent(*ROW({}, {})));
  ASSERT_TRUE(result->hasValueVector());
  ASSERT_EQ(result->valueVector()->wrappedVector()->size(), 1);
  EXPECT_FALSE(result->isNull());
}

TEST(SubstraitVeloxExprConverterTest, arrayOfEmptyStructLiterals) {
  memory::MemoryManager::testingSetInstance({});
  auto pool = memory::memoryManager()->addLeafPool();
  const std::unordered_map<uint64_t, std::string> functionMap;
  SubstraitVeloxExprConverter converter(pool.get(), functionMap);
  ::substrait::Expression expression;
  auto* list = expression.mutable_literal()->mutable_list();
  list->add_values()->mutable_struct_();
  list->add_values()->mutable_struct_();

  auto result =
      std::dynamic_pointer_cast<const core::ConstantTypedExpr>(converter.toVeloxExpr(expression, ROW({}, {})));
  ASSERT_NE(result, nullptr);
  ASSERT_TRUE(result->hasValueVector());
  auto* array = result->valueVector()->wrappedVector()->as<ArrayVector>();
  ASSERT_NE(array, nullptr);
  EXPECT_EQ(array->sizeAt(0), 2);
}

TEST(SubstraitVeloxExprConverterTest, queryContextIdBecomesExpressionTag) {
  memory::MemoryManager::testingSetInstance({});
  auto pool = memory::memoryManager()->addLeafPool();
  const std::unordered_map<uint64_t, std::string> functionMap{
      {0, "add:i32_i32"}, {1, "extract:str_date"}, {2, "lambdafunction"}, {3, "namedlambdavariable"}};
  SubstraitVeloxExprConverter converter(pool.get(), functionMap);
  const auto inputType = ROW({}, {});

  // Only the expression that carries the ID is tagged, not its inputs. Without an ID it has no tag.
  const auto expectTag = [&](::substrait::Expression expression, const std::string& kind) {
    SCOPED_TRACE(kind);
    EXPECT_EQ(converter.toVeloxExpr(expression, inputType)->tag(), "");
    expression.set_query_context_id(3);
    const auto tagged = converter.toVeloxExpr(expression, inputType);
    EXPECT_EQ(tagged->tag(), "3");
    for (const auto& input : tagged->inputs()) {
      EXPECT_EQ(input->tag(), "");
    }
  };

  for (const auto failureBehavior :
       {::substrait::Expression_Cast_FailureBehavior_FAILURE_BEHAVIOR_UNSPECIFIED,
        ::substrait::Expression_Cast_FailureBehavior_FAILURE_BEHAVIOR_THROW_EXCEPTION,
        ::substrait::Expression_Cast_FailureBehavior_FAILURE_BEHAVIOR_RETURN_NULL}) {
    ::substrait::Expression expression;
    auto* cast = expression.mutable_cast();
    cast->mutable_type()->mutable_i64();
    cast->mutable_input()->mutable_literal()->set_i32(1);
    cast->set_failure_behavior(failureBehavior);
    expectTag(expression, "cast " + std::to_string(failureBehavior));
  }

  {
    ::substrait::Expression expression;
    auto* add = expression.mutable_scalar_function();
    add->set_function_reference(0);
    add->mutable_output_type()->mutable_i32();
    add->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);
    add->add_arguments()->mutable_value()->mutable_literal()->set_i32(2);
    expectTag(expression, "function");
  }

  {
    ::substrait::Expression expression;
    auto* extract = expression.mutable_scalar_function();
    extract->set_function_reference(1);
    extract->mutable_output_type()->mutable_i32();
    extract->add_arguments()->mutable_value()->mutable_literal()->set_string("YEAR");
    extract->add_arguments()->mutable_value()->mutable_literal()->set_date(0);
    expectTag(expression, "extract");
  }

  ::substrait::Expression variable;
  auto* namedVariable = variable.mutable_scalar_function();
  namedVariable->set_function_reference(3);
  namedVariable->mutable_output_type()->mutable_i32();
  namedVariable->add_arguments()->mutable_value()->mutable_literal()->set_string("x");
  expectTag(variable, "lambda variable");

  {
    ::substrait::Expression expression;
    auto* lambda = expression.mutable_scalar_function();
    lambda->set_function_reference(2);
    lambda->mutable_output_type()->mutable_i32();
    *lambda->add_arguments()->mutable_value() = variable;
    *lambda->add_arguments()->mutable_value() = variable;
    expectTag(expression, "lambda");
  }
}

TEST_F(SubstraitVeloxExprConverterExecutionTest, timestampLiterals) {
  const std::unordered_map<uint64_t, std::string> functionMap;
  SubstraitVeloxExprConverter converter(pool(), functionMap);
  for (const auto& type : std::vector<TypePtr>{TIMESTAMP_UTC(), TIMESTAMP()}) {
    SCOPED_TRACE(type->toString());
    for (const int64_t micros : {-1LL, 0LL, 1LL, 1'704'067'200'123'456LL}) {
      SCOPED_TRACE(micros);
      ::substrait::Expression expression;
      auto* literal = expression.mutable_literal();
      if (type->equivalent(*TIMESTAMP_UTC())) {
        literal->set_timestamp(micros);
      } else {
        literal->set_timestamp_tz(micros);
      }
      auto result =
          std::dynamic_pointer_cast<const core::ConstantTypedExpr>(converter.toVeloxExpr(expression, ROW({}, {})));
      ASSERT_NE(result, nullptr);
      EXPECT_TRUE(type->equivalent(*result->type()));
      EXPECT_EQ(result->value().value<Timestamp>().toMicros(), micros);
    }
  }
}

TEST_F(SubstraitVeloxExprConverterExecutionTest, timestampLiteralRoundTrip) {
  const std::unordered_map<uint64_t, std::string> functionMap;
  SubstraitVeloxExprConverter reader(pool(), functionMap);
  auto extensions = std::make_shared<SubstraitExtensionCollector>();
  VeloxToSubstraitExprConvertor writer(extensions);
  const std::vector<std::optional<Timestamp>> values = {
      Timestamp(-1, 999'999'000), Timestamp(1'704'067'200, 123'456'000), std::nullopt};

  for (const auto& type : std::vector<TypePtr>{TIMESTAMP_UTC(), TIMESTAMP()}) {
    SCOPED_TRACE(type->toString());
    for (const auto& value : values) {
      SCOPED_TRACE(value.has_value() ? value->toString() : "null");
      for (const bool vectorBacked : {false, true}) {
        SCOPED_TRACE(vectorBacked);
        auto constant = vectorBacked
            ? std::make_shared<const core::ConstantTypedExpr>(makeConstant<Timestamp>(value, 1, type))
            : std::make_shared<const core::ConstantTypedExpr>(
                  type, value.has_value() ? variant(value.value()) : variant::null(TypeKind::TIMESTAMP));
        google::protobuf::Arena arena;
        ::substrait::Expression expression;
        expression.mutable_literal()->MergeFrom(writer.toSubstraitExpr(arena, constant));
        const auto& literal = expression.literal();
        if (value.has_value()) {
          if (type->equivalent(*TIMESTAMP_UTC())) {
            ASSERT_TRUE(literal.has_timestamp());
            EXPECT_EQ(literal.timestamp(), value->toMicros());
          } else {
            ASSERT_TRUE(literal.has_timestamp_tz());
            EXPECT_EQ(literal.timestamp_tz(), value->toMicros());
          }
        } else {
          ASSERT_TRUE(literal.has_null());
          EXPECT_TRUE(type->equivalent(*SubstraitParser::parseType(literal.null())));
        }
        auto result =
            std::dynamic_pointer_cast<const core::ConstantTypedExpr>(reader.toVeloxExpr(expression, ROW({}, {})));
        ASSERT_NE(result, nullptr);
        EXPECT_TRUE(type->equivalent(*result->type()));
        ASSERT_EQ(result->isNull(), !value.has_value());
        if (value.has_value()) {
          EXPECT_EQ(result->value().value<Timestamp>(), value.value());
        }
      }
    }
  }
}

TEST_F(SubstraitVeloxExprConverterExecutionTest, dateLiteralEncoding) {
  auto extensions = std::make_shared<SubstraitExtensionCollector>();
  VeloxToSubstraitExprConvertor writer(extensions);
  for (const auto& value : std::vector<std::optional<int32_t>>{std::nullopt, 19'723}) {
    SCOPED_TRACE(value.has_value() ? std::to_string(value.value()) : "null");
    for (const bool vectorBacked : {false, true}) {
      SCOPED_TRACE(vectorBacked);
      auto constant = vectorBacked
          ? std::make_shared<const core::ConstantTypedExpr>(makeConstant<int32_t>(value, 1, DATE()))
          : std::make_shared<const core::ConstantTypedExpr>(
                DATE(), value.has_value() ? variant(value.value()) : variant::null(TypeKind::INTEGER));
      google::protobuf::Arena arena;
      const auto& literal = writer.toSubstraitExpr(arena, constant);
      if (value.has_value()) {
        ASSERT_TRUE(literal.has_i32());
        EXPECT_EQ(literal.i32(), value.value());
      } else {
        ASSERT_TRUE(literal.has_null());
        EXPECT_TRUE(literal.null().has_i32());
      }
    }
  }
}

// Regression test for a SIGSEGV in
// SubstraitVeloxExprConverter::toVeloxExpr(Expression::FieldReference, ...).
// The direct-reference loop descends one nested struct_field at a time with
// `inputColumnType = asRowType(childAt(idx))`. When the field path traverses a
// non-struct child -- e.g. a field nested under an array, as produced by Delta's
// nested-array UPDATE rewrite ("nested data support - ... updating array type")
// -- asRowType() returns null and the next iteration dereferenced that null
// RowType, crashing the whole forked JVM. A SIGSEGV is not catchable, so plan
// validation could not fall back. The converter must instead throw a
// VeloxUserError, which SubstraitToVeloxPlanValidator catches to fall back to
// vanilla execution.
TEST(SubstraitVeloxExprConverterTest, nestedFieldReferenceIntoNonStructThrows) {
  // Schema with a single array column.
  RowTypePtr inputType = ROW({"arr"}, {ARRAY(INTEGER())});

  // Reference column 0 (the array), then descend one more level via a child
  // struct_field -- i.e. into the array's element, which is not a struct/row.
  ::substrait::Expression::FieldReference fieldReference;
  auto* structField = fieldReference.mutable_direct_reference()->mutable_struct_field();
  structField->set_field(0);
  structField->mutable_child()->mutable_struct_field()->set_field(0);

  VELOX_ASSERT_THROW(
      SubstraitVeloxExprConverter::toVeloxExpr(fieldReference, inputType),
      "Nested field reference into a non-struct type");
}

// A field-reference index past the end of the row type must be rejected cleanly.
// The out-of-range check is defense-in-depth: Spark's analyzer keeps field indices
// in bounds, but a malformed Substrait plan might have a negative index or an index
// exceeding the row size. Without the check, a negative index casts to a huge uint32_t
// and causes undefined behavior; an out-of-bounds index would throw from Velox's
// RowType::childAt but with a less clear error message.
TEST(SubstraitVeloxExprConverterTest, fieldReferenceIndexOutOfRangeThrows) {
  RowTypePtr inputType = ROW({"a", "b"}, {INTEGER(), INTEGER()});

  ::substrait::Expression::FieldReference fieldReference;
  fieldReference.mutable_direct_reference()->mutable_struct_field()->set_field(5);

  VELOX_ASSERT_USER_THROW(SubstraitVeloxExprConverter::toVeloxExpr(fieldReference, inputType), "out of range");
}

TEST_F(SubstraitVeloxExprConverterExecutionTest, ordinalFieldReferenceIntoNonStructThrows) {
  auto inputType = ROW({"arr"}, {ARRAY(INTEGER())});

  ::substrait::Expression substraitExpr;
  auto* structField = substraitExpr.mutable_selection()->mutable_direct_reference()->mutable_struct_field();
  structField->set_field(0);
  structField->mutable_child()->mutable_struct_field()->set_field(0);

  const std::unordered_map<uint64_t, std::string> functionMap;
  SubstraitVeloxExprConverter converter(pool(), functionMap);
  VELOX_ASSERT_THROW(converter.toVeloxExpr(substraitExpr, inputType), "Nested field reference into a non-struct type");
}

TEST_F(SubstraitVeloxExprConverterExecutionTest, ordinalFieldReferenceIndexOutOfRangeThrows) {
  auto inputType = ROW({"a", "b"}, {INTEGER(), INTEGER()});
  const std::unordered_map<uint64_t, std::string> functionMap;
  SubstraitVeloxExprConverter converter(pool(), functionMap);

  for (const auto index : {-1, 5}) {
    SCOPED_TRACE(index);
    ::substrait::Expression substraitExpr;
    substraitExpr.mutable_selection()->mutable_direct_reference()->mutable_struct_field()->set_field(index);
    VELOX_ASSERT_USER_THROW(converter.toVeloxExpr(substraitExpr, inputType), "out of range");
  }
}

TEST_F(SubstraitVeloxExprConverterExecutionTest, nestedFieldReferenceUsesOrdinalForUnnamedFields) {
  auto accumulator = makeRowVector(
      {"", ""}, {makeFlatVector<int128_t>({12345, 67890}, DECIMAL(22, 2)), makeFlatVector<bool>({false, true})});
  auto input = makeRowVector({"acc"}, {accumulator});

  // Nested ROW fields can have duplicate or empty names. A name-based lookup
  // would bind both references to field 0 and return HUGEINT for field 1.
  ::substrait::Expression substraitExpr;
  auto* structField = substraitExpr.mutable_selection()->mutable_direct_reference()->mutable_struct_field();
  structField->set_field(0);
  structField->mutable_child()->mutable_struct_field()->set_field(1);

  const std::unordered_map<uint64_t, std::string> functionMap;
  SubstraitVeloxExprConverter converter(pool(), functionMap);
  auto expression = converter.toVeloxExpr(substraitExpr, asRowType(input->type()));
  auto dereference = std::dynamic_pointer_cast<const core::DereferenceTypedExpr>(expression);
  ASSERT_NE(dereference, nullptr);
  EXPECT_EQ(dereference->index(), 1);
  EXPECT_EQ(dereference->type()->kind(), TypeKind::BOOLEAN);

  auto inputField = std::dynamic_pointer_cast<const core::FieldAccessTypedExpr>(dereference->inputs().front());
  ASSERT_NE(inputField, nullptr);
  EXPECT_TRUE(inputField->isInputColumn());
  EXPECT_EQ(inputField->name(), "acc");

  auto plan = exec::test::PlanBuilder().values({input}).projectExpressions({expression}).planNode();
  for (const bool simplified : {false, true}) {
    SCOPED_TRACE(simplified ? "simplified=true" : "simplified=false");
    auto result = exec::test::AssertQueryBuilder(plan)
                      .config(core::QueryConfig::kExprEvalSimplified, simplified ? "true" : "false")
                      .copyResults(pool());
    test::assertEqualVectors(makeFlatVector<bool>({false, true}), result->childAt(0));
  }
}

} // namespace gluten
