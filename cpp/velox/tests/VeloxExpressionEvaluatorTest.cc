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
#include "compute/VeloxExpressionEvaluator.h"

#include <limits>
#include <unordered_map>
#include <utility>

#include "config/VeloxConfig.h"
#include "operators/functions/RegistrationAllFunctions.h"
#include "substrait/extended_expression.pb.h"
#include "utils/ConfigExtractor.h"
#include "utils/Exception.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/expression/VectorFunction.h"
#include "velox/type/DecimalUtil.h"
#include "velox/vector/ConstantVector.h"
#include "velox/vector/DecodedVector.h"
#include "velox/vector/DictionaryVector.h"
#include "velox/vector/FlatMapVector.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/LazyVector.h"
#include "velox/vector/SequenceVector.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace gluten {
using namespace facebook::velox;

class VeloxExpressionEvaluatorTest : public testing::TestWithParam<bool>, public test::VectorTestBase {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
    registerAllFunctions();
  }

  template <typename Callable>
  static void assertGlutenError(Callable&& action, const std::string& message) {
    try {
      action();
    } catch (const GlutenException& error) {
      EXPECT_NE(std::string(error.what()).find(message), std::string::npos) << error.what();
      return;
    }
    FAIL() << "Expected GlutenException containing: " << message;
  }

  static ::substrait::ExtendedExpression rtrimExpression() {
    ::substrait::ExtendedExpression expression;
    auto* schema = expression.mutable_base_schema();
    schema->add_names("source");
    schema->mutable_struct_()->add_types()->mutable_string();
    auto* mapping = expression.add_extensions()->mutable_extension_function();
    mapping->set_function_anchor(1);
    mapping->set_name("rtrim:str");
    auto* reference = expression.add_referred_expr();
    reference->add_output_names("result");
    auto* function = reference->mutable_expression()->mutable_scalar_function();
    function->set_function_reference(1);
    function->mutable_output_type()->mutable_string();
    selectInput(function->add_arguments()->mutable_value(), 0);
    return expression;
  }

  static ::substrait::ExtendedExpression identityTransformExpression() {
    auto expression = rtrimExpression();
    expression.mutable_base_schema()
        ->mutable_struct_()
        ->mutable_types(0)
        ->mutable_list()
        ->mutable_type()
        ->mutable_i32();
    expression.mutable_extensions(0)->mutable_extension_function()->set_name("transform:list");
    auto* lambdaMapping = expression.add_extensions()->mutable_extension_function();
    lambdaMapping->set_function_anchor(2);
    lambdaMapping->set_name("lambdafunction:i32_i32");
    auto* variableMapping = expression.add_extensions()->mutable_extension_function();
    variableMapping->set_function_anchor(3);
    variableMapping->set_name("namedlambdavariable:str");
    auto* transform = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
    transform->mutable_output_type()->mutable_list()->mutable_type()->mutable_i32();
    auto* lambda = transform->add_arguments()->mutable_value()->mutable_scalar_function();
    lambda->set_function_reference(2);
    lambda->mutable_output_type()->mutable_i32();
    auto* variable = lambda->add_arguments()->mutable_value()->mutable_scalar_function();
    variable->set_function_reference(3);
    variable->mutable_output_type()->mutable_i32();
    variable->add_arguments()->mutable_value()->mutable_literal()->set_string("x");
    const auto body = lambda->arguments(0).value();
    lambda->add_arguments()->mutable_value()->CopyFrom(body);
    return expression;
  }

  static ::substrait::ExtendedExpression literalExpression(const ::substrait::Expression::Literal& literal) {
    auto expression = rtrimExpression();
    expression.clear_extensions();
    expression.mutable_referred_expr(0)->mutable_expression()->mutable_literal()->CopyFrom(literal);
    return expression;
  }

  static ::substrait::Expression::Literal decimalLiteral(int128_t value, int32_t precision, int32_t scale) {
    std::string bytes(16, '\0');
    auto encoded = static_cast<uint128_t>(value);
    for (auto& byte : bytes) {
      byte = static_cast<char>(encoded & 0xff);
      encoded >>= 8;
    }
    ::substrait::Expression::Literal literal;
    auto* decimal = literal.mutable_decimal();
    decimal->set_value(std::move(bytes));
    decimal->set_precision(precision);
    decimal->set_scale(scale);
    return literal;
  }

  void assertRejectedLiteral(const ::substrait::Expression::Literal& literal, const std::string& message) {
    using Literal = ::substrait::Expression::Literal;
    SCOPED_TRACE(literal.DebugString());
    const auto assertRejected = [&](const Literal& candidate) {
      assertGlutenError([&] { compile(literalExpression(candidate)); }, message);
    };
    assertRejected(literal);
    Literal list;
    list.mutable_list()->add_values()->CopyFrom(literal);
    assertRejected(list);
    Literal record;
    record.mutable_struct_()->add_names("valid");
    record.mutable_struct_()->add_fields()->set_i32(0);
    record.mutable_struct_()->add_names("invalid");
    record.mutable_struct_()->add_fields()->CopyFrom(literal);
    assertRejected(record);
    for (const bool asKey : {false, true}) {
      Literal map;
      auto* entry = map.mutable_map()->add_key_values();
      (asKey ? entry->mutable_key() : entry->mutable_value())->CopyFrom(literal);
      (asKey ? entry->mutable_value() : entry->mutable_key())->set_i32(1);
      assertRejected(map);
    }
    auto expression = rtrimExpression();
    expression.mutable_referred_expr(0)
        ->mutable_expression()
        ->mutable_scalar_function()
        ->mutable_arguments(0)
        ->mutable_value()
        ->mutable_literal()
        ->CopyFrom(literal);
    assertGlutenError([&] { compile(expression); }, message);
  }

  void assertMismatchedLiteralTypes(
      const ::substrait::Expression::Literal& left,
      const ::substrait::Expression::Literal& right) {
    for (const bool reverse : {false, true}) {
      const auto& first = reverse ? right : left;
      const auto& second = reverse ? left : right;
      ::substrait::Expression::Literal list;
      list.mutable_list()->add_values()->CopyFrom(first);
      list.mutable_list()->add_values()->CopyFrom(second);
      assertRejectedLiteral(list, "List literal elements must have consistent types");
      for (const bool asKey : {false, true}) {
        ::substrait::Expression::Literal map;
        auto* entry = map.mutable_map()->add_key_values();
        (asKey ? entry->mutable_key() : entry->mutable_value())->CopyFrom(first);
        (asKey ? entry->mutable_value() : entry->mutable_key())->set_i32(1);
        entry = map.mutable_map()->add_key_values();
        (asKey ? entry->mutable_key() : entry->mutable_value())->CopyFrom(second);
        (asKey ? entry->mutable_value() : entry->mutable_key())->set_i32(2);
        assertRejectedLiteral(map, "Map literal keys and values must have consistent types");
      }
      auto expression = literalExpression(first);
      auto* membership = expression.mutable_referred_expr(0)->mutable_expression()->mutable_singular_or_list();
      membership->mutable_value()->mutable_literal()->CopyFrom(first);
      membership->add_options()->mutable_literal()->CopyFrom(first);
      membership->add_options()->mutable_literal()->CopyFrom(second);
      assertGlutenError([&] { compile(expression); }, "Membership options must have consistent types");
    }
  }

  static void selectInput(::substrait::Expression* expression, int32_t index) {
    auto* selection = expression->mutable_selection();
    selection->mutable_direct_reference()->mutable_struct_field()->set_field(index);
  }

  std::unique_ptr<VeloxExpressionEvaluator> compile(
      const ::substrait::ExtendedExpression& expression,
      const std::unordered_map<std::string, std::string>& queryConfOverrides = {}) {
    const auto bytes = expression.SerializeAsString();
    const config::ConfigBase conf({
        {kSessionTimezone, "UTC"},
        {kDynamicBackendConfPrefix + core::QueryConfig::kExprEvalSimplified, GetParam() ? "true" : "false"},
    });
    auto queryConf = getQueryContextConf(&conf, 7);
    for (const auto& [key, value] : queryConfOverrides) {
      queryConf.insert_or_assign(key, value);
    }
    auto context = core::QueryCtx::create(nullptr, core::QueryConfig(std::move(queryConf)));
    return std::make_unique<VeloxExpressionEvaluator>(
        pool_, std::move(context), reinterpret_cast<const uint8_t*>(bytes.data()), static_cast<int32_t>(bytes.size()));
  }

  std::shared_ptr<VeloxColumnarBatch> batch(const VectorPtr& column) {
    return std::make_shared<VeloxColumnarBatch>(makeRowVector({"different_input_name"}, {column}));
  }
};

TEST_P(VeloxExpressionEvaluatorTest, repeatedEvaluationPreservesInputsAndEarlierOutputs) {
  auto evaluator = compile(rtrimExpression());
  const std::string longValue(64, 'x');
  auto values = makeNullableFlatVector<std::string>({"data  ", "", "   ", std::nullopt, longValue});
  auto input = batch(values);
  auto output = evaluator->evaluate(input);
  EXPECT_EQ(output->numColumns(), 1);
  EXPECT_EQ(output->numRows(), 5);
  EXPECT_EQ(output->getRowVector()->type()->asRow().nameOf(0), "result");
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>({"data", "", "", std::nullopt, longValue}),
      output->getRowVector()->childAt(0));
  auto smaller = evaluator->evaluate(batch(makeFlatVector<std::string>({"next "})));
  test::assertEqualVectors(makeFlatVector<std::string>({"next"}), smaller->getRowVector()->childAt(0));
  auto empty = evaluator->evaluate(batch(makeFlatVector<std::string>(std::vector<std::string>{})));
  EXPECT_EQ(empty->numRows(), 0);
  EXPECT_EQ(empty->numColumns(), 1);
  EXPECT_EQ(empty->getRowVector()->childAt(0)->size(), 0);
  auto larger = evaluator->evaluate(batch(makeFlatVector<std::string>(std::vector<std::string>(9, "later "))));
  test::assertEqualVectors(
      makeFlatVector<std::string>(std::vector<std::string>(9, "later")), larger->getRowVector()->childAt(0));
  test::assertEqualVectors(makeNullableFlatVector<std::string>({"data  ", "", "   ", std::nullopt, longValue}), values);
  evaluator.reset();
  input.reset();
  values.reset();
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>({"data", "", "", std::nullopt, longValue}),
      output->getRowVector()->childAt(0));
  test::assertEqualVectors(makeFlatVector<std::string>({"next"}), smaller->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, dictionaryConstantAndNullInputs) {
  auto evaluator = compile(rtrimExpression());
  auto base = makeNullableFlatVector<std::string>({" x ", std::nullopt, "keep"});
  auto dictionary = wrapInDictionary(makeIndices({2, 0, 1, 0, 2}), 5, base);
  auto input = batch(dictionary);
  EXPECT_EQ(evaluator->prepareInput(input), input);
  auto output = evaluator->evaluate(input);
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>({"keep", " x", std::nullopt, " x", "keep"}),
      output->getRowVector()->childAt(0));
  for (vector_size_t index = 0; index < base->size(); ++index) {
    auto constantInput = batch(BaseVector::wrapInConstant(9, index, base));
    EXPECT_EQ(evaluator->prepareInput(constantInput), constantInput);
    auto result = evaluator->evaluate(constantInput);
    const auto expected = index == 1 ? std::vector<std::optional<std::string>>(9, std::nullopt)
                                     : std::vector<std::optional<std::string>>(9, index == 0 ? " x" : "keep");
    test::assertEqualVectors(makeNullableFlatVector<std::string>(expected), result->getRowVector()->childAt(0));
  }
}

TEST_P(VeloxExpressionEvaluatorTest, honorsCallerDictionaryMemoizationPolicy) {
  class CountingIdentityFunction final : public exec::VectorFunction {
   public:
    explicit CountingIdentityFunction(std::shared_ptr<int32_t> calls) : calls_(std::move(calls)) {}

    void apply(
        const SelectivityVector& rows,
        std::vector<VectorPtr>& args,
        const TypePtr& /*outputType*/,
        exec::EvalCtx& context,
        VectorPtr& result) const override {
      ++*calls_;
      context.moveOrCopyResult(args[0], rows, result);
    }

   private:
    const std::shared_ptr<int32_t> calls_;
  };

  const std::string name = "test_scalar_evaluator_counting_identity";
  auto expression = rtrimExpression();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  expression.mutable_extensions(0)->mutable_extension_function()->set_name(name + ":i32");
  expression.mutable_referred_expr(0)
      ->mutable_expression()
      ->mutable_scalar_function()
      ->mutable_output_type()
      ->mutable_i32();
  auto base = makeFlatVector<int32_t>(128, [](auto row) { return row; });
  auto dictionary = wrapInDictionary(makeIndices(1024, [](auto row) { return row % 128; }), 1024, base);
  ASSERT_EQ(dictionary->encoding(), VectorEncoding::Simple::DICTIONARY);
  for (const bool disableMemoization : {false, true}) {
    SCOPED_TRACE(disableMemoization);
    auto calls = std::make_shared<int32_t>(0);
    ASSERT_TRUE(exec::registerVectorFunction(
        name,
        {exec::FunctionSignatureBuilder().returnType("integer").argumentType("integer").build()},
        std::make_unique<CountingIdentityFunction>(calls)));
    std::unordered_map<std::string, std::string> overrides;
    if (disableMemoization) {
      overrides.emplace(core::QueryConfig::kDebugDisableExpressionWithMemoization, "true");
    }
    auto evaluator = compile(expression, overrides);
    auto prepared = evaluator->prepareInput(batch(dictionary));
    for (int32_t iteration = 0; iteration < 5; ++iteration) {
      SCOPED_TRACE(iteration);
      const auto before = *calls;
      auto output = evaluator->evaluate(prepared);
      test::assertEqualVectors(dictionary, output->getRowVector()->childAt(0));
      if (disableMemoization || GetParam() || iteration < 2) {
        EXPECT_GT(*calls, before);
      } else {
        EXPECT_EQ(*calls, before);
      }
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, preparesSelectiveLazyInputsForReuse) {
  auto expression = rtrimExpression();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_bool_();
  expression.mutable_base_schema()->add_names("other");
  expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_bool_();
  expression.mutable_extensions(0)->mutable_extension_function()->set_name("and:bool_bool");
  auto* function = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
  function->mutable_output_type()->mutable_bool_();
  selectInput(function->add_arguments()->mutable_value(), 1);
  auto selection = expression;
  selection.clear_extensions();
  selectInput(selection.mutable_referred_expr(0)->mutable_expression(), 1);
  for (const bool dictionary : {false, true}) {
    SCOPED_TRACE(dictionary);
    auto values = makeFlatVector<bool>({true, true, false, false, true});
    std::vector<vector_size_t> loadedRows;
    int loads = 0;
    auto lazy = std::make_shared<LazyVector>(
        pool(), BOOLEAN(), values->size(), std::make_unique<test::SimpleVectorLoader>([&, values](RowSet rows) {
          ++loads;
          loadedRows.assign(rows.begin(), rows.end());
          auto loaded = makeNullableFlatVector<bool>(std::vector<std::optional<bool>>(values->size(), std::nullopt));
          for (const auto row : rows) {
            loaded->setNull(row, false);
            loaded->set(row, values->valueAt(row));
          }
          return loaded;
        }));
    VectorPtr column = dictionary ? wrapInDictionary(makeIndices({4, 0, 2, 1}), 4, lazy) : lazy;
    auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
        pool(),
        ROW({"predicate", "lazy"}, {BOOLEAN(), BOOLEAN()}),
        nullptr,
        4,
        std::vector<VectorPtr>{makeFlatVector<bool>({false, true, false, true}), column}));
    auto evaluator = compile(expression);
    auto prepared = evaluator->prepareInput(input);
    EXPECT_NE(prepared, input);
    EXPECT_EQ(evaluator->prepareInput(prepared), prepared);
    EXPECT_EQ(loads, 1);
    const std::vector<vector_size_t> expectedRows =
        dictionary ? std::vector<vector_size_t>{0, 1, 2, 4} : std::vector<vector_size_t>{0, 1, 2, 3};
    EXPECT_EQ(loadedRows, expectedRows);
    if (dictionary) {
      const auto* original = column->asUnchecked<SimpleVector<bool>>();
      EXPECT_TRUE(original->valueAt(0));
      EXPECT_FALSE(original->valueAt(2));
      EXPECT_NO_THROW(column->toString(0));
      DecodedVector decoded(*column);
      EXPECT_TRUE(decoded.valueAt<bool>(0));
      EXPECT_FALSE(decoded.valueAt<bool>(2));
    }
    test::assertEqualVectors(
        makeFlatVector<bool>({false, true, false, dictionary}),
        evaluator->evaluate(prepared)->getRowVector()->childAt(0));
    auto expected = makeFlatVector<bool>({true, true, false, dictionary});
    test::assertEqualVectors(expected, compile(selection)->evaluate(prepared)->getRowVector()->childAt(0));
    test::assertEqualVectors(expected, compile(selection)->evaluate(input)->getRowVector()->childAt(0));
    EXPECT_EQ(loads, 1);
    EXPECT_EQ(lazy->size(), 5);
  }
}

TEST_P(VeloxExpressionEvaluatorTest, lazyLoaderUnionsSharedMaterializedBaseRows) {
  for (const bool overlap : {false, true}) {
    SCOPED_TRACE(overlap);
    const auto type = ROW({"col_0", "col_1"}, {INTEGER(), INTEGER()});
    int32_t loads = 0;
    auto lazy = std::make_shared<LazyVector>(
        pool(), type, 2, std::make_unique<test::SimpleVectorLoader>([&, overlap](RowSet rows) {
          ++loads;
          EXPECT_EQ((std::vector<vector_size_t>(rows.begin(), rows.end())), (std::vector<vector_size_t>{0, 1}));
          auto base = makeFlatVector<int32_t>({7, 9, 11, 13});
          auto first = wrapInDictionary(makeIndices({0, 1}), 2, base);
          auto second = wrapInDictionary(
              makeIndices(overlap ? std::vector<vector_size_t>{1, 2} : std::vector<vector_size_t>{2, 3}), 2, base);
          return makeRowVector({"col_0", "col_1"}, {first, second});
        }));
    auto expression = rtrimExpression();
    expression.clear_extensions();
    selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
    auto* record = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_struct_();
    record->add_types()->mutable_i32();
    record->add_types()->mutable_i32();
    auto evaluator = compile(expression);
    auto input = batch(lazy);
    auto expected = makeRowVector(
        {"col_0", "col_1"},
        {makeFlatVector<int32_t>({7, 9}),
         makeFlatVector<int32_t>(overlap ? std::vector<int32_t>{9, 11} : std::vector<int32_t>{11, 13})});
    const auto prepared = evaluator->prepare(input);
    test::assertEqualVectors(expected, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
    test::assertEqualVectors(expected, evaluator->evaluate(input)->getRowVector()->childAt(0));
    test::assertEqualVectors(expected, evaluator->evaluate(evaluator->prepareInput(input))->getRowVector()->childAt(0));
    EXPECT_EQ(loads, 1);
  }
}

TEST_P(VeloxExpressionEvaluatorTest, independentLazyLoadersShareFullyMaterializedDictionaryBacking) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  expression.mutable_base_schema()->add_names("other");
  expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_i32();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  VectorPtr shared;
  std::vector<int32_t> loadOrder;
  std::vector<VectorPtr> columns;
  for (int32_t column = 0; column < 2; ++column) {
    columns.push_back(std::make_shared<LazyVector>(
        pool(), INTEGER(), 2, std::make_unique<test::SimpleVectorLoader>([&, column](RowSet) {
          loadOrder.push_back(column);
          if (!shared) {
            shared = makeFlatVector<int32_t>({7, 9, 11, 13});
          }
          return wrapInDictionary(makeIndices({column * 2, column * 2 + 1}), 2, shared);
        })));
  }
  auto input = std::make_shared<VeloxColumnarBatch>(makeRowVector({"left", "right"}, columns));
  auto evaluator = compile(expression);
  const auto prepared = evaluator->prepare(input);
  EXPECT_EQ(loadOrder, (std::vector<int32_t>{0, 1}));
  test::assertEqualVectors(makeFlatVector<int32_t>({7, 9}), evaluator->evaluate(prepared)->getRowVector()->childAt(0));
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 1);
  test::assertEqualVectors(
      makeFlatVector<int32_t>({11, 13}), compile(expression)->evaluate(prepared)->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, coupledLazyLoadersFollowDeterministicColumnOrder) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  expression.mutable_base_schema()->add_names("other");
  expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_i32();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto evaluator = compile(expression);
  for (const bool coupledFirst : {false, true}) {
    for (int attempt = 0; attempt < 8; ++attempt) {
      SCOPED_TRACE(coupledFirst);
      SCOPED_TRACE(attempt);
      std::vector<int32_t> loadOrder;
      auto sibling =
          std::make_shared<LazyVector>(pool(), INTEGER(), 2, std::make_unique<test::SimpleVectorLoader>([&](RowSet) {
                                         loadOrder.push_back(1);
                                         return makeFlatVector<int32_t>({11, 13});
                                       }));
      auto coupled =
          std::make_shared<LazyVector>(pool(), INTEGER(), 2, std::make_unique<test::SimpleVectorLoader>([&](RowSet) {
                                         loadOrder.push_back(0);
                                         sibling->loadedVectorShared();
                                         return makeFlatVector<int32_t>({7, 9});
                                       }));
      std::vector<VectorPtr> columns =
          coupledFirst ? std::vector<VectorPtr>{coupled, sibling} : std::vector<VectorPtr>{sibling, coupled};
      auto input = std::make_shared<VeloxColumnarBatch>(makeRowVector({"first", "second"}, columns));
      if (coupledFirst) {
        assertGlutenError([&] { evaluator->prepare(input); }, "Lazy loader eagerly materialized another pending input");
      } else {
        const auto prepared = evaluator->prepare(input);
        test::assertEqualVectors(
            makeFlatVector<int32_t>({11, 13}), evaluator->evaluate(prepared)->getRowVector()->childAt(0));
      }
      EXPECT_EQ(loadOrder, (coupledFirst ? std::vector<int32_t>{0, 1} : std::vector<int32_t>{1, 0}));
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, initializesOriginalConstantLazyWrappersForOrdinaryConsumers) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto evaluator = compile(expression);
  int32_t loads = 0;
  auto lazy = std::make_shared<LazyVector>(
      pool(), INTEGER(), 3, std::make_unique<test::SimpleVectorLoader>([&](RowSet rows) {
        ++loads;
        EXPECT_EQ((std::vector<vector_size_t>(rows.begin(), rows.end())), (std::vector<vector_size_t>{2}));
        return makeNullableFlatVector<int32_t>({std::nullopt, std::nullopt, 17});
      }));
  auto column = std::make_shared<ConstantVector<int32_t>>(pool(), 4, 2, lazy);
  const auto prepared = evaluator->prepare(batch(column));
  EXPECT_EQ(column->valueAt(0), 17);
  EXPECT_EQ(column->valueAt(3), 17);
  EXPECT_NO_THROW(column->toString(0));
  DecodedVector decoded(*column);
  EXPECT_EQ(decoded.valueAt<int32_t>(3), 17);
  test::assertEqualVectors(
      makeFlatVector<int32_t>({17, 17, 17, 17}), evaluator->evaluate(prepared)->getRowVector()->childAt(0));
  EXPECT_EQ(loads, 1);
}

TEST_P(VeloxExpressionEvaluatorTest, initializesWrappersExposedWhileAnotherPendingInputLoads) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  expression.mutable_base_schema()->add_names("other");
  expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_i32();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  for (const bool reverse : {false, true}) {
    SCOPED_TRACE(reverse);
    auto inner =
        std::make_shared<LazyVector>(pool(), INTEGER(), 4, std::make_unique<test::SimpleVectorLoader>([&](RowSet) {
                                       return makeFlatVector<int32_t>({7, 9, 11, 13});
                                     }));
    auto outer =
        std::make_shared<LazyVector>(pool(), INTEGER(), 4, std::make_unique<test::SimpleVectorLoader>([&](RowSet) {
                                       return wrapInDictionary(makeIndices({3, 0, 2, 1}), 4, inner);
                                     }));
    const std::vector<VectorPtr> columns =
        reverse ? std::vector<VectorPtr>{inner, outer} : std::vector<VectorPtr>{outer, inner};
    auto input = std::make_shared<VeloxColumnarBatch>(makeRowVector({"first", "second"}, columns));
    auto evaluator = compile(expression);
    const auto prepared = evaluator->prepare(input);
    const auto& original = outer->loadedVectorShared();
    EXPECT_EQ(original->asUnchecked<SimpleVector<int32_t>>()->valueAt(0), 13);
    EXPECT_NO_THROW(original->toString(0));
    DecodedVector decoded(*original);
    EXPECT_EQ(decoded.valueAt<int32_t>(1), 7);
    test::assertEqualVectors(
        makeFlatVector<int32_t>(reverse ? std::vector<int32_t>{7, 9, 11, 13} : std::vector<int32_t>{13, 7, 11, 9}),
        evaluator->evaluate(prepared)->getRowVector()->childAt(0));
  }
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsUnsafeHiddenWrapperInitializationBeforeLoading) {
  int32_t loads = 0;
  auto lazy =
      std::make_shared<LazyVector>(pool(), INTEGER(), 2, std::make_unique<test::SimpleVectorLoader>([&](RowSet) {
                                     ++loads;
                                     return makeFlatVector<int32_t>({7, 9});
                                   }));
  auto indices = makeIndices({0, 1});
  auto hidden = wrapInDictionary(indices, 2, lazy);
  auto record =
      std::make_shared<RowVector>(pool(), ROW({"col_0"}, {INTEGER()}), nullptr, 1, std::vector<VectorPtr>{hidden});
  record->setNull(0, true);
  auto outer = wrapInDictionary(makeIndices({0}), 1, record);
  indices->asMutable<vector_size_t>()[1] = 1024;
  auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
      pool(), ROW({"wrapped", "alias"}, {record->type(), INTEGER()}), nullptr, 1, std::vector<VectorPtr>{outer, lazy}));
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_struct_()->add_types()->mutable_i32();
  expression.mutable_base_schema()->add_names("other");
  expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_i32();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto evaluator = compile(expression);
  assertGlutenError([&] { evaluator->prepare(input); }, "Input wrapper index is out of range");
  EXPECT_EQ(loads, 0);
  EXPECT_FALSE(lazy->isLoaded());
}

TEST_P(VeloxExpressionEvaluatorTest, multipleInputsBindByOrdinal) {
  auto expression = rtrimExpression();
  expression.mutable_base_schema()->add_names("other");
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_i32();
  expression.mutable_extensions(0)->mutable_extension_function()->set_name("add:i32_i32");
  auto* function = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
  function->mutable_output_type()->mutable_i32();
  selectInput(function->add_arguments()->mutable_value(), 1);
  auto input = std::make_shared<VeloxColumnarBatch>(makeRowVector(
      {"right", "left"}, {makeNullableFlatVector<int32_t>({1, std::nullopt, -3}), makeFlatVector<int32_t>({2, 4, 6})}));
  auto output = compile(expression)->evaluate(input);
  test::assertEqualVectors(makeNullableFlatVector<int32_t>({3, std::nullopt, 3}), output->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, preparesAliasedLazyInputsBeforeLoadingEitherColumn) {
  for (const bool nested : {false, true}) {
    auto expression = rtrimExpression();
    expression.clear_extensions();
    auto* schema = expression.mutable_base_schema();
    schema->add_names("other");
    schema->mutable_struct_()->add_types()->mutable_bool_();
    for (auto& type : *schema->mutable_struct_()->mutable_types()) {
      if (nested) {
        type.mutable_struct_()->add_types()->mutable_bool_();
      } else {
        type.mutable_bool_();
      }
    }
    const auto selectColumn = [&](int32_t index) {
      auto selected = expression;
      auto* value = selected.mutable_referred_expr(0)->mutable_expression();
      selectInput(value, index);
      if (nested) {
        value->mutable_selection()
            ->mutable_direct_reference()
            ->mutable_struct_field()
            ->mutable_child()
            ->mutable_struct_field()
            ->set_field(0);
      }
      return selected;
    };
    for (const bool reverse : {false, true}) {
      SCOPED_TRACE(nested);
      SCOPED_TRACE(reverse);
      auto values = makeFlatVector<bool>({true, true, false, false, true, false});
      std::vector<vector_size_t> loadedRows;
      int loads = 0;
      auto lazy = std::make_shared<LazyVector>(
          pool(), BOOLEAN(), values->size(), std::make_unique<test::SimpleVectorLoader>([&, values](RowSet rows) {
            ++loads;
            loadedRows.assign(rows.begin(), rows.end());
            auto loaded = makeNullableFlatVector<bool>(std::vector<std::optional<bool>>(values->size(), std::nullopt));
            for (const auto row : rows) {
              loaded->setNull(row, false);
              loaded->set(row, values->valueAt(row));
            }
            return loaded;
          }));
      VectorPtr base = lazy;
      if (nested) {
        base = makeRowVector({"col_0"}, {lazy});
      }
      auto dictionary = wrapInDictionary(makeIndices({4, 0, 2, 1}), 4, base);
      dictionary->setNull(2, true);
      std::vector<VectorPtr> columns{base, dictionary};
      if (reverse) {
        std::swap(columns[0], columns[1]);
      }
      auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
          pool(), ROW({"first", "second"}, {base->type(), base->type()}), nullptr, 4, std::move(columns)));
      auto evaluator = compile(selectColumn(0));
      auto prepared = evaluator->prepareInput(input);
      EXPECT_NE(prepared, input);
      EXPECT_EQ(loadedRows, (std::vector<vector_size_t>{0, 1, 2, 3, 4}));
      EXPECT_NO_THROW(dictionary->toString(0));
      DecodedVector decoded(*dictionary);
      if (nested) {
        const auto& originalValues = decoded.base()->asUnchecked<RowVector>()->childAt(0);
        EXPECT_TRUE(originalValues->asUnchecked<SimpleVector<bool>>()->valueAt(decoded.index(0)));
      } else {
        EXPECT_TRUE(dictionary->asUnchecked<SimpleVector<bool>>()->valueAt(0));
      }
      for (int32_t i = 0; i < 2; ++i) {
        const bool wrapped = (i == 0) == reverse;
        auto expected = makeNullableFlatVector<bool>(
            wrapped ? std::vector<std::optional<bool>>{true, true, std::nullopt, true}
                    : std::vector<std::optional<bool>>{true, true, false, false});
        auto reader = compile(selectColumn(i));
        test::assertEqualVectors(expected, reader->evaluate(prepared)->getRowVector()->childAt(0));
        test::assertEqualVectors(expected, reader->evaluate(input)->getRowVector()->childAt(0));
      }
      EXPECT_EQ(evaluator->prepareInput(prepared), prepared);
      EXPECT_EQ(loads, 1);
      EXPECT_EQ(lazy->size(), 6);
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, chainedLazyInputsRejectUnmaterializedLateAliases) {
  enum class Layout { kSingle, kDirectAliasLast, kDirectAliasFirst, kSharedChains, kMaterializedAlias };
  for (const bool nested : {false, true}) {
    for (const auto layout :
         {Layout::kSingle,
          Layout::kDirectAliasLast,
          Layout::kDirectAliasFirst,
          Layout::kSharedChains,
          Layout::kMaterializedAlias}) {
      SCOPED_TRACE(nested);
      SCOPED_TRACE(static_cast<int>(layout));
      const bool directAlias = layout == Layout::kDirectAliasFirst || layout == Layout::kDirectAliasLast;
      auto values = makeFlatVector<bool>({true, true, false, false, true});
      std::vector<vector_size_t> loadedRows;
      int innerLoads = 0;
      int outerLoads = 0;
      int otherLoads = 0;
      auto inner = std::make_shared<LazyVector>(
          pool(), BOOLEAN(), values->size(), std::make_unique<test::SimpleVectorLoader>([&, values](RowSet rows) {
            ++innerLoads;
            loadedRows.assign(rows.begin(), rows.end());
            auto loaded = makeNullableFlatVector<bool>(std::vector<std::optional<bool>>(values->size(), std::nullopt));
            for (const auto row : rows) {
              loaded->setNull(row, false);
              loaded->set(row, values->valueAt(row));
            }
            return loaded;
          }));
      TypePtr outerType = BOOLEAN();
      if (nested) {
        outerType = ROW({"col_0"}, {BOOLEAN()});
      }
      auto outer = std::make_shared<LazyVector>(
          pool(), outerType, 4, std::make_unique<test::SimpleVectorLoader>([&, inner, values](RowSet) -> VectorPtr {
            ++outerLoads;
            VectorPtr source = inner;
            if (layout == Layout::kMaterializedAlias) {
              source = values;
            }
            auto dictionary = wrapInDictionary(makeIndices({4, 0, 2, 1}), 4, source);
            return nested ? makeRowVector({"col_0"}, {dictionary}) : dictionary;
          }));
      std::vector<VectorPtr> columns{outer};
      if (layout == Layout::kMaterializedAlias) {
        columns.push_back(values);
      } else if (layout == Layout::kSharedChains) {
        columns.push_back(std::make_shared<LazyVector>(
            pool(), BOOLEAN(), 4, std::make_unique<test::SimpleVectorLoader>([&, inner](RowSet) {
              ++otherLoads;
              return inner;
            })));
      } else if (directAlias) {
        columns.push_back(inner);
      }
      if (layout == Layout::kDirectAliasFirst) {
        std::swap(columns[0], columns[1]);
      }
      auto expression = rtrimExpression();
      expression.clear_extensions();
      auto* schema = expression.mutable_base_schema();
      schema->clear_names();
      schema->mutable_struct_()->clear_types();
      std::vector<TypePtr> types;
      std::vector<std::string> names;
      for (size_t i = 0; i < columns.size(); ++i) {
        const auto name = "source_" + std::to_string(i);
        names.push_back(name);
        types.push_back(columns[i]->type());
        schema->add_names(name);
        auto* type = schema->mutable_struct_()->add_types();
        if (nested && columns[i] == outer) {
          type->mutable_struct_()->add_types()->mutable_bool_();
        } else {
          type->mutable_bool_();
        }
      }
      auto* selected = expression.mutable_referred_expr(0)->mutable_expression();
      selectInput(selected, layout == Layout::kDirectAliasFirst ? 1 : 0);
      if (nested) {
        selected->mutable_selection()
            ->mutable_direct_reference()
            ->mutable_struct_field()
            ->mutable_child()
            ->mutable_struct_field()
            ->set_field(0);
      }
      auto input = std::make_shared<VeloxColumnarBatch>(
          std::make_shared<RowVector>(pool(), ROW(std::move(names), std::move(types)), nullptr, 4, std::move(columns)));
      auto evaluator = compile(expression);
      if (!directAlias) {
        auto prepared = evaluator->prepareInput(input);
        std::vector<vector_size_t> expectedRows;
        if (layout == Layout::kSingle) {
          expectedRows = {0, 1, 2, 4};
        } else if (layout == Layout::kSharedChains) {
          expectedRows = {0, 1, 2, 3, 4};
        }
        EXPECT_EQ(loadedRows, expectedRows);
        auto expected = makeFlatVector<bool>({true, true, false, true});
        auto physical = outer->loadedVectorShared();
        if (nested) {
          physical = physical->asUnchecked<RowVector>()->childAt(0);
        }
        test::assertEqualVectors(expected, physical);
        test::assertEqualVectors(expected, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
        EXPECT_EQ(evaluator->prepareInput(prepared), prepared);
        if (layout == Layout::kSharedChains || layout == Layout::kMaterializedAlias) {
          auto other = expression;
          auto* value = other.mutable_referred_expr(0)->mutable_expression();
          value->Clear();
          selectInput(value, 1);
          test::assertEqualVectors(
              makeFlatVector<bool>({true, true, false, false}),
              compile(other)->evaluate(prepared)->getRowVector()->childAt(0));
        }
      } else {
        assertGlutenError(
            [&] { evaluator->prepareInput(input); }, "Lazy loader exposed an alias to rows that were not materialized");
        EXPECT_EQ(loadedRows, (std::vector<vector_size_t>{0, 1, 2, 3}));
      }
      EXPECT_EQ(innerLoads, layout == Layout::kMaterializedAlias ? 0 : 1);
      EXPECT_EQ(outerLoads, 1);
      EXPECT_EQ(otherLoads, layout == Layout::kSharedChains ? 1 : 0);
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, nestedNamesAreNormalizedWithoutMutatingSharedInputs) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  auto* type = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
  type->mutable_struct_()->add_types()->mutable_struct_()->add_types()->mutable_string();
  auto* value = expression.mutable_referred_expr(0)->mutable_expression();
  selectInput(value, 0);
  const auto expectedType = ROW({"col_0"}, {ROW({"col_0"}, {VARCHAR()})});
  std::shared_ptr<VeloxColumnarBatch> output;
  {
    auto strings = makeNullableFlatVector<std::string>({std::string(64, 'x'), std::nullopt, ""});
    auto inner = makeRowVector({"text"}, {strings});
    inner->setNull(2, true);
    auto outer = makeRowVector({"payload"}, {inner});
    auto input = batch(outer);
    auto originalType = outer->type();
    auto originalInnerType = inner->type();
    auto evaluator = compile(expression);
    auto prepared = evaluator->prepareInput(input);
    EXPECT_NE(prepared, input);
    EXPECT_EQ(evaluator->prepareInput(prepared), prepared);
    EXPECT_EQ(*prepared->getRowVector()->childAt(0)->type(), *expectedType);
    output = evaluator->evaluate(prepared);
    EXPECT_EQ(*output->getRowVector()->childAt(0)->type(), *expectedType);
    test::assertEqualVectors(output->getRowVector(), evaluator->evaluate(input)->getRowVector());
    EXPECT_EQ(outer->type(), originalType);
    EXPECT_EQ(inner->type(), originalInnerType);
    test::assertEqualVectors(outer, output->getRowVector()->childAt(0));
    auto next = evaluator->evaluate(
        batch(makeRowVector({"other"}, {makeRowVector({"renamed"}, {makeFlatVector<std::string>({"next"})})})));
    EXPECT_EQ(next->numRows(), 1);
    EXPECT_EQ(*next->getRowVector()->childAt(0)->type(), *expectedType);
    test::assertEqualVectors(
        makeRowVector({"col_0"}, {makeRowVector({"col_0"}, {makeFlatVector<std::string>({"next"})})}),
        next->getRowVector()->childAt(0));
    auto empty = batch(makeRowVector({"other"}, {makeRowVector({"renamed"}, {makeFlatVector<std::string>(0)})}));
    EXPECT_EQ(evaluator->prepareInput(empty), empty);
    auto emptyOutput = evaluator->evaluate(empty);
    EXPECT_EQ(emptyOutput->numRows(), 0);
    EXPECT_EQ(*emptyOutput->getRowVector()->childAt(0)->type(), *expectedType);
  }
  auto expectedInner =
      makeRowVector({"text"}, {makeNullableFlatVector<std::string>({std::string(64, 'x'), std::nullopt, ""})});
  expectedInner->setNull(2, true);
  test::assertEqualVectors(makeRowVector({"payload"}, {expectedInner}), output->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, preparesEncodedNestedInputsOnceForLogicalRows) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()
      ->mutable_struct_()
      ->mutable_types(0)
      ->mutable_struct_()
      ->add_types()
      ->mutable_string();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto evaluator = compile(expression);
  auto values = makeRowVector({"original"}, {makeNullableFlatVector<std::string>({"a", std::nullopt, "c"})});
  const std::vector<VectorPtr> columns{
      wrapInDictionary(makeIndices({2, 0, 1}), 3, values),
      BaseVector::wrapInConstant(3, 1, values),
      std::make_shared<LazyVector>(
          pool(), values->type(), 3, std::make_unique<test::SimpleVectorLoader>([values](RowSet) { return values; }))};
  const std::vector<std::vector<std::optional<std::string>>> expected{
      {"c", "a"}, {std::nullopt, std::nullopt}, {"a", std::nullopt}};
  const auto expectedType = ROW({"col_0"}, {VARCHAR()});
  for (size_t i = 0; i < columns.size(); ++i) {
    SCOPED_TRACE(i);
    auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
        pool(), ROW({"source"}, {values->type()}), nullptr, 2, std::vector<VectorPtr>{columns[i]}));
    auto prepared = evaluator->prepareInput(input);
    EXPECT_EQ(evaluator->prepareInput(prepared), prepared);
    EXPECT_EQ(prepared->numRows(), 2);
    EXPECT_EQ(prepared->getRowVector()->childAt(0)->size(), 2);
    EXPECT_EQ(*prepared->getRowVector()->childAt(0)->type(), *expectedType);
    auto expectedValues = makeRowVector({"col_0"}, {makeNullableFlatVector<std::string>(expected[i])});
    test::assertEqualVectors(expectedValues, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
    test::assertEqualVectors(expectedValues, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
    EXPECT_EQ(columns[i]->size(), 3);
    EXPECT_EQ(columns[i]->type(), values->type());
  }
}

TEST_P(VeloxExpressionEvaluatorTest, lazyInputsAndOutputsSurviveInputRelease) {
  for (const bool passThrough : {false, true}) {
    SCOPED_TRACE(passThrough);
    const std::string longValue(64, 'x');
    std::shared_ptr<VeloxColumnarBatch> output;
    {
      auto expression = rtrimExpression();
      if (passThrough) {
        expression.clear_extensions();
        selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
      }
      auto values = makeNullableFlatVector<std::string>({"tail  ", std::nullopt, longValue});
      auto lazy = std::make_shared<LazyVector>(
          pool(), values->type(), values->size(), std::make_unique<test::SimpleVectorLoader>([values](RowSet) {
            return values;
          }));
      auto input = batch(lazy);
      auto evaluator = compile(expression);
      EXPECT_NE(evaluator->prepareInput(input), input);
      output = evaluator->evaluate(input);
    }
    test::assertEqualVectors(
        makeNullableFlatVector<std::string>({passThrough ? "tail  " : "tail", std::nullopt, longValue}),
        output->getRowVector()->childAt(0));
  }
}

TEST_P(VeloxExpressionEvaluatorTest, constantExpressionWithNoInputColumns) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->clear_names();
  expression.mutable_base_schema()->mutable_struct_()->clear_types();
  expression.mutable_referred_expr(0)->mutable_expression()->mutable_literal()->set_string(std::string(64, 'c'));
  auto evaluator = compile(expression);
  auto input = [&](vector_size_t size) {
    return std::make_shared<VeloxColumnarBatch>(
        std::make_shared<RowVector>(pool(), ROW({}, {}), nullptr, size, std::vector<VectorPtr>{}));
  };
  auto first = evaluator->evaluate(input(3));
  auto second = evaluator->evaluate(input(1));
  auto empty = evaluator->evaluate(input(0));
  evaluator.reset();
  test::assertEqualVectors(
      makeFlatVector<std::string>(std::vector<std::string>(3, std::string(64, 'c'))),
      first->getRowVector()->childAt(0));
  test::assertEqualVectors(makeFlatVector<std::string>({std::string(64, 'c')}), second->getRowVector()->childAt(0));
  EXPECT_EQ(empty->numRows(), 0);
  EXPECT_EQ(empty->getRowVector()->childAt(0)->size(), 0);
}

TEST_P(VeloxExpressionEvaluatorTest, evaluatesWellFormedCompoundLiterals) {
  auto input = batch(makeFlatVector<std::string>({"unused"}));
  const auto assertLiteral = [&](const ::substrait::Expression::Literal& literal, const VectorPtr& expected) {
    auto output = compile(literalExpression(literal))->evaluate(input);
    test::assertEqualVectors(expected, output->getRowVector()->childAt(0));
  };
  ::substrait::Expression::Literal arrays;
  arrays.mutable_list()->add_values()->mutable_empty_list()->mutable_type()->mutable_i32();
  arrays.mutable_list()->add_values()->mutable_list()->add_values()->set_i32(7);
  arrays.mutable_list()->add_values()->mutable_null()->mutable_list()->mutable_type()->mutable_i32();
  auto expectedArrays = makeNestedArrayVectorFromJson<int32_t>({"[[],[7],null]"});
  assertLiteral(arrays, expectedArrays);

  ::substrait::Expression::Literal record;
  auto* fields = record.mutable_struct_();
  fields->add_names("arrays");
  fields->add_fields()->CopyFrom(arrays);
  fields->add_names("lookup");
  auto* lookup = fields->add_fields()->mutable_map();
  for (const int32_t key : {1, 3}) {
    auto* entry = lookup->add_key_values();
    entry->mutable_key()->set_i32(key);
    entry->mutable_value()->set_i32(key + 1);
  }
  assertLiteral(
      record,
      makeRowVector({"arrays", "lookup"}, {expectedArrays, makeMapVectorFromJson<int32_t, int32_t>({"{1:2,3:4}"})}));

  ::substrait::Expression::Literal empty;
  empty.mutable_empty_list()->mutable_type()->mutable_i32();
  assertLiteral(empty, makeArrayVectorFromJson<int32_t>({"[]"}));
  empty.mutable_empty_map()->mutable_key()->mutable_i32();
  empty.mutable_empty_map()->mutable_value()->mutable_i32();
  assertLiteral(empty, makeMapVectorFromJson<int32_t, int32_t>({"{}"}));

  for (const bool nullFirst : {false, true}) {
    ::substrait::Expression::Literal nullable;
    auto* first = nullable.mutable_list()->add_values();
    auto* second = nullable.mutable_list()->add_values();
    (nullFirst ? first : second)
        ->mutable_null()
        ->mutable_i32()
        ->set_nullability(::substrait::Type_Nullability_NULLABILITY_NULLABLE);
    (nullFirst ? second : first)->set_i32(7);
    assertLiteral(nullable, makeArrayVectorFromJson<int32_t>({nullFirst ? "[null,7]" : "[7,null]"}));
  }
  ::substrait::Expression::Literal nullableMap;
  auto* entry = nullableMap.mutable_map()->add_key_values();
  entry->mutable_key()->set_i32(1);
  entry->mutable_value()->mutable_null()->mutable_i32();
  entry = nullableMap.mutable_map()->add_key_values();
  entry->mutable_key()->set_i32(2);
  entry->mutable_value()->set_i32(7);
  assertLiteral(nullableMap, makeMapVectorFromJson<int32_t, int32_t>({"{1:null,2:7}"}));
}

TEST_P(VeloxExpressionEvaluatorTest, evaluatesNullableMapsAndEmptyCollectionsInStructs) {
  using Literal = ::substrait::Expression::Literal;
  auto input = batch(makeFlatVector<std::string>({"unused"}));
  auto maps = makeMapVectorFromJson<int32_t, int32_t>({"{1:7}", "null"});
  for (const bool nullFirst : {false, true}) {
    Literal nullable;
    auto* first = nullable.mutable_list()->add_values();
    auto* second = nullable.mutable_list()->add_values();
    auto* type = (nullFirst ? first : second)->mutable_null()->mutable_map();
    type->mutable_key()->mutable_i32();
    type->mutable_value()->mutable_i32();
    auto* entry = (nullFirst ? second : first)->mutable_map()->add_key_values();
    entry->mutable_key()->set_i32(1);
    entry->mutable_value()->set_i32(7);
    auto elements = nullFirst ? makeMapVectorFromJson<int32_t, int32_t>({"null", "{1:7}"}) : maps;
    test::assertEqualVectors(
        makeArrayVector({0}, elements),
        compile(literalExpression(nullable))->evaluate(input)->getRowVector()->childAt(0));
  }
  Literal record;
  auto* fields = record.mutable_struct_();
  fields->add_names("empty_list");
  fields->add_fields()->mutable_empty_list()->mutable_type()->mutable_i32();
  fields->add_names("empty_map");
  auto* map = fields->add_fields()->mutable_empty_map();
  map->mutable_key()->mutable_i32();
  map->mutable_value()->mutable_i32();
  fields->add_names("empty_struct");
  fields->add_fields()->mutable_struct_();
  auto emptyRow = std::make_shared<RowVector>(pool(), ROW({}, {}), nullptr, 1, std::vector<VectorPtr>{});
  auto expected = makeRowVector(
      {"empty_list", "empty_map", "empty_struct"},
      {makeArrayVectorFromJson<int32_t>({"[]"}), makeMapVectorFromJson<int32_t, int32_t>({"{}"}), emptyRow});
  test::assertEqualVectors(expected, compile(literalExpression(record))->evaluate(input)->getRowVector()->childAt(0));
  Literal empty;
  empty.mutable_struct_();
  test::assertEqualVectors(emptyRow, compile(literalExpression(empty))->evaluate(input)->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsIntervalLiteralsBeforeConversion) {
  for (const int32_t sign : {-1, 0, 1}) {
    ::substrait::Expression::Literal literal;
    auto* yearMonth = literal.mutable_interval_year_to_month();
    yearMonth->set_years(sign);
    yearMonth->set_months(2 * sign);
    assertRejectedLiteral(literal, "Interval literals are not supported");
    auto* dayTime = literal.mutable_interval_day_to_second();
    dayTime->set_days(sign);
    dayTime->set_seconds(2 * sign);
    dayTime->set_microseconds(3 * sign);
    assertRejectedLiteral(literal, "Interval literals are not supported");
  }
}

TEST_P(VeloxExpressionEvaluatorTest, truncatedInputChildrenDoNotExpandOutput) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto child = makeFlatVector<std::string>({"a", "b", "not in batch"});
  auto input = std::make_shared<VeloxColumnarBatch>(
      std::make_shared<RowVector>(pool(), ROW({"source"}, {VARCHAR()}), nullptr, 2, std::vector<VectorPtr>{child}));
  auto output = compile(expression)->evaluate(input);
  EXPECT_EQ(output->numRows(), 2);
  test::assertEqualVectors(makeFlatVector<std::string>({"a", "b"}), output->getRowVector()->childAt(0));
  EXPECT_EQ(child->size(), 3);

  auto* cast = expression.mutable_referred_expr(0)->mutable_expression()->mutable_cast();
  cast->mutable_type()->mutable_i32();
  cast->set_failure_behavior(::substrait::Expression::Cast::FAILURE_BEHAVIOR_THROW_EXCEPTION);
  selectInput(cast->mutable_input(), 0);
  auto dictionary =
      wrapInDictionary(makeIndices({1, 0, 2}), 3, makeFlatVector<std::string>({"7", "21", "outside logical batch"}));
  auto truncated = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
      pool(), ROW({"source"}, {VARCHAR()}), nullptr, 2, std::vector<VectorPtr>{dictionary}));
  test::assertEqualVectors(
      makeFlatVector<int32_t>({21, 7}), compile(expression)->evaluate(truncated)->getRowVector()->childAt(0));
  EXPECT_EQ(dictionary->size(), 3);
}

TEST_P(VeloxExpressionEvaluatorTest, propagatesEvaluationFailures) {
  auto expression = rtrimExpression();
  expression.mutable_extensions(0)->mutable_extension_function()->set_name("add:i32_i32");
  auto* cast = expression.mutable_referred_expr(0)->mutable_expression()->mutable_cast();
  cast->mutable_type()->mutable_i32();
  cast->set_failure_behavior(::substrait::Expression::Cast::FAILURE_BEHAVIOR_THROW_EXCEPTION);
  selectInput(cast->mutable_input(), 0);
  const auto repeatedCast = expression.referred_expr(0).expression();
  auto* function = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
  function->set_function_reference(1);
  function->mutable_output_type()->mutable_i32();
  function->add_arguments()->mutable_value()->CopyFrom(repeatedCast);
  function->add_arguments()->mutable_value()->CopyFrom(repeatedCast);
  auto evaluator = compile(expression);
  VELOX_ASSERT_THROW(evaluator->evaluate(batch(makeFlatVector<std::string>({"7", "not a number"}))), "cast");
  test::assertEqualVectors(
      makeFlatVector<int32_t>({42, -2}),
      evaluator->evaluate(batch(makeFlatVector<std::string>({"21", "-1"})))->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, tryCastUsesSparkSemantics) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  auto* cast = expression.mutable_referred_expr(0)->mutable_expression()->mutable_cast();
  cast->mutable_type()->mutable_i32();
  cast->set_failure_behavior(::substrait::Expression::Cast::FAILURE_BEHAVIOR_RETURN_NULL);
  selectInput(cast->mutable_input(), 0);
  auto output =
      compile(expression)->evaluate(batch(makeNullableFlatVector<std::string>({" 42 ", "invalid", std::nullopt})));
  test::assertEqualVectors(
      makeNullableFlatVector<int32_t>({42, std::nullopt, std::nullopt}), output->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, evaluatesConditionalAndMembershipExpressions) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  auto* conditional = expression.mutable_referred_expr(0)->mutable_expression()->mutable_if_then();
  auto* branch = conditional->add_ifs();
  auto* membership = branch->mutable_if_()->mutable_singular_or_list();
  selectInput(membership->mutable_value(), 0);
  membership->add_options()->mutable_literal()->set_i32(1);
  membership->add_options()->mutable_literal()->set_i32(3);
  branch->mutable_then()->mutable_literal()->set_string("member");
  conditional->mutable_else_()->mutable_literal()->set_string("other");
  auto input = batch(makeNullableFlatVector<int32_t>({1, 2, std::nullopt, 3}));
  test::assertEqualVectors(
      makeFlatVector<std::string>({"member", "other", "other", "member"}),
      compile(expression)->evaluate(input)->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, membershipDecimalOptionsRequireConsistentTypes) {
  for (const int32_t precision : {10, 30}) {
    auto expression = rtrimExpression();
    expression.clear_extensions();
    auto* inputType = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_decimal();
    inputType->set_precision(precision);
    inputType->set_scale(2);
    auto* membership = expression.mutable_referred_expr(0)->mutable_expression()->mutable_singular_or_list();
    selectInput(membership->mutable_value(), 0);
    auto* first = membership->add_options()->mutable_literal()->mutable_decimal();
    first->set_precision(precision);
    first->set_scale(2);
    std::string bytes(16, '\0');
    bytes[0] = 101;
    first->set_value(bytes);
    auto second = membership->options(0);
    bytes[0] = 100;
    second.mutable_literal()->mutable_decimal()->set_value(bytes);
    second.mutable_literal()->mutable_decimal()->set_scale(3);
    membership->add_options()->CopyFrom(second);
    for (const bool reverse : {false, true}) {
      if (reverse) {
        membership->mutable_options()->SwapElements(0, 1);
      }
      assertGlutenError([&] { compile(expression); }, "Membership options must have consistent types");
    }
    membership->mutable_options(0)->mutable_literal()->mutable_decimal()->set_scale(2);
    auto* nullType = membership->add_options()->mutable_literal()->mutable_null()->mutable_decimal();
    nullType->set_precision(precision);
    nullType->set_scale(2);
    VectorPtr values;
    if (precision == 10) {
      values = makeNullableFlatVector<int64_t>({100, 101, 102, std::nullopt}, DECIMAL(precision, 2));
    } else {
      values = makeNullableFlatVector<int128_t>({100, 101, 102, std::nullopt}, DECIMAL(precision, 2));
    }
    test::assertEqualVectors(
        makeNullableFlatVector<bool>({true, true, std::nullopt, std::nullopt}),
        compile(expression)->evaluate(batch(values))->getRowVector()->childAt(0));
  }
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsMalformedMembershipOptions) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  auto* membership = expression.mutable_referred_expr(0)->mutable_expression()->mutable_singular_or_list();
  membership->mutable_value()->mutable_literal()->set_i32(1);
  assertGlutenError([&] { compile(expression); }, "Membership requires at least one literal option");
  selectInput(membership->add_options(), 0);
  assertGlutenError([&] { compile(expression); }, "Membership options must be literals");
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsVectorBackedMembershipOptions) {
  using Literal = ::substrait::Expression::Literal;
  const auto assertRejected = [&](const Literal& literal, const ::substrait::Type& type) {
    for (const bool nullFirst : {false, true}) {
      SCOPED_TRACE(literal.DebugString());
      SCOPED_TRACE(nullFirst);
      auto expression = literalExpression(literal);
      auto* membership = expression.mutable_referred_expr(0)->mutable_expression()->mutable_singular_or_list();
      membership->mutable_value()->mutable_literal()->CopyFrom(literal);
      auto* first = membership->add_options()->mutable_literal();
      auto* second = membership->add_options()->mutable_literal();
      (nullFirst ? first : second)->mutable_null()->CopyFrom(type);
      (nullFirst ? second : first)->CopyFrom(literal);
      assertGlutenError([&] { compile(expression); }, "Non-null complex membership options are not supported");
      membership->clear_options();
      membership->add_options()->mutable_literal()->CopyFrom(literal);
      assertGlutenError([&] { compile(expression); }, "Non-null complex membership options are not supported");
    }
  };

  ::substrait::Type listType;
  listType.mutable_list()->mutable_type()->mutable_i32();
  Literal list;
  list.mutable_list()->add_values()->set_i32(1);
  assertRejected(list, listType);
  Literal emptyList;
  emptyList.mutable_empty_list()->mutable_type()->mutable_i32();
  assertRejected(emptyList, listType);

  ::substrait::Type mapType;
  mapType.mutable_map()->mutable_key()->mutable_i32();
  mapType.mutable_map()->mutable_value()->mutable_i32();
  Literal map;
  auto* entry = map.mutable_map()->add_key_values();
  entry->mutable_key()->set_i32(1);
  entry->mutable_value()->set_i32(2);
  assertRejected(map, mapType);
  Literal emptyMap;
  emptyMap.mutable_empty_map()->mutable_key()->mutable_i32();
  emptyMap.mutable_empty_map()->mutable_value()->mutable_i32();
  assertRejected(emptyMap, mapType);

  ::substrait::Type rowType;
  rowType.mutable_struct_()->add_types()->mutable_i32();
  Literal row;
  row.mutable_struct_()->add_names("field");
  row.mutable_struct_()->add_fields()->set_i32(1);
  assertRejected(row, rowType);
  Literal emptyRow;
  emptyRow.mutable_struct_();
  ::substrait::Type emptyRowType;
  emptyRowType.mutable_struct_();
  assertRejected(emptyRow, emptyRowType);
}

TEST_P(VeloxExpressionEvaluatorTest, evaluatesWellFormedLambdaExpressions) {
  auto values = makeArrayVectorFromJson<int32_t>({"[1,2]", "[]", "[3]"});
  auto output = compile(identityTransformExpression())->evaluate(batch(values));
  test::assertEqualVectors(values, output->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, lambdaParametersDoNotShadowOuterColumns) {
  auto values = makeArrayVectorFromJson<int32_t>({"[1,2]", "[]", "[3]"});
  auto input = std::make_shared<VeloxColumnarBatch>(
      makeRowVector({"input_1", "input_0"}, {values, makeFlatVector<int32_t>({10, 20, 30})}));
  auto captured = makeArrayVectorFromJson<int32_t>({"[10,10]", "[]", "[30]"});
  for (const auto* name : {"input_0", "input_1", "input_1_"}) {
    SCOPED_TRACE(name);
    for (const bool captureOuterColumn : {false, true}) {
      SCOPED_TRACE(captureOuterColumn);
      auto expression = identityTransformExpression();
      expression.mutable_base_schema()->add_names("captured");
      expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_i32();
      auto* lambda = expression.mutable_referred_expr(0)
                         ->mutable_expression()
                         ->mutable_scalar_function()
                         ->mutable_arguments(1)
                         ->mutable_value()
                         ->mutable_scalar_function();
      auto* parameter = lambda->mutable_arguments(1)->mutable_value()->mutable_scalar_function();
      parameter->mutable_arguments(0)->mutable_value()->mutable_literal()->set_string(name);
      auto* body = lambda->mutable_arguments(0)->mutable_value();
      if (captureOuterColumn) {
        selectInput(body, 1);
      } else {
        body->mutable_scalar_function()->CopyFrom(*parameter);
      }
      auto output = compile(expression)->evaluate(input);
      test::assertEqualVectors(captureOuterColumn ? captured : values, output->getRowVector()->childAt(0));
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, avoidsNestedLambdaBindingNameCollisions) {
  auto expression = identityTransformExpression();
  expression.mutable_base_schema()->add_names("captured");
  expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_i32();
  auto* transform = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
  auto* lambda = transform->mutable_arguments(1)->mutable_value()->mutable_scalar_function();
  lambda->mutable_arguments(1)
      ->mutable_value()
      ->mutable_scalar_function()
      ->mutable_arguments(0)
      ->mutable_value()
      ->mutable_literal()
      ->set_string("input_1_");
  selectInput(lambda->mutable_arguments(0)->mutable_value(), 1);
  const auto inner = expression.referred_expr(0).expression();

  auto* mapping = expression.add_extensions()->mutable_extension_function();
  mapping->set_function_anchor(4);
  mapping->set_name("lambdafunction:list_i32");
  lambda->set_function_reference(4);
  lambda->mutable_output_type()->CopyFrom(transform->output_type());
  transform->mutable_output_type()->mutable_list()->mutable_type()->CopyFrom(lambda->output_type());
  lambda->mutable_arguments(1)
      ->mutable_value()
      ->mutable_scalar_function()
      ->mutable_arguments(0)
      ->mutable_value()
      ->mutable_literal()
      ->set_string("input_1");
  lambda->mutable_arguments(0)->mutable_value()->CopyFrom(inner);
  auto input = std::make_shared<VeloxColumnarBatch>(makeRowVector(
      {"values", "captured"},
      {makeArrayVectorFromJson<int32_t>({"[1,2]", "[]", "[3]"}), makeFlatVector<int32_t>({10, 20, 30})}));
  auto output = compile(expression)->evaluate(input);
  test::assertEqualVectors(
      makeNestedArrayVectorFromJson<int32_t>({"[[10,10],[10,10]]", "[]", "[[30]]"}),
      output->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, nestedReferencesBindByOrdinal) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  auto* nestedType = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_struct_();
  nestedType->add_types()->mutable_i32();
  nestedType->add_types()->mutable_string();
  auto* selection = expression.mutable_referred_expr(0)->mutable_expression();
  selectInput(selection, 0);
  selection->mutable_selection()
      ->mutable_direct_reference()
      ->mutable_struct_field()
      ->mutable_child()
      ->mutable_struct_field()
      ->set_field(1);
  auto input = batch(makeRowVector(
      {"ignored", "value"},
      {makeFlatVector<int32_t>({1, 2}), makeNullableFlatVector<std::string>({"selected", std::nullopt})}));
  test::assertEqualVectors(
      makeNullableFlatVector<std::string>({"selected", std::nullopt}),
      compile(expression)->evaluate(input)->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsInvalidInputs) {
  auto evaluator = compile(rtrimExpression());
  assertGlutenError([&] { evaluator->evaluate(nullptr); }, "Input columnar batch must not be null");
  assertGlutenError([&] { evaluator->prepareInput(nullptr); }, "Input columnar batch must not be null");
  assertGlutenError([&] { evaluator->evaluate(createZeroColumnBatch(1)); }, "native Velox batch");
  assertGlutenError([&] { evaluator->evaluate(batch(makeFlatVector<int32_t>({1}))); }, "schema mismatch");
  auto nullRow = makeRowVector({makeFlatVector<std::string>({"value"})});
  nullRow->setNull(0, true);
  nullRow->setNullCount(0);
  assertGlutenError([&] { evaluator->evaluate(std::make_shared<VeloxColumnarBatch>(nullRow)); }, "Top-level null rows");
  nullRow->setNull(0, false);
  test::assertEqualVectors(
      makeFlatVector<std::string>({"value"}),
      evaluator->evaluate(std::make_shared<VeloxColumnarBatch>(nullRow))->getRowVector()->childAt(0));
  auto changed = batch(makeFlatVector<std::string>({"value", "other"}));
  changed->getRowVector()->resize(1);
  assertGlutenError([&] { evaluator->evaluate(changed); }, "row count mismatch");
  auto missing =
      std::make_shared<RowVector>(pool(), ROW({"source"}, {VARCHAR()}), nullptr, 1, std::vector<VectorPtr>{});
  assertGlutenError(
      [&] { evaluator->evaluate(std::make_shared<VeloxColumnarBatch>(missing)); }, "column count mismatch");
  auto extra = batch(makeFlatVector<std::string>({"value"}));
  extra->getRowVector()->children().push_back(makeFlatVector<std::string>({"extra"}));
  assertGlutenError([&] { evaluator->evaluate(extra); }, "column count mismatch");
  for (const auto& column :
       {VectorPtr{}, VectorPtr{makeFlatVector<int32_t>({1})}, VectorPtr{makeFlatVector<std::string>(0)}}) {
    auto invalid = batch(makeFlatVector<std::string>({"value"}));
    invalid->getRowVector()->childAt(0) = column;
    const auto message = !column ? "Input column 0 must not be null"
        : column->size() == 0    ? "Input column 0 contains too few rows"
                                 : "Input column 0 type mismatch";
    assertGlutenError([&] { evaluator->evaluate(invalid); }, message);
  }
#ifdef GLUTEN_ENABLE_GPU
  auto wrongCount = std::make_shared<VeloxColumnarBatch>(makeRowVector({makeFlatVector<std::string>({"value"})}), 2);
  assertGlutenError([&] { evaluator->evaluate(wrongCount); }, "column count mismatch");
#endif
  test::assertEqualVectors(
      makeFlatVector<std::string>({"after"}),
      evaluator->evaluate(batch(makeFlatVector<std::string>({"after  "})))->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsInvalidConstructorArguments) {
  const auto bytes = rtrimExpression().SerializeAsString();
  const auto* data = reinterpret_cast<const uint8_t*>(bytes.data());
  const auto size = static_cast<int32_t>(bytes.size());
  auto context = core::QueryCtx::create();
  assertGlutenError([&] { VeloxExpressionEvaluator(nullptr, context, data, size); }, "memory pool must not be null");
  assertGlutenError(
      [&] { VeloxExpressionEvaluator(rootPool_, context, data, size); }, "memory pool must be a leaf pool");
  assertGlutenError([&] { VeloxExpressionEvaluator(pool_, nullptr, data, size); }, "query context must not be null");
  for (const auto invalidSize : {0, -1}) {
    assertGlutenError(
        [&] { VeloxExpressionEvaluator(pool_, context, data, invalidSize); }, "ExtendedExpression must not be empty");
  }
  assertGlutenError(
      [&] { VeloxExpressionEvaluator(pool_, context, nullptr, size); }, "ExtendedExpression must not be empty");
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsInvalidEnvelope) {
  auto invalid = rtrimExpression();
  invalid.clear_base_schema();
  assertGlutenError([&] { compile(invalid); }, "requires base_schema");
  invalid = rtrimExpression();
  invalid.mutable_base_schema()->clear_struct_();
  assertGlutenError([&] { compile(invalid); }, "requires base_schema");
  invalid = rtrimExpression();
  invalid.clear_referred_expr();
  assertGlutenError([&] { compile(invalid); }, "Expected exactly one referred scalar expression, got 0");
  invalid = rtrimExpression();
  invalid.add_referred_expr()->CopyFrom(invalid.referred_expr(0));
  assertGlutenError([&] { compile(invalid); }, "Expected exactly one referred scalar expression, got 2");
  invalid = rtrimExpression();
  invalid.mutable_referred_expr(0)->set_output_names(0, "");
  assertGlutenError([&] { compile(invalid); }, "Output name must not be empty");
  invalid = rtrimExpression();
  invalid.mutable_referred_expr(0)->clear_output_names();
  assertGlutenError([&] { compile(invalid); }, "Expected exactly one top-level output name");
  invalid = rtrimExpression();
  invalid.clear_extensions();
  invalid.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_struct_()->add_types()->mutable_string();
  selectInput(invalid.mutable_referred_expr(0)->mutable_expression(), 0);
  invalid.mutable_referred_expr(0)->add_output_names("nested");
  assertGlutenError([&] { compile(invalid); }, "depth-first nested output names are not supported");
  invalid = rtrimExpression();
  invalid.mutable_referred_expr(0)->mutable_measure();
  assertGlutenError([&] { compile(invalid); }, "Aggregate measures are not supported");
  invalid = rtrimExpression();
  invalid.mutable_advanced_extensions()->mutable_enhancement()->set_type_url("unsupported");
  assertGlutenError([&] { compile(invalid); }, "enhancements are not supported");
  const uint8_t bytes[]{0x80};
  assertGlutenError(
      [&] { VeloxExpressionEvaluator(pool_, core::QueryCtx::create(), bytes, 1); },
      "Invalid ExtendedExpression protobuf");
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsInvalidFunctionExtensions) {
  auto invalid = rtrimExpression();
  invalid.add_extensions()->CopyFrom(invalid.extensions(0));
  assertGlutenError([&] { compile(invalid); }, "Duplicate function extension anchor: 1");
  invalid = rtrimExpression();
  invalid.mutable_extensions(0)->mutable_extension_type();
  assertGlutenError([&] { compile(invalid); }, "Only scalar function extensions are supported");
  invalid = rtrimExpression();
  invalid.mutable_extensions(0)->mutable_extension_function()->clear_name();
  assertGlutenError([&] { compile(invalid); }, "Function extension name must not be empty for anchor 1");
  invalid = rtrimExpression();
  invalid.mutable_extensions(0)->mutable_extension_function()->set_name("missing_function:str");
  VELOX_ASSERT_THROW(compile(invalid), "missing_function");
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsMismatchedVectorFunctionReturnTypes) {
  auto expression = rtrimExpression();
  expression.mutable_extensions(0)->mutable_extension_function()->set_name("is_null:str");
  auto* function = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
  function->mutable_output_type()->mutable_bool_();
  test::assertEqualVectors(
      makeFlatVector<bool>({false, true, false}),
      compile(expression)
          ->evaluate(batch(makeNullableFlatVector<std::string>({"value", std::nullopt, ""})))
          ->getRowVector()
          ->childAt(0));
  const auto valid = expression.referred_expr(0).expression();
  function->mutable_output_type()->mutable_i32();
  const auto invalid = expression.referred_expr(0).expression();
  const std::string message = "Scalar function 'isnull' return type mismatch";
  assertGlutenError([&] { compile(expression); }, message);
  function->mutable_arguments(0)->mutable_value()->mutable_literal()->set_string("constant");
  assertGlutenError([&] { compile(expression); }, message);
  expression.mutable_referred_expr(0)->mutable_expression()->CopyFrom(valid);
  expression.mutable_referred_expr(0)
      ->mutable_expression()
      ->mutable_scalar_function()
      ->mutable_arguments(0)
      ->mutable_value()
      ->CopyFrom(invalid);
  assertGlutenError([&] { compile(expression); }, message);

  auto transform = identityTransformExpression();
  auto* mapping = transform.add_extensions()->mutable_extension_function();
  mapping->set_function_anchor(4);
  mapping->set_name("is_null:i32");
  auto* lambda = transform.mutable_referred_expr(0)
                     ->mutable_expression()
                     ->mutable_scalar_function()
                     ->mutable_arguments(1)
                     ->mutable_value()
                     ->mutable_scalar_function();
  const auto variable = lambda->arguments(0).value();
  auto* body = lambda->mutable_arguments(0)->mutable_value()->mutable_scalar_function();
  body->Clear();
  body->set_function_reference(4);
  body->mutable_output_type()->mutable_i32();
  body->add_arguments()->mutable_value()->CopyFrom(variable);
  assertGlutenError([&] { compile(transform); }, message);
}

TEST_P(VeloxExpressionEvaluatorTest, specialFormReturnTypesAreValidatedBeforeCompilation) {
  for (const auto* name : {"and", "or", "try", "coalesce"}) {
    SCOPED_TRACE(name);
    auto expression = rtrimExpression();
    expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_bool_();
    expression.mutable_extensions(0)->mutable_extension_function()->set_name(std::string(name) + ":bool");
    auto* function = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
    function->mutable_output_type()->mutable_bool_();
    if (std::string(name) != "try") {
      function->add_arguments()->mutable_value()->mutable_literal()->set_boolean(std::string(name) == "and");
    }
    auto input = makeNullableFlatVector<bool>({true, false, std::nullopt});
    auto expected = std::string(name) == "coalesce" ? makeNullableFlatVector<bool>({true, false, false}) : input;
    test::assertEqualVectors(expected, compile(expression)->evaluate(batch(input))->getRowVector()->childAt(0));
    function->mutable_output_type()->mutable_i64();
    const auto invalid = expression.referred_expr(0).expression();
    const std::string message = "Scalar function '" + std::string(name) + "' return type mismatch";
    assertGlutenError([&] { compile(expression); }, message);
    function->mutable_arguments(0)->mutable_value()->mutable_literal()->set_boolean(true);
    assertGlutenError([&] { compile(expression); }, message);
    auto* mapping = expression.add_extensions()->mutable_extension_function();
    mapping->set_function_anchor(2);
    mapping->set_name("is_null:i64");
    function->Clear();
    function->set_function_reference(2);
    function->mutable_output_type()->mutable_bool_();
    function->add_arguments()->mutable_value()->CopyFrom(invalid);
    assertGlutenError([&] { compile(expression); }, message);
  }
}

TEST_P(VeloxExpressionEvaluatorTest, zeroArgumentArrayConstructorUsesDeclaredElementType) {
  auto expression = rtrimExpression();
  expression.mutable_extensions(0)->mutable_extension_function()->set_name("array:");
  auto* function = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
  function->clear_arguments();
  function->mutable_output_type()->mutable_list()->mutable_type()->mutable_i32();
  auto input = batch(makeFlatVector<std::string>({"unused", "also unused"}));
  auto evaluator = compile(expression);
  const auto prepared = evaluator->prepare(input);
  auto output = evaluator->evaluate(prepared)->getRowVector()->childAt(0);
  EXPECT_EQ(*output->type(), *ARRAY(INTEGER()));
  test::assertEqualVectors(makeArrayVectorFromJson<int32_t>({"[]", "[]"}), output);
  function->mutable_output_type()->mutable_i32();
  assertGlutenError([&] { compile(expression); }, "Scalar function 'array' return type mismatch");
  function->mutable_output_type()->mutable_list()->mutable_type()->mutable_bool_();
  function->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);
  assertGlutenError([&] { compile(expression); }, "Scalar function 'array' return type mismatch");
}

TEST_P(VeloxExpressionEvaluatorTest, makeDecimalAcceptsExplicitResultTypes) {
  for (const int32_t precision : {10, 30}) {
    SCOPED_TRACE(precision);
    auto expression = rtrimExpression();
    expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i64();
    expression.mutable_extensions(0)->mutable_extension_function()->set_name("make_decimal:i64");
    auto* function = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
    function->mutable_output_type()->mutable_decimal()->set_precision(precision);
    function->mutable_output_type()->mutable_decimal()->set_scale(2);
    auto input = batch(makeNullableFlatVector<int64_t>({123, -45, 0, std::nullopt, 10000000000}));
    const auto type = DECIMAL(precision, 2);
    VectorPtr expected;
    VectorPtr constant;
    if (precision == 10) {
      expected = makeNullableFlatVector<int64_t>({123, -45, 0, std::nullopt, std::nullopt}, type);
      constant = makeFlatVector<int64_t>({123}, type);
    } else {
      expected = makeNullableFlatVector<int128_t>({123, -45, 0, std::nullopt, 10000000000}, type);
      constant = makeFlatVector<int128_t>({123}, type);
    }
    auto evaluator = compile(expression);
    test::assertEqualVectors(expected, evaluator->evaluate(input)->getRowVector()->childAt(0));
    test::assertEqualVectors(expected, evaluator->evaluate(evaluator->prepare(input))->getRowVector()->childAt(0));
    function->mutable_arguments(0)->mutable_value()->mutable_literal()->set_i64(123);
    test::assertEqualVectors(
        BaseVector::wrapInConstant(5, 0, constant), compile(expression)->evaluate(input)->getRowVector()->childAt(0));
    function->mutable_output_type()->mutable_i64();
    EXPECT_THROW(compile(expression), VeloxUserError);
  }
}

TEST_P(VeloxExpressionEvaluatorTest, decimalRoundingUsesExplicitResultValidation) {
  for (const auto& names :
       {std::vector<std::string>{"decimal_round", "DECIMAL_ROUND", "DeCiMaL_RoUnD"},
        std::vector<std::string>{"decimal_ceil", "DECIMAL_CEIL", "DeCiMaL_CeIl"},
        std::vector<std::string>{"decimal_floor", "DECIMAL_FLOOR", "DeCiMaL_FlOoR"}}) {
    for (const auto& name : names) {
      SCOPED_TRACE(name);
      auto expression = rtrimExpression();
      auto* inputType = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_decimal();
      inputType->set_precision(10);
      inputType->set_scale(2);
      expression.mutable_extensions(0)->mutable_extension_function()->set_name(std::string(name) + ":dec_i32");
      auto* function = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
      function->mutable_output_type()->mutable_decimal()->set_precision(10);
      function->mutable_output_type()->mutable_decimal()->set_scale(1);
      function->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);
      auto input = batch(makeNullableFlatVector<int64_t>({125, -125, 120, std::nullopt}, DECIMAL(10, 2)));
      const int64_t positive = names.front() == "decimal_floor" ? 12 : 13;
      const int64_t negative = names.front() == "decimal_ceil" ? -12 : -13;
      test::assertEqualVectors(
          makeNullableFlatVector<int64_t>({positive, negative, 12, std::nullopt}, DECIMAL(10, 1)),
          compile(expression)->evaluate(input)->getRowVector()->childAt(0));
      function->mutable_output_type()->mutable_decimal()->set_precision(9);
      EXPECT_THROW(compile(expression), VeloxUserError);
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, explicitJsonAndStructResultsPreserveTypeChecks) {
  for (const auto* name : {"from_json", "get_struct_field", "get_array_struct_fields"}) {
    SCOPED_TRACE(name);
    auto expression = rtrimExpression();
    expression.mutable_extensions(0)->mutable_extension_function()->set_name(
        std::string(name) +
        (std::string(name) == "from_json"                     ? ":str"
             : std::string(name) == "get_array_struct_fields" ? ":list_i32"
                                                              : ":struct_i32"));
    auto* inputType = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
    auto* function = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
    VectorPtr input;
    VectorPtr expected;
    if (std::string(name) == "from_json") {
      function->mutable_output_type()->mutable_list()->mutable_type()->mutable_i32();
      input = makeNullableFlatVector<std::string>({"[1,2]", "[]", std::nullopt});
      expected = makeArrayVectorFromJson<int32_t>({"[1,2]", "[]", "null"});
    } else {
      const bool array = std::string(name) == "get_array_struct_fields";
      auto* rowType =
          array ? inputType->mutable_list()->mutable_type()->mutable_struct_() : inputType->mutable_struct_();
      rowType->add_types()->mutable_i32();
      rowType->add_types()->mutable_i64();
      auto values =
          makeRowVector({"col_0", "col_1"}, {makeFlatVector<int32_t>({1, 2, 3}), makeFlatVector<int64_t>({7, 8, 9})});
      function->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);
      if (array) {
        input = makeArrayVector({0, 2}, values);
        function->mutable_output_type()->mutable_list()->mutable_type()->mutable_i64();
        expected = makeArrayVectorFromJson<int64_t>({"[7,8]", "[9]"});
      } else {
        input = values;
        function->mutable_output_type()->mutable_i64();
        expected = makeFlatVector<int64_t>({7, 8, 9});
      }
    }
    auto evaluator = compile(expression);
    test::assertEqualVectors(expected, evaluator->evaluate(batch(input))->getRowVector()->childAt(0));
    if (std::string(name) != "from_json") {
      if (!GetParam()) {
        auto* mapping = expression.add_extensions()->mutable_extension_function();
        mapping->set_function_anchor(2);
        mapping->set_name("add:i32_i32");
        auto* ordinal = function->mutable_arguments(1)->mutable_value()->mutable_scalar_function();
        ordinal->set_function_reference(2);
        ordinal->mutable_output_type()->mutable_i32();
        ordinal->add_arguments()->mutable_value()->mutable_literal()->set_i32(0);
        ordinal->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);
        test::assertEqualVectors(expected, compile(expression)->evaluate(batch(input))->getRowVector()->childAt(0));
      }
      if (std::string(name) == "get_array_struct_fields") {
        function->mutable_output_type()->mutable_list()->mutable_type()->mutable_i32();
      } else {
        function->mutable_output_type()->mutable_i32();
      }
      assertGlutenError(
          [&] { compile(expression); }, "Scalar function '" + std::string(name) + "' return type mismatch");
      function->mutable_arguments(1)->mutable_value()->mutable_literal()->set_i32(2);
      assertGlutenError([&] { compile(expression); }, "Struct field ordinal is out of range");
      function->mutable_arguments(1)->mutable_value()->mutable_literal()->mutable_null()->mutable_i32();
      assertGlutenError([&] { compile(expression); }, "non-null INTEGER constant");
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, collectionLazyInputsLoadOnlySelectedEntries) {
  for (const auto* layout : {"array", "map_key", "map_value"}) {
    for (const auto* state : {"value", "empty", "null"}) {
      for (const bool wrapped : {false, true}) {
        SCOPED_TRACE(layout);
        SCOPED_TRACE(state);
        SCOPED_TRACE(wrapped);
        const bool array = std::string(layout) == "array";
        const bool key = std::string(layout) == "map_key";
        VectorPtr collection;
        VectorPtr values;
        if (array) {
          auto vector = makeArrayVectorFromJson<int32_t>({"[7]", "[9]", "[11]"});
          values = vector->elements();
          collection = vector;
        } else {
          auto vector = makeMapVectorFromJson<int32_t, int32_t>({"{1:7}", "{2:9}", "{3:11}"});
          values = key ? vector->mapKeys() : vector->mapValues();
          collection = vector;
        }
        if (std::string(state) == "empty") {
          collection->asUnchecked<ArrayVectorBase>()->setOffsetAndSize(0, 0, 0);
        } else if (std::string(state) == "null") {
          collection->setNull(0, true);
        }
        VectorPtr column = wrapped ? wrapInDictionary(makeIndices({0}), 1, collection) : collection;
        auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
            pool(), ROW({"source"}, {column->type()}), nullptr, 1, std::vector<VectorPtr>{column}));
        std::vector<vector_size_t> loadedRows;
        int32_t loads = 0;
        auto lazy = std::make_shared<LazyVector>(
            pool(), INTEGER(), 3, std::make_unique<test::SimpleVectorLoader>([&, values](RowSet rows) {
              ++loads;
              loadedRows.assign(rows.begin(), rows.end());
              auto loaded = makeNullableFlatVector<int32_t>({std::nullopt, std::nullopt, std::nullopt});
              for (const auto row : rows) {
                if (row != 0) {
                  throw GlutenException("Loaded an unselected collection entry");
                }
                loaded->setNull(row, false);
                loaded->set(row, values->asUnchecked<FlatVector<int32_t>>()->valueAt(row));
              }
              return loaded;
            }));
        if (array) {
          collection->asUnchecked<ArrayVector>()->elements() = lazy;
        } else {
          auto* map = collection->asUnchecked<MapVector>();
          (key ? map->mapKeys() : map->mapValues()) = lazy;
        }
        ASSERT_FALSE(lazy->isLoaded());
        auto expression = rtrimExpression();
        expression.clear_extensions();
        selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
        auto* type = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
        if (array) {
          type->mutable_list()->mutable_type()->mutable_i32();
        } else {
          type->mutable_map()->mutable_key()->mutable_i32();
          type->mutable_map()->mutable_value()->mutable_i32();
        }
        VectorPtr expected;
        if (array) {
          expected = makeArrayVectorFromJson<int32_t>(
              {std::string(state) == "value"       ? "[7]"
                   : std::string(state) == "empty" ? "[]"
                                                   : "null"});
        } else {
          expected = makeMapVectorFromJson<int32_t, int32_t>(
              {std::string(state) == "value"       ? "{1:7}"
                   : std::string(state) == "empty" ? "{}"
                                                   : "null"});
        }
        auto evaluator = compile(expression);
        const auto prepared = evaluator->prepare(input);
        test::assertEqualVectors(expected, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
        test::assertEqualVectors(expected, evaluator->evaluate(input)->getRowVector()->childAt(0));
        auto legacy = evaluator->prepareInput(input);
        test::assertEqualVectors(expected, evaluator->evaluate(legacy)->getRowVector()->childAt(0));
        EXPECT_EQ(loads, std::string(state) == "value" ? 1 : 0);
        EXPECT_EQ(
            loadedRows, std::string(state) == "value" ? std::vector<vector_size_t>{0} : std::vector<vector_size_t>{});
      }
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, sharedCollectionLazyInputsLoadTheRequiredUnion) {
  auto array = makeArrayVectorFromJson<int32_t>({"[7]", "[9]", "[11]"});
  auto map = makeMapVectorFromJson<int32_t, int32_t>({"{1:7}", "{2:9}", "{3:11}"});
  map->setOffsetAndSize(0, 2, 1);
  std::vector<vector_size_t> loadedRows;
  int32_t loads = 0;
  auto lazy = std::make_shared<LazyVector>(
      pool(), INTEGER(), 3, std::make_unique<test::SimpleVectorLoader>([&](RowSet rows) {
        ++loads;
        loadedRows.assign(rows.begin(), rows.end());
        auto loaded = makeNullableFlatVector<int32_t>({std::nullopt, std::nullopt, std::nullopt});
        for (const auto row : rows) {
          if (row != 0 && row != 2) {
            throw GlutenException("Loaded an unselected shared collection entry");
          }
          loaded->setNull(row, false);
          loaded->set(row, row == 0 ? 7 : 11);
        }
        return loaded;
      }));
  array->elements() = lazy;
  map->mapValues() = lazy;
  auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
      pool(), ROW({"array", "map"}, {array->type(), map->type()}), nullptr, 1, std::vector<VectorPtr>{array, map}));
  auto expression = rtrimExpression();
  expression.clear_extensions();
  auto* schema = expression.mutable_base_schema();
  schema->add_names("map");
  schema->mutable_struct_()->mutable_types(0)->mutable_list()->mutable_type()->mutable_i32();
  auto* mapType = schema->mutable_struct_()->add_types()->mutable_map();
  mapType->mutable_key()->mutable_i32();
  mapType->mutable_value()->mutable_i32();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto first = compile(expression);
  const auto prepared = first->prepare(input);
  EXPECT_EQ(loadedRows, (std::vector<vector_size_t>{0, 2}));
  test::assertEqualVectors(
      makeArrayVectorFromJson<int32_t>({"[7]"}), first->evaluate(prepared)->getRowVector()->childAt(0));
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 1);
  auto second = compile(expression);
  test::assertEqualVectors(
      makeMapVectorFromJson<int32_t, int32_t>({"{3:11}"}), second->evaluate(prepared)->getRowVector()->childAt(0));
  EXPECT_EQ(loads, 1);
}

TEST_P(VeloxExpressionEvaluatorTest, nullRowsDoNotLoadConstantLazyDescendants) {
  for (const auto* layout : {"row", "dictionary", "constant", "nested_row", "nested_constant", "array", "map"}) {
    SCOPED_TRACE(layout);
    auto parent = makeRowVector({"col_0"}, {makeFlatVector<int32_t>({7})});
    parent->setNull(0, true);
    VectorPtr column = parent;
    VectorPtr expected = BaseVector::createNullConstant(parent->type(), 1, pool());
    auto expression = rtrimExpression();
    expression.clear_extensions();
    selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
    auto* type = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
    if (std::string(layout) == "nested_row" || std::string(layout) == "nested_constant") {
      const auto sibling = makeFlatVector<int32_t>({9});
      column = makeRowVector({"col_0", "col_1"}, {parent, sibling});
      expected = makeRowVector({"col_0", "col_1"}, {expected, sibling});
      auto* record = type->mutable_struct_();
      record->add_types()->mutable_struct_()->add_types()->mutable_i32();
      record->add_types()->mutable_i32();
    } else if (std::string(layout) == "array") {
      column = makeArrayVector({0}, parent);
      expected = makeArrayVector({0}, expected);
      type->mutable_list()->mutable_type()->mutable_struct_()->add_types()->mutable_i32();
    } else if (std::string(layout) == "map") {
      const auto keys = makeFlatVector<int32_t>({7});
      const auto offsets = makeIndices({0});
      const auto sizes = makeIndices({1});
      column =
          std::make_shared<MapVector>(pool(), MAP(INTEGER(), parent->type()), nullptr, 1, offsets, sizes, keys, parent);
      expected = std::make_shared<MapVector>(
          pool(), MAP(INTEGER(), parent->type()), nullptr, 1, offsets, sizes, keys, expected);
      type->mutable_map()->mutable_key()->mutable_i32();
      type->mutable_map()->mutable_value()->mutable_struct_()->add_types()->mutable_i32();
    } else {
      type->mutable_struct_()->add_types()->mutable_i32();
    }
    int32_t loads = 0;
    auto lazy = std::make_shared<LazyVector>(
        pool(), INTEGER(), 3, std::make_unique<test::SimpleVectorLoader>([&](RowSet) -> VectorPtr {
          ++loads;
          throw GlutenException("Loaded a descendant of a null row");
        }));
    parent->childAt(0) = std::make_shared<ConstantVector<int32_t>>(pool(), 1, 2, lazy);
    parent->invalidateContainsLazyNotLoaded();
    if (std::string(layout) == "dictionary") {
      column = wrapInDictionary(makeIndices({0}), 1, parent);
    } else if (std::string(layout) == "constant") {
      column = std::make_shared<ConstantVector<ComplexType>>(pool(), 1, 0, parent);
    } else if (std::string(layout) == "nested_constant") {
      auto* outer = column->asUnchecked<RowVector>();
      outer->childAt(0) = std::make_shared<ConstantVector<ComplexType>>(pool(), 2, 0, parent);
      outer->invalidateContainsLazyNotLoaded();
    }
    auto input = batch(column);
    auto evaluator = compile(expression);
    const auto prepared = evaluator->prepare(input);
    test::assertEqualVectors(expected, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
    test::assertEqualVectors(expected, evaluator->evaluate(input)->getRowVector()->childAt(0));
    auto legacy = evaluator->prepareInput(input);
    test::assertEqualVectors(expected, evaluator->evaluate(legacy)->getRowVector()->childAt(0));
    EXPECT_EQ(loads, 0);
    EXPECT_FALSE(lazy->isLoaded());
  }
}

TEST_P(VeloxExpressionEvaluatorTest, nullPrimitiveWrappersDoNotLoadHiddenLazyInputs) {
  for (const auto& [constant, oversized] :
       {std::pair{false, false}, std::pair{true, false}, std::pair{false, true}, std::pair{true, true}}) {
    for (const bool visible : {false, true}) {
      SCOPED_TRACE(constant);
      SCOPED_TRACE(oversized);
      SCOPED_TRACE(visible);
      int32_t loads = 0;
      auto lazy = std::make_shared<LazyVector>(
          pool(), INTEGER(), 3, std::make_unique<test::SimpleVectorLoader>([&](RowSet rows) -> VectorPtr {
            ++loads;
            auto loaded = makeNullableFlatVector<int32_t>({std::nullopt, std::nullopt, std::nullopt});
            for (const auto row : rows) {
              if (!visible || row != (constant ? 2 : 1)) {
                throw GlutenException("Loaded a hidden primitive input");
              }
              loaded->setNull(row, false);
              loaded->set(row, 7);
            }
            return loaded;
          }));
      VectorPtr values = lazy;
      if (constant) {
        values = std::make_shared<ConstantVector<int32_t>>(pool(), 1, 2, lazy);
      }
      auto nulls = AlignedBuffer::allocate<uint64_t>(1, pool(), bits::kNotNull64);
      bits::setNull(nulls->asMutable<uint64_t>(), 0);
      const auto logicalSize = visible ? 2 : 1;
      std::vector<vector_size_t> selectedIndices{0};
      if (visible) {
        selectedIndices.push_back(constant ? 0 : 1);
      }
      if (oversized) {
        selectedIndices.push_back(0);
      }
      auto column = std::make_shared<DictionaryVector<int32_t>>(
          pool(), nulls, logicalSize + (oversized ? 1 : 0), values, makeIndices(selectedIndices));
      auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
          pool(), ROW({"value"}, {INTEGER()}), nullptr, logicalSize, std::vector<VectorPtr>{column}));
      auto expression = rtrimExpression();
      expression.clear_extensions();
      expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
      selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
      auto evaluator = compile(expression);
      if (oversized && visible && !constant) {
        assertGlutenError(
            [&] { evaluator->prepare(input); }, "Lazy input wrapper has an unselected physical footprint");
        EXPECT_EQ(loads, 0);
        EXPECT_FALSE(lazy->isLoaded());
        continue;
      }
      const auto prepared = evaluator->prepare(input);
      const auto expected = makeNullableFlatVector<int32_t>(
          visible ? std::vector<std::optional<int32_t>>{std::nullopt, 7}
                  : std::vector<std::optional<int32_t>>{std::nullopt});
      test::assertEqualVectors(expected, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
      test::assertEqualVectors(expected, evaluator->evaluate(input)->getRowVector()->childAt(0));
      auto legacy = evaluator->prepareInput(input);
      test::assertEqualVectors(expected, evaluator->evaluate(legacy)->getRowVector()->childAt(0));
      EXPECT_EQ(loads, visible ? 1 : 0);
      EXPECT_EQ(lazy->isLoaded(), visible);
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsFunctionValuedOutputs) {
  auto expression = identityTransformExpression();
  const auto lambda = expression.referred_expr(0).expression().scalar_function().arguments(1).value();
  expression.mutable_referred_expr(0)->mutable_expression()->CopyFrom(lambda);
  const std::string message = "Function-valued expressions are not supported as evaluator outputs";
  assertGlutenError([&] { compile(expression); }, message);
  auto* conditional = expression.mutable_referred_expr(0)->mutable_expression()->mutable_if_then();
  auto* branch = conditional->add_ifs();
  branch->mutable_if_()->mutable_literal()->set_boolean(true);
  branch->mutable_then()->CopyFrom(lambda);
  conditional->mutable_else_()->CopyFrom(lambda);
  assertGlutenError([&] { compile(expression); }, message);
}

TEST_P(VeloxExpressionEvaluatorTest, lambdaReferencesRequireTypedLexicalBindings) {
  auto expression = identityTransformExpression();
  auto* mapping = expression.add_extensions()->mutable_extension_function();
  mapping->set_function_anchor(4);
  mapping->set_name("add:i64_i64");
  auto* transform = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
  transform->mutable_output_type()->mutable_list()->mutable_type()->mutable_i64();
  auto* lambda = transform->mutable_arguments(1)->mutable_value()->mutable_scalar_function();
  const auto variable = lambda->arguments(0).value();
  lambda->mutable_output_type()->mutable_i64();
  auto* body = lambda->mutable_arguments(0)->mutable_value()->mutable_scalar_function();
  body->Clear();
  body->set_function_reference(4);
  body->mutable_output_type()->mutable_i64();
  auto* reference = body->add_arguments()->mutable_value();
  reference->CopyFrom(variable);
  reference->mutable_scalar_function()->mutable_output_type()->mutable_i64();
  body->add_arguments()->mutable_value()->mutable_literal()->set_i64(0);
  assertGlutenError([&] { compile(expression); }, "Lambda variable 'x' type mismatch");

  expression = identityTransformExpression();
  lambda = expression.mutable_referred_expr(0)
               ->mutable_expression()
               ->mutable_scalar_function()
               ->mutable_arguments(1)
               ->mutable_value()
               ->mutable_scalar_function();
  auto* declared = lambda->mutable_arguments(1)->mutable_value()->mutable_scalar_function()->mutable_output_type();
  declared->mutable_decimal()->set_precision(10);
  declared->mutable_decimal()->set_scale(2);
  auto* used = lambda->mutable_arguments(0)->mutable_value()->mutable_scalar_function()->mutable_output_type();
  used->mutable_decimal()->set_precision(10);
  used->mutable_decimal()->set_scale(3);
  assertGlutenError([&] { compile(expression); }, "Lambda variable 'x' type mismatch");
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsDuplicateAndUnboundLambdaVariables) {
  auto expression = identityTransformExpression();
  auto* lambda = expression.mutable_referred_expr(0)
                     ->mutable_expression()
                     ->mutable_scalar_function()
                     ->mutable_arguments(1)
                     ->mutable_value()
                     ->mutable_scalar_function();
  const auto parameter = lambda->arguments(1);
  lambda->add_arguments()->CopyFrom(parameter);
  assertGlutenError([&] { compile(expression); }, "Duplicate lambda parameter: x");
  lambda->mutable_arguments()->RemoveLast();
  lambda->mutable_arguments(0)
      ->mutable_value()
      ->mutable_scalar_function()
      ->mutable_arguments(0)
      ->mutable_value()
      ->mutable_literal()
      ->set_string("unbound");
  assertGlutenError([&] { compile(expression); }, "Unbound lambda variable: unbound");
  auto reference = parameter.value();
  reference.mutable_scalar_function()->mutable_arguments(0)->mutable_value()->mutable_literal()->set_string("input_0");
  expression.mutable_referred_expr(0)->mutable_expression()->CopyFrom(reference);
  assertGlutenError([&] { compile(expression); }, "Unbound lambda variable: input_0");
}

TEST_P(VeloxExpressionEvaluatorTest, nestedLambdaReferencesUseNearestTypedScope) {
  for (const bool shadow : {false, true}) {
    SCOPED_TRACE(shadow);
    auto expression = identityTransformExpression();
    expression.mutable_base_schema()->add_names("inner_values");
    expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_list()->mutable_type()->mutable_i64();
    auto inner = expression.referred_expr(0).expression();
    auto* innerTransform = inner.mutable_scalar_function();
    selectInput(innerTransform->mutable_arguments(0)->mutable_value(), 1);
    auto* innerLambda = innerTransform->mutable_arguments(1)->mutable_value()->mutable_scalar_function();
    auto* parameter = innerLambda->mutable_arguments(1)->mutable_value()->mutable_scalar_function();
    parameter->mutable_output_type()->mutable_i64();
    parameter->mutable_arguments(0)->mutable_value()->mutable_literal()->set_string(shadow ? "x" : "y");
    auto* reference = innerLambda->mutable_arguments(0)->mutable_value()->mutable_scalar_function();
    if (shadow) {
      reference->mutable_output_type()->mutable_i64();
      innerLambda->mutable_output_type()->mutable_i64();
      innerTransform->mutable_output_type()->mutable_list()->mutable_type()->mutable_i64();
    }
    auto* outerTransform = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
    auto* outerLambda = outerTransform->mutable_arguments(1)->mutable_value()->mutable_scalar_function();
    outerLambda->mutable_output_type()->CopyFrom(innerTransform->output_type());
    outerTransform->mutable_output_type()->mutable_list()->mutable_type()->CopyFrom(innerTransform->output_type());
    outerLambda->mutable_arguments(0)->mutable_value()->CopyFrom(inner);
    auto input = std::make_shared<VeloxColumnarBatch>(makeRowVector(
        {makeArrayVectorFromJson<int32_t>({"[1,2]", "[]", "[3]"}),
         makeArrayVectorFromJson<int64_t>({"[10]", "[20]", "[30,40]"})}));
    auto output = compile(expression)->evaluate(input)->getRowVector()->childAt(0);
    if (shadow) {
      test::assertEqualVectors(makeNestedArrayVectorFromJson<int64_t>({"[[10],[10]]", "[]", "[[30,40]]"}), output);
      outerLambda->mutable_arguments(0)
          ->mutable_value()
          ->mutable_scalar_function()
          ->mutable_arguments(1)
          ->mutable_value()
          ->mutable_scalar_function()
          ->mutable_arguments(0)
          ->mutable_value()
          ->mutable_scalar_function()
          ->mutable_output_type()
          ->mutable_i32();
      assertGlutenError([&] { compile(expression); }, "Lambda variable 'x' type mismatch");
    } else {
      test::assertEqualVectors(makeNestedArrayVectorFromJson<int32_t>({"[[1],[2]]", "[]", "[[3,3]]"}), output);
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, lambdaResultDeclarationsMatchTheirBodies) {
  auto expression = identityTransformExpression();
  auto* transform = expression.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
  auto* lambda = transform->mutable_arguments(1)->mutable_value()->mutable_scalar_function();
  lambda->mutable_output_type()->mutable_i64();
  assertGlutenError([&] { compile(expression); }, "Lambda result type mismatch");
  const auto variable = lambda->arguments(0).value();
  auto* cast = lambda->mutable_arguments(0)->mutable_value()->mutable_cast();
  cast->mutable_type()->mutable_i64();
  cast->mutable_input()->CopyFrom(variable);
  transform->mutable_output_type()->mutable_list()->mutable_type()->mutable_i64();
  test::assertEqualVectors(
      makeArrayVectorFromJson<int64_t>({"[1,2]", "[]", "[3]"}),
      compile(expression)
          ->evaluate(batch(makeArrayVectorFromJson<int32_t>({"[1,2]", "[]", "[3]"})))
          ->getRowVector()
          ->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsInvalidNestedCpuInputs) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_struct_()->add_types()->mutable_i32();
  auto* selection = expression.mutable_referred_expr(0)->mutable_expression();
  selectInput(selection, 0);
  selection->mutable_selection()
      ->mutable_direct_reference()
      ->mutable_struct_field()
      ->mutable_child()
      ->mutable_struct_field()
      ->set_field(0);
  auto evaluator = compile(expression);
  for (const auto* encoding : {"plain", "dictionary", "constant", "lazy"}) {
    SCOPED_TRACE(encoding);
    for (const auto* invalid : {"null", "type", "count", "rows"}) {
      SCOPED_TRACE(invalid);
      auto row = makeRowVector({"col_0"}, {makeFlatVector<int32_t>({7})});
      VectorPtr column = row;
      if (std::string(encoding) == "dictionary") {
        column = wrapInDictionary(makeIndices({0}), 1, row);
      } else if (std::string(encoding) == "constant") {
        column = BaseVector::wrapInConstant(1, 0, row);
      } else if (std::string(encoding) == "lazy") {
        column = std::make_shared<LazyVector>(
            pool(), row->type(), 1, std::make_unique<test::SimpleVectorLoader>([row](RowSet) { return row; }));
      }
      if (std::string(invalid) == "null") {
        row->childAt(0).reset();
      } else if (std::string(invalid) == "type") {
        row->childAt(0) = makeFlatVector<int64_t>({7});
      } else if (std::string(invalid) == "count") {
        row->children().clear();
      } else {
        row->childAt(0) = makeFlatVector<int32_t>(0);
      }
      const auto message = std::string(invalid) == "rows" ? "Selected input fields contain too few rows" : "Input row";
      auto input = batch(column);
      assertGlutenError([&] { evaluator->prepareInput(input); }, message);
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, nestedCpuValidationPreservesNullRowsAndLogicalBounds) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_struct_()->add_types()->mutable_i32();
  auto* selection = expression.mutable_referred_expr(0)->mutable_expression();
  selectInput(selection, 0);
  selection->mutable_selection()
      ->mutable_direct_reference()
      ->mutable_struct_field()
      ->mutable_child()
      ->mutable_struct_field()
      ->set_field(0);
  auto row = std::make_shared<RowVector>(
      pool(), ROW({"col_0"}, {INTEGER()}), nullptr, 2, std::vector<VectorPtr>{makeFlatVector<int32_t>({7})});
  row->setNull(1, true);
  auto evaluator = compile(expression);
  test::assertEqualVectors(
      makeNullableFlatVector<int32_t>({7, std::nullopt}), evaluator->evaluate(batch(row))->getRowVector()->childAt(0));
  auto dictionary = wrapInDictionary(makeIndices({1, 0}), 2, row);
  test::assertEqualVectors(
      makeNullableFlatVector<int32_t>({std::nullopt, 7}),
      evaluator->evaluate(batch(dictionary))->getRowVector()->childAt(0));
  row->setNull(0, true);
  row->childAt(0).reset();
  auto nulls = BaseVector::wrapInConstant(2, 1, row);
  test::assertEqualVectors(
      makeNullableFlatVector<int32_t>({std::nullopt, std::nullopt}),
      evaluator->evaluate(batch(nulls))->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, nestedCollectionsRequireCompatiblePhysicalChildren) {
  auto expression = identityTransformExpression();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto evaluator = compile(expression);
  auto array = makeArrayVectorFromJson<int32_t>({"[7]"});
  array->elements() = makeFlatVector<int64_t>({7});
  assertGlutenError([&] { evaluator->prepareInput(batch(array)); }, "Input collection value type mismatch");
  array->elements().reset();
  assertGlutenError([&] { evaluator->prepareInput(batch(array)); }, "Input collection values must not be null");

  auto* mapType = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_map();
  mapType->mutable_key()->mutable_i32();
  mapType->mutable_value()->mutable_i32();
  evaluator = compile(expression);
  for (const bool asKey : {false, true}) {
    SCOPED_TRACE(asKey);
    auto map = makeMapVectorFromJson<int32_t, int32_t>({"{1:7}"});
    (asKey ? map->mapKeys() : map->mapValues()) = makeFlatVector<int64_t>({7});
    assertGlutenError(
        [&] { evaluator->prepareInput(batch(map)); },
        asKey ? "Input map key type mismatch" : "Input collection value type mismatch");
  }
  test::assertEqualVectors(
      makeMapVectorFromJson<int32_t, int32_t>({"{1:7}"}),
      evaluator->evaluate(batch(makeMapVectorFromJson<int32_t, int32_t>({"{1:7}"})))->getRowVector()->childAt(0));
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsIncompatiblePhysicalInputEncodings) {
  for (const auto kind : {TypeKind::ROW, TypeKind::ARRAY, TypeKind::MAP}) {
    for (const auto* layout : {"column", "row_child", "lazy"}) {
      SCOPED_TRACE(static_cast<int>(kind));
      SCOPED_TRACE(layout);
      TypePtr type;
      if (kind == TypeKind::ROW) {
        type = ROW({"col_0"}, {INTEGER()});
      } else if (kind == TypeKind::ARRAY) {
        type = ARRAY(INTEGER());
      } else {
        type = MAP(INTEGER(), INTEGER());
      }
      auto values = makeFlatVector<int32_t>({7});
      VectorPtr column =
          std::make_shared<FlatVector<int32_t>>(pool(), type, nullptr, 1, values->values(), std::vector<BufferPtr>{});
      auto expression = rtrimExpression();
      expression.clear_extensions();
      selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
      auto* declared = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
      if (std::string(layout) == "row_child") {
        column = makeRowVector({"col_0"}, {column});
        declared = declared->mutable_struct_()->add_types();
      } else if (std::string(layout) == "lazy") {
        column = std::make_shared<LazyVector>(
            pool(), type, 1, std::make_unique<test::SimpleVectorLoader>([column](RowSet) { return column; }));
      }
      if (kind == TypeKind::ROW) {
        declared->mutable_struct_()->add_types()->mutable_i32();
      } else if (kind == TypeKind::ARRAY) {
        declared->mutable_list()->mutable_type()->mutable_i32();
      } else {
        declared->mutable_map()->mutable_key()->mutable_i32();
        declared->mutable_map()->mutable_value()->mutable_i32();
      }
      auto evaluator = compile(expression);
      auto input = batch(column);
      const std::string message = "Input vector encoding is incompatible with its type";
      assertGlutenError([&] { evaluator->prepareInput(input); }, message);
      assertGlutenError([&] { evaluator->prepare(input); }, message);
      assertGlutenError([&] { evaluator->evaluate(input); }, message);
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, lazyInputsMustMaterializeTheirDeclaredType) {
  auto expression = rtrimExpression();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto evaluator = compile(expression);
  for (const bool dictionary : {false, true}) {
    SCOPED_TRACE(dictionary);
    VectorPtr column =
        std::make_shared<LazyVector>(pool(), INTEGER(), 1, std::make_unique<test::SimpleVectorLoader>([this](RowSet) {
                                       return makeFlatVector<int64_t>({7});
                                     }));
    if (dictionary) {
      column = wrapInDictionary(makeIndices({0}), 1, column);
    }
    assertGlutenError(
        [&] { evaluator->prepareInput(batch(column)); }, "Input lazy vector materialized an incompatible type");
  }
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsNonLazyDictionaryIndicesInLogicalRows) {
  for (const auto* layout : {"column", "row", "array", "map_key", "map_value"}) {
    for (const bool nested : {false, true}) {
      for (const vector_size_t invalid : {-1, 1, 1024}) {
        SCOPED_TRACE(layout);
        SCOPED_TRACE(nested);
        SCOPED_TRACE(invalid);
        VectorPtr base = makeFlatVector<int32_t>({7});
        if (nested) {
          base = std::make_shared<DictionaryVector<int32_t>>(pool(), nullptr, 1, base, makeIndices({0}));
        }
        auto indices = makeIndices({0});
        auto dictionary = std::make_shared<DictionaryVector<int32_t>>(pool(), nullptr, 1, base, indices);
        auto expression = rtrimExpression();
        expression.clear_extensions();
        selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
        auto* type = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
        VectorPtr column = dictionary;
        if (std::string(layout) == "row") {
          type->mutable_struct_()->add_types()->mutable_i32();
          column = makeRowVector({"col_0"}, {dictionary});
        } else if (std::string(layout) == "array") {
          type->mutable_list()->mutable_type()->mutable_i32();
          auto array = makeArrayVectorFromJson<int32_t>({"[7]"});
          array->elements() = dictionary;
          column = array;
        } else if (std::string(layout) == "map_key" || std::string(layout) == "map_value") {
          type->mutable_map()->mutable_key()->mutable_i32();
          type->mutable_map()->mutable_value()->mutable_i32();
          auto map = makeMapVectorFromJson<int32_t, int32_t>({"{1:7}"});
          (std::string(layout) == "map_key" ? map->mapKeys() : map->mapValues()) = dictionary;
          column = map;
        } else {
          type->mutable_i32();
        }
        auto input = batch(column);
        indices->asMutable<vector_size_t>()[0] = invalid;
        auto evaluator = compile(expression);
        assertGlutenError([&] { evaluator->prepareInput(input); }, "Input wrapper index is out of range");
        assertGlutenError([&] { evaluator->evaluate(input); }, "Input wrapper index is out of range");
        assertGlutenError([&] { evaluator->prepare(input); }, "Input wrapper index is out of range");
        if (std::string(layout) == "map_key") {
          column->setNull(0, true);
        } else {
          dictionary->setNull(0, true);
        }
        EXPECT_NO_THROW(evaluator->prepareInput(input));
      }
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, allNullRowsStillRequireConsistentStructureBeforeNormalization) {
  auto expression = rtrimExpression();
  expression.clear_extensions();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_struct_()->add_types()->mutable_i32();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto evaluator = compile(expression);
  for (const auto* encoding : {"plain", "dictionary", "constant", "lazy"}) {
    SCOPED_TRACE(encoding);
    auto row = makeRowVector({"renamed"}, {makeFlatVector<int32_t>({7})});
    VectorPtr column = row;
    if (std::string(encoding) == "dictionary") {
      column = wrapInDictionary(makeIndices({0}), 1, row);
    } else if (std::string(encoding) == "constant") {
      column = BaseVector::wrapInConstant(1, 0, row);
    } else if (std::string(encoding) == "lazy") {
      column = std::make_shared<LazyVector>(
          pool(), row->type(), 1, std::make_unique<test::SimpleVectorLoader>([row](RowSet) { return row; }));
    }
    auto input = batch(column);
    row->setNull(0, true);
    row->children().clear();
    assertGlutenError([&] { evaluator->prepareInput(input); }, "Input row child count mismatch");
  }
  auto projected =
      std::make_shared<RowVector>(pool(), ROW({"renamed"}, {INTEGER()}), nullptr, 1, std::vector<VectorPtr>{});
  projected->setNull(0, true);
  assertGlutenError([&] { evaluator->prepareInput(batch(projected)); }, "Input row child count mismatch");
  for (const auto* name : {"renamed", "col_0"}) {
    SCOPED_TRACE(name);
    auto valid = makeRowVector({name}, {makeFlatVector<int32_t>({7})});
    valid->setNull(0, true);
    valid->childAt(0).reset();
    test::assertEqualVectors(
        BaseVector::createNullConstant(ROW({"col_0"}, {INTEGER()}), 1, pool()),
        evaluator->evaluate(batch(valid))->getRowVector()->childAt(0));
    valid->setNull(0, false);
    assertGlutenError([&] { evaluator->prepareInput(batch(valid)); }, "Input row child must not be null");
  }
}

TEST_P(VeloxExpressionEvaluatorTest, normalizationDoesNotDecodeUnselectedPhysicalRows) {
  for (const auto* layout : {"column", "row_child", "array", "map_key", "map_value"}) {
    for (const bool namesMatch : {false, true}) {
      SCOPED_TRACE(layout);
      SCOPED_TRACE(namesMatch);
      auto source = makeRowVector({namesMatch ? "col_0" : "renamed"}, {makeFlatVector<int32_t>({7, 9})});
      auto inner = wrapInDictionary(makeIndices({1, 0}), 2, source);
      auto indices = makeIndices({0, 1, 0});
      auto dictionary = wrapInDictionary(indices, 3, inner);
      ASSERT_EQ(dictionary->encoding(), VectorEncoding::Simple::DICTIONARY);
      ASSERT_EQ(dictionary->valueVector()->encoding(), VectorEncoding::Simple::DICTIONARY);
      auto expectedRows = makeRowVector({"col_0"}, {makeFlatVector<int32_t>({9, 7})});
      auto expression = rtrimExpression();
      expression.clear_extensions();
      selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
      auto* type = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
      VectorPtr column = dictionary;
      VectorPtr expected = expectedRows;
      vector_size_t logicalSize = 2;
      if (std::string(layout) == "row_child") {
        type->mutable_struct_()->add_types()->mutable_struct_()->add_types()->mutable_i32();
        column = std::make_shared<RowVector>(
            pool(),
            ROW({namesMatch ? "col_0" : "payload"}, {dictionary->type()}),
            nullptr,
            2,
            std::vector<VectorPtr>{dictionary});
        expected = makeRowVector({"col_0"}, {expectedRows});
      } else if (std::string(layout) == "array") {
        type->mutable_list()->mutable_type()->mutable_struct_()->add_types()->mutable_i32();
        auto offsets = makeIndices({0});
        auto sizes = makeIndices({2});
        column =
            std::make_shared<ArrayVector>(pool(), ARRAY(dictionary->type()), nullptr, 1, offsets, sizes, dictionary);
        expected = makeArrayVector({0}, expectedRows);
        logicalSize = 1;
      } else if (std::string(layout) == "map_key" || std::string(layout) == "map_value") {
        const bool asKey = std::string(layout) == "map_key";
        auto* mapType = type->mutable_map();
        (asKey ? mapType->mutable_key() : mapType->mutable_value())->mutable_struct_()->add_types()->mutable_i32();
        (asKey ? mapType->mutable_value() : mapType->mutable_key())->mutable_i32();
        VectorPtr values = makeFlatVector<int32_t>({1, 2});
        auto offsets = makeIndices({0});
        auto sizes = makeIndices({2});
        column = std::make_shared<MapVector>(
            pool(),
            asKey ? MAP(dictionary->type(), INTEGER()) : MAP(INTEGER(), dictionary->type()),
            nullptr,
            1,
            offsets,
            sizes,
            asKey ? dictionary : values,
            asKey ? values : dictionary);
        expected = std::make_shared<MapVector>(
            pool(),
            asKey ? MAP(expectedRows->type(), INTEGER()) : MAP(INTEGER(), expectedRows->type()),
            nullptr,
            1,
            offsets,
            sizes,
            asKey ? expectedRows : values,
            asKey ? values : expectedRows);
        logicalSize = 1;
      } else {
        type->mutable_struct_()->add_types()->mutable_i32();
      }
      auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
          pool(), ROW({"source"}, {column->type()}), nullptr, logicalSize, std::vector<VectorPtr>{column}));
      indices->asMutable<vector_size_t>()[2] = 1024;
      auto evaluator = compile(expression);
      auto prepared = evaluator->prepare(input);
      test::assertEqualVectors(expected, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
      test::assertEqualVectors(expected, evaluator->evaluate(input)->getRowVector()->childAt(0));
      EXPECT_EQ(indices->as<vector_size_t>()[2], 1024);
      EXPECT_EQ(source->type()->asRow().nameOf(0), namesMatch ? "col_0" : "renamed");
    }
  }
  for (const bool strings : {false, true}) {
    SCOPED_TRACE(strings);
    const auto inputPool = memory::memoryManager()->addLeafPool();
    VectorPtr values;
    VectorPtr expected;
    if (strings) {
      values = makeFlatVector<std::string>({"first", "second"});
      expected = makeFlatVector<std::string>({"second", "first"});
    } else {
      values = makeFlatVector<int32_t>({7, 9});
      expected = makeFlatVector<int32_t>({9, 7});
    }
    auto source = BaseVector::create(values->type(), 2, inputPool.get());
    source->copy(values.get(), 0, 0, 2);
    auto inner = wrapInDictionary(makeIndices({1, 0}), 2, source);
    auto indices = makeIndices({0, 1, 0});
    auto dictionary = wrapInDictionary(indices, 3, inner);
    auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
        pool(), ROW({"source"}, {values->type()}), nullptr, 2, std::vector<VectorPtr>{dictionary}));
    indices->asMutable<vector_size_t>()[2] = 1024;
    auto expression = rtrimExpression();
    expression.clear_extensions();
    selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
    if (!strings) {
      expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
    }
    auto evaluator = compile(expression);
    const auto prepared = evaluator->prepare(input);
    test::assertEqualVectors(expected, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
    test::assertEqualVectors(expected, evaluator->evaluate(input)->getRowVector()->childAt(0));
    EXPECT_EQ(indices->as<vector_size_t>()[2], 1024);
  }
}

TEST_P(VeloxExpressionEvaluatorTest, scalarNormalizationPreservesUnselectedPhysicalRows) {
  for (const auto* layout : {"column", "row_child", "array", "map_key", "map_value"}) {
    for (const bool strings : {false, true}) {
      for (const auto& [initiallyLazy, innerTail] :
           {std::pair{false, false}, std::pair{false, true}, std::pair{true, false}, std::pair{true, true}}) {
        SCOPED_TRACE(layout);
        SCOPED_TRACE(strings);
        SCOPED_TRACE(initiallyLazy);
        SCOPED_TRACE(innerTail);
        const auto inputPool = memory::memoryManager()->addLeafPool();
        VectorPtr values = strings ? VectorPtr(makeFlatVector<std::string>({"first", "second", "third"}))
                                   : VectorPtr(makeFlatVector<int32_t>({7, 9, 11}));
        auto source = BaseVector::create(values->type(), 3, inputPool.get());
        source->copy(values.get(), 0, 0, 3);
        int32_t loads = 0;
        VectorPtr backing = source;
        if (initiallyLazy) {
          backing = std::make_shared<LazyVector>(
              inputPool.get(), source->type(), 3, std::make_unique<test::SimpleVectorLoader>([&, source](RowSet rows) {
                ++loads;
                EXPECT_EQ((std::vector<vector_size_t>(rows.begin(), rows.end())), (std::vector<vector_size_t>{0, 1}));
                auto loaded = BaseVector::create(source->type(), 3, inputPool.get());
                loaded->setNull(2, true);
                for (const auto row : rows) {
                  if (row != 0 && row != 1) {
                    throw GlutenException("Loaded an unselected scalar backing row");
                  }
                  loaded->copy(source.get(), row, row, 1);
                }
                return loaded;
              }));
        }
        auto innerIndices = makeIndices({1, 0, 2});
        auto inner = wrapInDictionary(innerIndices, 3, backing);
        auto indices = makeIndices({0, 1, 2});
        auto dictionary = wrapInDictionary(indices, 3, inner);
        VectorPtr expectedValues = wrapInDictionary(makeIndices({1, 0}), 2, source);
        VectorPtr expected = expectedValues;
        VectorPtr column = dictionary;
        vector_size_t logicalSize = 2;
        auto expression = rtrimExpression();
        expression.clear_extensions();
        selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
        auto* declared = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
        if (std::string(layout) == "row_child") {
          column = std::make_shared<RowVector>(
              pool(), ROW({"col_0"}, {dictionary->type()}), nullptr, 2, std::vector<VectorPtr>{dictionary});
          expected = makeRowVector({"col_0"}, {expectedValues});
          declared = declared->mutable_struct_()->add_types();
        } else if (std::string(layout) == "array") {
          // Collection constructors require materialized children.
          auto array = std::make_shared<ArrayVector>(
              pool(), ARRAY(dictionary->type()), nullptr, 1, makeIndices({0}), makeIndices({2}), source);
          array->elements() = dictionary;
          column = std::move(array);
          expected = makeArrayVector({0}, expectedValues);
          logicalSize = 1;
          declared = declared->mutable_list()->mutable_type();
        } else if (std::string(layout) == "map_key" || std::string(layout) == "map_value") {
          const bool asKey = std::string(layout) == "map_key";
          auto other = makeFlatVector<int32_t>({1, 2});
          const auto mapType = asKey ? MAP(dictionary->type(), INTEGER()) : MAP(INTEGER(), dictionary->type());
          auto mapVector = std::make_shared<MapVector>(
              pool(),
              mapType,
              nullptr,
              1,
              makeIndices({0}),
              makeIndices({2}),
              asKey ? source : VectorPtr(other),
              asKey ? VectorPtr(other) : source);
          (asKey ? mapVector->mapKeys() : mapVector->mapValues()) = dictionary;
          column = std::move(mapVector);
          expected = std::make_shared<MapVector>(
              pool(),
              mapType,
              nullptr,
              1,
              makeIndices({0}),
              makeIndices({2}),
              asKey ? expectedValues : VectorPtr(other),
              asKey ? VectorPtr(other) : expectedValues);
          logicalSize = 1;
          auto* map = declared->mutable_map();
          (asKey ? map->mutable_value() : map->mutable_key())->mutable_i32();
          declared = asKey ? map->mutable_key() : map->mutable_value();
        }
        if (strings) {
          declared->mutable_string();
        } else {
          declared->mutable_i32();
        }
        auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
            pool(), ROW({"source"}, {column->type()}), nullptr, logicalSize, std::vector<VectorPtr>{column}));
        ASSERT_EQ(loads, 0);
        const auto& excludedIndices = innerTail ? innerIndices : indices;
        excludedIndices->asMutable<vector_size_t>()[2] = 1024;
        auto evaluator = compile(expression);
        if (initiallyLazy) {
          assertGlutenError([&] { evaluator->prepare(input); }, "Input wrapper index is out of range");
          EXPECT_EQ(loads, 0);
          EXPECT_FALSE(backing->asUnchecked<LazyVector>()->isLoaded());
          EXPECT_EQ(excludedIndices->as<vector_size_t>()[2], 1024);
          continue;
        }
        const auto prepared = evaluator->prepare(input);
        test::assertEqualVectors(expected, evaluator->evaluate(prepared)->getRowVector()->childAt(0));
        test::assertEqualVectors(expected, evaluator->evaluate(input)->getRowVector()->childAt(0));
        test::assertEqualVectors(
            expected, evaluator->evaluate(evaluator->prepareInput(input))->getRowVector()->childAt(0));
        EXPECT_EQ(excludedIndices->as<vector_size_t>()[2], 1024);
        EXPECT_EQ(loads, initiallyLazy ? 1 : 0);
        EXPECT_EQ(backing->size(), 3);
      }
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, preparedEvaluationSkipsCollectionValidation) {
  class CountingArray final : public ArrayVector {
   public:
    CountingArray(const ArrayVector& source, std::shared_ptr<int32_t> checks)
        : ArrayVector(
              source.pool(),
              source.type(),
              source.nulls(),
              source.size(),
              source.offsets(),
              source.sizes(),
              source.elements()),
          checks_(std::move(checks)) {}

    bool isNullAt(vector_size_t row) const override {
      ++*checks_;
      return ArrayVector::isNullAt(row);
    }

   private:
    const std::shared_ptr<int32_t> checks_;
  };
  class CountingMap final : public MapVector {
   public:
    CountingMap(const MapVector& source, std::shared_ptr<int32_t> checks)
        : MapVector(
              source.pool(),
              source.type(),
              source.nulls(),
              source.size(),
              source.offsets(),
              source.sizes(),
              source.mapKeys(),
              source.mapValues()),
          checks_(std::move(checks)) {}

    bool isNullAt(vector_size_t row) const override {
      ++*checks_;
      return MapVector::isNullAt(row);
    }

   private:
    const std::shared_ptr<int32_t> checks_;
  };
  for (const bool map : {false, true}) {
    SCOPED_TRACE(map);
    auto checks = std::make_shared<int32_t>(0);
    auto expression = rtrimExpression();
    expression.clear_extensions();
    expression.mutable_referred_expr(0)->mutable_expression()->mutable_literal()->set_string("constant");
    auto* type = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
    VectorPtr column;
    if (map) {
      type->mutable_map()->mutable_key()->mutable_i32();
      type->mutable_map()->mutable_value()->mutable_i32();
      column = std::make_shared<CountingMap>(*makeMapVectorFromJson<int32_t, int32_t>({"{1:2}", "{}", "null"}), checks);
    } else {
      type->mutable_list()->mutable_type()->mutable_i32();
      column = std::make_shared<CountingArray>(*makeArrayVectorFromJson<int32_t>({"[1,2]", "[]", "null"}), checks);
    }
    auto input = batch(column);
    auto evaluator = compile(expression);
    const auto prepared = evaluator->prepare(input);
    ASSERT_GT(*checks, 0);
    const auto afterPreparation = *checks;
    for (int32_t iteration = 0; iteration < 3; ++iteration) {
      test::assertEqualVectors(
          makeFlatVector<std::string>({"constant", "constant", "constant"}),
          evaluator->evaluate(prepared)->getRowVector()->childAt(0));
      EXPECT_EQ(*checks, afterPreparation);
    }
    auto legacy = evaluator->prepareInput(input);
    const auto beforeLegacyEvaluation = *checks;
    evaluator->evaluate(legacy);
    EXPECT_GT(*checks, beforeLegacyEvaluation);
    const auto beforeRawEvaluation = *checks;
    evaluator->evaluate(input);
    EXPECT_GT(*checks, beforeRawEvaluation);
  }
}

TEST_P(VeloxExpressionEvaluatorTest, preparedHandlesOwnInputsAndRequireCompatibleSchemas) {
  auto expression = rtrimExpression();
  auto evaluator = compile(expression);
  auto input = batch(makeFlatVector<std::string>({"first  ", "second "}));
  const auto prepared = evaluator->prepare(input);
  input.reset();
  test::assertEqualVectors(
      makeFlatVector<std::string>({"first", "second"}), evaluator->evaluate(prepared)->getRowVector()->childAt(0));
  evaluator.reset();
  expression.clear_extensions();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto compatible = compile(expression);
  test::assertEqualVectors(
      makeFlatVector<std::string>({"first  ", "second "}), compatible->evaluate(prepared)->getRowVector()->childAt(0));
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  auto incompatible = compile(expression);
  assertGlutenError([&] { incompatible->evaluate(prepared); }, "Prepared input schema mismatch");
  const auto empty = compatible->prepare(batch(makeFlatVector<std::string>(0)));
  auto output = compatible->evaluate(empty);
  EXPECT_EQ(output->numRows(), 0);
  EXPECT_EQ(output->numColumns(), 1);
}

TEST_P(VeloxExpressionEvaluatorTest, preparedHandlesIgnoreSyntheticNamesButPreserveNestedNames) {
  auto expression = identityTransformExpression();
  auto baseline = compile(expression);
  auto values = makeArrayVectorFromJson<int32_t>({"[1,2]", "[]", "[3]"});
  const auto prepared = baseline->prepare(batch(values));
  auto* lambda = expression.mutable_referred_expr(0)
                     ->mutable_expression()
                     ->mutable_scalar_function()
                     ->mutable_arguments(1)
                     ->mutable_value()
                     ->mutable_scalar_function();
  for (const int argument : {0, 1}) {
    lambda->mutable_arguments(argument)
        ->mutable_value()
        ->mutable_scalar_function()
        ->mutable_arguments(0)
        ->mutable_value()
        ->mutable_literal()
        ->set_string("input_0");
  }
  auto mangled = compile(expression);
  test::assertEqualVectors(values, mangled->evaluate(prepared)->getRowVector()->childAt(0));
  const auto other = mangled->prepare(batch(values));
  test::assertEqualVectors(values, baseline->evaluate(other)->getRowVector()->childAt(0));
  expression.mutable_base_schema()->add_names("extra");
  expression.mutable_base_schema()->mutable_struct_()->add_types()->mutable_i32();
  auto wider = compile(expression);
  assertGlutenError([&] { wider->evaluate(prepared); }, "Prepared input schema mismatch");

  expression = rtrimExpression();
  expression.clear_extensions();
  selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
  auto* record = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_struct_();
  record->add_names("original");
  record->add_types()->mutable_i32();
  auto original = compile(expression);
  auto nested = batch(makeRowVector({"original"}, {makeFlatVector<int32_t>({7, 9})}));
  const auto nestedPrepared = original->prepare(nested);
  record->set_names(0, "renamed");
  auto renamed = compile(expression);
  assertGlutenError([&] { renamed->evaluate(nestedPrepared); }, "Prepared input schema mismatch");
  record->mutable_types(0)->mutable_i64();
  auto differentType = compile(expression);
  assertGlutenError([&] { differentType->evaluate(nestedPrepared); }, "Prepared input schema mismatch");
}

TEST_P(VeloxExpressionEvaluatorTest, unsupportedEncodingsAreRejectedForEmptyNestedAndLazyInputs) {
  for (const bool flatMap : {false, true}) {
    for (const bool empty : {false, true}) {
      for (const auto* layout : {"plain", "nested", "lazy"}) {
        SCOPED_TRACE(flatMap);
        SCOPED_TRACE(empty);
        SCOPED_TRACE(layout);
        if (empty && std::string(layout) == "lazy") {
          continue;
        }
        auto expression = rtrimExpression();
        expression.clear_extensions();
        selectInput(expression.mutable_referred_expr(0)->mutable_expression(), 0);
        auto* declared = expression.mutable_base_schema()->mutable_struct_()->mutable_types(0);
        if (std::string(layout) == "nested") {
          declared = declared->mutable_struct_()->add_types();
        }
        VectorPtr column;
        if (flatMap) {
          declared->mutable_map()->mutable_key()->mutable_i32();
          declared->mutable_map()->mutable_value()->mutable_i32();
          column = std::make_shared<FlatMapVector>(
              pool(),
              MAP(INTEGER(), INTEGER()),
              nullptr,
              2,
              makeFlatVector<int32_t>({1}),
              std::vector<VectorPtr>{makeFlatVector<int32_t>({7, 9})},
              std::vector<BufferPtr>{});
        } else {
          declared->mutable_i32();
          column = std::make_shared<SequenceVector<int32_t>>(pool(), 2, makeFlatVector<int32_t>({7}), makeIndices({2}));
        }
        if (std::string(layout) == "nested") {
          column = makeRowVector({"col_0"}, {column});
        } else if (std::string(layout) == "lazy") {
          const auto physical = column;
          column = std::make_shared<LazyVector>(
              pool(), column->type(), 2, std::make_unique<test::SimpleVectorLoader>([physical](RowSet) {
                return physical;
              }));
        }
        auto input = std::make_shared<VeloxColumnarBatch>(std::make_shared<RowVector>(
            pool(), ROW({"source"}, {column->type()}), nullptr, empty ? 0 : 2, std::vector<VectorPtr>{column}));
        auto evaluator = compile(expression);
        assertGlutenError([&] { evaluator->prepareInput(input); }, "Unsupported input vector encoding");
      }
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsUnexpectedNativeResultTypes) {
  class IncorrectResultTypeFunction final : public exec::VectorFunction {
   public:
    void apply(
        const SelectivityVector& rows,
        std::vector<VectorPtr>& /*args*/,
        const TypePtr& /*outputType*/,
        exec::EvalCtx& context,
        VectorPtr& result) const override {
      context.ensureWritable(rows, BOOLEAN(), result);
      auto* values = result->asUnchecked<FlatVector<bool>>();
      rows.applyToSelected([&](auto row) { values->set(row, false); });
    }
  };

  const std::string name = "test_scalar_evaluator_incorrect_result_type";
  ASSERT_TRUE(exec::registerVectorFunction(
      name,
      {exec::FunctionSignatureBuilder().returnType("integer").argumentType("integer").build()},
      std::make_unique<IncorrectResultTypeFunction>()));
  auto expression = rtrimExpression();
  expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->mutable_i32();
  expression.mutable_extensions(0)->mutable_extension_function()->set_name(name + ":i32");
  expression.mutable_referred_expr(0)
      ->mutable_expression()
      ->mutable_scalar_function()
      ->mutable_output_type()
      ->mutable_i32();
  auto evaluator = compile(expression);
  assertGlutenError(
      [&] {
        evaluator->evaluate(batch(makeFlatVector<int32_t>({1, 2})));
      },
      "Native expression result type mismatch");
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsMalformedLambdaFunctions) {
  auto expression = identityTransformExpression();
  auto* lambda = expression.mutable_referred_expr(0)
                     ->mutable_expression()
                     ->mutable_scalar_function()
                     ->mutable_arguments(1)
                     ->mutable_value()
                     ->mutable_scalar_function();
  const auto parameter = lambda->arguments(1).value().scalar_function();
  lambda->clear_arguments();
  assertGlutenError([&] { compile(expression); }, "Lambda functions require a body and at least one parameter");
  lambda->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);
  assertGlutenError([&] { compile(expression); }, "Lambda functions require a body and at least one parameter");
  lambda->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);
  assertGlutenError([&] { compile(expression); }, "Lambda parameters must be named lambda variables");
  auto* invalidParameter = lambda->mutable_arguments(1)->mutable_value()->mutable_scalar_function();
  invalidParameter->CopyFrom(parameter);
  invalidParameter->set_function_reference(1);
  assertGlutenError([&] { compile(expression); }, "Lambda parameters must be named lambda variables");
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsMalformedNamedLambdaVariables) {
  auto expression = identityTransformExpression();
  auto* variable = expression.mutable_referred_expr(0)
                       ->mutable_expression()
                       ->mutable_scalar_function()
                       ->mutable_arguments(1)
                       ->mutable_value()
                       ->mutable_scalar_function()
                       ->mutable_arguments(1)
                       ->mutable_value()
                       ->mutable_scalar_function();
  const auto name = variable->arguments(0);
  variable->clear_arguments();
  assertGlutenError([&] { compile(expression); }, "Named lambda variables require exactly one string literal");
  variable->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);
  assertGlutenError([&] { compile(expression); }, "Named lambda variables require exactly one string literal");
  selectInput(variable->mutable_arguments(0)->mutable_value(), 0);
  assertGlutenError([&] { compile(expression); }, "Named lambda variables require exactly one string literal");
  variable->mutable_arguments(0)->CopyFrom(name);
  variable->add_arguments()->CopyFrom(name);
  assertGlutenError([&] { compile(expression); }, "Named lambda variables require exactly one string literal");
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsMalformedCompoundLiterals) {
  using Literal = ::substrait::Expression::Literal;
  std::vector<std::pair<Literal, std::string>> cases;
  Literal invalid;
  invalid.mutable_list();
  cases.emplace_back(invalid, "List literals must not be empty");
  invalid.Clear();
  invalid.mutable_struct_()->add_fields()->set_i32(1);
  invalid.mutable_struct_()->add_fields()->set_i32(2);
  invalid.mutable_struct_()->add_names("first");
  cases.emplace_back(invalid, "Struct literals require a name for every field");
  invalid.Clear();
  invalid.mutable_map();
  cases.emplace_back(invalid, "Map literals must not be empty");
  for (const bool missingKey : {false, true}) {
    invalid.Clear();
    auto* entry = invalid.mutable_map()->add_key_values();
    (missingKey ? entry->mutable_value() : entry->mutable_key())->set_i32(1);
    cases.emplace_back(invalid, "Map literal entries require both a key and a value");
  }
  for (const auto& [literal, message] : cases) {
    assertRejectedLiteral(literal, message);
  }
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsIncompatibleCompoundLiteralShapes) {
  ::substrait::Expression::Literal list;
  list.mutable_list()->add_values()->mutable_empty_list()->mutable_type()->mutable_i32();
  list.mutable_list()->add_values()->set_i32(1);
  assertGlutenError([&] { compile(literalExpression(list)); }, "List literal elements must have consistent types");
  for (const bool asKey : {false, true}) {
    ::substrait::Expression::Literal map;
    auto* first = map.mutable_map()->add_key_values();
    (asKey ? first->mutable_key() : first->mutable_value())->mutable_empty_list()->mutable_type()->mutable_i32();
    (asKey ? first->mutable_value() : first->mutable_key())->set_i32(1);
    auto* second = map.mutable_map()->add_key_values();
    second->mutable_key()->set_i32(2);
    second->mutable_value()->set_i32(3);
    assertGlutenError(
        [&] { compile(literalExpression(map)); }, "Map literal keys and values must have consistent types");
  }
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsMixedScalarLiteralTypes) {
  using Literal = ::substrait::Expression::Literal;
  std::vector<std::pair<Literal, Literal>> cases;
  Literal left;
  Literal right;
  left.set_i32(1);
  right.set_i64(2);
  cases.emplace_back(left, right);
  right.mutable_null()->mutable_i64();
  cases.emplace_back(left, right);
  left.mutable_null()->mutable_i32();
  cases.emplace_back(left, right);
  left.set_i8(1);
  right.set_i16(2);
  cases.emplace_back(left, right);
  left.set_fp32(1);
  right.set_fp64(2);
  cases.emplace_back(left, right);
  left.set_boolean(true);
  right.set_i32(1);
  cases.emplace_back(left, right);
  left.set_date(1);
  cases.emplace_back(left, right);
  left.set_string("value");
  right.set_binary("value");
  cases.emplace_back(left, right);
  left.set_timestamp(1);
  right.set_timestamp_tz(1);
  cases.emplace_back(left, right);
  left.mutable_decimal()->set_value(std::string(16, '\0'));
  left.mutable_decimal()->set_precision(10);
  left.mutable_decimal()->set_scale(2);
  right.set_i64(0);
  cases.emplace_back(left, right);
  right = left;
  right.mutable_decimal()->set_precision(11);
  cases.emplace_back(left, right);
  right.mutable_decimal()->set_precision(10);
  right.mutable_decimal()->set_scale(3);
  cases.emplace_back(left, right);
  right.mutable_null()->mutable_decimal()->set_precision(10);
  right.mutable_null()->mutable_decimal()->set_scale(3);
  cases.emplace_back(left, right);
  for (const auto& [first, second] : cases) {
    assertMismatchedLiteralTypes(first, second);
  }
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsMixedNestedLiteralTypes) {
  using Literal = ::substrait::Expression::Literal;
  Literal integers;
  integers.mutable_list()->add_values()->set_i32(1);
  Literal longs;
  longs.mutable_list()->add_values()->set_i64(2);
  assertMismatchedLiteralTypes(integers, longs);
  Literal empty;
  empty.mutable_empty_list()->mutable_type()->mutable_i64();
  assertMismatchedLiteralTypes(integers, empty);
  empty.mutable_null()->mutable_list()->mutable_type()->mutable_i64();
  assertMismatchedLiteralTypes(integers, empty);

  Literal record;
  record.mutable_struct_()->add_names("field");
  record.mutable_struct_()->add_fields()->CopyFrom(integers);
  auto other = record;
  other.mutable_struct_()->mutable_fields(0)->CopyFrom(longs);
  assertMismatchedLiteralTypes(record, other);
  other = record;
  other.mutable_struct_()->add_names("extra");
  other.mutable_struct_()->add_fields()->set_i32(1);
  assertMismatchedLiteralTypes(record, other);
  other.mutable_null()->mutable_struct_()->add_types()->mutable_list()->mutable_type()->mutable_i64();
  assertMismatchedLiteralTypes(record, other);

  Literal map;
  auto* entry = map.mutable_map()->add_key_values();
  entry->mutable_key()->set_i32(1);
  entry->mutable_value()->CopyFrom(integers);
  other = map;
  other.mutable_map()->mutable_key_values(0)->mutable_value()->CopyFrom(longs);
  assertMismatchedLiteralTypes(map, other);
  other = map;
  other.mutable_map()->mutable_key_values(0)->mutable_key()->set_i64(1);
  assertMismatchedLiteralTypes(map, other);
  other.mutable_empty_map()->mutable_key()->mutable_i32();
  other.mutable_empty_map()->mutable_value()->mutable_list()->mutable_type()->mutable_i64();
  assertMismatchedLiteralTypes(map, other);
  other.mutable_null()->mutable_map()->mutable_key()->mutable_i32();
  other.mutable_null()->mutable_map()->mutable_value()->mutable_list()->mutable_type()->mutable_i64();
  assertMismatchedLiteralTypes(map, other);
}

TEST_P(VeloxExpressionEvaluatorTest, decimalLiteralsRequireExactPayloadAndValidTypes) {
  using Literal = ::substrait::Expression::Literal;
  auto input = batch(makeFlatVector<std::string>({"unused"}));
  for (const int32_t precision : {10, 30}) {
    Literal literal;
    auto* decimal = literal.mutable_decimal();
    decimal->set_precision(precision);
    decimal->set_scale(2);
    for (const size_t size : {0, 1, 15, 17, 32}) {
      decimal->set_value(std::string(size, '\0'));
      assertRejectedLiteral(literal, "Decimal literal payload must contain exactly 16 bytes");
    }
    std::string bytes(16, '\0');
    bytes[0] = 42;
    decimal->set_value(bytes);
    auto output = compile(literalExpression(literal))->evaluate(input);
    VectorPtr expected;
    if (precision == 10) {
      expected = makeFlatVector<int64_t>({42}, DECIMAL(precision, 2));
    } else {
      expected = makeFlatVector<int128_t>({42}, DECIMAL(precision, 2));
    }
    test::assertEqualVectors(expected, output->getRowVector()->childAt(0));
    Literal nullable;
    nullable.mutable_list()->add_values()->CopyFrom(literal);
    auto* nullDecimal = nullable.mutable_list()->add_values()->mutable_null()->mutable_decimal();
    nullDecimal->set_precision(precision);
    nullDecimal->set_scale(2);
    auto expectedValues = BaseVector::create(expected->type(), 2, pool_.get());
    expectedValues->copy(expected.get(), 0, 0, 1);
    expectedValues->setNull(1, true);
    test::assertEqualVectors(
        makeArrayVector({0}, expectedValues),
        compile(literalExpression(nullable))->evaluate(input)->getRowVector()->childAt(0));
  }
  const std::string message = "Decimal types require precision in [1, 38] and scale in [0, precision]";
  for (const auto& [precision, scale] :
       std::vector<std::pair<int32_t, int32_t>>{{0, 0}, {39, 2}, {266, 2}, {10, -1}, {10, 11}, {10, 258}}) {
    Literal literal;
    literal.mutable_decimal()->set_value(std::string(16, '\0'));
    literal.mutable_decimal()->set_precision(precision);
    literal.mutable_decimal()->set_scale(scale);
    assertRejectedLiteral(literal, message);
    literal.mutable_null()->mutable_decimal()->set_precision(precision);
    literal.mutable_null()->mutable_decimal()->set_scale(scale);
    assertRejectedLiteral(literal, message);
    literal.mutable_empty_list()->mutable_type()->mutable_decimal()->set_precision(precision);
    literal.mutable_empty_list()->mutable_type()->mutable_decimal()->set_scale(scale);
    assertRejectedLiteral(literal, message);
  }
}

TEST_P(VeloxExpressionEvaluatorTest, validatesDecimalDeclarationsBeforeTypeConversion) {
  const std::string message = "Decimal types require precision in [1, 38] and scale in [0, precision]";
  for (const auto& [precision, scale] :
       std::vector<std::pair<int32_t, int32_t>>{{0, 0}, {39, 2}, {266, 2}, {10, -1}, {10, 11}, {10, 258}}) {
    ::substrait::Type decimal;
    decimal.mutable_decimal()->set_precision(precision);
    decimal.mutable_decimal()->set_scale(scale);
    ::substrait::Type list;
    list.mutable_list()->mutable_type()->CopyFrom(decimal);
    ::substrait::Type mapKey;
    mapKey.mutable_map()->mutable_key()->CopyFrom(decimal);
    mapKey.mutable_map()->mutable_value()->mutable_i32();
    ::substrait::Type mapValue;
    mapValue.mutable_map()->mutable_key()->mutable_i32();
    mapValue.mutable_map()->mutable_value()->CopyFrom(decimal);
    ::substrait::Type record;
    record.mutable_struct_()->add_types()->CopyFrom(decimal);
    for (const auto& type : {decimal, list, mapKey, mapValue, record}) {
      SCOPED_TRACE(type.DebugString());
      auto expression = rtrimExpression();
      expression.mutable_base_schema()->mutable_struct_()->mutable_types(0)->CopyFrom(type);
      assertGlutenError([&] { compile(expression); }, message);
      expression = rtrimExpression();
      auto* cast = expression.mutable_referred_expr(0)->mutable_expression()->mutable_cast();
      cast->mutable_type()->CopyFrom(type);
      cast->mutable_input()->mutable_literal()->set_string("1");
      cast->set_failure_behavior(::substrait::Expression::Cast::FAILURE_BEHAVIOR_RETURN_NULL);
      assertGlutenError([&] { compile(expression); }, message);
      expression = rtrimExpression();
      expression.mutable_referred_expr(0)
          ->mutable_expression()
          ->mutable_scalar_function()
          ->mutable_output_type()
          ->CopyFrom(type);
      assertGlutenError([&] { compile(expression); }, message);
    }
  }
}

TEST_P(VeloxExpressionEvaluatorTest, validatesNarrowIntegerLiteralRanges) {
  using Literal = ::substrait::Expression::Literal;
  auto input = batch(makeFlatVector<std::string>({"unused"}));
  for (const int32_t value : {-128, 127}) {
    Literal literal;
    literal.set_i8(value);
    test::assertEqualVectors(
        makeFlatVector<int8_t>({static_cast<int8_t>(value)}),
        compile(literalExpression(literal))->evaluate(input)->getRowVector()->childAt(0));
  }
  for (const int32_t value : {-32768, 32767}) {
    Literal literal;
    literal.set_i16(value);
    test::assertEqualVectors(
        makeFlatVector<int16_t>({static_cast<int16_t>(value)}),
        compile(literalExpression(literal))->evaluate(input)->getRowVector()->childAt(0));
  }
  for (const int32_t value : {-129, 128, std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max()}) {
    Literal literal;
    literal.set_i8(value);
    assertRejectedLiteral(literal, "i8 literal value is out of range");
  }
  for (const int32_t value :
       {-32769, 32768, std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max()}) {
    Literal literal;
    literal.set_i16(value);
    assertRejectedLiteral(literal, "i16 literal value is out of range");
  }
}

TEST_P(VeloxExpressionEvaluatorTest, decimalLiteralValuesMustFitDeclaredPrecision) {
  auto input = batch(makeFlatVector<std::string>({"unused"}));
  const std::string message = "Decimal literal value exceeds its declared precision";
  for (const int32_t precision : {1, 18, 19, 38}) {
    const auto limit = DecimalUtil::kPowersOfTen[precision];
    const int32_t scale = precision / 2;
    for (const int128_t value : {-limit + 1, int128_t{0}, limit - 1}) {
      SCOPED_TRACE(precision);
      VectorPtr expected;
      if (precision <= 18) {
        expected = makeFlatVector<int64_t>({static_cast<int64_t>(value)}, DECIMAL(precision, scale));
      } else {
        expected = makeFlatVector<int128_t>({value}, DECIMAL(precision, scale));
      }
      test::assertEqualVectors(
          expected,
          compile(literalExpression(decimalLiteral(value, precision, scale)))
              ->evaluate(input)
              ->getRowVector()
              ->childAt(0));
    }
    for (const int128_t value : {-limit, limit}) {
      assertRejectedLiteral(decimalLiteral(value, precision, scale), message);
    }
  }
  assertRejectedLiteral(decimalLiteral((int128_t{1} << 64) + 100, 10, 2), message);
  assertRejectedLiteral(decimalLiteral(std::numeric_limits<int128_t>::min(), 38, 0), message);
  assertRejectedLiteral(decimalLiteral(std::numeric_limits<int128_t>::max(), 38, 0), message);
}

TEST_P(VeloxExpressionEvaluatorTest, rejectsUnsupportedExpressionsAndReferences) {
  auto invalid = rtrimExpression();
  invalid.mutable_referred_expr(0)->mutable_expression()->mutable_window_function();
  assertGlutenError([&] { compile(invalid); }, "Unsupported scalar expression kind:");
  invalid = rtrimExpression();
  auto* function = invalid.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function();
  function->mutable_arguments(0)->mutable_value()->mutable_window_function();
  assertGlutenError([&] { compile(invalid); }, "Unsupported scalar expression kind:");
  invalid = rtrimExpression();
  invalid.mutable_referred_expr(0)
      ->mutable_expression()
      ->mutable_scalar_function()
      ->add_args()
      ->mutable_window_function();
  assertGlutenError([&] { compile(invalid); }, "Deprecated scalar function args are not supported");
  invalid = rtrimExpression();
  invalid.mutable_referred_expr(0)
      ->mutable_expression()
      ->mutable_scalar_function()
      ->mutable_arguments(0)
      ->mutable_type()
      ->mutable_string();
  assertGlutenError([&] { compile(invalid); }, "Only scalar value arguments are supported");
  invalid = rtrimExpression();
  invalid.mutable_referred_expr(0)->mutable_expression()->mutable_scalar_function()->add_options();
  assertGlutenError([&] { compile(invalid); }, "Scalar function options are not supported");
  invalid = rtrimExpression();
  auto* value = invalid.mutable_referred_expr(0)
                    ->mutable_expression()
                    ->mutable_scalar_function()
                    ->mutable_arguments(0)
                    ->mutable_value();
  value->mutable_selection()->mutable_outer_reference()->set_steps_out(1);
  assertGlutenError([&] { compile(invalid); }, "Only direct input field references are supported");
  invalid = rtrimExpression();
  selectInput(invalid.mutable_referred_expr(0)->mutable_expression(), 0);
  invalid.mutable_referred_expr(0)
      ->mutable_expression()
      ->mutable_selection()
      ->mutable_expression()
      ->mutable_literal()
      ->set_string("not a root reference");
  assertGlutenError([&] { compile(invalid); }, "Only direct input field references are supported");
  invalid = rtrimExpression();
  selectInput(invalid.mutable_referred_expr(0)->mutable_expression(), 1);
  VELOX_ASSERT_THROW(compile(invalid), "out of range");
  invalid = rtrimExpression();
  selectInput(invalid.mutable_referred_expr(0)->mutable_expression(), 0);
  invalid.mutable_referred_expr(0)
      ->mutable_expression()
      ->mutable_selection()
      ->mutable_direct_reference()
      ->mutable_list_element()
      ->set_offset(0);
  assertGlutenError([&] { compile(invalid); }, "Only struct field reference segments are supported");
}

INSTANTIATE_TEST_SUITE_P(
    EvaluationModes,
    VeloxExpressionEvaluatorTest,
    testing::Bool(),
    [](const testing::TestParamInfo<bool>& info) { return info.param ? "Simplified" : "Regular"; });

} // namespace gluten
