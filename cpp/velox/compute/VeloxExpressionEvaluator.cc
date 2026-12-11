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
#include "VeloxExpressionEvaluator.h"

#include <fmt/format.h>

#include <unordered_map>
#include <utility>

#include "compute/ProtobufUtils.h"
#include "substrait/SubstraitToVeloxExpr.h"
#include "substrait/extended_expression.pb.h"
#include "utils/Exception.h"
#include "velox/vector/LazyVector.h"

namespace gluten {
using namespace facebook::velox;

namespace {

void validateDecimalType(int32_t precision, int32_t scale) {
  GLUTEN_CHECK(
      precision >= 1 && precision <= LongDecimalType::kMaxPrecision && scale >= 0 && scale <= precision,
      "Decimal literals require precision in [1, 38] and scale in [0, precision]");
}

void validateLiteralType(const ::substrait::Type& type) {
  if (type.has_decimal()) {
    validateDecimalType(type.decimal().precision(), type.decimal().scale());
  } else if (type.has_list()) {
    validateLiteralType(type.list().type());
  } else if (type.has_map()) {
    validateLiteralType(type.map().key());
    validateLiteralType(type.map().value());
  } else if (type.has_struct_()) {
    for (const auto& field : type.struct_().types()) {
      validateLiteralType(field);
    }
  }
}

TypePtr parseLiteralType(const ::substrait::Type& type) {
  validateLiteralType(type);
  return SubstraitParser::parseType(type);
}

TypePtr validateLiteral(const ::substrait::Expression::Literal& literal) {
  switch (literal.literal_type_case()) {
    case ::substrait::Expression::Literal::kList: {
      const auto& values = literal.list().values();
      GLUTEN_CHECK(!values.empty(), "List literals must not be empty; use a typed empty_list");
      const auto type = validateLiteral(values.Get(0));
      for (int i = 1; i < values.size(); ++i) {
        GLUTEN_CHECK(
            type->equivalent(*validateLiteral(values.Get(i))), "List literal elements must have consistent types");
      }
      return ARRAY(type);
    }
    case ::substrait::Expression::Literal::kMap: {
      const auto& entries = literal.map().key_values();
      GLUTEN_CHECK(!entries.empty(), "Map literals must not be empty; use a typed empty_map");
      const auto validateEntry = [](const auto& entry) {
        GLUTEN_CHECK(entry.has_key() && entry.has_value(), "Map literal entries require both a key and a value");
        return std::make_pair(validateLiteral(entry.key()), validateLiteral(entry.value()));
      };
      const auto type = validateEntry(entries.Get(0));
      for (int i = 1; i < entries.size(); ++i) {
        const auto other = validateEntry(entries.Get(i));
        GLUTEN_CHECK(
            type.first->equivalent(*other.first) && type.second->equivalent(*other.second),
            "Map literal keys and values must have consistent types");
      }
      return MAP(type.first, type.second);
    }
    case ::substrait::Expression::Literal::kStruct: {
      GLUTEN_CHECK(
          literal.struct_().names_size() >= literal.struct_().fields_size(),
          "Struct literals require a name for every field");
      std::vector<std::string> names;
      std::vector<TypePtr> types;
      for (int i = 0; i < literal.struct_().fields_size(); ++i) {
        names.push_back(literal.struct_().names(i));
        types.push_back(validateLiteral(literal.struct_().fields(i)));
      }
      return ROW(std::move(names), std::move(types));
    }
    case ::substrait::Expression::Literal::kEmptyList:
      return ARRAY(parseLiteralType(literal.empty_list().type()));
    case ::substrait::Expression::Literal::kEmptyMap:
      return MAP(parseLiteralType(literal.empty_map().key()), parseLiteralType(literal.empty_map().value()));
    case ::substrait::Expression::Literal::kNull:
      return parseLiteralType(literal.null());
    case ::substrait::Expression::Literal::kDecimal:
      GLUTEN_CHECK(literal.decimal().value().size() == 16, "Decimal literal payload must contain exactly 16 bytes");
      validateDecimalType(literal.decimal().precision(), literal.decimal().scale());
      break;
    case ::substrait::Expression::Literal::kIntervalDayToSecond:
      return INTERVAL_DAY_TIME();
    default:
      break;
  }
  const auto type = SubstraitVeloxExprConverter::getScalarType(literal);
  GLUTEN_CHECK(type != nullptr, "Unsupported scalar literal type");
  return type;
}

void validateScalarExpression(
    const ::substrait::Expression& expression,
    const std::unordered_map<uint64_t, std::string>& functions) {
  switch (expression.rex_type_case()) {
    case ::substrait::Expression::kLiteral:
      validateLiteral(expression.literal());
      return;
    case ::substrait::Expression::kSelection: {
      const auto& selection = expression.selection();
      GLUTEN_CHECK(
          selection.has_direct_reference() && !selection.has_expression() && !selection.has_outer_reference(),
          "Only direct input field references are supported");
      const auto* segment = &selection.direct_reference();
      for (;;) {
        GLUTEN_CHECK(segment->has_struct_field(), "Only struct field reference segments are supported");
        if (!segment->struct_field().has_child()) {
          return;
        }
        segment = &segment->struct_field().child();
      }
    }
    case ::substrait::Expression::kScalarFunction: {
      const auto& function = expression.scalar_function();
      GLUTEN_CHECK(function.args_size() == 0, "Deprecated scalar function args are not supported");
      GLUTEN_CHECK(function.options_size() == 0, "Scalar function options are not supported");
      for (const auto& argument : function.arguments()) {
        GLUTEN_CHECK(argument.has_value(), "Only scalar value arguments are supported");
        validateScalarExpression(argument.value(), functions);
      }
      // These converter-only forms assume trusted argument shapes.
      const auto name = SubstraitParser::findVeloxFunction(functions, function.function_reference());
      if (name == "lambdafunction") {
        GLUTEN_CHECK(function.arguments_size() > 1, "Lambda functions require a body and at least one parameter");
        for (int i = 1; i < function.arguments_size(); ++i) {
          const auto& parameter = function.arguments(i).value();
          GLUTEN_CHECK(
              parameter.has_scalar_function() &&
                  SubstraitParser::findVeloxFunction(functions, parameter.scalar_function().function_reference()) ==
                      "namedlambdavariable",
              "Lambda parameters must be named lambda variables");
        }
      } else if (name == "namedlambdavariable") {
        GLUTEN_CHECK(
            function.arguments_size() == 1 && function.arguments(0).value().has_literal() &&
                function.arguments(0).value().literal().has_string(),
            "Named lambda variables require exactly one string literal");
      }
      return;
    }
    case ::substrait::Expression::kCast:
      validateScalarExpression(expression.cast().input(), functions);
      return;
    case ::substrait::Expression::kIfThen:
      for (const auto& branch : expression.if_then().ifs()) {
        validateScalarExpression(branch.if_(), functions);
        validateScalarExpression(branch.then(), functions);
      }
      if (expression.if_then().has_else_()) {
        validateScalarExpression(expression.if_then().else_(), functions);
      }
      return;
    case ::substrait::Expression::kSingularOrList:
      validateScalarExpression(expression.singular_or_list().value(), functions);
      for (const auto& option : expression.singular_or_list().options()) {
        validateScalarExpression(option, functions);
      }
      return;
    default:
      throw GlutenException(
          fmt::format("Unsupported scalar expression kind: {}", static_cast<int>(expression.rex_type_case())));
  }
}

} // namespace

VeloxExpressionEvaluator::VeloxExpressionEvaluator(
    std::shared_ptr<memory::MemoryPool> pool,
    std::shared_ptr<core::QueryCtx> queryCtx,
    const uint8_t* data,
    int32_t size)
    : pool_(std::move(pool)), queryCtx_(std::move(queryCtx)) {
  GLUTEN_CHECK(pool_ != nullptr, "Expression memory pool must not be null");
  GLUTEN_CHECK(pool_->isLeaf(), "Expression memory pool must be a leaf pool");
  GLUTEN_CHECK(queryCtx_ != nullptr, "Expression query context must not be null");
  GLUTEN_CHECK(data != nullptr && size > 0, "ExtendedExpression must not be empty");
  ::substrait::ExtendedExpression expression;
  GLUTEN_CHECK(parseProtobuf(data, size, &expression), "Invalid ExtendedExpression protobuf");
  GLUTEN_CHECK(
      expression.has_base_schema() && expression.base_schema().has_struct_(),
      "ExtendedExpression requires base_schema");
  GLUTEN_CHECK(
      expression.referred_expr_size() == 1,
      fmt::format("Expected exactly one referred scalar expression, got {}", expression.referred_expr_size()));
  const auto& reference = expression.referred_expr(0);
  GLUTEN_CHECK(reference.has_expression(), "Aggregate measures are not supported by the expression evaluator");
  GLUTEN_CHECK(
      reference.output_names_size() == 1,
      "Expected exactly one top-level output name; depth-first nested output names are not supported");
  GLUTEN_CHECK(!reference.output_names(0).empty(), "Output name must not be empty");
  GLUTEN_CHECK(
      !expression.advanced_extensions().has_enhancement(), "ExtendedExpression enhancements are not supported");
  std::unordered_map<uint64_t, std::string> functions;
  for (const auto& extension : expression.extensions()) {
    GLUTEN_CHECK(extension.has_extension_function(), "Only scalar function extensions are supported");
    const auto& function = extension.extension_function();
    GLUTEN_CHECK(
        !function.name().empty(),
        fmt::format("Function extension name must not be empty for anchor {}", function.function_anchor()));
    GLUTEN_CHECK(
        functions.emplace(function.function_anchor(), function.name()).second,
        fmt::format("Duplicate function extension anchor: {}", function.function_anchor()));
  }
  validateScalarExpression(reference.expression(), functions);
  auto inputTypes = SubstraitParser::parseNamedStruct(expression.base_schema());
  auto inputNames = SubstraitParser::makeNames("input", inputTypes.size());
  inputType_ = ROW(std::move(inputNames), std::move(inputTypes));
  SubstraitVeloxExprConverter converter(pool_.get(), functions);
  auto typed = converter.toVeloxExpr(reference.expression(), inputType_);
  GLUTEN_CHECK(typed != nullptr, "Expression conversion returned no expression");
  outputType_ = ROW({reference.output_names(0)}, {typed->type()});
  execCtx_ = std::make_unique<core::ExecCtx>(pool_.get(), queryCtx_.get());
  expressions_ = exec::makeExprSetFromFlag(std::vector<core::TypedExprPtr>{std::move(typed)}, execCtx_.get());
}

std::shared_ptr<VeloxColumnarBatch> VeloxExpressionEvaluator::prepareInput(
    const std::shared_ptr<ColumnarBatch>& input) {
  GLUTEN_CHECK(input != nullptr, "Input columnar batch must not be null");
  const auto batch = std::dynamic_pointer_cast<VeloxColumnarBatch>(input);
  GLUTEN_CHECK(batch != nullptr, "Expression input must be a native Velox batch");
  const auto row = batch->getRowVector();
  GLUTEN_CHECK(row != nullptr, "Input columnar batch contains no row vector");
  GLUTEN_CHECK(row->encoding() == VectorEncoding::Simple::ROW, "Expression input must be a CPU row vector");
  GLUTEN_CHECK(
      row->type()->equivalent(*inputType_),
      "Expression input schema mismatch: expected " + inputType_->toString() + ", got " + row->type()->toString());
  GLUTEN_CHECK(
      row->size() == input->numRows(),
      fmt::format("Input columnar batch row count mismatch: wrapper {}, vector {}", input->numRows(), row->size()));
  GLUTEN_CHECK(
      row->childrenSize() == inputType_->size() && row->children().size() == inputType_->size() &&
          input->numColumns() >= 0 && static_cast<size_t>(input->numColumns()) == row->children().size(),
      fmt::format(
          "Input columnar batch column count mismatch: expected {}, wrapper {}, vector {}",
          inputType_->size(),
          input->numColumns(),
          row->children().size()));
  GLUTEN_CHECK(
      !row->mayHaveNulls() || bits::countNulls(row->rawNulls(), 0, row->size()) == 0,
      "Top-level null rows are not supported");

  std::vector<VectorPtr> columns;
  for (size_t i = 0; i < row->children().size(); ++i) {
    const auto& column = row->childAt(i);
    GLUTEN_CHECK(column != nullptr, fmt::format("Input column {} must not be null", i));
    const auto& type = inputType_->childAt(i);
    GLUTEN_CHECK(
        column->type()->equivalent(*type),
        fmt::format(
            "Input column {} type mismatch: expected {}, got {}", i, type->toString(), column->type()->toString()));
    GLUTEN_CHECK(
        column->size() >= row->size(),
        fmt::format("Input column {} contains too few rows: expected {}, got {}", i, row->size(), column->size()));
    if (row->size() > 0 && isLazyNotLoaded(*column)) {
      LazyVector::ensureLoadedRows(column, SelectivityVector(row->size()));
    }
    if (row->size() > 0 && *column->type() != *type) {
      if (columns.empty()) {
        columns = row->children();
      }
      // Copy into the expected nested type rather than retyping shared vectors.
      auto normalized = BaseVector::create(type, row->size(), pool_.get());
      normalized->copy(column.get(), 0, 0, row->size());
      columns[i] = std::move(normalized);
    }
  }
  if (columns.empty()) {
    return batch;
  }
  return std::make_shared<VeloxColumnarBatch>(
      std::make_shared<RowVector>(pool_.get(), inputType_, nullptr, row->size(), std::move(columns)));
}

std::shared_ptr<VeloxColumnarBatch> VeloxExpressionEvaluator::evaluate(const std::shared_ptr<ColumnarBatch>& input) {
  const auto prepared = prepareInput(input);
  const auto row = prepared->getRowVector();
  if (row->size() == 0) {
    return std::make_shared<VeloxColumnarBatch>(BaseVector::create<RowVector>(outputType_, 0, pool_.get()));
  }
  RowVector boundInput(pool_.get(), inputType_, nullptr, row->size(), row->children());
  exec::EvalCtx context(execCtx_.get(), expressions_.get(), &boundInput);
  exec::LocalSelectivityVector rows(*execCtx_, row->size());
  rows->setAll();
  std::vector<VectorPtr> result(1);
  expressions_->eval(*rows, context, result);
  GLUTEN_CHECK(result[0] != nullptr, "Native expression returned no result");
  GLUTEN_CHECK(result[0]->size() >= row->size(), "Native expression returned too few rows");
  if (result[0]->size() > row->size()) {
    result[0] = result[0]->slice(0, row->size());
  }
  return std::make_shared<VeloxColumnarBatch>(
      std::make_shared<RowVector>(pool_.get(), outputType_, nullptr, row->size(), std::move(result)));
}

} // namespace gluten
