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
#include <folly/Range.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "compute/ProtobufUtils.h"
#include "substrait/SubstraitToVeloxExpr.h"
#include "substrait/extended_expression.pb.h"
#include "utils/Exception.h"
#include "velox/expression/CastExpr.h"
#include "velox/expression/ConstantExpr.h"
#include "velox/expression/SpecialFormRegistry.h"
#include "velox/expression/VectorFunction.h"
#include "velox/functions/sparksql/specialforms/DecimalRound.h"
#include "velox/functions/sparksql/specialforms/FromJson.h"
#include "velox/functions/sparksql/specialforms/GetArrayStructFields.h"
#include "velox/functions/sparksql/specialforms/GetStructField.h"
#include "velox/functions/sparksql/specialforms/MakeDecimal.h"
#include "velox/type/DecimalUtil.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/LazyVector.h"

namespace gluten {
using namespace facebook::velox;

namespace {

void validateDecimalType(int32_t precision, int32_t scale) {
  GLUTEN_CHECK(
      precision >= 1 && precision <= LongDecimalType::kMaxPrecision && scale >= 0 && scale <= precision,
      "Decimal types require precision in [1, 38] and scale in [0, precision]");
}

void validateType(const ::substrait::Type& type) {
  if (type.has_decimal()) {
    validateDecimalType(type.decimal().precision(), type.decimal().scale());
  } else if (type.has_list()) {
    validateType(type.list().type());
  } else if (type.has_map()) {
    validateType(type.map().key());
    validateType(type.map().value());
  } else if (type.has_struct_()) {
    for (const auto& field : type.struct_().types()) {
      validateType(field);
    }
  }
}

TypePtr parseLiteralType(const ::substrait::Type& type) {
  validateType(type);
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
      GLUTEN_CHECK(
          DecimalUtil::valueInPrecisionRange(
              SubstraitParser::getLiteralValue<int128_t>(literal), literal.decimal().precision()),
          "Decimal literal value exceeds its declared precision");
      break;
    case ::substrait::Expression::Literal::kI8:
      GLUTEN_CHECK(
          literal.i8() >= std::numeric_limits<int8_t>::min() && literal.i8() <= std::numeric_limits<int8_t>::max(),
          "i8 literal value is out of range");
      break;
    case ::substrait::Expression::Literal::kI16:
      GLUTEN_CHECK(
          literal.i16() >= std::numeric_limits<int16_t>::min() && literal.i16() <= std::numeric_limits<int16_t>::max(),
          "i16 literal value is out of range");
      break;
    case ::substrait::Expression::Literal::kIntervalYearToMonth:
    case ::substrait::Expression::Literal::kIntervalDayToSecond:
      throw GlutenException("Interval literals are not supported by the expression evaluator");
    default:
      break;
  }
  const auto type = SubstraitVeloxExprConverter::getScalarType(literal);
  GLUTEN_CHECK(type != nullptr, "Unsupported scalar literal type");
  return type;
}

using LambdaBindings = std::unordered_map<std::string, TypePtr>;
using LambdaScopes = std::vector<LambdaBindings>;

std::pair<std::string, TypePtr> validateNamedLambdaVariable(const ::substrait::Expression::ScalarFunction& function) {
  GLUTEN_CHECK(function.args_size() == 0, "Deprecated scalar function args are not supported");
  GLUTEN_CHECK(function.options_size() == 0, "Scalar function options are not supported");
  GLUTEN_CHECK(
      function.arguments_size() == 1 && function.arguments(0).has_value() &&
          function.arguments(0).value().has_literal() && function.arguments(0).value().literal().has_string(),
      "Named lambda variables require exactly one string literal");
  return {function.arguments(0).value().literal().string(), parseLiteralType(function.output_type())};
}

TypePtr validateScalarExpression(
    const ::substrait::Expression& expression,
    const std::unordered_map<uint64_t, std::string>& functions,
    std::unordered_set<std::string>& lambdaNames,
    const LambdaScopes& lambdaScopes,
    const RowTypePtr& inputType) {
  switch (expression.rex_type_case()) {
    case ::substrait::Expression::kLiteral:
      return validateLiteral(expression.literal());
    case ::substrait::Expression::kSelection: {
      const auto& selection = expression.selection();
      GLUTEN_CHECK(
          selection.has_direct_reference() && !selection.has_expression() && !selection.has_outer_reference(),
          "Only direct input field references are supported");
      const auto* segment = &selection.direct_reference();
      for (;;) {
        GLUTEN_CHECK(segment->has_struct_field(), "Only struct field reference segments are supported");
        if (!segment->struct_field().has_child()) {
          break;
        }
        segment = &segment->struct_field().child();
      }
      return SubstraitVeloxExprConverter::toVeloxExpr(selection, inputType)->type();
    }
    case ::substrait::Expression::kScalarFunction: {
      const auto& function = expression.scalar_function();
      validateType(function.output_type());
      GLUTEN_CHECK(function.args_size() == 0, "Deprecated scalar function args are not supported");
      GLUTEN_CHECK(function.options_size() == 0, "Scalar function options are not supported");
      const auto name = SubstraitParser::findVeloxFunction(functions, function.function_reference());
      if (name == "lambdafunction") {
        GLUTEN_CHECK(function.arguments_size() > 1, "Lambda functions require a body and at least one parameter");
        LambdaBindings bindings;
        std::vector<TypePtr> parameterTypes;
        for (int i = 1; i < function.arguments_size(); ++i) {
          GLUTEN_CHECK(function.arguments(i).has_value(), "Only scalar value arguments are supported");
          const auto& parameter = function.arguments(i).value();
          GLUTEN_CHECK(
              parameter.has_scalar_function() &&
                  SubstraitParser::findVeloxFunction(functions, parameter.scalar_function().function_reference()) ==
                      "namedlambdavariable",
              "Lambda parameters must be named lambda variables");
          auto [parameterName, parameterType] = validateNamedLambdaVariable(parameter.scalar_function());
          GLUTEN_CHECK(
              bindings.emplace(parameterName, parameterType).second, "Duplicate lambda parameter: " + parameterName);
          lambdaNames.insert(parameterName);
          parameterTypes.push_back(std::move(parameterType));
        }
        GLUTEN_CHECK(function.arguments(0).has_value(), "Only scalar value arguments are supported");
        auto nestedScopes = lambdaScopes;
        nestedScopes.push_back(std::move(bindings));
        const auto bodyType =
            validateScalarExpression(function.arguments(0).value(), functions, lambdaNames, nestedScopes, inputType);
        const auto declaredType = parseLiteralType(function.output_type());
        GLUTEN_CHECK(
            declaredType->equivalent(*bodyType),
            fmt::format(
                "Lambda result type mismatch: expected {}, got {}", declaredType->toString(), bodyType->toString()));
        return std::make_shared<FunctionType>(std::move(parameterTypes), bodyType);
      } else if (name == "namedlambdavariable") {
        const auto [variableName, variableType] = validateNamedLambdaVariable(function);
        for (auto scope = lambdaScopes.rbegin(); scope != lambdaScopes.rend(); ++scope) {
          const auto binding = scope->find(variableName);
          if (binding != scope->end()) {
            GLUTEN_CHECK(
                variableType->equivalent(*binding->second),
                fmt::format(
                    "Lambda variable '{}' type mismatch: expected {}, got {}",
                    variableName,
                    binding->second->toString(),
                    variableType->toString()));
            return variableType;
          }
        }
        throw GlutenException("Unbound lambda variable: " + variableName);
      }
      for (const auto& argument : function.arguments()) {
        GLUTEN_CHECK(argument.has_value(), "Only scalar value arguments are supported");
        validateScalarExpression(argument.value(), functions, lambdaNames, lambdaScopes, inputType);
      }
      return parseLiteralType(function.output_type());
    }
    case ::substrait::Expression::kCast:
      validateScalarExpression(expression.cast().input(), functions, lambdaNames, lambdaScopes, inputType);
      return parseLiteralType(expression.cast().type());
    case ::substrait::Expression::kIfThen: {
      GLUTEN_CHECK(!expression.if_then().ifs().empty(), "If clause expected");
      TypePtr outputType;
      for (const auto& branch : expression.if_then().ifs()) {
        validateScalarExpression(branch.if_(), functions, lambdaNames, lambdaScopes, inputType);
        const auto thenType = validateScalarExpression(branch.then(), functions, lambdaNames, lambdaScopes, inputType);
        if (!outputType) {
          outputType = thenType;
        }
      }
      if (expression.if_then().has_else_()) {
        validateScalarExpression(expression.if_then().else_(), functions, lambdaNames, lambdaScopes, inputType);
      }
      return outputType;
    }
    case ::substrait::Expression::kSingularOrList: {
      const auto& membership = expression.singular_or_list();
      validateScalarExpression(membership.value(), functions, lambdaNames, lambdaScopes, inputType);
      GLUTEN_CHECK(!membership.options().empty(), "Membership requires at least one literal option");
      TypePtr optionType;
      for (const auto& option : membership.options()) {
        GLUTEN_CHECK(option.has_literal(), "Membership options must be literals");
        const auto type = validateLiteral(option.literal());
        GLUTEN_CHECK(!optionType || optionType->equivalent(*type), "Membership options must have consistent types");
        optionType = type;
      }
      GLUTEN_CHECK(
          optionType->isPrimitiveType() ||
              std::all_of(
                  membership.options().begin(),
                  membership.options().end(),
                  [](const auto& option) { return option.literal().has_null(); }),
          "Non-null complex membership options are not supported");
      return BOOLEAN();
    }
    default:
      throw GlutenException(
          fmt::format("Unsupported scalar expression kind: {}", static_cast<int>(expression.rex_type_case())));
  }
}

TypePtr resolveStructFieldType(const core::CallTypedExpr& call, bool array, core::ExecCtx* execCtx) {
  const auto& inputs = call.inputs();
  GLUTEN_CHECK(inputs.size() == 2, "Struct field extraction requires two arguments");
  const auto& type = inputs[0]->type();
  GLUTEN_CHECK(
      array ? type->kind() == TypeKind::ARRAY && type->childAt(0)->kind() == TypeKind::ROW
            : type->kind() == TypeKind::ROW,
      "Struct field extraction requires a row or array of rows");
  GLUTEN_CHECK(inputs[1]->type()->kind() == TypeKind::INTEGER, "Struct field ordinal must be INTEGER");
  // Use the same native constant folding as construction, including constant expressions beyond literals.
  auto ordinalExpressions = exec::makeExprSetFromFlag(std::vector<core::TypedExprPtr>{inputs[1]}, execCtx);
  const auto* constant = dynamic_cast<const exec::ConstantExpr*>(ordinalExpressions->expr(0).get());
  GLUTEN_CHECK(constant != nullptr, "Struct field ordinal must be constant");
  const auto& value = constant->value();
  GLUTEN_CHECK(
      value->type()->kind() == TypeKind::INTEGER && value->isConstantEncoding() && !value->isNullAt(0),
      "Struct field ordinal must be a non-null INTEGER constant");
  const auto ordinal = value->asUnchecked<ConstantVector<int32_t>>()->valueAt(0);
  const auto& rowType = array ? type->childAt(0) : type;
  GLUTEN_CHECK(ordinal >= 0 && static_cast<size_t>(ordinal) < rowType->size(), "Struct field ordinal is out of range");
  return array ? ARRAY(rowType->childAt(ordinal)) : rowType->childAt(ordinal);
}

void validateFunctionReturnTypes(const core::ITypedExpr& expression, core::ExecCtx* execCtx) {
  for (const auto& input : expression.inputs()) {
    validateFunctionReturnTypes(*input, execCtx);
  }
  if (expression.isLambdaKind()) {
    validateFunctionReturnTypes(*expression.asUnchecked<core::LambdaTypedExpr>()->body(), execCtx);
  }
  if (!expression.isCallKind()) {
    return;
  }
  const auto* call = expression.asUnchecked<core::CallTypedExpr>();
  const auto name = exec::sanitizeName(call->name());
  std::vector<TypePtr> inputTypes;
  inputTypes.reserve(call->inputs().size());
  for (const auto& input : call->inputs()) {
    inputTypes.push_back(input->type());
  }
  TypePtr expected;
  if (auto* specialForm = exec::specialFormRegistry().getSpecialForm(call->name())) {
    // These forms validate explicit result types during native construction, not argument-type inference.
    if (dynamic_cast<exec::CastCallToSpecialForm*>(specialForm) ||
        dynamic_cast<exec::TryCastCallToSpecialForm*>(specialForm) ||
        dynamic_cast<functions::sparksql::MakeDecimalCallToSpecialForm*>(specialForm) ||
        dynamic_cast<functions::sparksql::FromJsonCallToSpecialForm*>(specialForm) ||
        name == functions::sparksql::kRoundDecimal || name == functions::sparksql::kCeilDecimal ||
        name == functions::sparksql::kFloorDecimal) {
      return;
    }
    if (dynamic_cast<functions::sparksql::GetStructFieldCallToSpecialForm*>(specialForm)) {
      expected = resolveStructFieldType(*call, false, execCtx);
    } else if (dynamic_cast<functions::sparksql::GetArrayStructFieldsCallToSpecialForm*>(specialForm)) {
      expected = resolveStructFieldType(*call, true, execCtx);
    } else {
      expected = specialForm->resolveType(inputTypes);
    }
  } else {
    // Velox checks simple-function return types during compilation, but not vector-function return types.
    expected = exec::resolveVectorFunction(call->name(), inputTypes);
    if (name == "array" && inputTypes.empty() && call->type()->isArray() && expected && expected->isArray() &&
        expected->childAt(0)->isUnknown()) {
      // The zero-argument constructor uses the declared element type, not its UNKNOWN signature.
      return;
    }
  }
  if (expected) {
    GLUTEN_CHECK(
        expected->equivalent(*call->type()),
        fmt::format(
            "Scalar function '{}' return type mismatch: expected {}, got {}",
            call->name(),
            expected->toString(),
            call->type()->toString()));
  }
}

// Retain identities even when initialized wrappers replace their source vectors.
using VectorRows = std::unordered_map<VectorPtr, SelectivityVector>;

std::optional<vector_size_t> inputWrappedIndex(const BaseVector& vector, vector_size_t row) {
  const auto index = vector.isConstantEncoding() ? 0 : row;
  if (vector.rawNulls() && bits::isBitNull(vector.rawNulls(), index)) {
    return std::nullopt;
  }
  return vector.wrapInfo()->as<vector_size_t>()[index];
}

void validateInputEncoding(const BaseVector& vector) {
  bool compatible = true;
  switch (vector.encoding()) {
    case VectorEncoding::Simple::ROW:
      compatible = vector.typeKind() == TypeKind::ROW;
      break;
    case VectorEncoding::Simple::ARRAY:
      compatible = vector.typeKind() == TypeKind::ARRAY;
      break;
    case VectorEncoding::Simple::MAP:
      compatible = vector.typeKind() == TypeKind::MAP;
      break;
    case VectorEncoding::Simple::FLAT:
    case VectorEncoding::Simple::BIASED:
      compatible = vector.type()->isPrimitiveType();
      break;
    case VectorEncoding::Simple::LAZY:
    case VectorEncoding::Simple::DICTIONARY:
    case VectorEncoding::Simple::CONSTANT:
      return;
    default:
      throw GlutenException(
          "Unsupported input vector encoding: only flat, biased, row, array, map and lazy/wrappers are supported");
  }
  GLUTEN_CHECK(compatible, "Input vector encoding is incompatible with its type");
}

template <typename Visitor>
void visitVectorRows(const VectorPtr& vector, const SelectivityVector& rows, const Visitor& visitor) {
  if (!rows.hasSelections()) {
    return;
  }
  GLUTEN_CHECK(vector != nullptr, "Selected input fields must not contain null vector pointers");
  GLUTEN_CHECK(rows.end() <= vector->size(), "Selected input fields contain too few rows");
  validateInputEncoding(*vector);
  if (!visitor(vector, rows)) {
    return;
  }
  switch (vector->encoding()) {
    case VectorEncoding::Simple::LAZY: {
      const auto& loaded = vector->asUnchecked<LazyVector>()->loadedVectorShared();
      GLUTEN_CHECK(
          loaded && loaded->type()->equivalent(*vector->type()), "Input lazy vector materialized an incompatible type");
      visitVectorRows(loaded, rows, visitor);
      return;
    }
    case VectorEncoding::Simple::DICTIONARY:
    case VectorEncoding::Simple::CONSTANT: {
      const auto& values = vector->valueVector();
      if (!values) {
        return;
      }
      GLUTEN_CHECK(values->type()->equivalent(*vector->type()), "Input wrapper base type mismatch");
      SelectivityVector baseRows(values->size(), false);
      rows.applyToSelected([&](vector_size_t row) {
        if (const auto index = inputWrappedIndex(*vector, row)) {
          GLUTEN_CHECK(*index >= 0 && *index < values->size(), "Input wrapper index is out of range");
          baseRows.setValid(*index, true);
        }
      });
      baseRows.updateBounds();
      visitVectorRows(values, baseRows, visitor);
      return;
    }
    case VectorEncoding::Simple::ROW: {
      const auto* row = vector->asUnchecked<RowVector>();
      GLUTEN_CHECK(
          row->childrenSize() == vector->type()->size() && row->children().size() == vector->type()->size(),
          "Input row child count mismatch");
      auto nonNullRows = rows;
      if (vector->rawNulls()) {
        nonNullRows.deselectNulls(vector->rawNulls(), rows.begin(), rows.end());
      }
      if (!nonNullRows.hasSelections()) {
        return;
      }
      for (size_t i = 0; i < row->children().size(); ++i) {
        const auto& child = row->childAt(i);
        GLUTEN_CHECK(child != nullptr, "Input row child must not be null");
        GLUTEN_CHECK(child->type()->equivalent(*vector->type()->childAt(i)), "Input row child type mismatch");
        visitVectorRows(child, nonNullRows, visitor);
      }
      return;
    }
    case VectorEncoding::Simple::ARRAY:
    case VectorEncoding::Simple::MAP: {
      const bool array = vector->encoding() == VectorEncoding::Simple::ARRAY;
      const auto& values =
          array ? vector->asUnchecked<ArrayVector>()->elements() : vector->asUnchecked<MapVector>()->mapValues();
      GLUTEN_CHECK(values != nullptr, "Input collection values must not be null");
      GLUTEN_CHECK(
          values->type()->equivalent(*vector->type()->childAt(array ? 0 : 1)), "Input collection value type mismatch");
      const auto* collection = vector->asUnchecked<ArrayVectorBase>();
      SelectivityVector entries(values->size(), false);
      rows.applyToSelected([&](vector_size_t row) {
        if (!vector->isNullAt(row)) {
          const auto offset = collection->offsetAt(row);
          const auto size = collection->sizeAt(row);
          GLUTEN_CHECK(
              offset >= 0 && size >= 0 && offset <= values->size() && size <= values->size() - offset,
              "Input collection entry range is out of bounds");
          entries.setValidRange(offset, offset + size, true);
        }
      });
      entries.updateBounds();
      visitVectorRows(values, entries, visitor);
      if (!array) {
        const auto& keys = vector->asUnchecked<MapVector>()->mapKeys();
        GLUTEN_CHECK(keys != nullptr, "Input map keys must not be null");
        GLUTEN_CHECK(keys->type()->equivalent(*vector->type()->childAt(0)), "Input map key type mismatch");
        visitVectorRows(keys, entries, visitor);
      }
      return;
    }
    case VectorEncoding::Simple::FLAT:
    case VectorEncoding::Simple::BIASED:
      return;
    default:
      throw GlutenException("Unsupported input vector encoding during lazy preparation");
  }
}

bool validateInputStructure(const VectorPtr& vector) {
  validateInputEncoding(*vector);
  if (vector->isLazy()) {
    const auto* lazy = vector->asUnchecked<LazyVector>();
    if (lazy->isLoaded()) {
      const auto& loaded = lazy->loadedVectorShared();
      GLUTEN_CHECK(
          loaded && loaded->type()->equivalent(*vector->type()), "Input lazy vector materialized an incompatible type");
      validateInputStructure(loaded);
    }
    return true;
  }
  if (vector->encoding() == VectorEncoding::Simple::DICTIONARY || vector->isConstantEncoding()) {
    bool wrapped = vector->encoding() == VectorEncoding::Simple::DICTIONARY;
    const auto& values = vector->valueVector();
    if (values) {
      GLUTEN_CHECK(values->type()->equivalent(*vector->type()), "Input wrapper base type mismatch");
      wrapped = validateInputStructure(values) || wrapped;
    }
    return wrapped;
  }
  bool wrapped = false;
  if (vector->encoding() == VectorEncoding::Simple::ROW) {
    const auto* row = vector->asUnchecked<RowVector>();
    GLUTEN_CHECK(
        row->childrenSize() == vector->type()->size() && row->children().size() == vector->type()->size(),
        "Input row child count mismatch");
    for (size_t i = 0; i < row->children().size(); ++i) {
      const auto& child = row->childAt(i);
      if (child) {
        GLUTEN_CHECK(child->type()->equivalent(*vector->type()->childAt(i)), "Input row child type mismatch");
        wrapped = validateInputStructure(child) || wrapped;
      } else {
        wrapped = true;
      }
    }
    row->invalidateContainsLazyNotLoaded();
  } else if (vector->encoding() == VectorEncoding::Simple::ARRAY || vector->encoding() == VectorEncoding::Simple::MAP) {
    const bool array = vector->encoding() == VectorEncoding::Simple::ARRAY;
    const auto& values =
        array ? vector->asUnchecked<ArrayVector>()->elements() : vector->asUnchecked<MapVector>()->mapValues();
    GLUTEN_CHECK(values != nullptr, "Input collection values must not be null");
    GLUTEN_CHECK(
        values->type()->equivalent(*vector->type()->childAt(array ? 0 : 1)), "Input collection value type mismatch");
    wrapped = validateInputStructure(values);
    if (!array) {
      const auto& keys = vector->asUnchecked<MapVector>()->mapKeys();
      GLUTEN_CHECK(keys != nullptr, "Input map keys must not be null");
      GLUTEN_CHECK(keys->type()->equivalent(*vector->type()->childAt(0)), "Input map key type mismatch");
      wrapped = validateInputStructure(keys) || wrapped;
    }
  }
  return wrapped;
}

bool hasLazyBacking(const VectorPtr& vector) {
  const auto* base = vector.get();
  while ((base->encoding() == VectorEncoding::Simple::DICTIONARY || base->isConstantEncoding()) &&
         base->valueVector()) {
    base = base->valueVector().get();
  }
  if (base->isLazy()) {
    return true;
  }
  if (base->encoding() == VectorEncoding::Simple::ROW) {
    const auto& children = base->asUnchecked<RowVector>()->children();
    return std::any_of(
        children.begin(), children.end(), [](const VectorPtr& child) { return child && hasLazyBacking(child); });
  }
  return false;
}

struct ResolvedInputRow {
  const BaseVector* base;
  vector_size_t index;
};

// Native decoding may initialize complex wrappers and load descendants hidden by null parents.
std::optional<ResolvedInputRow> resolveInputRow(const VectorPtr& vector, vector_size_t index) {
  const auto* base = vector.get();
  for (;;) {
    GLUTEN_CHECK(index >= 0 && index < base->size(), "Normalized input row index is out of bounds");
    if (base->isLazy()) {
      const auto* lazy = base->asUnchecked<LazyVector>();
      GLUTEN_CHECK(lazy->isLoaded(), "Selected lazy input must be materialized before normalization");
      base = lazy->loadedVectorShared().get();
    } else if (
        (base->encoding() == VectorEncoding::Simple::DICTIONARY || base->isConstantEncoding()) && base->valueVector()) {
      const auto wrapped = inputWrappedIndex(*base, index);
      if (!wrapped) {
        return std::nullopt;
      }
      index = *wrapped;
      base = base->valueVector().get();
    } else {
      if (base->isNullAt(index)) {
        return std::nullopt;
      }
      return ResolvedInputRow{base, index};
    }
  }
}

VectorPtr normalizeInputVector(
    const VectorPtr& vector,
    const TypePtr& type,
    memory::MemoryPool* pool,
    vector_size_t size,
    const std::vector<vector_size_t>* mapping = nullptr,
    const BufferPtr& parentNulls = nullptr) {
  GLUTEN_CHECK(
      size >= 0 && (mapping ? mapping->size() == static_cast<size_t>(size) : size <= vector->size()),
      "Normalized input row range is out of bounds");
  if (size == 0) {
    return BaseVector::create(type, 0, pool);
  }
  BufferPtr nulls;
  std::vector<vector_size_t> indices(size, 0);
  const BaseVector* base = nullptr;
  for (vector_size_t row = 0; row < size; ++row) {
    const auto resolved = parentNulls && bits::isBitNull(parentNulls->as<uint64_t>(), row)
        ? std::optional<ResolvedInputRow>{}
        : resolveInputRow(vector, mapping ? (*mapping)[row] : row);
    if (!resolved) {
      if (!nulls) {
        nulls = AlignedBuffer::allocate<uint64_t>(bits::nwords(size), pool, bits::kNotNull64);
      }
      bits::setNull(nulls->asMutable<uint64_t>(), row);
    } else {
      indices[row] = resolved->index;
      base = resolved->base;
    }
  }
  if (!base) {
    return BaseVector::createNullConstant(type, size, pool);
  }
  if (type->kind() == TypeKind::ROW) {
    GLUTEN_CHECK(base->encoding() == VectorEncoding::Simple::ROW, "Input row normalization requires a row base");
    const auto* source = base->asUnchecked<RowVector>();
    std::vector<VectorPtr> children;
    children.reserve(type->size());
    for (size_t i = 0; i < type->size(); ++i) {
      children.push_back(normalizeInputVector(source->childAt(i), type->childAt(i), pool, size, &indices, nulls));
    }
    return std::make_shared<RowVector>(pool, type, nulls, size, std::move(children));
  }
  if (type->kind() == TypeKind::ARRAY || type->kind() == TypeKind::MAP) {
    const bool array = type->kind() == TypeKind::ARRAY;
    GLUTEN_CHECK(
        base->encoding() == (array ? VectorEncoding::Simple::ARRAY : VectorEncoding::Simple::MAP),
        "Input collection normalization requires a compatible base");
    const auto* source = base->asUnchecked<ArrayVectorBase>();
    auto offsets = AlignedBuffer::allocate<vector_size_t>(size, pool);
    auto sizes = AlignedBuffer::allocate<vector_size_t>(size, pool);
    auto* rawOffsets = offsets->asMutable<vector_size_t>();
    auto* rawSizes = sizes->asMutable<vector_size_t>();
    std::vector<vector_size_t> entries;
    for (vector_size_t row = 0; row < size; ++row) {
      rawOffsets[row] = static_cast<vector_size_t>(entries.size());
      rawSizes[row] = nulls && bits::isBitNull(nulls->as<uint64_t>(), row) ? 0 : source->sizeAt(indices[row]);
      GLUTEN_CHECK(
          static_cast<size_t>(rawSizes[row]) <=
              static_cast<size_t>(std::numeric_limits<vector_size_t>::max()) - entries.size(),
          "Normalized input collection contains too many entries");
      if (rawSizes[row] > 0) {
        const auto offset = source->offsetAt(indices[row]);
        for (vector_size_t entry = 0; entry < rawSizes[row]; ++entry) {
          entries.push_back(offset + entry);
        }
      }
    }
    const auto normalizeEntries = [&](const VectorPtr& values, const TypePtr& valueType) {
      return normalizeInputVector(values, valueType, pool, static_cast<vector_size_t>(entries.size()), &entries);
    };
    if (array) {
      const auto* values = base->asUnchecked<ArrayVector>();
      return std::make_shared<ArrayVector>(
          pool, type, nulls, size, offsets, sizes, normalizeEntries(values->elements(), type->childAt(0)));
    }
    const auto* values = base->asUnchecked<MapVector>();
    return std::make_shared<MapVector>(
        pool,
        type,
        nulls,
        size,
        offsets,
        sizes,
        normalizeEntries(values->mapKeys(), type->childAt(0)),
        normalizeEntries(values->mapValues(), type->childAt(1)));
  }
  auto result = BaseVector::create(type, size, pool);
  // Native wrapper construction can validate or initialize unselected backing rows.
  std::vector<BaseVector::CopyRange> ranges;
  for (vector_size_t row = 0; row < size; ++row) {
    if (nulls && bits::isBitNull(nulls->as<uint64_t>(), row)) {
      result->setNull(row, true);
    } else {
      const BaseVector::CopyRange next{indices[row], row, 1};
      if (!ranges.empty() && ranges.back().mergeable(next)) {
        ++ranges.back().count;
      } else {
        ranges.push_back(next);
      }
    }
  }
  result->copyRanges(base, folly::Range<const BaseVector::CopyRange*>(ranges.data(), ranges.size()));
  return result;
}

void recordLoadedRows(const VectorPtr& vector, const SelectivityVector& rows, VectorRows& loadedRows) {
  SelectivityVector materialized(vector->size(), false);
  materialized.select(rows);
  const auto [entry, inserted] = loadedRows.try_emplace(vector, std::move(materialized));
  if (!inserted) {
    // Sharing is safe only where every loader guarantees materialization.
    entry->second.intersect(materialized);
  }
}

void validateLazyWrapperFootprint(const VectorPtr& vector, const VectorRows& pending, const VectorRows& loadedRows) {
  if (vector->isLazy()) {
    const auto* lazy = vector->asUnchecked<LazyVector>();
    if (lazy->isLoaded()) {
      validateLazyWrapperFootprint(lazy->loadedVectorShared(), pending, loadedRows);
    }
    return;
  }
  if (vector->encoding() == VectorEncoding::Simple::ROW) {
    // RowVector::loadedVector initializes every child, including children hidden by null rows.
    for (const auto& child : vector->asUnchecked<RowVector>()->children()) {
      if (child) {
        validateLazyWrapperFootprint(child, pending, loadedRows);
      }
    }
    return;
  }
  if (vector->encoding() != VectorEncoding::Simple::DICTIONARY && !vector->isConstantEncoding()) {
    return;
  }
  const auto validate = [&](const VectorPtr& base, const SelectivityVector& rows) {
    if (const auto loaded = loadedRows.find(base); loaded != loadedRows.end()) {
      GLUTEN_CHECK(
          rows.isSubset(loaded->second),
          "Lazy input wrapper has an unselected physical footprint; prepare a logically bounded wrapper first");
    }
    if (base->isLazy() && !base->asUnchecked<LazyVector>()->isLoaded()) {
      if (const auto required = pending.find(base); required != pending.end()) {
        GLUTEN_CHECK(
            rows.isSubset(required->second),
            "Lazy input wrapper has an unselected physical footprint; prepare a logically bounded wrapper first");
      }
      return false;
    }
    return true;
  };
  visitVectorRows(vector, SelectivityVector(vector->size()), validate);
  if (const auto& values = vector->valueVector()) {
    validateLazyWrapperFootprint(values, pending, loadedRows);
  }
}

std::vector<VectorPtr> loadLazyInputs(const RowVectorPtr& row) {
  const SelectivityVector logicalRows(row->size());
  VectorRows loadedRows;
  std::unordered_set<VectorPtr> initialVectors;
  std::unordered_set<VectorPtr> wrapperSet;
  std::vector<VectorPtr> wrappers;
  bool initialCollection = true;
  for (;;) {
    VectorRows pending;
    std::vector<VectorPtr> pendingOrder;
    const auto collect = [&](const VectorPtr& vector, const SelectivityVector& rows) {
      // Existing materialized inputs are not partial outputs of these loaders.
      if (initialCollection && !vector->isLazy()) {
        initialVectors.insert(vector);
      }
      const auto loaded = loadedRows.find(vector);
      GLUTEN_CHECK(
          loaded == loadedRows.end() || rows.isSubset(loaded->second),
          "Lazy loader exposed an alias to rows that were not materialized");
      if ((vector->encoding() == VectorEncoding::Simple::DICTIONARY || vector->isConstantEncoding()) &&
          vector->valueVector() && hasLazyBacking(vector)) {
        if (wrapperSet.insert(vector).second) {
          wrappers.push_back(vector);
        }
      }
      if (vector->isLazy() && !vector->asUnchecked<LazyVector>()->isLoaded()) {
        const auto [entry, inserted] = pending.try_emplace(vector);
        if (inserted) {
          pendingOrder.push_back(vector);
        }
        entry->second.select(rows);
        return false;
      }
      return true;
    };
    for (const auto& column : row->children()) {
      visitVectorRows(column, logicalRows, collect);
    }
    initialCollection = false;
    for (const auto& wrapper : wrappers) {
      validateLazyWrapperFootprint(wrapper, pending, loadedRows);
    }
    if (pending.empty()) {
      break;
    }
    for (const auto& vector : pendingOrder) {
      const auto& required = pending.at(vector);
      const auto* lazy = vector->asUnchecked<LazyVector>();
      GLUTEN_CHECK(!lazy->isLoaded(), "Lazy loader eagerly materialized another pending input");
      std::vector<VectorPtr> unloadedSiblings;
      for (const auto& sibling : pendingOrder) {
        if (sibling != vector && !sibling->asUnchecked<LazyVector>()->isLoaded()) {
          unloadedSiblings.push_back(sibling);
        }
      }
      std::vector<vector_size_t> indices;
      indices.reserve(required.countSelected());
      required.applyToSelected([&](vector_size_t row) { indices.push_back(row); });
      lazy->load(RowSet(indices.data(), indices.size()), nullptr);
      for (const auto& sibling : unloadedSiblings) {
        GLUTEN_CHECK(
            !sibling->asUnchecked<LazyVector>()->isLoaded(), "Lazy loader eagerly materialized another pending input");
      }
      recordLoadedRows(vector, required, loadedRows);
      const auto& loaded = lazy->loadedVectorShared();
      // Track partial result roots, not arbitrary fully materialized backing vectors they share.
      if (!loaded->isLazy() && !initialVectors.count(loaded)) {
        recordLoadedRows(loaded, required, loadedRows);
      }
    }
  }
  return wrappers;
}

} // namespace

VeloxExpressionEvaluator::PreparedInput::PreparedInput(std::shared_ptr<VeloxColumnarBatch> batch, RowTypePtr inputType)
    : batch_(std::move(batch)), inputType_(std::move(inputType)) {}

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
  for (const auto& type : expression.base_schema().struct_().types()) {
    validateType(type);
  }
  auto inputTypes = SubstraitParser::parseNamedStruct(expression.base_schema());
  auto inputNames = SubstraitParser::makeNames("input", inputTypes.size());
  std::unordered_set<std::string> lambdaNames;
  validateScalarExpression(reference.expression(), functions, lambdaNames, {}, ROW(inputNames, inputTypes));
  for (auto& name : inputNames) {
    // Velox resolves lambda captures by name, so synthetic input names must not shadow bindings.
    while (lambdaNames.count(name)) {
      name += '_';
    }
  }
  inputType_ = ROW(std::move(inputNames), std::move(inputTypes));
  SubstraitVeloxExprConverter converter(pool_.get(), functions);
  auto typed = converter.toVeloxExpr(reference.expression(), inputType_);
  GLUTEN_CHECK(typed != nullptr, "Expression conversion returned no expression");
  GLUTEN_CHECK(
      typed->type()->kind() != TypeKind::FUNCTION,
      "Function-valued expressions are not supported as evaluator outputs");
  execCtx_ = std::make_unique<core::ExecCtx>(pool_.get(), queryCtx_.get());
  validateFunctionReturnTypes(*typed, execCtx_.get());
  outputType_ = ROW({reference.output_names(0)}, {typed->type()});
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

  std::vector<bool> normalizeColumns(row->children().size(), false);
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
    const bool wrapped = validateInputStructure(column);
    if (row->size() > 0) {
      normalizeColumns[i] = type->isPrimitiveType() ? hasLazyBacking(column) : wrapped || column->size() > row->size();
    }
  }
  if (row->size() > 0) {
    const auto wrappers = loadLazyInputs(row);
    for (size_t i = 0; i < row->children().size(); ++i) {
      const bool wrapped = validateInputStructure(row->childAt(i));
      normalizeColumns[i] = normalizeColumns[i] || (!inputType_->childAt(i)->isPrimitiveType() && wrapped) ||
          isLazyNotLoaded(*row->childAt(i)) ||
          (inputType_->childAt(i)->isPrimitiveType() && hasLazyBacking(row->childAt(i)));
    }
    for (auto wrapper = wrappers.rbegin(); wrapper != wrappers.rend(); ++wrapper) {
      if (!isLazyNotLoaded(**wrapper)) {
        // Structure validation refreshed row lazy-state caches; wrapper footprints were checked before loading.
        (*wrapper)->loadedVector();
      }
    }
  }
  if (row->size() > 0) {
    const SelectivityVector logicalRows(row->size());
    const auto validate = [](const VectorPtr&, const SelectivityVector&) { return true; };
    for (const auto& column : row->children()) {
      visitVectorRows(column, logicalRows, validate);
    }
  }

  std::vector<VectorPtr> columns;
  for (size_t i = 0; i < row->children().size(); ++i) {
    const auto& column = row->childAt(i);
    const auto& type = inputType_->childAt(i);
    const bool sliceScalars = column->size() > row->size() && type->isPrimitiveType();
    if (row->size() > 0 && (normalizeColumns[i] || *column->type() != *type || sliceScalars)) {
      if (columns.empty()) {
        columns = row->children();
      }
      // Project each nested level before copying: native complex copies may decode their full source.
      columns[i] = sliceScalars && column->isFlatEncoding() && !normalizeColumns[i] && *column->type() == *type
          ? column->slice(0, row->size())
          : normalizeInputVector(column, type, pool_.get(), row->size());
    }
  }
  if (columns.empty()) {
    return batch;
  }
  return std::make_shared<VeloxColumnarBatch>(
      std::make_shared<RowVector>(pool_.get(), inputType_, nullptr, row->size(), std::move(columns)));
}

VeloxExpressionEvaluator::PreparedInput VeloxExpressionEvaluator::prepare(const std::shared_ptr<ColumnarBatch>& input) {
  return PreparedInput(prepareInput(input), inputType_);
}

std::shared_ptr<VeloxColumnarBatch> VeloxExpressionEvaluator::evaluate(const std::shared_ptr<ColumnarBatch>& input) {
  return evaluateValidated(prepareInput(input));
}

std::shared_ptr<VeloxColumnarBatch> VeloxExpressionEvaluator::evaluate(const PreparedInput& input) {
  bool compatible = input.inputType_->size() == inputType_->size();
  for (size_t i = 0; compatible && i < inputType_->size(); ++i) {
    compatible = *input.inputType_->childAt(i) == *inputType_->childAt(i);
  }
  GLUTEN_CHECK(
      compatible,
      "Prepared input schema mismatch: expected " + inputType_->toString() + ", got " + input.inputType_->toString());
  return evaluateValidated(input.batch_);
}

std::shared_ptr<VeloxColumnarBatch> VeloxExpressionEvaluator::evaluateValidated(
    const std::shared_ptr<VeloxColumnarBatch>& input) {
  const auto row = input->getRowVector();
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
  GLUTEN_CHECK(
      result[0]->type()->equivalent(*outputType_->childAt(0)),
      fmt::format(
          "Native expression result type mismatch: expected {}, got {}",
          outputType_->childAt(0)->toString(),
          result[0]->type()->toString()));
  GLUTEN_CHECK(result[0]->size() >= row->size(), "Native expression returned too few rows");
  if (result[0]->size() > row->size()) {
    result[0] = result[0]->slice(0, row->size());
  }
  return std::make_shared<VeloxColumnarBatch>(
      std::make_shared<RowVector>(pool_.get(), outputType_, nullptr, row->size(), std::move(result)));
}

} // namespace gluten
