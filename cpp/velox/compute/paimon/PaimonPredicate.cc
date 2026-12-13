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

#include "compute/paimon/PaimonPredicate.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <unordered_map>
#include "paimon/data/decimal.h"
#include "paimon/data/timestamp.h"
#include "paimon/defs.h"
#include "paimon/predicate/literal.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/predicate/predicate_utils.h"
#include "velox/type/Filter.h"

namespace gluten {
namespace {
using namespace facebook::velox;
using ::paimon::FieldType;
using Literal = ::paimon::Literal;
using ::paimon::PredicateBuilder;
using PredicatePtr = std::shared_ptr<::paimon::Predicate>;
using PredicateNode = PaimonScanSpec::PredicateNode;

struct ProjectedField {
  int index;
  const std::string& name;
  FieldType type;
  int precision;
  int scale;
};

std::optional<ProjectedField> projectedField(const PaimonScanSpec& spec, int index) {
  if (index < 0 || index >= spec.read_fields_size()) {
    return std::nullopt;
  }
  static const std::unordered_map<std::string, FieldType> types{
      {"BOOLEAN", FieldType::BOOLEAN},
      {"TINYINT", FieldType::TINYINT},
      {"SMALLINT", FieldType::SMALLINT},
      {"INTEGER", FieldType::INT},
      {"BIGINT", FieldType::BIGINT},
      {"FLOAT", FieldType::FLOAT},
      {"DOUBLE", FieldType::DOUBLE},
      {"CHAR", FieldType::STRING},
      {"VARCHAR", FieldType::STRING},
      {"BINARY", FieldType::BINARY},
      {"VARBINARY", FieldType::BINARY},
      {"DATE", FieldType::DATE},
      {"DECIMAL", FieldType::DECIMAL},
      {"TIMESTAMP_WITHOUT_TIME_ZONE", FieldType::TIMESTAMP},
      {"TIMESTAMP_WITH_LOCAL_TIME_ZONE", FieldType::TIMESTAMP}};
  // Only scalar columns can be pruned. A physical leaf's null statistics cannot
  // establish whether its enclosing struct, array or map is null.
  const auto& proto = spec.read_fields(index);
  const auto it = types.find(proto.type_root());
  if (it == types.end()) {
    return std::nullopt;
  }
  return ProjectedField{index, proto.name(), it->second, proto.precision(), proto.scale()};
}

template <typename T>
std::optional<Literal> integerLiteral(int64_t value) {
  if (value < std::numeric_limits<T>::min() || value > std::numeric_limits<T>::max()) {
    return std::nullopt;
  }
  return Literal(static_cast<T>(value));
}

std::optional<Literal> fromInteger(const ProjectedField& field, int64_t value) {
  switch (field.type) {
    case FieldType::TINYINT:
      return integerLiteral<int8_t>(value);
    case FieldType::SMALLINT:
      return integerLiteral<int16_t>(value);
    case FieldType::INT:
      return integerLiteral<int32_t>(value);
    case FieldType::BIGINT:
      return Literal(value);
    case FieldType::DATE:
      if (value >= INT32_MIN && value <= INT32_MAX) {
        return Literal(FieldType::DATE, static_cast<int32_t>(value));
      }
      return std::nullopt;
    case FieldType::DECIMAL:
      return Literal(::paimon::Decimal(field.precision, field.scale, value));
    default:
      return std::nullopt;
  }
}

std::optional<Literal> fromWire(const ProjectedField& field, const PredicateNode::Literal& value) {
  switch (value.value_case()) {
    case PredicateNode::Literal::kBoolean:
      return Literal(value.boolean());
    case PredicateNode::Literal::kInteger:
      return fromInteger(field, value.integer());
    case PredicateNode::Literal::kFp32:
      return Literal(value.fp32());
    case PredicateNode::Literal::kFp64:
      return Literal(value.fp64());
    case PredicateNode::Literal::kTimestamp: {
      const auto& t = value.timestamp();
      return Literal(::paimon::Timestamp::FromEpochMillis(t.epoch_millis(), t.nanos_of_millisecond()));
    }
    case PredicateNode::Literal::kBytesValue: {
      const auto& bytes = value.bytes_value();
      if (field.type == FieldType::STRING || field.type == FieldType::BINARY) {
        return Literal(field.type, bytes.data(), bytes.size());
      }
      if (field.type != FieldType::DECIMAL || bytes.empty() || bytes.size() > sizeof(__int128_t)) {
        return std::nullopt;
      }
      // Java BigInteger.toByteArray() is a sign-extended, big-endian integer.
      __uint128_t bits = (static_cast<uint8_t>(bytes.front()) & 0x80) ? ~__uint128_t{0} : 0;
      for (const unsigned char byte : bytes) {
        bits = (bits << 8) | byte;
      }
      return Literal(::paimon::Decimal(field.precision, field.scale, static_cast<__int128_t>(bits)));
    }
    default:
      return std::nullopt;
  }
}

PredicatePtr supported(::paimon::Result<PredicatePtr> result) {
  return result.ok() ? std::move(result).value() : nullptr;
}

PredicatePtr alwaysFalse(const ProjectedField& field) {
  return supported(PredicateBuilder::And(
      {PredicateBuilder::IsNull(field.index, field.name, field.type),
       PredicateBuilder::IsNotNull(field.index, field.name, field.type)}));
}

// Spark compares the two signs of zero as equal; the SDK uses Java Float/Double.compare.
// Include both representations for membership, and pick the outer/inner zero for each bound.
bool isZero(const Literal& l) {
  return (l.GetType() == FieldType::FLOAT && l.GetValue<float>() == 0.0f) ||
      (l.GetType() == FieldType::DOUBLE && l.GetValue<double>() == 0.0);
}

Literal signedZero(FieldType type, bool negative) {
  return type == FieldType::FLOAT ? Literal(negative ? -0.0f : 0.0f) : Literal(negative ? -0.0 : 0.0);
}

// Spark truncates timestamps to microseconds. For example, equality to .123456
// covers stored nanoseconds .123456000 through .123456999, also before the epoch.
PredicatePtr timestampComparison(const ProjectedField& field, const std::string& function, const Literal& value) {
  const auto ts = value.GetValue<::paimon::Timestamp>();
  const auto ns = ts.GetNanoOfMillisecond();
  const bool aligned = ns % 1000 == 0;
  const Literal end(::paimon::Timestamp::FromEpochMillis(ts.GetMillisecond(), ns - ns % 1000 + 999));
  if (function == "EQUAL" || function == "NOT_EQUAL") {
    auto match =
        aligned ? PredicateBuilder::Between(field.index, field.name, field.type, value, end) : alwaysFalse(field);
    return function == "EQUAL" ? match : supported(PredicateBuilder::Not(match));
  }
  if (function == "LESS_THAN" && aligned) {
    return PredicateBuilder::LessThan(field.index, field.name, field.type, value);
  }
  if (function == "LESS_THAN" || function == "LESS_OR_EQUAL") {
    return PredicateBuilder::LessOrEqual(field.index, field.name, field.type, end);
  }
  if (function == "GREATER_OR_EQUAL" && aligned) {
    return PredicateBuilder::GreaterOrEqual(field.index, field.name, field.type, value);
  }
  if (function == "GREATER_THAN" || function == "GREATER_OR_EQUAL") {
    return PredicateBuilder::GreaterThan(field.index, field.name, field.type, end);
  }
  return nullptr;
}

PredicatePtr
timestampPredicate(const ProjectedField& field, const std::string& function, const std::vector<Literal>& values) {
  if (function == "IN" || function == "NOT_IN") {
    PaimonPredicates terms;
    for (const auto& v : values) {
      terms.push_back(timestampComparison(field, function == "IN" ? "EQUAL" : "NOT_EQUAL", v));
    }
    return function == "IN" ? supported(PredicateBuilder::Or(terms)) : supported(PredicateBuilder::And(terms));
  }
  if ((function == "BETWEEN" || function == "NOT_BETWEEN") && values.size() == 2) {
    auto terms = PredicateBuilder::And(
        {timestampComparison(field, "GREATER_OR_EQUAL", values[0]),
         timestampComparison(field, "LESS_OR_EQUAL", values[1])});
    auto match = supported(std::move(terms));
    return function == "BETWEEN" ? match : supported(PredicateBuilder::Not(match));
  }
  return values.size() == 1 ? timestampComparison(field, function, values.front()) : nullptr;
}

PredicatePtr leaf(const ProjectedField& field, const std::string& function, std::vector<Literal> values) {
  const auto index = field.index;
  const auto& name = field.name;
  const auto type = field.type;
  if (function == "IS_NULL") {
    return PredicateBuilder::IsNull(index, name, type);
  }
  if (function == "IS_NOT_NULL") {
    return PredicateBuilder::IsNotNull(index, name, type);
  }
  if (function == "IS_NAN") {
    if (type == FieldType::FLOAT) {
      return PredicateBuilder::Equal(index, name, type, Literal(std::numeric_limits<float>::quiet_NaN()));
    }
    if (type == FieldType::DOUBLE) {
      return PredicateBuilder::Equal(index, name, type, Literal(std::numeric_limits<double>::quiet_NaN()));
    }
    return nullptr;
  }
  if (function == "FALSE") {
    return alwaysFalse(field);
  }
  if (values.empty()) {
    return nullptr;
  }
  if (type == FieldType::TIMESTAMP && field.precision > 6) {
    return timestampPredicate(field, function, values);
  }
  const bool isEquality = function == "EQUAL" || function == "NOT_EQUAL";
  if (function == "IN" || function == "NOT_IN" || (isEquality && isZero(values.front()))) {
    if ((type == FieldType::FLOAT || type == FieldType::DOUBLE) && std::any_of(values.begin(), values.end(), isZero)) {
      values.erase(std::remove_if(values.begin(), values.end(), isZero), values.end());
      values.push_back(signedZero(type, true));
      values.push_back(signedZero(type, false));
    }
    const bool positive = function == "IN" || function == "EQUAL";
    if (values.size() == 1) {
      return positive ? PredicateBuilder::Equal(index, name, type, values.front())
                      : PredicateBuilder::NotEqual(index, name, type, values.front());
    }
    return positive ? PredicateBuilder::In(index, name, type, values)
                    : PredicateBuilder::NotIn(index, name, type, values);
  }
  if (function == "BETWEEN" || function == "NOT_BETWEEN") {
    if (values.size() != 2) {
      return nullptr;
    }
    if (isZero(values[0])) {
      values[0] = signedZero(type, true);
    }
    if (isZero(values[1])) {
      values[1] = signedZero(type, false);
    }
    auto between = PredicateBuilder::Between(index, name, type, values[0], values[1]);
    return function == "BETWEEN" ? between : supported(PredicateBuilder::Not(between));
  }
  if (values.size() != 1) {
    return nullptr;
  }
  auto& value = values.front();
  if (isZero(value)) {
    value = signedZero(type, function == "GREATER_OR_EQUAL" || function == "LESS_THAN");
  }
  static const std::unordered_map<std::string, decltype(&PredicateBuilder::Equal)> comparisons{
      {"EQUAL", PredicateBuilder::Equal},
      {"NOT_EQUAL", PredicateBuilder::NotEqual},
      {"LESS_THAN", PredicateBuilder::LessThan},
      {"LESS_OR_EQUAL", PredicateBuilder::LessOrEqual},
      {"GREATER_THAN", PredicateBuilder::GreaterThan},
      {"GREATER_OR_EQUAL", PredicateBuilder::GreaterOrEqual}};
  if (auto it = comparisons.find(function); it != comparisons.end()) {
    return it->second(index, name, type, value);
  }
  static const std::unordered_map<std::string, decltype(&PredicateBuilder::Like)> patterns{
      {"STARTS_WITH", PredicateBuilder::StartsWith},
      {"ENDS_WITH", PredicateBuilder::EndsWith},
      {"CONTAINS", PredicateBuilder::Contains},
      {"LIKE", PredicateBuilder::Like}};
  const bool negated = function.starts_with("NOT_");
  if (auto it = patterns.find(negated ? function.substr(4) : function); it != patterns.end()) {
    auto positive = supported(it->second(index, name, type, value));
    return negated && positive ? supported(PredicateBuilder::Not(positive)) : positive;
  }
  return nullptr;
}

PredicatePtr fromTree(const PaimonScanSpec& spec, const PredicateNode& node) {
  const auto& function = node.function();
  if (function == "AND" || function == "OR") {
    PaimonPredicates children;
    for (const auto& item : node.children()) {
      if (auto predicate = fromTree(spec, item)) {
        children.push_back(std::move(predicate));
      } else if (function == "OR") {
        return nullptr;
      }
    }
    return function == "AND" ? supported(PredicateBuilder::And(children)) : supported(PredicateBuilder::Or(children));
  }
  const auto field = projectedField(spec, node.field_index());
  if (!field) {
    return nullptr;
  }
  std::vector<Literal> values;
  for (const auto& v : node.literals()) {
    auto l = fromWire(*field, v);
    if (!l || l->GetType() != field->type) {
      return nullptr;
    }
    values.push_back(std::move(*l));
  }
  return leaf(*field, function, std::move(values));
}

PredicatePtr bounds(
    const ProjectedField& field,
    std::optional<Literal> lower,
    bool lowerExclusive,
    std::optional<Literal> upper,
    bool upperExclusive,
    bool negated = false) {
  if (lower && upper && !lowerExclusive && !upperExclusive && *lower == *upper) {
    return leaf(field, negated ? "NOT_EQUAL" : "EQUAL", {*lower});
  }
  PaimonPredicates parts;
  if (lower) {
    parts.push_back(leaf(field, lowerExclusive ? "GREATER_THAN" : "GREATER_OR_EQUAL", {*lower}));
  }
  if (upper) {
    parts.push_back(leaf(field, upperExclusive ? "LESS_THAN" : "LESS_OR_EQUAL", {*upper}));
  }
  auto range = supported(PredicateBuilder::And(parts));
  return negated && range ? supported(PredicateBuilder::Not(range)) : range;
}

template <typename R>
PredicatePtr integerRange(const ProjectedField& field, const R& r, bool negated = false) {
  // DWIO represents integer bounds as int64 even on narrower fields.
  int64_t min = INT64_MIN;
  int64_t max = INT64_MAX;
  switch (field.type) {
    case FieldType::TINYINT:
      min = INT8_MIN;
      max = INT8_MAX;
      break;
    case FieldType::SMALLINT:
      min = INT16_MIN;
      max = INT16_MAX;
      break;
    case FieldType::INT:
    case FieldType::DATE:
      min = INT32_MIN;
      max = INT32_MAX;
      break;
    case FieldType::BIGINT:
    case FieldType::DECIMAL:
      break;
    default:
      return nullptr;
  }
  const bool outside = r.upper() < min || r.lower() > max;
  const bool coversDomain = r.lower() <= min && r.upper() >= max;
  if (outside || coversDomain) {
    const bool matchesAll = negated ? outside : coversDomain;
    return matchesAll ? PredicateBuilder::IsNotNull(field.index, field.name, field.type) : alwaysFalse(field);
  }
  auto lower = r.lower() <= min ? std::nullopt : fromInteger(field, r.lower());
  auto upper = r.upper() >= max ? std::nullopt : fromInteger(field, r.upper());
  return bounds(field, std::move(lower), false, std::move(upper), false, negated);
}

template <typename R, typename Convert>
PredicatePtr abstractRange(const ProjectedField& field, const R& r, Convert convert, bool negated = false) {
  std::optional<Literal> lower, upper;
  if (!r.lowerUnbounded()) {
    lower = convert(r.lower());
  }
  if (!r.upperUnbounded()) {
    upper = convert(r.upper());
  }
  return bounds(field, std::move(lower), r.lowerExclusive(), std::move(upper), r.upperExclusive(), negated);
}

template <typename Values, typename Convert>
PredicatePtr membership(const ProjectedField& field, const Values& values, Convert convert, bool negated = false) {
  std::vector<Literal> literals;
  literals.reserve(values.size());
  for (const auto& value : values) {
    auto lit = convert(value);
    if (!lit) {
      return nullptr;
    }
    literals.push_back(std::move(*lit));
  }
  return leaf(field, negated ? "NOT_IN" : "IN", std::move(literals));
}

PredicatePtr fromFilter(const ProjectedField& field, const common::Filter& filter) {
  using namespace facebook::velox::common;
  const auto i64 = [&](int64_t v) { return fromInteger(field, v); };
  const auto bytes = [&](const std::string& v) { return Literal(field.type, v.data(), v.size()); };
  const auto binary = [&](const std::string& v) { return std::optional<Literal>(bytes(v)); };
  const auto anyRange = [](const auto& ranges, auto convert) {
    PaimonPredicates arms;
    for (const auto& range : ranges) {
      auto term = convert(*range);
      if (!term) {
        return PredicatePtr{};
      }
      arms.push_back(std::move(term));
    }
    return supported(PredicateBuilder::Or(arms));
  };
  PredicatePtr p;
  switch (filter.kind()) {
    case FilterKind::kAlwaysFalse:
      return alwaysFalse(field);
    case FilterKind::kIsNull:
      return PredicateBuilder::IsNull(field.index, field.name, field.type);
    case FilterKind::kIsNotNull:
      return PredicateBuilder::IsNotNull(field.index, field.name, field.type);
    case FilterKind::kBoolValue:
      if (field.type == FieldType::BOOLEAN) {
        p = leaf(field, "EQUAL", {Literal(filter.testBool(true))});
      }
      break;
    case FilterKind::kBigintRange:
      p = integerRange(field, static_cast<const BigintRange&>(filter));
      break;
    case FilterKind::kNegatedBigintRange:
      p = integerRange(field, static_cast<const NegatedBigintRange&>(filter), true);
      break;
    case FilterKind::kBigintValuesUsingHashTable:
      p = membership(field, static_cast<const BigintValuesUsingHashTable&>(filter).values(), i64);
      break;
    case FilterKind::kBigintValuesUsingBitmask:
      p = membership(field, static_cast<const BigintValuesUsingBitmask&>(filter).values(), i64);
      break;
    case FilterKind::kNegatedBigintValuesUsingHashTable:
      p = membership(field, static_cast<const NegatedBigintValuesUsingHashTable&>(filter).values(), i64, true);
      break;
    case FilterKind::kNegatedBigintValuesUsingBitmask:
      p = membership(field, static_cast<const NegatedBigintValuesUsingBitmask&>(filter).values(), i64, true);
      break;
    case FilterKind::kFloatRange:
      if (field.type == FieldType::FLOAT) {
        p = abstractRange(
            field, static_cast<const FloatRange&>(filter), [](double v) { return Literal(static_cast<float>(v)); });
      }
      break;
    case FilterKind::kDoubleRange:
      if (field.type == FieldType::DOUBLE) {
        p = abstractRange(field, static_cast<const DoubleRange&>(filter), [](double v) { return Literal(v); });
      }
      break;
    case FilterKind::kBytesRange:
      if (field.type == FieldType::STRING || field.type == FieldType::BINARY) {
        p = abstractRange(field, static_cast<const BytesRange&>(filter), bytes);
      }
      break;
    case FilterKind::kNegatedBytesRange:
      if (field.type == FieldType::STRING || field.type == FieldType::BINARY) {
        const auto& r = static_cast<const NegatedBytesRange&>(filter);
        p = bounds(
            field,
            r.isLowerUnbounded() ? std::nullopt : std::optional<Literal>(bytes(r.lower())),
            r.isLowerExclusive(),
            r.isUpperUnbounded() ? std::nullopt : std::optional<Literal>(bytes(r.upper())),
            r.isUpperExclusive(),
            true);
      }
      break;
    case FilterKind::kBytesValues:
      if (field.type == FieldType::STRING || field.type == FieldType::BINARY) {
        p = membership(field, static_cast<const BytesValues&>(filter).values(), binary);
      }
      break;
    case FilterKind::kNegatedBytesValues:
      if (field.type == FieldType::STRING || field.type == FieldType::BINARY) {
        p = membership(field, static_cast<const NegatedBytesValues&>(filter).values(), binary, true);
      }
      break;
    case FilterKind::kHugeintRange:
      if (field.type == FieldType::DECIMAL) {
        const auto& r = static_cast<const HugeintRange&>(filter);
        std::optional<Literal> lower, upper;
        if (r.lower() != std::numeric_limits<int128_t>::min()) {
          lower.emplace(::paimon::Decimal(field.precision, field.scale, r.lower()));
        }
        if (r.upper() != std::numeric_limits<int128_t>::max()) {
          upper.emplace(::paimon::Decimal(field.precision, field.scale, r.upper()));
        }
        p = bounds(field, std::move(lower), false, std::move(upper), false);
      }
      break;
    case FilterKind::kHugeintValuesUsingHashTable:
      if (field.type == FieldType::DECIMAL) {
        p = membership(field, static_cast<const HugeintValuesUsingHashTable&>(filter).values(), [&](int128_t v) {
          return std::optional<Literal>(::paimon::Decimal(field.precision, field.scale, v));
        });
      }
      break;
    case FilterKind::kTimestampRange:
      if (field.type == FieldType::TIMESTAMP) {
        const auto& r = static_cast<const TimestampRange&>(filter);
        const auto timestamp = [](const Timestamp& ts) -> std::optional<Literal> {
          const __int128_t millis = static_cast<__int128_t>(ts.getSeconds()) * 1000 + ts.getNanos() / 1000000;
          if (millis < INT64_MIN || millis > INT64_MAX) {
            return std::nullopt;
          }
          return Literal(::paimon::Timestamp::FromEpochMillis(static_cast<int64_t>(millis), ts.getNanos() % 1000000));
        };
        p = bounds(field, timestamp(r.lower()), false, timestamp(r.upper()), false);
      }
      break;
    case FilterKind::kBigintMultiRange:
      p = anyRange(static_cast<const BigintMultiRange&>(filter).ranges(), [&](const auto& range) {
        return integerRange(field, range);
      });
      break;
    case FilterKind::kMultiRange:
      p = anyRange(static_cast<const MultiRange&>(filter).filters(), [&](const auto& range) {
        return fromFilter(field, range);
      });
      break;
    default:
      return nullptr;
  }
  return p && filter.testNull()
      ? supported(PredicateBuilder::Or({p, PredicateBuilder::IsNull(field.index, field.name, field.type)}))
      : p;
}

void appendConjuncts(PaimonPredicates& result, const PredicatePtr& predicate) {
  if (!predicate) {
    return;
  }
  for (const auto& child : ::paimon::PredicateUtils::SplitAnd(predicate)) {
    if (std::none_of(result.begin(), result.end(), [&](const auto& existing) { return *existing == *child; })) {
      result.push_back(child);
    }
  }
}
} // namespace

PaimonScan::PaimonScan(PaimonScanSpec input) : spec(std::move(input)) {
  fieldNames.reserve(spec.read_fields_size());
  for (const auto& field : spec.read_fields()) {
    fieldNames.push_back(field.name());
  }
  for (const auto& node : spec.predicates()) {
    appendConjuncts(staticPredicates_, fromTree(spec, node));
  }
}

PaimonPredicates PaimonScan::predicatesFor(const common::ScanSpec& scan) const {
  auto result = staticPredicates_;
  // ScanSpec can also contain predicates inferred by Gluten or supplied at runtime.
  for (int index = 0; index < spec.read_fields_size(); ++index) {
    const auto& name = spec.read_fields(index).name();
    const auto* col = scan.childByName(paimonScanFieldName(spec, name));
    if (!col || !col->filter()) {
      continue;
    }
    if (auto field = projectedField(spec, index)) {
      appendConjuncts(result, fromFilter(*field, *col->filter()));
    }
  }
  return result;
}
} // namespace gluten
