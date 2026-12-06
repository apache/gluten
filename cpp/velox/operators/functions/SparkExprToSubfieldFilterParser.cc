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
#include "operators/functions/SparkExprToSubfieldFilterParser.h"

#include <unordered_map>

#include "utils/Exception.h"
#include "velox/common/base/BloomFilter.h"
#include "velox/expression/Expr.h"
#include "velox/functions/sparksql/XxHash64.h"
#include "velox/vector/ComplexVector.h"

namespace gluten {

using namespace facebook::velox;

namespace {

// Evaluates an expression as a constant. Returns nullptr if the expression is
// not constant or evaluation fails. Errors are intentionally swallowed because
// a non-evaluable expression simply means the filter cannot be pushed down.
VectorPtr toConstant(const core::TypedExprPtr& expr, core::ExpressionEvaluator* evaluator) {
  auto exprSet = evaluator->compile(expr);
  if (!exprSet->exprs()[0]->isConstantExpr()) {
    return nullptr;
  }
  RowVector input(evaluator->pool(), ROW({}, {}), nullptr, 1, std::vector<VectorPtr>{});
  SelectivityVector rows(1);
  VectorPtr result;
  try {
    evaluator->evaluate(exprSet.get(), rows, input, result);
  } catch (const VeloxUserError& error) {
    VLOG(1) << "Failed to evaluate constant expression for scan filter pushdown: " << error.what();
    return nullptr;
  }
  return result;
}

/// Subfield filter backed by Velox's BloomFilter from bloom_filter_agg / might_contain.
/// Values are hashed with Spark-compatible XXH64 using the seed extracted from
/// xxhash64_with_seed, then re-hashed with folly hasher for bloom filter bucket
/// selection, matching bloom_filter_agg's insertion path.
template <bool kIsInt32>
class SparkMightContain final : public common::BigintValuesUsingBloomFilter {
 public:
  SparkMightContain(VectorPtr constantVector, bool nullAllowed, int64_t seed)
      : common::BigintValuesUsingBloomFilter(0, nullAllowed), constantVector_(std::move(constantVector)), seed_(seed) {
    auto sv = constantVector_->as<SimpleVector<StringView>>()->valueAt(0);
    view_ = std::make_unique<BloomFilterView>(sv.data());
  }

  bool testInt64(int64_t value) const override {
    uint64_t hash;
    if constexpr (kIsInt32) {
      hash = functions::sparksql::XxHash64::hashInt32(static_cast<int32_t>(value), seed_);
    } else {
      hash = functions::sparksql::XxHash64::hashInt64(value, seed_);
    }
    return view_->mayContain(folly::hasher<int64_t>()(hash));
  }

  bool testInt64Range(int64_t /*min*/, int64_t /*max*/, bool /*hasNull*/) const override {
    return true;
  }

  std::unique_ptr<Filter> clone(std::optional<bool> nullAllowed) const override {
    return std::make_unique<SparkMightContain<kIsInt32>>(constantVector_, nullAllowed.value_or(nullAllowed_), seed_);
  }

  bool testingEquals(const Filter& other) const override {
    return dynamic_cast<const SparkMightContain<kIsInt32>*>(&other) != nullptr;
  }

  folly::dynamic serialize() const override {
    VELOX_UNSUPPORTED("Serialization is not supported for SparkMightContain");
  }

 private:
  VectorPtr constantVector_;
  std::unique_ptr<BloomFilterView> view_;
  int64_t seed_;
};

} // namespace

SparkExprToSubfieldFilterParser::SparkExprToSubfieldFilterParser(bool scanBloomFilterPushdownEnabled)
    : functions::sparksql::SubfieldFilterParser(""), // Gluten registers Spark functions without a prefix.
      scanBloomFilterPushdownEnabled_(scanBloomFilterPushdownEnabled) {}

std::optional<std::pair<common::Subfield, std::unique_ptr<common::Filter>>>
SparkExprToSubfieldFilterParser::toSubfieldFilter(
    const core::ITypedExpr& expr,
    core::ExpressionEvaluator* evaluator,
    bool negated) const {
  if (expr.isCallKind()) {
    const auto& call = *expr.asUnchecked<core::CallTypedExpr>();
    // Spark keeps a literal-on-left comparison such as `5 < col` as written. Swap the operands
    // and mirror the operator so it is handled like `col > 5`.
    static const std::unordered_map<std::string, std::string> kMirroredComparisons = {
        {"equalto", "equalto"},
        {"lessthan", "greaterthan"},
        {"lessthanorequal", "greaterthanorequal"},
        {"greaterthan", "lessthan"},
        {"greaterthanorequal", "lessthanorequal"}};
    if (call.inputs().size() == 2) {
      auto it = kMirroredComparisons.find(call.name());
      if (it != kMirroredComparisons.end() && !toSubfield(*call.inputs()[0]).has_value() &&
          toSubfield(*call.inputs()[1]).has_value()) {
        const core::CallTypedExpr swapped(call.type(), {call.inputs()[1], call.inputs()[0]}, it->second);
        return functions::sparksql::SubfieldFilterParser::toSubfieldFilter(swapped, evaluator, negated);
      }
    }
    if (scanBloomFilterPushdownEnabled_ && call.name() == "might_contain" && !negated) {
      return mightContainToSubfieldFilter(call, evaluator);
    }
  }
  return functions::sparksql::SubfieldFilterParser::toSubfieldFilter(expr, evaluator, negated);
}

std::optional<std::pair<common::Subfield, std::unique_ptr<common::Filter>>>
SparkExprToSubfieldFilterParser::mightContainToSubfieldFilter(
    const core::CallTypedExpr& call,
    core::ExpressionEvaluator* evaluator) const {
  // Matches: might_contain(bloomFilter, xxhash64_with_seed(seed, field)).
  GLUTEN_CHECK(
      call.inputs().size() == 2, "might_contain expects 2 arguments: bloomFilter and xxhash64_with_seed(seed, field)");
  const auto* hashCall = dynamic_cast<const core::CallTypedExpr*>(call.inputs()[1].get());
  if (hashCall && hashCall->name() == "xxhash64_with_seed") {
    GLUTEN_CHECK(hashCall->inputs().size() == 2, "xxhash64_with_seed expects 2 arguments");
    const auto inputTypeKind = hashCall->inputs()[1]->type()->kind();
    if (inputTypeKind != TypeKind::INTEGER && inputTypeKind != TypeKind::BIGINT) {
      return std::nullopt;
    }
    auto seedValue = toConstant(hashCall->inputs()[0], evaluator);
    if (!seedValue || seedValue->isNullAt(0)) {
      LOG(WARNING) << "might_contain: seed value is null or not constant, "
                   << "cannot push down to subfield filter";
      return std::nullopt;
    }
    auto seed = seedValue->as<SimpleVector<int64_t>>()->valueAt(0);
    auto subfield = toSubfield(*hashCall->inputs()[1]);
    if (!subfield.has_value()) {
      LOG(WARNING) << "might_contain: second argument to xxhash64_with_seed "
                   << "is not a subfield, cannot push down to subfield filter";
      return std::nullopt;
    }
    auto bloomFilterValue = toConstant(call.inputs()[0], evaluator);
    if (bloomFilterValue && !bloomFilterValue->isNullAt(0)) {
      std::unique_ptr<common::Filter> filter;
      if (inputTypeKind == TypeKind::INTEGER) {
        filter = std::make_unique<SparkMightContain<true>>(bloomFilterValue, false /*nullAllowed*/, seed);
      } else {
        filter = std::make_unique<SparkMightContain<false>>(bloomFilterValue, false /*nullAllowed*/, seed);
      }
      return std::make_pair(std::move(*subfield), std::move(filter));
    }
  }
  LOG(WARNING) << "might_contain could not be converted to a subfield filter";
  return std::nullopt;
}

} // namespace gluten
