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
#include "velox/functions/sparksql/SubfieldFilterParser.h"

namespace gluten {

/// Parses Spark expression into subfield filter. Extends Velox's Spark parser with:
/// 1) Comparisons with the literal on the left, such as `5 < col`, which Spark keeps as written.
/// 2) Bloom filter pushdown of might_contain(bloomFilter, xxhash64_with_seed(seed, col)).
class SparkExprToSubfieldFilterParser : public facebook::velox::functions::sparksql::SubfieldFilterParser {
 public:
  explicit SparkExprToSubfieldFilterParser(bool scanBloomFilterPushdownEnabled);

  std::optional<std::pair<facebook::velox::common::Subfield, std::unique_ptr<facebook::velox::common::Filter>>>
  toSubfieldFilter(
      const facebook::velox::core::ITypedExpr& expr,
      facebook::velox::core::ExpressionEvaluator* evaluator,
      bool negated) const override;

 private:
  std::optional<std::pair<facebook::velox::common::Subfield, std::unique_ptr<facebook::velox::common::Filter>>>
  mightContainToSubfieldFilter(
      const facebook::velox::core::CallTypedExpr& call,
      facebook::velox::core::ExpressionEvaluator* evaluator) const;

  const bool scanBloomFilterPushdownEnabled_;
};

} // namespace gluten
