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

#include "operators/functions/overlay/BitmapOrAgg.h"

#include <algorithm>
#include <cstring>
#include <memory>
#include <utility>
#include <vector>

#include "velox/exec/SimpleAggregateAdapter.h"
#include "velox/expression/FunctionSignature.h"
#include "velox/functions/sparksql/aggregates/BitmapConstructAggAggregate.h"

using namespace facebook::velox;

namespace gluten {
namespace {

using functions::aggregate::sparksql::kBitmapNumBytes;

class SparkBitmapOrAgg {
 public:
  using InputType = Row<Varbinary>;
  using IntermediateType = Varbinary;
  using OutputType = Varbinary;

  static constexpr bool default_null_behavior_ = false;

  struct AccumulatorType {
    static constexpr bool is_fixed_size_ = false;
    static constexpr bool use_external_memory_ = true;

    explicit AccumulatorType(HashStringAllocator* /* allocator */, SparkBitmapOrAgg* /* fn */) {}

    bool addInput(HashStringAllocator* allocator, exec::optional_arg_type<Varbinary> input) {
      if (!input.has_value()) {
        return false;
      }
      const auto bitmap = input.value();
      const auto size = std::min<size_t>(bitmap.size(), kBitmapNumBytes);
      if (size != 0) {
        if (header_ == nullptr) {
          header_ = allocator->allocate(kBitmapNumBytes);
          data_ = reinterpret_cast<uint8_t*>(header_->begin());
          std::memset(data_, 0, kBitmapNumBytes);
        }
        // Spark accepts arbitrary binary lengths, not only constructed 4096-byte bitmaps.
        for (size_t i = 0; i < size; ++i) {
          data_[i] |= static_cast<uint8_t>(bitmap.data()[i]);
        }
      }
      return true;
    }

    bool combine(HashStringAllocator* allocator, exec::optional_arg_type<IntermediateType> other) {
      return addInput(allocator, other);
    }

    bool writeIntermediateResult(bool /* nonNullGroup */, exec::out_type<IntermediateType>& out) {
      return writeResult(out);
    }

    bool writeFinalResult(bool /* nonNullGroup */, exec::out_type<OutputType>& out) {
      return writeResult(out);
    }

    void destroy(HashStringAllocator* allocator) {
      if (header_ != nullptr) {
        allocator->free(header_);
        header_ = nullptr;
        data_ = nullptr;
      }
    }

   private:
    bool writeResult(exec::out_type<Varbinary>& out) const {
      out.resize(kBitmapNumBytes);
      if (data_ != nullptr) {
        std::memcpy(out.data(), data_, kBitmapNumBytes);
      } else {
        std::memset(out.data(), 0, kBitmapNumBytes);
      }
      return true;
    }

    HashStringAllocator::Header* header_{nullptr};
    uint8_t* data_{nullptr};
  };
};

} // namespace

void registerSparkBitmapOrAgg() {
  std::vector<std::shared_ptr<exec::AggregateFunctionSignature>> signatures{exec::AggregateFunctionSignatureBuilder()
                                                                                .argumentType("varbinary")
                                                                                .intermediateType("varbinary")
                                                                                .returnType("varbinary")
                                                                                .build()};
  exec::registerAggregateFunction(
      "bitmap_or_agg",
      std::move(signatures),
      [](core::AggregationNode::Step step,
         const std::vector<TypePtr>& argTypes,
         const TypePtr& resultType,
         const core::QueryConfig& config) -> std::unique_ptr<exec::Aggregate> {
        VELOX_CHECK_EQ(argTypes.size(), 1, "bitmap_or_agg takes one argument");
        return std::make_unique<exec::SimpleAggregateAdapter<SparkBitmapOrAgg>>(step, argTypes, resultType, &config);
      },
      true /* withCompanionFunctions */,
      true /* overwrite */);
}

} // namespace gluten
