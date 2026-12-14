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
#pragma once

#include <cstdint>
#include <memory>

#include "memory/VeloxColumnarBatch.h"
#include "velox/core/QueryCtx.h"
#include "velox/expression/Expr.h"

namespace gluten {

// Compiles a serialized Substrait ExtendedExpression (not a bare Expression)
// containing one scalar expression and one non-empty top-level output name.
// Nested output names come from the converted type; depth-first output_names are not supported.
// Interval literals are not supported.
// Not thread-safe. The caller must keep the memory manager and all input/output
// pools alive until the evaluator and every returned batch have been released.
class VeloxExpressionEvaluator final {
 public:
  // Requires an allocation-capable leaf pool and the caller's query context.
  VeloxExpressionEvaluator(
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
      std::shared_ptr<facebook::velox::core::QueryCtx> queryCtx,
      const uint8_t* data,
      int32_t size);

  // Accepts CPU VeloxColumnarBatch inputs and binds equivalent schemas by ordinal.
  // Validates nested physical children and logical row bounds, including through wrappers.
  // Loads all logical rows of lazy columns, including wrapped lazy inputs.
  // Rejects chained-loader aliases that require rows outside an earlier load.
  // Prepare before any expression consumes the batch to preserve lazy values for reuse.
  // Copies nonempty columns with differing nested names into the expected type,
  // which may flatten encodings. Other columns are shared; empty batches are not copied.
  // Call once per input batch outside benchmark timing and reuse the returned batch
  // to avoid repeating preparation. The caller's logical input values/types are unchanged.
  std::shared_ptr<VeloxColumnarBatch> prepareInput(const std::shared_ptr<ColumnarBatch>& input);

  // Prepares inputs on demand for compatibility; preparation is then part of the cost.
  // Pass prepareInput()'s result to exclude loading and normalization from repeated evaluations.
  // Preserves caller optimizations, including cross-batch dictionary memoization.
  // Function-execution benchmarks must set QueryConfig::kDebugDisableExpressionWithMemoization
  // to true in the caller's query context to avoid measuring cached-result reuse.
  // Production-mode benchmarks may intentionally retain memoization.
  // Top-level null rows are not supported; nullable columns and nested rows are.
  // Outputs remain valid across evaluations and after evaluator/input release,
  // subject to the pool lifetime requirement above.
  std::shared_ptr<VeloxColumnarBatch> evaluate(const std::shared_ptr<ColumnarBatch>& input);

 private:
  const std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  const std::shared_ptr<facebook::velox::core::QueryCtx> queryCtx_;
  std::unique_ptr<facebook::velox::core::ExecCtx> execCtx_;
  facebook::velox::RowTypePtr inputType_;
  facebook::velox::RowTypePtr outputType_;
  std::unique_ptr<facebook::velox::exec::ExprSet> expressions_;
};

} // namespace gluten
