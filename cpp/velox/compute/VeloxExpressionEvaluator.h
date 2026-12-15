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
// Function-valued outputs, including standalone lambdas, are not supported.
// Not thread-safe. The caller must keep the memory manager and all input/output
// pools alive until the evaluator and every returned batch have been released.
class VeloxExpressionEvaluator final {
 public:
  class PreparedInput final {
   public:
    PreparedInput(const PreparedInput&) = default;
    PreparedInput(PreparedInput&&) = default;

   private:
    friend class VeloxExpressionEvaluator;
    PreparedInput(std::shared_ptr<VeloxColumnarBatch> batch, facebook::velox::RowTypePtr inputType);

    const std::shared_ptr<VeloxColumnarBatch> batch_;
    const facebook::velox::RowTypePtr inputType_;
  };

  // Requires an allocation-capable leaf pool and the caller's query context.
  VeloxExpressionEvaluator(
      std::shared_ptr<facebook::velox::memory::MemoryPool> pool,
      std::shared_ptr<facebook::velox::core::QueryCtx> queryCtx,
      const uint8_t* data,
      int32_t size);

  // Accepts CPU VeloxColumnarBatch inputs and binds equivalent schemas by ordinal.
  // Validates nested physical children and logical row bounds, including through wrappers.
  // Rejects incompatible physical encoding/type combinations, FLAT_MAP, SEQUENCE and other unsupported encodings,
  // including in empty batches and nested materialized children.
  // Loads all logical rows of lazy columns, including wrapped lazy inputs.
  // Keeps lazy values hidden by null or empty parents unloaded, materializing null wrappers when needed.
  // Rejects chained-loader aliases that require rows outside an earlier load.
  // Lazy result roots are only guaranteed for requested rows; shared non-root backing must be materialized.
  // Loads independent lazy inputs in deterministic column-traversal order.
  // Loaders must not eagerly materialize another pending lazy input; such coupling is rejected.
  // Prepare before any expression consumes the batch to preserve lazy values for reuse.
  // Materializes nonempty complex encoded inputs and columns with differing nested names
  // into the expected type, bounding native copies to logical rows at every nested level.
  // Bounds oversized scalar columns, including cross-pool string copies.
  // Initializes caller-owned lazy wrappers after loading, without loading extra physical rows.
  // Before loading, rejects visible lazy wrappers whose full non-null physical footprint is not selected.
  // Bound such wrappers to their logical rows first. Hidden lazy descendants remain unloaded.
  // This may flatten encodings. Other columns are shared; empty batches are not copied.
  // Reusing the returned batch avoids repeated loading and normalization, not validation.
  // The caller's logical input values/types are unchanged.
  std::shared_ptr<VeloxColumnarBatch> prepareInput(const std::shared_ptr<ColumnarBatch>& input);

  // Validates and prepares once, retaining ownership of the returned batch in an opaque handle.
  // Call outside benchmark timing and pass the handle to evaluate() to skip preparation.
  // Do not mutate shared input vectors, buffers, schemas, or row counts while reusing the handle.
  // Reuse with other evaluators requires exactly the same ordinal column types, including nested field names.
  // Synthetic top-level field names are not part of handle compatibility.
  // The input/output pool lifetime requirements also apply to the handle.
  PreparedInput prepare(const std::shared_ptr<ColumnarBatch>& input);

  // Prepares inputs on demand for compatibility; preparation is then part of the cost.
  // Pass prepareInput()'s result to exclude loading and normalization from repeated evaluations.
  // Preserves caller QueryConfig settings, including cross-batch dictionary memoization.
  // Function-execution benchmarks must set QueryConfig::kDebugDisableExpressionWithMemoization
  // to true in the caller's query context to avoid measuring cached-result reuse.
  // Production-mode benchmarks may intentionally retain memoization.
  // Top-level null rows are not supported; nullable columns and nested rows are.
  // Outputs remain valid across evaluations and after evaluator/input release,
  // subject to the pool lifetime requirement above.
  std::shared_ptr<VeloxColumnarBatch> evaluate(const std::shared_ptr<ColumnarBatch>& input);

  // Evaluates a prepared handle without loading, normalization, or physical input validation.
  std::shared_ptr<VeloxColumnarBatch> evaluate(const PreparedInput& input);

 private:
  std::shared_ptr<VeloxColumnarBatch> evaluateValidated(const std::shared_ptr<VeloxColumnarBatch>& input);

  const std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  const std::shared_ptr<facebook::velox::core::QueryCtx> queryCtx_;
  std::unique_ptr<facebook::velox::core::ExecCtx> execCtx_;
  facebook::velox::RowTypePtr inputType_;
  facebook::velox::RowTypePtr outputType_;
  std::unique_ptr<facebook::velox::exec::ExprSet> expressions_;
};

} // namespace gluten
