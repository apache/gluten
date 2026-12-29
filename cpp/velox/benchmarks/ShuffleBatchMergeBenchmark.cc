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

// Compares ways of coalescing the hash shuffle payloads of one reader stream into one larger batch:
//
//   - Pre-materialization merge, single pass (proposed, InMemoryPayload::merge(payloads, pool)): concatenate
//     the raw payload buffers of all payloads at once, then materialize one RowVector out of the merged
//     payload. Not used by the shuffle reader yet.
//   - Pre-materialization merge, incremental (current reader stream merge, enabled by
//     spark.gluten.sql.columnar.backend.velox.hashShuffle.reader.streamMerge.enabled, default false): merge
//     one payload at a time into the accumulated payload with InMemoryPayload::merge(source, append, pool),
//     then materialize the merged payload.
//   - Post-materialization merge (VeloxResizeBatchesExec on shuffle output, enabled by
//     spark.gluten.sql.columnar.backend.velox.resizeBatches.shuffleOutput, default false): materialize every
//     payload into its own RowVector, then let VeloxBatchResizer (copyRanges enabled, the default)
//     concatenate the RowVectors.
//
// In production the shuffle reader and VeloxBatchResizer run in different Gluten runtimes and therefore use
// different Velox leaf pools. FlatVector<StringView>::copyRanges only shares the source string buffers when
// source and target live in the same pool; otherwise it copies every non-inlined string. The post-
// materialization model therefore materializes into a reader pool and resizes into a separate resizer
// pool. The SharedPool variant keeps the original single-pool model as an ablation.
//
// All models start from the same raw payload set and end with one batch holding all rows, so their totals
// are directly comparable. Payload construction is excluded from the timing. The merge-only models
// attribute the time to the merge step alone.
//
// Payload memory is allocated through a peak-tracking Arrow pool, Velox vector memory through leaf pools of
// the benchmark memory manager. The reported peak byte counters include the input payloads, which are
// alive when the merge allocates its output.
//
// Build: ./dev/builddeps-veloxbe.sh --build_tests=ON --build_benchmarks=ON
// Run:   ./cpp/build/velox/benchmarks/shuffle_batch_merge_benchmark --benchmark_repetitions=5 \
//          --benchmark_report_aggregates_only=true

#include <atomic>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <arrow/memory_pool.h>
#include <arrow/util/bit_util.h>
#include <benchmark/benchmark.h>

#include "memory/ColumnarBatchIterator.h"
#include "memory/VeloxColumnarBatch.h"
#include "shuffle/Payload.h"
#include "shuffle/Utils.h"
#include "shuffle/VeloxShuffleReader.h"
#include "utils/Exception.h"
#include "utils/VeloxBatchResizer.h"

#include "velox/common/memory/Memory.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"

using namespace facebook::velox;

namespace gluten {
namespace {

constexpr int64_t kPreferredBatchBytes = 10LL * 1024 * 1024;

enum class PayloadKind {
  kMixed,
  kFixedWidth,
  kStringOnly,
  kBoolHeavy,
};

struct PayloadScenario {
  int32_t inputBatches;
  int32_t rowsPerBatch;
  PayloadKind kind;
  int32_t fixedWidthColumns;
  int32_t stringBytes;
  int32_t boolColumns;
  bool nullable;
};

constexpr PayloadScenario kMixed64x64{64, 64, PayloadKind::kMixed, 0, 16, 1, true};
constexpr PayloadScenario kMixed16x256{16, 256, PayloadKind::kMixed, 0, 16, 1, true};
constexpr PayloadScenario kMixed256x16{256, 16, PayloadKind::kMixed, 0, 16, 1, true};
constexpr PayloadScenario kFixed2_64x64{64, 64, PayloadKind::kFixedWidth, 2, 0, 0, false};
constexpr PayloadScenario kFixed16_64x64{64, 64, PayloadKind::kFixedWidth, 16, 0, 0, false};
constexpr PayloadScenario kLongString_64x64{64, 64, PayloadKind::kStringOnly, 0, 64, 0, false};
constexpr PayloadScenario kBoolHeavy_64x64{64, 64, PayloadKind::kBoolHeavy, 0, 0, 8, false};

// Binds the payload buffer layout to the corresponding Velox type, following the shuffle payload
// layout the Velox shuffle reader deserializes: for every scalar column a (possibly null) bitmap
// followed by the values buffer(s).
enum class RawBufferKind {
  kNulls,
  kInt32Values,
  kInt64Values,
  kBoolValues,
  kStringLengths,
  kStringChars,
};

struct RawBufferSpec {
  RawBufferKind kind;
  int32_t column;
  bool allocated;
};

std::vector<RawBufferSpec> makeRawBufferSpecs(const PayloadScenario& scenario) {
  std::vector<RawBufferSpec> specs;
  auto addColumn = [&](RawBufferKind valuesKind, int32_t column, bool nullable) {
    specs.push_back({RawBufferKind::kNulls, column, nullable});
    specs.push_back({valuesKind, column, true});
  };

  switch (scenario.kind) {
    case PayloadKind::kMixed:
      addColumn(RawBufferKind::kInt32Values, 0, scenario.nullable);
      addColumn(RawBufferKind::kInt64Values, 1, scenario.nullable);
      addColumn(RawBufferKind::kBoolValues, 2, false);
      specs.push_back({RawBufferKind::kNulls, 3, false});
      specs.push_back({RawBufferKind::kStringLengths, 3, true});
      specs.push_back({RawBufferKind::kStringChars, 3, true});
      break;
    case PayloadKind::kFixedWidth:
      for (int32_t column = 0; column < scenario.fixedWidthColumns; ++column) {
        addColumn(RawBufferKind::kInt64Values, column, false);
      }
      break;
    case PayloadKind::kStringOnly:
      specs.push_back({RawBufferKind::kNulls, 0, false});
      specs.push_back({RawBufferKind::kStringLengths, 0, true});
      specs.push_back({RawBufferKind::kStringChars, 0, true});
      break;
    case PayloadKind::kBoolHeavy:
      for (int32_t column = 0; column < scenario.boolColumns; ++column) {
        addColumn(RawBufferKind::kBoolValues, column, false);
      }
      break;
  }
  return specs;
}

std::vector<bool> makeIsValidityBuffer(const std::vector<RawBufferSpec>& specs) {
  std::vector<bool> isValidityBuffer;
  isValidityBuffer.reserve(specs.size());
  for (const auto& spec : specs) {
    isValidityBuffer.push_back(spec.kind == RawBufferKind::kNulls || spec.kind == RawBufferKind::kBoolValues);
  }
  return isValidityBuffer;
}

RowTypePtr makeRowType(const PayloadScenario& scenario) {
  std::vector<TypePtr> types;
  switch (scenario.kind) {
    case PayloadKind::kMixed:
      types = {INTEGER(), BIGINT(), BOOLEAN(), VARCHAR()};
      break;
    case PayloadKind::kFixedWidth:
      types.assign(scenario.fixedWidthColumns, BIGINT());
      break;
    case PayloadKind::kStringOnly:
      types = {VARCHAR()};
      break;
    case PayloadKind::kBoolHeavy:
      types.assign(scenario.boolColumns, BOOLEAN());
      break;
  }
  return ROW(std::move(types));
}

int64_t payloadBytes(const PayloadScenario& scenario, const std::vector<RawBufferSpec>& specs) {
  const auto rows = scenario.rowsPerBatch;
  int64_t bytes = 0;
  for (const auto& spec : specs) {
    if (!spec.allocated) {
      continue;
    }
    switch (spec.kind) {
      case RawBufferKind::kNulls:
      case RawBufferKind::kBoolValues:
        bytes += arrow::bit_util::BytesForBits(rows);
        break;
      case RawBufferKind::kInt32Values:
      case RawBufferKind::kStringLengths:
        bytes += rows * sizeof(int32_t);
        break;
      case RawBufferKind::kInt64Values:
        bytes += rows * sizeof(int64_t);
        break;
      case RawBufferKind::kStringChars:
        bytes += static_cast<int64_t>(rows) * scenario.stringBytes;
        break;
    }
  }
  return bytes;
}

// Wraps an Arrow memory pool and records the peak number of bytes held by it.
class PeakTrackingMemoryPool final : public arrow::MemoryPool {
 public:
  explicit PeakTrackingMemoryPool(arrow::MemoryPool* delegate) : delegate_(delegate) {}

  using arrow::MemoryPool::Allocate;
  using arrow::MemoryPool::Free;
  using arrow::MemoryPool::Reallocate;

  arrow::Status Allocate(int64_t size, int64_t alignment, uint8_t** out) override {
    ARROW_RETURN_NOT_OK(delegate_->Allocate(size, alignment, out));
    UpdateBytes(size);
    return arrow::Status::OK();
  }

  arrow::Status Reallocate(int64_t oldSize, int64_t newSize, int64_t alignment, uint8_t** ptr) override {
    ARROW_RETURN_NOT_OK(delegate_->Reallocate(oldSize, newSize, alignment, ptr));
    UpdateBytes(newSize - oldSize);
    return arrow::Status::OK();
  }

  void Free(uint8_t* buffer, int64_t size, int64_t alignment) override {
    delegate_->Free(buffer, size, alignment);
    UpdateBytes(-size);
  }

  int64_t bytes_allocated() const override {
    return bytes_.load();
  }

  int64_t max_memory() const override {
    return peakBytes_.load();
  }

  int64_t total_bytes_allocated() const override {
    return delegate_->total_bytes_allocated();
  }

  int64_t num_allocations() const override {
    return delegate_->num_allocations();
  }

  std::string backend_name() const override {
    return delegate_->backend_name();
  }

 private:
  void UpdateBytes(int64_t diff) {
    const int64_t current = bytes_.fetch_add(diff) + diff;
    int64_t peak = peakBytes_.load();
    while (current > peak && !peakBytes_.compare_exchange_weak(peak, current)) {
    }
  }

  arrow::MemoryPool* delegate_;
  std::atomic<int64_t> bytes_{0};
  std::atomic<int64_t> peakBytes_{0};
};

std::shared_ptr<arrow::ResizableBuffer> allocateRawBuffer(arrow::MemoryPool* pool, int64_t size) {
  GLUTEN_ASSIGN_OR_THROW(auto buffer, allocatePaddedBuffer(size, pool));
  return std::move(buffer);
}

std::unique_ptr<InMemoryPayload> makePayload(
    arrow::MemoryPool* pool,
    const PayloadScenario& scenario,
    const std::vector<RawBufferSpec>& specs,
    const std::vector<bool>& isValidityBuffer,
    int32_t batchIndex) {
  const auto rows = scenario.rowsPerBatch;
  std::vector<std::shared_ptr<arrow::Buffer>> buffers;
  buffers.reserve(specs.size());
  for (const auto& spec : specs) {
    if (!spec.allocated) {
      buffers.push_back(nullptr);
      continue;
    }

    switch (spec.kind) {
      case RawBufferKind::kNulls: {
        auto buffer = allocateRawBuffer(pool, arrow::bit_util::BytesForBits(rows));
        auto* data = buffer->mutable_data();
        arrow::bit_util::SetBitsTo(data, 0, rows, true);
        for (int32_t row = 0; row < rows; ++row) {
          if ((row + spec.column) % 7 == 0) {
            arrow::bit_util::ClearBit(data, row);
          }
        }
        buffers.push_back(std::move(buffer));
      } break;
      case RawBufferKind::kInt32Values: {
        auto buffer = allocateRawBuffer(pool, static_cast<int64_t>(rows) * sizeof(int32_t));
        auto* values = reinterpret_cast<int32_t*>(buffer->mutable_data());
        for (int32_t row = 0; row < rows; ++row) {
          values[row] = batchIndex * rows + row + spec.column;
        }
        buffers.push_back(std::move(buffer));
      } break;
      case RawBufferKind::kInt64Values: {
        auto buffer = allocateRawBuffer(pool, static_cast<int64_t>(rows) * sizeof(int64_t));
        auto* values = reinterpret_cast<int64_t*>(buffer->mutable_data());
        for (int32_t row = 0; row < rows; ++row) {
          values[row] = static_cast<int64_t>(batchIndex) * rows + row + spec.column;
        }
        buffers.push_back(std::move(buffer));
      } break;
      case RawBufferKind::kBoolValues: {
        auto buffer = allocateRawBuffer(pool, arrow::bit_util::BytesForBits(rows));
        auto* data = buffer->mutable_data();
        for (int32_t row = 0; row < rows; ++row) {
          arrow::bit_util::SetBitTo(data, row, (batchIndex * rows + row + spec.column) % 2 == 0);
        }
        buffers.push_back(std::move(buffer));
      } break;
      case RawBufferKind::kStringLengths: {
        auto buffer = allocateRawBuffer(pool, static_cast<int64_t>(rows) * sizeof(int32_t));
        auto* lengths = reinterpret_cast<int32_t*>(buffer->mutable_data());
        for (int32_t row = 0; row < rows; ++row) {
          lengths[row] = scenario.stringBytes;
        }
        buffers.push_back(std::move(buffer));
      } break;
      case RawBufferKind::kStringChars: {
        const auto size = static_cast<int64_t>(rows) * scenario.stringBytes;
        auto buffer = allocateRawBuffer(pool, size);
        std::memset(buffer->mutable_data(), 'x', size);
        buffers.push_back(std::move(buffer));
      } break;
    }
  }
  return std::make_unique<InMemoryPayload>(rows, &isValidityBuffer, nullptr, std::move(buffers));
}

class ColumnarBatchArray final : public ColumnarBatchIterator {
 public:
  explicit ColumnarBatchArray(std::vector<std::shared_ptr<ColumnarBatch>> batches) : batches_(std::move(batches)) {}

  std::shared_ptr<ColumnarBatch> next() override {
    if (cursor_ >= batches_.size()) {
      return nullptr;
    }
    return batches_[cursor_++];
  }

 private:
  std::vector<std::shared_ptr<ColumnarBatch>> batches_;
  size_t cursor_{0};
};

// Immutable per-scenario metadata shared by the benchmark models.
struct BenchmarkFixture {
  explicit BenchmarkFixture(const PayloadScenario& in)
      : scenario(in),
        rowType(makeRowType(in)),
        specs(makeRawBufferSpecs(in)),
        isValidityBuffer(makeIsValidityBuffer(specs)),
        totalRows(static_cast<int64_t>(in.inputBatches) * in.rowsPerBatch),
        inputBytes(static_cast<int64_t>(in.inputBatches) * payloadBytes(in, specs)) {}

  std::vector<std::unique_ptr<InMemoryPayload>> makePayloads(arrow::MemoryPool* pool) const {
    std::vector<std::unique_ptr<InMemoryPayload>> payloads;
    payloads.reserve(scenario.inputBatches);
    for (int32_t batch = 0; batch < scenario.inputBatches; ++batch) {
      payloads.push_back(makePayload(pool, scenario, specs, isValidityBuffer, batch));
    }
    return payloads;
  }

  PayloadScenario scenario;
  RowTypePtr rowType;
  std::vector<RawBufferSpec> specs;
  std::vector<bool> isValidityBuffer;
  int64_t totalRows;
  int64_t inputBytes;
};

void reportThroughput(benchmark::State& state, int64_t rows, int64_t bytes) {
  const auto iterations = static_cast<int64_t>(state.iterations());
  state.SetItemsProcessed(iterations * rows);
  state.SetBytesProcessed(iterations * bytes);
}

void reportPeaks(
    benchmark::State& state,
    const PeakTrackingMemoryPool& arrowPool,
    memory::MemoryPool* veloxPool,
    memory::MemoryPool* resizerPool = nullptr) {
  state.counters["arrow_peak_bytes"] = static_cast<double>(arrowPool.max_memory());
  state.counters["velox_peak_bytes"] = static_cast<double>(veloxPool->peakBytes());
  if (resizerPool != nullptr && resizerPool != veloxPool) {
    state.counters["velox_resizer_peak_bytes"] = static_cast<double>(resizerPool->peakBytes());
  }
}

// Pre-materialization merge only: concatenates the raw payload buffers of all payloads.
void BM_PreMaterializationMergeOnly(benchmark::State& state, PayloadScenario scenario) {
  const BenchmarkFixture fixture(scenario);
  PeakTrackingMemoryPool arrowPool(arrow::default_memory_pool());
  auto veloxPool = memory::memoryManager()->addLeafPool("ShuffleBatchMergeBenchmarkPreMergeOnly");
  int64_t rows = 0;

  for (auto _ : state) {
    state.PauseTiming();
    auto payloads = fixture.makePayloads(&arrowPool);
    state.ResumeTiming();

    std::unique_ptr<InMemoryPayload> merged;
    GLUTEN_ASSIGN_OR_THROW(merged, InMemoryPayload::merge(payloads, &arrowPool));
    rows += merged->numRows();
    benchmark::DoNotOptimize(merged);
  }

  benchmark::DoNotOptimize(rows);
  reportThroughput(state, fixture.totalRows, fixture.inputBytes);
  reportPeaks(state, arrowPool, veloxPool.get());
}

// Pre-materialization merge, end to end: merge the payloads, then materialize the merged payload once.
void BM_PreMaterializationMergeAndMaterialize(benchmark::State& state, PayloadScenario scenario) {
  const BenchmarkFixture fixture(scenario);
  PeakTrackingMemoryPool arrowPool(arrow::default_memory_pool());
  auto veloxPool = memory::memoryManager()->addLeafPool("ShuffleBatchMergeBenchmarkPreMerge");
  int64_t rows = 0;

  for (auto _ : state) {
    state.PauseTiming();
    auto payloads = fixture.makePayloads(&arrowPool);
    state.ResumeTiming();

    std::unique_ptr<InMemoryPayload> merged;
    GLUTEN_ASSIGN_OR_THROW(merged, InMemoryPayload::merge(payloads, &arrowPool));
    auto batch = makeColumnarBatchFromPayload(fixture.rowType, std::move(merged), veloxPool.get());
    rows += batch->numRows();
    benchmark::DoNotOptimize(batch);
  }

  benchmark::DoNotOptimize(rows);
  reportThroughput(state, fixture.totalRows, fixture.inputBytes);
  reportPeaks(state, arrowPool, veloxPool.get());
}

// Current reader merge path: repeatedly merge one payload into the accumulated payload.
void BM_CurrentIncrementalMergeOnly(benchmark::State& state, PayloadScenario scenario) {
  const BenchmarkFixture fixture(scenario);
  PeakTrackingMemoryPool arrowPool(arrow::default_memory_pool());
  auto veloxPool = memory::memoryManager()->addLeafPool("ShuffleBatchMergeBenchmarkIncrementalMerge");
  int64_t rows = 0;

  for (auto _ : state) {
    state.PauseTiming();
    auto payloads = fixture.makePayloads(&arrowPool);
    state.ResumeTiming();

    auto merged = std::move(payloads[0]);
    for (size_t i = 1; i < payloads.size(); ++i) {
      GLUTEN_ASSIGN_OR_THROW(merged, InMemoryPayload::merge(std::move(merged), std::move(payloads[i]), &arrowPool));
    }
    rows += merged->numRows();
    benchmark::DoNotOptimize(merged);
  }

  benchmark::DoNotOptimize(rows);
  reportThroughput(state, fixture.totalRows, fixture.inputBytes);
  reportPeaks(state, arrowPool, veloxPool.get());
}

// Current reader merge path, end to end: incremental merge, then materialize the merged payload once.
void BM_CurrentIncrementalMergeAndMaterialize(benchmark::State& state, PayloadScenario scenario) {
  const BenchmarkFixture fixture(scenario);
  PeakTrackingMemoryPool arrowPool(arrow::default_memory_pool());
  auto veloxPool = memory::memoryManager()->addLeafPool("ShuffleBatchMergeBenchmarkIncrementalMergeMaterialize");
  int64_t rows = 0;

  for (auto _ : state) {
    state.PauseTiming();
    auto payloads = fixture.makePayloads(&arrowPool);
    state.ResumeTiming();

    auto merged = std::move(payloads[0]);
    for (size_t i = 1; i < payloads.size(); ++i) {
      GLUTEN_ASSIGN_OR_THROW(merged, InMemoryPayload::merge(std::move(merged), std::move(payloads[i]), &arrowPool));
    }
    auto batch = makeColumnarBatchFromPayload(fixture.rowType, std::move(merged), veloxPool.get());
    rows += batch->numRows();
    benchmark::DoNotOptimize(batch);
  }

  benchmark::DoNotOptimize(rows);
  reportThroughput(state, fixture.totalRows, fixture.inputBytes);
  reportPeaks(state, arrowPool, veloxPool.get());
}

// Post-materialization merge, materialize only: every payload becomes its own RowVector.
void BM_PostMaterializationMaterializeOnly(benchmark::State& state, PayloadScenario scenario) {
  const BenchmarkFixture fixture(scenario);
  PeakTrackingMemoryPool arrowPool(arrow::default_memory_pool());
  auto veloxPool = memory::memoryManager()->addLeafPool("ShuffleBatchMergeBenchmarkPostMaterialize");
  int64_t rows = 0;

  for (auto _ : state) {
    state.PauseTiming();
    auto payloads = fixture.makePayloads(&arrowPool);
    state.ResumeTiming();

    std::vector<std::shared_ptr<ColumnarBatch>> batches;
    batches.reserve(payloads.size());
    for (auto& payload : payloads) {
      batches.push_back(makeColumnarBatchFromPayload(fixture.rowType, std::move(payload), veloxPool.get()));
      rows += batches.back()->numRows();
    }
    benchmark::DoNotOptimize(batches);
  }

  benchmark::DoNotOptimize(rows);
  reportThroughput(state, fixture.totalRows, fixture.inputBytes);
  reportPeaks(state, arrowPool, veloxPool.get());
}

// Post-materialization merge, end to end: materialize every payload, then let VeloxBatchResizer concatenate
// the RowVectors with copyRanges. With sharedPool = false (production layout) the payloads are materialized
// into a reader pool and the resizer allocates its output from a separate pool. With sharedPool = true both
// use one pool, which lets FlatVector<StringView>::copyRanges share string buffers instead of copying them.
void runPostMaterializationCopyRanges(benchmark::State& state, const PayloadScenario& scenario, bool sharedPool) {
  const BenchmarkFixture fixture(scenario);
  PeakTrackingMemoryPool arrowPool(arrow::default_memory_pool());
  auto readerPool = memory::memoryManager()->addLeafPool(
      sharedPool ? "ShuffleBatchMergeBenchmarkPostCopyRangesShared" : "ShuffleBatchMergeBenchmarkPostCopyRangesReader");
  auto resizerPool =
      sharedPool ? readerPool : memory::memoryManager()->addLeafPool("ShuffleBatchMergeBenchmarkPostCopyRangesResizer");
  VeloxBatchResizeStats stats;
  int64_t rows = 0;
  int64_t outputBatches = 0;

  for (auto _ : state) {
    state.PauseTiming();
    auto payloads = fixture.makePayloads(&arrowPool);
    state.ResumeTiming();

    std::vector<std::shared_ptr<ColumnarBatch>> batches;
    batches.reserve(payloads.size());
    for (auto& payload : payloads) {
      batches.push_back(makeColumnarBatchFromPayload(fixture.rowType, std::move(payload), readerPool.get()));
    }

    VeloxBatchResizer resizer(
        resizerPool.get(),
        static_cast<int32_t>(fixture.totalRows),
        std::numeric_limits<int32_t>::max(),
        kPreferredBatchBytes,
        std::make_unique<ColumnarBatchArray>(std::move(batches)),
        true,
        &stats);
    while (auto out = resizer.next()) {
      rows += out->numRows();
      ++outputBatches;
      benchmark::DoNotOptimize(out);
    }
  }

  benchmark::DoNotOptimize(rows);
  const auto iterations = static_cast<int64_t>(state.iterations());
  if (stats.copyRangesFallbackBatches != 0 || stats.copyRangesBatches != iterations * scenario.inputBatches ||
      outputBatches != iterations) {
    state.SkipWithError("VeloxBatchResizer did not take the copyRanges fast path for every input batch");
    return;
  }
  state.counters["copy_ranges_batches"] =
      benchmark::Counter(static_cast<double>(stats.copyRangesBatches), benchmark::Counter::kAvgIterations);
  state.counters["copy_ranges_fallback_batches"] =
      benchmark::Counter(static_cast<double>(stats.copyRangesFallbackBatches), benchmark::Counter::kAvgIterations);
  reportThroughput(state, fixture.totalRows, fixture.inputBytes);
  reportPeaks(state, arrowPool, readerPool.get(), resizerPool.get());
}

void BM_PostMaterializationCopyRanges(benchmark::State& state, PayloadScenario scenario) {
  runPostMaterializationCopyRanges(state, scenario, false);
}

void BM_PostMaterializationCopyRangesSharedPool(benchmark::State& state, PayloadScenario scenario) {
  runPostMaterializationCopyRanges(state, scenario, true);
}

#define REGISTER_SHUFFLE_BATCH_MERGE_BENCHMARKS(name, scenario)                \
  BENCHMARK_CAPTURE(BM_PreMaterializationMergeOnly, name, scenario);           \
  BENCHMARK_CAPTURE(BM_PreMaterializationMergeAndMaterialize, name, scenario); \
  BENCHMARK_CAPTURE(BM_CurrentIncrementalMergeOnly, name, scenario);           \
  BENCHMARK_CAPTURE(BM_CurrentIncrementalMergeAndMaterialize, name, scenario); \
  BENCHMARK_CAPTURE(BM_PostMaterializationMaterializeOnly, name, scenario);    \
  BENCHMARK_CAPTURE(BM_PostMaterializationCopyRanges, name, scenario);         \
  BENCHMARK_CAPTURE(BM_PostMaterializationCopyRangesSharedPool, name, scenario)

REGISTER_SHUFFLE_BATCH_MERGE_BENCHMARKS(Mixed_64x64, kMixed64x64);
REGISTER_SHUFFLE_BATCH_MERGE_BENCHMARKS(Mixed_16x256, kMixed16x256);
REGISTER_SHUFFLE_BATCH_MERGE_BENCHMARKS(Mixed_256x16, kMixed256x16);
REGISTER_SHUFFLE_BATCH_MERGE_BENCHMARKS(Fixed2_64x64, kFixed2_64x64);
REGISTER_SHUFFLE_BATCH_MERGE_BENCHMARKS(Fixed16_64x64, kFixed16_64x64);
REGISTER_SHUFFLE_BATCH_MERGE_BENCHMARKS(LongString_64x64, kLongString_64x64);
REGISTER_SHUFFLE_BATCH_MERGE_BENCHMARKS(BoolHeavy_64x64, kBoolHeavy_64x64);

#undef REGISTER_SHUFFLE_BATCH_MERGE_BENCHMARKS

} // namespace
} // namespace gluten

int main(int argc, char** argv) {
  // Pool peak bytes are only tracked when usage tracking is enabled.
  facebook::velox::memory::MemoryManager::Options options;
  options.trackDefaultUsage = true;
  facebook::velox::memory::MemoryManager::initialize(options);
  ::benchmark::Initialize(&argc, argv);
  ::benchmark::RunSpecifiedBenchmarks();
  ::benchmark::Shutdown();
  return 0;
}
