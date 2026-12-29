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

// Compares ways of coalescing hash shuffle reader payloads into fewer, larger batches.
//
// Pre-materialization (raw payload buffers are concatenated, then one RowVector is materialized):
//   - SinglePass: current reader stream merge (hashShuffle.reader.streamMerge.enabled, default false), which
//     buffers the payloads of a batch and concatenates them in one pass via InMemoryPayload::merge(payloads, pool).
//   - Incremental: previous reader stream merge, which appended one payload at a time via
//     InMemoryPayload::merge(source, append, pool). The accumulated buffers only grew to the required size, so
//     every append could reallocate and copy them.
//   - GeometricIncremental: alternative incremental merge whose accumulated buffers grow at least 2x.
//
// Post-materialization (VeloxResizeBatchesExec on shuffle output, resizeBatches.shuffleOutput, default false):
//   - PerPayloadMaterializeAndResize: every payload is materialized into its own RowVector, then
//     VeloxBatchResizer (copyRanges enabled, the default) concatenates them. In production the shuffle reader
//     and the resizer run in different Gluten runtimes and use different Velox leaf pools, so
//     FlatVector<StringView>::copyRanges copies non-inlined strings. The SharedPool variant uses one pool,
//     which lets copyRanges share string buffers instead (ablation only).
//
// Multi-stream scenarios model both options enabled together: payloads are merged within each stream first,
// then the resizer coalesces the per-stream batches with production defaults (min 1024, max 4096 rows).
//
// ReaderDeserializeZstd is a reference: deserializing and ZSTD-decompressing the same payloads one by one, a
// cost every model pays before merging. The synthetic payloads compress very well, so it is a lower bound.
//
// Payload memory is allocated through Gluten's ArrowMemoryPool (the production allocator, whose reallocation
// allocates a new block and copies), wrapped to record the peak including reallocation copies. Velox vector
// memory is allocated from leaf pools of the benchmark memory manager. Payload construction is excluded from
// the timing. Peak byte counters include the input payloads.
//
// Build: ./dev/builddeps-veloxbe.sh --build_tests=ON --build_benchmarks=ON
// Run:   ./cpp/build/velox/benchmarks/shuffle_batch_merge_benchmark --benchmark_repetitions=5 \
//          --benchmark_report_aggregates_only=true

#include <algorithm>
#include <atomic>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <arrow/memory_pool.h>
#include <arrow/util/bit_util.h>
#include <arrow/util/bitmap_ops.h>
#include <arrow/util/compression.h>
#include <benchmark/benchmark.h>

#include "memory/AllocationListener.h"
#include "memory/ArrowMemoryPool.h"
#include "memory/ColumnarBatchIterator.h"
#include "memory/VeloxColumnarBatch.h"
#include "shuffle/Payload.h"
#include "shuffle/Utils.h"
#include "shuffle/VeloxShuffleReader.h"
#include "utils/Compression.h"
#include "utils/Exception.h"
#include "utils/VeloxBatchResizer.h"

#include "velox/common/memory/Memory.h"
#include "velox/type/Type.h"
#include "velox/vector/ComplexVector.h"

using namespace facebook::velox;

namespace gluten {
namespace {

constexpr int64_t kPreferredBatchBytes = 10LL * 1024 * 1024;
// Production defaults of VeloxResizeBatchesExec for spark.gluten.sql.columnar.maxBatchSize = 4096.
constexpr int32_t kProductionResizeMinRows = 1024;
constexpr int32_t kProductionResizeMaxRows = 4096;

enum class PayloadKind {
  kMixed,
  kFixedWidth,
  kStringOnly,
  kBoolHeavy,
};

struct PayloadScenario {
  int32_t numStreams;
  int32_t payloadsPerStream;
  int32_t rowsPerPayload;
  PayloadKind kind;
  // Number of BIGINT columns for kFixedWidth, BOOLEAN columns for kBoolHeavy.
  int32_t columns;
  int32_t stringBytes;
  bool nullable;
};

// Single stream: all models end with one batch holding all rows.
constexpr PayloadScenario kMixed_64x64{1, 64, 64, PayloadKind::kMixed, 0, 16, true};
constexpr PayloadScenario kMixed_16x256{1, 16, 256, PayloadKind::kMixed, 0, 16, true};
constexpr PayloadScenario kMixed_256x16{1, 256, 16, PayloadKind::kMixed, 0, 16, true};
constexpr PayloadScenario kMixed_1024x4{1, 1024, 4, PayloadKind::kMixed, 0, 16, true};
constexpr PayloadScenario kFixed2_64x64{1, 64, 64, PayloadKind::kFixedWidth, 2, 0, false};
constexpr PayloadScenario kFixed16_64x64{1, 64, 64, PayloadKind::kFixedWidth, 16, 0, false};
constexpr PayloadScenario kWide64Nullable_64x64{1, 64, 64, PayloadKind::kFixedWidth, 64, 0, true};
constexpr PayloadScenario kString64B_64x64{1, 64, 64, PayloadKind::kStringOnly, 0, 64, false};
constexpr PayloadScenario kString1KB_64x64{1, 64, 64, PayloadKind::kStringOnly, 0, 1024, false};
constexpr PayloadScenario kBool8_64x64{1, 64, 64, PayloadKind::kBoolHeavy, 8, 0, false};

// Multiple streams, e.g. one per reduce partition read by a task.
constexpr PayloadScenario kMixed_4Streams_64x64{4, 64, 64, PayloadKind::kMixed, 0, 16, true};
constexpr PayloadScenario kMixed_16Streams_8x64{16, 8, 64, PayloadKind::kMixed, 0, 16, true};
constexpr PayloadScenario kMixed_64Streams_4x16{64, 4, 16, PayloadKind::kMixed, 0, 16, true};

// Binds the payload buffer layout to the corresponding Velox type, following the shuffle payload layout the
// Velox shuffle reader deserializes: for every scalar column a (possibly null) bitmap followed by the values
// buffer(s).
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
      for (int32_t column = 0; column < scenario.columns; ++column) {
        addColumn(RawBufferKind::kInt64Values, column, scenario.nullable);
      }
      break;
    case PayloadKind::kStringOnly:
      specs.push_back({RawBufferKind::kNulls, 0, false});
      specs.push_back({RawBufferKind::kStringLengths, 0, true});
      specs.push_back({RawBufferKind::kStringChars, 0, true});
      break;
    case PayloadKind::kBoolHeavy:
      for (int32_t column = 0; column < scenario.columns; ++column) {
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
      types.assign(scenario.columns, BIGINT());
      break;
    case PayloadKind::kStringOnly:
      types = {VARCHAR()};
      break;
    case PayloadKind::kBoolHeavy:
      types.assign(scenario.columns, BOOLEAN());
      break;
  }
  return ROW(std::move(types));
}

int64_t payloadBytes(const PayloadScenario& scenario, const std::vector<RawBufferSpec>& specs) {
  const auto rows = scenario.rowsPerPayload;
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

// Delegates to Gluten's ArrowMemoryPool, the allocator behind the shuffle reader's Arrow pool, and records the
// peak number of bytes held. Its reallocation allocates a new block, copies and frees the old one, so the old
// and new blocks are both counted while a reallocation is in progress.
class PeakTrackingMemoryPool final : public arrow::MemoryPool {
 public:
  PeakTrackingMemoryPool()
      : listener_(AllocationListener::noop()), delegate_(std::make_unique<ArrowMemoryPool>(listener_.get())) {}

  using arrow::MemoryPool::Allocate;
  using arrow::MemoryPool::Free;
  using arrow::MemoryPool::Reallocate;

  arrow::Status Allocate(int64_t size, int64_t alignment, uint8_t** out) override {
    ARROW_RETURN_NOT_OK(delegate_->Allocate(size, alignment, out));
    updateBytes(size);
    return arrow::Status::OK();
  }

  arrow::Status Reallocate(int64_t oldSize, int64_t newSize, int64_t alignment, uint8_t** ptr) override {
    if (newSize > oldSize) {
      updatePeak(bytes_.load() + newSize);
    }
    ARROW_RETURN_NOT_OK(delegate_->Reallocate(oldSize, newSize, alignment, ptr));
    updateBytes(newSize - oldSize);
    return arrow::Status::OK();
  }

  void Free(uint8_t* buffer, int64_t size, int64_t alignment) override {
    delegate_->Free(buffer, size, alignment);
    updateBytes(-size);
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
  void updateBytes(int64_t diff) {
    updatePeak(bytes_.fetch_add(diff) + diff);
  }

  void updatePeak(int64_t current) {
    int64_t peak = peakBytes_.load();
    while (current > peak && !peakBytes_.compare_exchange_weak(peak, current)) {
    }
  }

  std::unique_ptr<AllocationListener> listener_;
  std::unique_ptr<ArrowMemoryPool> delegate_;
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
    int32_t payloadIndex) {
  const auto rows = scenario.rowsPerPayload;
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
          values[row] = payloadIndex * rows + row + spec.column;
        }
        buffers.push_back(std::move(buffer));
      } break;
      case RawBufferKind::kInt64Values: {
        auto buffer = allocateRawBuffer(pool, static_cast<int64_t>(rows) * sizeof(int64_t));
        auto* values = reinterpret_cast<int64_t*>(buffer->mutable_data());
        for (int32_t row = 0; row < rows; ++row) {
          values[row] = static_cast<int64_t>(payloadIndex) * rows + row + spec.column;
        }
        buffers.push_back(std::move(buffer));
      } break;
      case RawBufferKind::kBoolValues: {
        auto buffer = allocateRawBuffer(pool, arrow::bit_util::BytesForBits(rows));
        auto* data = buffer->mutable_data();
        for (int32_t row = 0; row < rows; ++row) {
          arrow::bit_util::SetBitTo(data, row, (payloadIndex * rows + row + spec.column) % 2 == 0);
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
        auto* chars = buffer->mutable_data();
        for (int64_t i = 0; i < size; ++i) {
          chars[i] = static_cast<uint8_t>('a' + (payloadIndex * 31 + i * 7) % 26);
        }
        buffers.push_back(std::move(buffer));
      } break;
    }
  }
  return std::make_unique<InMemoryPayload>(rows, &isValidityBuffer, nullptr, std::move(buffers));
}

// Prototype of InMemoryPayload::merge(source, append, pool) whose accumulated buffers grow at least 2x, so that
// appending N payloads copies the accumulated data O(log N) instead of O(N) times.
arrow::Status growWithPadding(arrow::ResizableBuffer& buffer, int64_t size) {
  const int64_t required = size + kSimdPadding;
  if (required > buffer.capacity()) {
    RETURN_NOT_OK(buffer.Reserve(std::max(required, 2 * buffer.capacity())));
  }
  RETURN_NOT_OK(buffer.Resize(size, /*shrink_to_fit=*/false));
  buffer.ZeroPadding();
  return arrow::Status::OK();
}

arrow::Result<std::unique_ptr<InMemoryPayload>> mergeWithGeometricGrowth(
    std::unique_ptr<InMemoryPayload> source,
    std::unique_ptr<InMemoryPayload> append,
    arrow::MemoryPool* pool) {
  const auto sourceRows = source->numRows();
  const auto appendRows = append->numRows();
  const auto mergedRows = sourceRows + appendRows;
  const auto* isValidityBuffer = source->isValidityBuffer();
  const auto numBuffers = append->numBuffers();
  ARROW_RETURN_IF(
      numBuffers != source->numBuffers(), arrow::Status::Invalid("Number of merging buffers doesn't match."));

  std::vector<std::shared_ptr<arrow::Buffer>> merged(numBuffers);
  for (uint32_t i = 0; i < numBuffers; ++i) {
    ARROW_ASSIGN_OR_RAISE(auto sourceBuffer, source->readBufferAt(i));
    ARROW_ASSIGN_OR_RAISE(auto appendBuffer, append->readBufferAt(i));
    if (isValidityBuffer->at(i)) {
      if (!sourceBuffer) {
        if (!appendBuffer) {
          merged[i] = nullptr;
        } else {
          ARROW_ASSIGN_OR_RAISE(auto buffer, allocatePaddedBuffer(arrow::bit_util::BytesForBits(mergedRows), pool));
          arrow::bit_util::SetBitsTo(buffer->mutable_data(), 0, sourceRows, true);
          arrow::internal::CopyBitmap(appendBuffer->data(), 0, appendRows, buffer->mutable_data(), sourceRows);
          merged[i] = std::move(buffer);
        }
      } else {
        const auto sourceBufferSize = sourceBuffer->size();
        const auto mergedBytes = arrow::bit_util::BytesForBits(mergedRows);
        auto resizable = std::dynamic_pointer_cast<arrow::ResizableBuffer>(sourceBuffer);
        if (resizable) {
          RETURN_NOT_OK(growWithPadding(*resizable, mergedBytes));
        } else {
          ARROW_ASSIGN_OR_RAISE(resizable, allocatePaddedBuffer(mergedBytes, pool));
          memcpy(resizable->mutable_data(), sourceBuffer->data(), sourceBufferSize);
        }
        if (!appendBuffer) {
          arrow::bit_util::SetBitsTo(resizable->mutable_data(), sourceRows, appendRows, true);
        } else {
          arrow::internal::CopyBitmap(appendBuffer->data(), 0, appendRows, resizable->mutable_data(), sourceRows);
        }
        merged[i] = std::move(resizable);
      }
    } else {
      if (appendBuffer->size() == 0) {
        merged[i] = std::move(sourceBuffer);
      } else {
        const auto sourceBufferSize = sourceBuffer->size();
        const auto mergedSize = sourceBufferSize + appendBuffer->size();
        auto resizable = std::dynamic_pointer_cast<arrow::ResizableBuffer>(sourceBuffer);
        if (resizable) {
          RETURN_NOT_OK(growWithPadding(*resizable, mergedSize));
        } else {
          ARROW_ASSIGN_OR_RAISE(resizable, allocatePaddedBuffer(mergedSize, pool));
          memcpy(resizable->mutable_data(), sourceBuffer->data(), sourceBufferSize);
        }
        memcpy(resizable->mutable_data() + sourceBufferSize, appendBuffer->data(), appendBuffer->size());
        merged[i] = std::move(resizable);
      }
    }
  }
  return std::make_unique<InMemoryPayload>(mergedRows, isValidityBuffer, source->schema(), std::move(merged));
}

class ColumnarBatchArray final : public ColumnarBatchIterator {
 public:
  explicit ColumnarBatchArray(std::vector<std::shared_ptr<ColumnarBatch>> batches) : batches_(std::move(batches)) {}

  std::shared_ptr<ColumnarBatch> next() override {
    if (cursor_ >= batches_.size()) {
      return nullptr;
    }
    return std::move(batches_[cursor_++]);
  }

 private:
  std::vector<std::shared_ptr<ColumnarBatch>> batches_;
  size_t cursor_{0};
};

using Stream = std::vector<std::unique_ptr<InMemoryPayload>>;

// Immutable per-scenario metadata shared by the benchmark models.
struct BenchmarkFixture {
  explicit BenchmarkFixture(const PayloadScenario& in)
      : scenario(in),
        rowType(makeRowType(in)),
        specs(makeRawBufferSpecs(in)),
        isValidityBuffer(makeIsValidityBuffer(specs)),
        totalPayloads(static_cast<int64_t>(in.numStreams) * in.payloadsPerStream),
        totalRows(totalPayloads * in.rowsPerPayload),
        inputBytes(totalPayloads * payloadBytes(in, specs)) {}

  std::vector<Stream> makeStreams(arrow::MemoryPool* pool) const {
    std::vector<Stream> streams(scenario.numStreams);
    int32_t payloadIndex = 0;
    for (auto& stream : streams) {
      stream.reserve(scenario.payloadsPerStream);
      for (int32_t i = 0; i < scenario.payloadsPerStream; ++i) {
        stream.push_back(makePayload(pool, scenario, specs, isValidityBuffer, payloadIndex++));
      }
    }
    return streams;
  }

  PayloadScenario scenario;
  RowTypePtr rowType;
  std::vector<RawBufferSpec> specs;
  std::vector<bool> isValidityBuffer;
  int64_t totalPayloads;
  int64_t totalRows;
  int64_t inputBytes;
};

struct ModelContext {
  const BenchmarkFixture& fixture;
  arrow::MemoryPool* arrowPool;
  memory::MemoryPool* readerPool;
  memory::MemoryPool* resizerPool;
  VeloxBatchResizeStats* stats;
  int32_t resizeMinRows;
  int32_t resizeMaxRows;
};

// A model consumes all streams and returns the number of output batches; 'rows' accumulates output rows.
using Model = int64_t (*)(std::vector<Stream>& streams, const ModelContext& ctx, int64_t& rows);

std::shared_ptr<ColumnarBatch> materialize(const ModelContext& ctx, std::unique_ptr<InMemoryPayload> payload) {
  return makeColumnarBatchFromPayload(ctx.fixture.rowType, std::move(payload), ctx.readerPool);
}

std::unique_ptr<InMemoryPayload> singlePassMerge(Stream& stream, const ModelContext& ctx) {
  std::unique_ptr<InMemoryPayload> merged;
  GLUTEN_ASSIGN_OR_THROW(merged, InMemoryPayload::merge(stream, ctx.arrowPool));
  return merged;
}

std::unique_ptr<InMemoryPayload> incrementalMerge(Stream& stream, const ModelContext& ctx) {
  auto merged = std::move(stream[0]);
  for (size_t i = 1; i < stream.size(); ++i) {
    GLUTEN_ASSIGN_OR_THROW(merged, InMemoryPayload::merge(std::move(merged), std::move(stream[i]), ctx.arrowPool));
  }
  return merged;
}

std::unique_ptr<InMemoryPayload> geometricIncrementalMerge(Stream& stream, const ModelContext& ctx) {
  auto merged = std::move(stream[0]);
  for (size_t i = 1; i < stream.size(); ++i) {
    GLUTEN_ASSIGN_OR_THROW(merged, mergeWithGeometricGrowth(std::move(merged), std::move(stream[i]), ctx.arrowPool));
  }
  return merged;
}

template <std::unique_ptr<InMemoryPayload> (*Merge)(Stream&, const ModelContext&)>
int64_t mergeOnly(std::vector<Stream>& streams, const ModelContext& ctx, int64_t& rows) {
  for (auto& stream : streams) {
    auto merged = Merge(stream, ctx);
    rows += merged->numRows();
    benchmark::DoNotOptimize(merged);
  }
  return static_cast<int64_t>(streams.size());
}

template <std::unique_ptr<InMemoryPayload> (*Merge)(Stream&, const ModelContext&)>
int64_t mergeAndMaterialize(std::vector<Stream>& streams, const ModelContext& ctx, int64_t& rows) {
  for (auto& stream : streams) {
    auto batch = materialize(ctx, Merge(stream, ctx));
    rows += batch->numRows();
    benchmark::DoNotOptimize(batch);
  }
  return static_cast<int64_t>(streams.size());
}

int64_t resizeBatches(std::vector<std::shared_ptr<ColumnarBatch>> batches, const ModelContext& ctx, int64_t& rows) {
  VeloxBatchResizer resizer(
      ctx.resizerPool,
      ctx.resizeMinRows,
      ctx.resizeMaxRows,
      kPreferredBatchBytes,
      std::make_unique<ColumnarBatchArray>(std::move(batches)),
      true,
      ctx.stats);
  int64_t outputBatches = 0;
  while (auto out = resizer.next()) {
    rows += out->numRows();
    ++outputBatches;
    benchmark::DoNotOptimize(out);
  }
  return outputBatches;
}

int64_t perPayloadMaterialize(std::vector<Stream>& streams, const ModelContext& ctx, int64_t& rows) {
  std::vector<std::shared_ptr<ColumnarBatch>> batches;
  batches.reserve(ctx.fixture.totalPayloads);
  for (auto& stream : streams) {
    for (auto& payload : stream) {
      batches.push_back(materialize(ctx, std::move(payload)));
      rows += batches.back()->numRows();
    }
  }
  benchmark::DoNotOptimize(batches);
  return static_cast<int64_t>(batches.size());
}

int64_t perPayloadMaterializeAndResize(std::vector<Stream>& streams, const ModelContext& ctx, int64_t& rows) {
  std::vector<std::shared_ptr<ColumnarBatch>> batches;
  batches.reserve(ctx.fixture.totalPayloads);
  for (auto& stream : streams) {
    for (auto& payload : stream) {
      batches.push_back(materialize(ctx, std::move(payload)));
    }
  }
  return resizeBatches(std::move(batches), ctx, rows);
}

template <std::unique_ptr<InMemoryPayload> (*Merge)(Stream&, const ModelContext&)>
int64_t streamMergeThenResize(std::vector<Stream>& streams, const ModelContext& ctx, int64_t& rows) {
  std::vector<std::shared_ptr<ColumnarBatch>> batches;
  batches.reserve(streams.size());
  for (auto& stream : streams) {
    batches.push_back(materialize(ctx, Merge(stream, ctx)));
  }
  return resizeBatches(std::move(batches), ctx, rows);
}

std::shared_ptr<memory::MemoryPool> addLeafPool(const char* prefix) {
  static std::atomic<int64_t> id{0};
  return memory::memoryManager()->addLeafPool(std::string(prefix) + std::to_string(id++));
}

void reportCommon(
    benchmark::State& state,
    const BenchmarkFixture& fixture,
    const PeakTrackingMemoryPool& arrowPool,
    memory::MemoryPool* readerPool,
    memory::MemoryPool* resizerPool,
    int64_t outputBatches) {
  const auto iterations = static_cast<int64_t>(state.iterations());
  state.SetItemsProcessed(iterations * fixture.totalRows);
  state.SetBytesProcessed(iterations * fixture.inputBytes);
  state.counters["output_batches"] =
      benchmark::Counter(static_cast<double>(outputBatches), benchmark::Counter::kAvgIterations);
  state.counters["arrow_peak_bytes"] = static_cast<double>(arrowPool.max_memory());
  state.counters["velox_peak_bytes"] = static_cast<double>(readerPool->peakBytes());
  if (resizerPool != nullptr && resizerPool != readerPool) {
    state.counters["velox_resizer_peak_bytes"] = static_cast<double>(resizerPool->peakBytes());
  }
}

void runModel(benchmark::State& state, const PayloadScenario& scenario, Model model, bool sharedPool) {
  const BenchmarkFixture fixture(scenario);
  PeakTrackingMemoryPool arrowPool;
  auto readerPool = addLeafPool("ShuffleBatchMergeBenchmarkReader");
  auto resizerPool = sharedPool ? readerPool : addLeafPool("ShuffleBatchMergeBenchmarkResizer");
  VeloxBatchResizeStats stats;
  // A single stream is coalesced into exactly one batch so that all models are directly comparable. Multiple
  // streams use the production resize range.
  const bool singleStream = scenario.numStreams == 1;
  const ModelContext ctx{
      fixture,
      &arrowPool,
      readerPool.get(),
      resizerPool.get(),
      &stats,
      singleStream ? static_cast<int32_t>(fixture.totalRows) : kProductionResizeMinRows,
      singleStream ? std::numeric_limits<int32_t>::max() : kProductionResizeMaxRows};
  int64_t rows = 0;
  int64_t outputBatches = 0;

  for (auto _ : state) {
    state.PauseTiming();
    auto streams = fixture.makeStreams(&arrowPool);
    state.ResumeTiming();

    outputBatches += model(streams, ctx, rows);
  }

  benchmark::DoNotOptimize(rows);
  const auto iterations = static_cast<int64_t>(state.iterations());
  if (rows != iterations * fixture.totalRows) {
    state.SkipWithError("Unexpected number of output rows");
    return;
  }
  if (stats.copyRangesFallbackBatches != 0) {
    state.SkipWithError("VeloxBatchResizer fell back from the copyRanges fast path");
    return;
  }
  reportCommon(state, fixture, arrowPool, readerPool.get(), resizerPool.get(), outputBatches);
}

#define DEFINE_MODEL_BENCHMARK(name, model, sharedPool) \
  void BM_##name(benchmark::State& state, PayloadScenario scenario) { runModel(state, scenario, model, sharedPool); }

DEFINE_MODEL_BENCHMARK(SinglePassMerge, mergeOnly<singlePassMerge>, false)
DEFINE_MODEL_BENCHMARK(SinglePassMergeAndMaterialize, mergeAndMaterialize<singlePassMerge>, false)
DEFINE_MODEL_BENCHMARK(IncrementalMerge, mergeOnly<incrementalMerge>, false)
DEFINE_MODEL_BENCHMARK(IncrementalMergeAndMaterialize, mergeAndMaterialize<incrementalMerge>, false)
DEFINE_MODEL_BENCHMARK(GeometricIncrementalMerge, mergeOnly<geometricIncrementalMerge>, false)
DEFINE_MODEL_BENCHMARK(GeometricIncrementalMergeAndMaterialize, mergeAndMaterialize<geometricIncrementalMerge>, false)
DEFINE_MODEL_BENCHMARK(PerPayloadMaterialize, perPayloadMaterialize, false)
DEFINE_MODEL_BENCHMARK(PerPayloadMaterializeAndResize, perPayloadMaterializeAndResize, false)
DEFINE_MODEL_BENCHMARK(PerPayloadMaterializeAndResizeSharedPool, perPayloadMaterializeAndResize, true)
DEFINE_MODEL_BENCHMARK(IncrementalStreamMergeThenResize, streamMergeThenResize<incrementalMerge>, false)
DEFINE_MODEL_BENCHMARK(SinglePassStreamMergeThenResize, streamMergeThenResize<singlePassMerge>, false)
DEFINE_MODEL_BENCHMARK(GeometricStreamMergeThenResize, streamMergeThenResize<geometricIncrementalMerge>, false)

#undef DEFINE_MODEL_BENCHMARK

// Reference: deserialize and ZSTD-decompress every payload one by one, as the hash shuffle reader does before
// any merge.
void BM_ReaderDeserializeZstd(benchmark::State& state, PayloadScenario scenario) {
  const BenchmarkFixture fixture(scenario);
  PeakTrackingMemoryPool arrowPool;
  std::shared_ptr<arrow::util::Codec> codec = createCompressionCodec(arrow::Compression::ZSTD, CodecBackend::NONE);

  std::shared_ptr<arrow::Buffer> serialized;
  {
    GLUTEN_ASSIGN_OR_THROW(auto out, arrow::io::BufferOutputStream::Create(1 << 20, &arrowPool));
    auto streams = fixture.makeStreams(&arrowPool);
    for (auto& stream : streams) {
      for (auto& payload : stream) {
        GLUTEN_ASSIGN_OR_THROW(auto block, payload->toBlockPayload(Payload::kCompressed, &arrowPool, codec.get()));
        GLUTEN_THROW_NOT_OK(block->serialize(out.get()));
      }
    }
    GLUTEN_ASSIGN_OR_THROW(serialized, out->Finish());
  }

  int64_t rows = 0;
  for (auto _ : state) {
    arrow::io::BufferReader reader(serialized);
    for (int64_t i = 0; i < fixture.totalPayloads; ++i) {
      uint32_t numRows = 0;
      int64_t deserializeTime = 0;
      int64_t decompressTime = 0;
      GLUTEN_ASSIGN_OR_THROW(
          auto buffers,
          BlockPayload::deserialize(&reader, codec, &arrowPool, numRows, deserializeTime, decompressTime));
      rows += numRows;
      benchmark::DoNotOptimize(buffers);
    }
  }

  benchmark::DoNotOptimize(rows);
  const auto iterations = static_cast<int64_t>(state.iterations());
  state.SetItemsProcessed(iterations * fixture.totalRows);
  state.SetBytesProcessed(iterations * fixture.inputBytes);
  state.counters["compressed_bytes"] = static_cast<double>(serialized->size());
}

#define REGISTER_SINGLE_STREAM_BENCHMARKS(name, scenario)                         \
  BENCHMARK_CAPTURE(BM_SinglePassMerge, name, scenario);                          \
  BENCHMARK_CAPTURE(BM_SinglePassMergeAndMaterialize, name, scenario);            \
  BENCHMARK_CAPTURE(BM_IncrementalMerge, name, scenario);                         \
  BENCHMARK_CAPTURE(BM_IncrementalMergeAndMaterialize, name, scenario);           \
  BENCHMARK_CAPTURE(BM_GeometricIncrementalMerge, name, scenario);                \
  BENCHMARK_CAPTURE(BM_GeometricIncrementalMergeAndMaterialize, name, scenario);  \
  BENCHMARK_CAPTURE(BM_PerPayloadMaterialize, name, scenario);                    \
  BENCHMARK_CAPTURE(BM_PerPayloadMaterializeAndResize, name, scenario);           \
  BENCHMARK_CAPTURE(BM_PerPayloadMaterializeAndResizeSharedPool, name, scenario); \
  BENCHMARK_CAPTURE(BM_ReaderDeserializeZstd, name, scenario)

#define REGISTER_MULTI_STREAM_BENCHMARKS(name, scenario)                  \
  BENCHMARK_CAPTURE(BM_PerPayloadMaterializeAndResize, name, scenario);   \
  BENCHMARK_CAPTURE(BM_IncrementalStreamMergeThenResize, name, scenario); \
  BENCHMARK_CAPTURE(BM_SinglePassStreamMergeThenResize, name, scenario);  \
  BENCHMARK_CAPTURE(BM_GeometricStreamMergeThenResize, name, scenario);   \
  BENCHMARK_CAPTURE(BM_ReaderDeserializeZstd, name, scenario)

REGISTER_SINGLE_STREAM_BENCHMARKS(Mixed_64x64, kMixed_64x64);
REGISTER_SINGLE_STREAM_BENCHMARKS(Mixed_16x256, kMixed_16x256);
REGISTER_SINGLE_STREAM_BENCHMARKS(Mixed_256x16, kMixed_256x16);
REGISTER_SINGLE_STREAM_BENCHMARKS(Mixed_1024x4, kMixed_1024x4);
REGISTER_SINGLE_STREAM_BENCHMARKS(Fixed2_64x64, kFixed2_64x64);
REGISTER_SINGLE_STREAM_BENCHMARKS(Fixed16_64x64, kFixed16_64x64);
REGISTER_SINGLE_STREAM_BENCHMARKS(Wide64Nullable_64x64, kWide64Nullable_64x64);
REGISTER_SINGLE_STREAM_BENCHMARKS(String64B_64x64, kString64B_64x64);
REGISTER_SINGLE_STREAM_BENCHMARKS(String1KB_64x64, kString1KB_64x64);
REGISTER_SINGLE_STREAM_BENCHMARKS(Bool8_64x64, kBool8_64x64);

REGISTER_MULTI_STREAM_BENCHMARKS(Mixed_4Streams_64x64, kMixed_4Streams_64x64);
REGISTER_MULTI_STREAM_BENCHMARKS(Mixed_16Streams_8x64, kMixed_16Streams_8x64);
REGISTER_MULTI_STREAM_BENCHMARKS(Mixed_64Streams_4x16, kMixed_64Streams_4x16);

#undef REGISTER_SINGLE_STREAM_BENCHMARKS
#undef REGISTER_MULTI_STREAM_BENCHMARKS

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
