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

#include "compute/paimon/PaimonArrow.h"

#include <arrow/c/helpers.h>
#include <folly/ScopeGuard.h>
#include <algorithm>
#include <array>
#include <string_view>
#include <type_traits>
#include "velox/dwio/common/BufferUtil.h"
#include "velox/vector/arrow/Abi.h"
#include "velox/vector/arrow/Bridge.h"

namespace gluten {
using namespace facebook::velox;

namespace {
// The SDK attaches allocator and plugin lifetimes to its root ArrowArray. Velox
// can retain just a child (e.g. after a projection). Give each imported Arrow
// node an independent release callback that pins the *original* complete batch.
struct SdkBatch {
  explicit SdkBatch(::paimon::BatchReader::ReadBatch batch) : data(std::move(batch)) {}
  ~SdkBatch() {
    ArrowArrayRelease(data.first.get());
    ArrowSchemaRelease(data.second.get());
  }
  ::paimon::BatchReader::ReadBatch data;
};

struct MicrosecondValues {
  MicrosecondValues(const ArrowArray& source, memory::MemoryPool* pool)
      : values(AlignedBuffer::allocate<int64_t>(source.length, pool)) {
    VELOX_CHECK_EQ(source.n_buffers, 2);
    const auto* nulls = static_cast<const uint64_t*>(source.buffers[0]);
    if (nulls && source.offset != 0) {
      validity = AlignedBuffer::allocate<bool>(source.length, pool);
      auto* compact = validity->asMutable<uint64_t>();
      bits::copyBits(nulls, source.offset, compact, 0, source.length);
      nulls = compact;
    }
    auto* micros = values->asMutable<int64_t>();
    const auto* nanos = static_cast<const int64_t*>(source.buffers[1]);
    for (int64_t i = 0; i < source.length; ++i) {
      if (nulls && !bits::isBitSet(nulls, i)) {
        micros[i] = 0;
      } else {
        const auto ns = nanos[source.offset + i];
        // Spark floors to a microsecond, including for values before the epoch.
        micros[i] = ns / 1000 - (ns % 1000 < 0);
      }
    }
    buffers = {nulls, micros};
  }

  BufferPtr values;
  BufferPtr validity;
  std::array<const void*, 2> buffers;
};

template <typename T>
struct ArrowView {
  std::shared_ptr<SdkBatch> batch;
  std::vector<T> children;
  std::vector<T*> childPointers;
  T dictionary{};
  // Used only for a nanosecond timestamp, which Spark exposes in microseconds.
  std::conditional_t<std::is_same_v<T, ArrowSchema>, std::string, std::unique_ptr<MicrosecondValues>> timestamp;

  ~ArrowView() {
    for (auto& child : children) {
      if (child.release) {
        child.release(&child);
      }
    }
    if (dictionary.release) {
      dictionary.release(&dictionary);
    }
  }

  static T
  make(const T& src, const ArrowSchema& type, const std::shared_ptr<SdkBatch>& batch, memory::MemoryPool* pool) {
    auto state = std::make_unique<ArrowView>();
    state->batch = batch;
    state->children.resize(src.n_children);
    state->childPointers.reserve(src.n_children);
    for (int64_t i = 0; i < src.n_children; ++i) {
      state->children[i] = make(*src.children[i], *type.children[i], batch, pool);
      state->childPointers.emplace_back(&state->children[i]);
    }
    T view = src;
    view.children = state->childPointers.data();
    if (src.dictionary) {
      state->dictionary = make(*src.dictionary, *type.dictionary, batch, pool);
      view.dictionary = &state->dictionary;
    }
    const std::string_view format(type.format);
    if constexpr (std::is_same_v<T, ArrowSchema>) {
      if (format == "ttm") {
        // Paimon Spark exposes TIME as INT milliseconds of the day. Arrow time32[ms]
        // already has that exact physical layout, including its validity bitmap.
        view.format = "i";
      } else if (format.starts_with("tsn:")) {
        state->timestamp = format;
        state->timestamp[2] = 'u';
        view.format = state->timestamp.c_str();
      }
    } else if (format.starts_with("tsn:") && src.length > 0) {
      state->timestamp = std::make_unique<MicrosecondValues>(src, pool);
      view.buffers = state->timestamp->buffers.data();
      view.offset = 0;
    }
    view.private_data = state.release();
    view.release = [](T* node) {
      node->release = nullptr;
      delete static_cast<ArrowView*>(node->private_data);
    };
    return view;
  }
};

} // namespace

RowVectorPtr importPaimonBatch(::paimon::BatchReader::ReadBatch data, memory::MemoryPool* pool) {
  auto batch = std::make_shared<SdkBatch>(std::move(data));
  auto array = ArrowView<ArrowArray>::make(*batch->data.first, *batch->data.second, batch, pool);
  auto releaseArray = folly::makeGuard([&] { ArrowArrayRelease(&array); });
  auto schema = ArrowView<ArrowSchema>::make(*batch->data.second, *batch->data.second, batch, pool);
  auto releaseSchema = folly::makeGuard([&] { ArrowSchemaRelease(&schema); });
  auto row = std::dynamic_pointer_cast<RowVector>(importFromArrowAsOwner(schema, array, pool));
  VELOX_CHECK_NOT_NULL(row);
  VELOX_CHECK_GT(row->childrenSize(), 0);
  VELOX_CHECK_EQ(row->type()->asRow().nameOf(0), "_VALUE_KIND");
  return row;
}

const uint64_t* paimonDeletedRows(
    ::paimon::RoaringBitmap32 validRows,
    vector_size_t numRows,
    memory::MemoryPool* pool,
    BufferPtr& scratch) {
  if (validRows.Cardinality() == numRows) {
    return nullptr;
  }
  VELOX_CHECK(!validRows.NextValue(numRows).has_value(), "Paimon selection exceeds the batch size");
  const auto words = bits::nwords(numRows);
  dwio::common::ensureCapacity<uint64_t>(scratch, words, pool);
  auto* deleted = scratch->asMutable<uint64_t>();
  std::fill_n(deleted, words, 0);
  validRows.Flip(0, numRows);
  for (auto it = validRows.Begin(), end = validRows.End(); it != end; ++it) {
    bits::setBit(deleted, *it);
  }
  return deleted;
}

} // namespace gluten
