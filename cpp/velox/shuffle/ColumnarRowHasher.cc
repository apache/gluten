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

#include "shuffle/ColumnarRowHasher.h"

#include <bit>

#include "velox/external/xxhash/xxhash.h"
#include "velox/functions/sparksql/XxHash64.h"
#include "velox/type/HugeInt.h"
#include "velox/type/Timestamp.h"
#include "velox/vector/FlatMapVector.h"

using namespace facebook::velox;
using facebook::velox::functions::sparksql::XxHash64;

namespace gluten {
namespace {

constexpr uint64_t kRowSeed = 42;

// The hash of a null value: a separate mix of the seed. For a given seed it equals the hash of at most
// one value of a type of 64 bits or fewer (whose value hashes are injective); wider values (long
// decimals, strings, complex values) can collide with it, as with each other.
FOLLY_ALWAYS_INLINE uint64_t hashNull(uint64_t seed) {
  uint64_t h = seed + 0x9E3779B97F4A7C15ULL;
  h ^= h >> 33;
  h *= 0xFF51AFD7ED558CCDULL;
  h ^= h >> 33;
  h *= 0xC4CEB9FE1A85EC53ULL;
  h ^= h >> 33;
  return h;
}

// Floating-point values hash their exact bits: -0.0 and 0.0 differ, and so do NaN payloads, as in
// Spark's UnsafeRow bytes.
FOLLY_ALWAYS_INLINE uint64_t hashValue(bool value, uint64_t seed) {
  return XxHash64::hashInt32(value ? 1 : 0, seed);
}
FOLLY_ALWAYS_INLINE uint64_t hashValue(int8_t value, uint64_t seed) {
  return XxHash64::hashInt32(value, seed);
}
FOLLY_ALWAYS_INLINE uint64_t hashValue(int16_t value, uint64_t seed) {
  return XxHash64::hashInt32(value, seed);
}
FOLLY_ALWAYS_INLINE uint64_t hashValue(int32_t value, uint64_t seed) {
  return XxHash64::hashInt32(value, seed);
}
FOLLY_ALWAYS_INLINE uint64_t hashValue(int64_t value, uint64_t seed) {
  return XxHash64::hashInt64(value, seed);
}
FOLLY_ALWAYS_INLINE uint64_t hashValue(int128_t value, uint64_t seed) {
  return XxHash64::hashInt64(
      static_cast<int64_t>(HugeInt::lower(value)),
      XxHash64::hashInt64(static_cast<int64_t>(HugeInt::upper(value)), seed));
}
FOLLY_ALWAYS_INLINE uint64_t hashValue(float value, uint64_t seed) {
  return XxHash64::hashInt32(std::bit_cast<int32_t>(value), seed);
}
FOLLY_ALWAYS_INLINE uint64_t hashValue(double value, uint64_t seed) {
  return XxHash64::hashInt64(std::bit_cast<int64_t>(value), seed);
}
// Timestamps hash their seconds and nanoseconds: the writer keeps the nanoseconds, so a consumer can
// tell apart two values within one microsecond.
FOLLY_ALWAYS_INLINE uint64_t hashValue(Timestamp value, uint64_t seed) {
  return XxHash64::hashInt64(static_cast<int64_t>(value.getNanos()), XxHash64::hashInt64(value.getSeconds(), seed));
}
FOLLY_ALWAYS_INLINE uint64_t hashValue(StringView value, uint64_t seed) {
  return XXH64(value.data(), value.size(), seed);
}

// Hashes one value of a vector of any type, chained from a seed. Used for complex types, whose values
// are walked row by row.
class ValueHasher {
 public:
  virtual ~ValueHasher() = default;

  virtual uint64_t hashAt(vector_size_t index, uint64_t seed) const = 0;

  static std::unique_ptr<ValueHasher> create(const BaseVector& vector);

 protected:
  explicit ValueHasher(const BaseVector& vector) : decoded_(vector) {}

  DecodedVector decoded_;
};

template <TypeKind kind>
class ScalarValueHasher final : public ValueHasher {
 public:
  explicit ScalarValueHasher(const BaseVector& vector) : ValueHasher(vector) {}

  uint64_t hashAt(vector_size_t index, uint64_t seed) const override {
    if (decoded_.isNullAt(index)) {
      return hashNull(seed);
    }
    return hashValue(decoded_.valueAt<typename TypeTraits<kind>::NativeType>(index), seed);
  }
};

// A value of type UNKNOWN is always null. It hashes as a null whatever its null bit says, as the hash
// writer writes no buffer for an UNKNOWN column.
class UnknownValueHasher final : public ValueHasher {
 public:
  explicit UnknownValueHasher(const BaseVector& vector) : ValueHasher(vector) {}

  uint64_t hashAt(vector_size_t /*index*/, uint64_t seed) const override {
    return hashNull(seed);
  }
};

// An array hashes its size, then its elements in order, so [1, 2], [3] and [1], [2, 3] differ.
class ArrayValueHasher final : public ValueHasher {
 public:
  explicit ArrayValueHasher(const BaseVector& vector)
      : ValueHasher(vector),
        base_(decoded_.base()->asChecked<ArrayVector>()),
        elements_(ValueHasher::create(*base_->elements())) {}

  uint64_t hashAt(vector_size_t index, uint64_t seed) const override {
    if (decoded_.isNullAt(index)) {
      return hashNull(seed);
    }
    const auto baseIndex = decoded_.index(index);
    const auto offset = base_->offsetAt(baseIndex);
    const auto size = base_->sizeAt(baseIndex);
    uint64_t hash = XxHash64::hashInt32(size, seed);
    for (auto i = offset; i < offset + size; ++i) {
      hash = elements_->hashAt(i, hash);
    }
    return hash;
  }

 private:
  const ArrayVector* base_;
  std::unique_ptr<ValueHasher> elements_;
};

// A map hashes its size, then the sum of its entry hashes, which does not depend on the entry order.
// A flat map has no entry order of its own: it converts to entries in the order of its batch's distinct
// keys, which depends on the other rows in the batch. Flattening the writer's input can copy a flat map
// into a map in that order too, so a map's stored entry order cannot count either.
FOLLY_ALWAYS_INLINE uint64_t hashMap(vector_size_t size, uint64_t entrySum, uint64_t seed) {
  return XxHash64::hashInt64(static_cast<int64_t>(entrySum), XxHash64::hashInt32(size, seed));
}

class MapValueHasher final : public ValueHasher {
 public:
  explicit MapValueHasher(const BaseVector& vector)
      : ValueHasher(vector),
        base_(decoded_.base()->asChecked<MapVector>()),
        keys_(ValueHasher::create(*base_->mapKeys())),
        values_(ValueHasher::create(*base_->mapValues())) {}

  uint64_t hashAt(vector_size_t index, uint64_t seed) const override {
    if (decoded_.isNullAt(index)) {
      return hashNull(seed);
    }
    const auto baseIndex = decoded_.index(index);
    const auto offset = base_->offsetAt(baseIndex);
    const auto size = base_->sizeAt(baseIndex);
    uint64_t entrySum = 0;
    for (auto i = offset; i < offset + size; ++i) {
      entrySum += values_->hashAt(i, keys_->hashAt(i, kRowSeed));
    }
    return hashMap(size, entrySum, seed);
  }

 private:
  const MapVector* base_;
  std::unique_ptr<ValueHasher> keys_;
  std::unique_ptr<ValueHasher> values_;
};

// Hashes a flat map in place, as the map it converts to: each distinct key present in a row is one
// entry. Reading it in place hashes only the rows asked for, without copying the whole flat map.
class FlatMapValueHasher final : public ValueHasher {
 public:
  explicit FlatMapValueHasher(const BaseVector& vector)
      : ValueHasher(vector),
        base_(decoded_.base()->asChecked<FlatMapVector>()),
        keys_(base_->distinctKeys() ? ValueHasher::create(*base_->distinctKeys()) : nullptr) {
    values_.reserve(base_->numDistinctKeys());
    for (column_index_t key = 0; key < base_->numDistinctKeys(); ++key) {
      const auto& values = base_->mapValuesAt(key);
      values_.push_back(values ? ValueHasher::create(*values) : nullptr);
    }
  }

  uint64_t hashAt(vector_size_t index, uint64_t seed) const override {
    if (decoded_.isNullAt(index)) {
      return hashNull(seed);
    }
    const auto baseIndex = decoded_.index(index);
    vector_size_t size = 0;
    uint64_t entrySum = 0;
    for (column_index_t key = 0; key < values_.size(); ++key) {
      if (!base_->isInMap(key, baseIndex)) {
        continue;
      }
      VELOX_CHECK_NOT_NULL(values_[key], "A flat map key present in a row must have values");
      ++size;
      entrySum += values_[key]->hashAt(baseIndex, keys_->hashAt(key, kRowSeed));
    }
    return hashMap(size, entrySum, seed);
  }

 private:
  const FlatMapVector* base_;
  std::unique_ptr<ValueHasher> keys_;
  std::vector<std::unique_ptr<ValueHasher>> values_;
};

// A struct hashes its field count, then its fields in order. The count makes a present struct whose
// fields are all null differ from a null struct.
class RowValueHasher final : public ValueHasher {
 public:
  explicit RowValueHasher(const BaseVector& vector)
      : ValueHasher(vector), base_(decoded_.base()->asChecked<RowVector>()) {
    children_.reserve(base_->childrenSize());
    for (const auto& child : base_->children()) {
      children_.push_back(ValueHasher::create(*child));
    }
  }

  uint64_t hashAt(vector_size_t index, uint64_t seed) const override {
    if (decoded_.isNullAt(index)) {
      return hashNull(seed);
    }
    const auto baseIndex = decoded_.index(index);
    uint64_t hash = XxHash64::hashInt32(static_cast<int32_t>(children_.size()), seed);
    for (const auto& child : children_) {
      hash = child->hashAt(baseIndex, hash);
    }
    return hash;
  }

 private:
  const RowVector* base_;
  std::vector<std::unique_ptr<ValueHasher>> children_;
};

template <TypeKind kind>
std::unique_ptr<ValueHasher> createScalarValueHasher(const BaseVector& vector) {
  return std::make_unique<ScalarValueHasher<kind>>(vector);
}

std::unique_ptr<ValueHasher> ValueHasher::create(const BaseVector& vector) {
  switch (vector.typeKind()) {
    case TypeKind::ARRAY:
      return std::make_unique<ArrayValueHasher>(vector);
    case TypeKind::MAP:
      if (vector.wrappedVector()->encoding() == VectorEncoding::Simple::FLAT_MAP) {
        return std::make_unique<FlatMapValueHasher>(vector);
      }
      return std::make_unique<MapValueHasher>(vector);
    case TypeKind::ROW:
      return std::make_unique<RowValueHasher>(vector);
    case TypeKind::UNKNOWN:
      return std::make_unique<UnknownValueHasher>(vector);
    default:
      return VELOX_DYNAMIC_SCALAR_TYPE_DISPATCH(createScalarValueHasher, vector.typeKind(), vector);
  }
}

// Chains the values of one scalar column into the row hashes, with a tight loop for a flat column
// without nulls.
template <TypeKind kind>
void hashScalarColumn(const DecodedVector& decoded, vector_size_t numRows, uint64_t* hashes) {
  using T = typename TypeTraits<kind>::NativeType;
  if constexpr (kind != TypeKind::BOOLEAN) {
    if (decoded.isIdentityMapping() && !decoded.mayHaveNulls()) {
      const T* values = decoded.data<T>();
      for (vector_size_t row = 0; row < numRows; ++row) {
        hashes[row] = hashValue(values[row], hashes[row]);
      }
      return;
    }
  }
  for (vector_size_t row = 0; row < numRows; ++row) {
    hashes[row] = decoded.isNullAt(row) ? hashNull(hashes[row]) : hashValue(decoded.valueAt<T>(row), hashes[row]);
  }
}

} // namespace

void ColumnarRowHasher::hashRows(const RowVector& rows, std::vector<uint64_t>& hashes) {
  // A top-level null buffer is ignored: shuffle rows are never null.
  const auto numRows = rows.size();
  hashes.assign(numRows, kRowSeed);
  for (const auto& column : rows.children()) {
    switch (column->typeKind()) {
      case TypeKind::ARRAY:
      case TypeKind::MAP:
      case TypeKind::ROW:
      case TypeKind::UNKNOWN: {
        auto hasher = ValueHasher::create(*column);
        for (vector_size_t row = 0; row < numRows; ++row) {
          hashes[row] = hasher->hashAt(row, hashes[row]);
        }
        break;
      }
      default:
        decoded_.decode(*column);
        VELOX_DYNAMIC_SCALAR_TYPE_DISPATCH(hashScalarColumn, column->typeKind(), decoded_, numRows, hashes.data());
    }
  }
}

} // namespace gluten
