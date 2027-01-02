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

#include "shuffle/Payload.h"
#include "shuffle/Utils.h"
#include "utils/Compression.h"
#include "utils/tac/TypeAwareCompressCodec.h"

#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <string>

namespace gluten {
namespace {

// 4096 rows: the validity buffer is 512 bytes, a multiple of 64, so Arrow's
// capacity rounding alone leaves no spare bytes after it.
constexpr uint32_t kNumRows = 4096;
const std::vector<bool> kIsValidityBuffer = {true, false};

// Fills a std::vector rather than Buffer::mutable_data(): GCC 12 on aarch64 sees the nullptr
// branch of mutable_data() and fails the build with -Werror=stringop-overflow.
std::shared_ptr<arrow::Buffer> makeBuffer(int64_t size, uint8_t seed) {
  std::vector<uint8_t> bytes(size);
  for (int64_t i = 0; i < size; ++i) {
    bytes[i] = static_cast<uint8_t>(seed + i * 7);
  }
  return arrow::Buffer::FromVector(std::move(bytes));
}

// A validity buffer and a values buffer for 'numRows' rows.
std::vector<std::shared_ptr<arrow::Buffer>> makeBuffers(uint8_t seed, uint32_t numRows = kNumRows) {
  return {makeBuffer(numRows / 8, seed), makeBuffer(numRows * sizeof(int64_t), seed + 1)};
}

void expectZeroPadding(const arrow::Buffer& buffer) {
  for (int64_t i = buffer.size(); i < buffer.size() + kSimdPadding; ++i) {
    ASSERT_EQ(buffer.data()[i], 0) << "padding byte " << i << " of buffer with size " << buffer.size();
  }
}

void expectPadded(const std::vector<std::shared_ptr<arrow::Buffer>>& buffers) {
  for (const auto& buffer : buffers) {
    ASSERT_NE(buffer, nullptr);
    EXPECT_GE(buffer->capacity() - buffer->size(), kSimdPadding)
        << "size " << buffer->size() << ", capacity " << buffer->capacity();
    expectZeroPadding(*buffer);
  }
}

void expectSameData(const arrow::Buffer& actual, const arrow::Buffer& expected) {
  ASSERT_EQ(actual.size(), expected.size());
  EXPECT_EQ(std::memcmp(actual.data(), expected.data(), expected.size()), 0);
}

std::shared_ptr<arrow::Buffer> serialize(
    const std::vector<std::shared_ptr<arrow::Buffer>>& buffers,
    Payload::Type type,
    const std::shared_ptr<arrow::util::Codec>& codec,
    const std::vector<int8_t>* bufferTypes = nullptr) {
  auto* pool = arrow::default_memory_pool();
  auto payload = BlockPayload::fromBuffers(type, kNumRows, buffers, &kIsValidityBuffer, pool, codec.get(), bufferTypes)
                     .ValueOrDie();
  auto out = arrow::io::BufferOutputStream::Create(1024, pool).ValueOrDie();
  EXPECT_TRUE(payload->serialize(out.get()).ok());
  return out->Finish().ValueOrDie();
}

arrow::Result<std::vector<std::shared_ptr<arrow::Buffer>>> deserialize(
    arrow::io::InputStream* in,
    const std::shared_ptr<arrow::util::Codec>& codec) {
  uint32_t numRows = 0;
  int64_t deserializeTime = 0;
  int64_t decompressTime = 0;
  ARROW_ASSIGN_OR_RAISE(
      auto buffers,
      BlockPayload::deserialize(in, codec, arrow::default_memory_pool(), numRows, deserializeTime, decompressTime));
  EXPECT_EQ(numRows, kNumRows);
  return buffers;
}

// Serializes and deserializes 'buffers' as a block payload.
std::vector<std::shared_ptr<arrow::Buffer>> roundTrip(
    const std::vector<std::shared_ptr<arrow::Buffer>>& buffers,
    Payload::Type type,
    const std::shared_ptr<arrow::util::Codec>& codec) {
  arrow::io::BufferReader in(serialize(buffers, type, codec));
  return deserialize(&in, codec).ValueOrDie();
}

// arrow::io::InputStream::Read may return fewer bytes than requested before the end of the
// stream, as a JNI-backed shuffle input stream does.
class ShortReadInputStream final : public arrow::io::InputStream {
 public:
  ShortReadInputStream(std::shared_ptr<arrow::Buffer> data, int64_t maxBytes)
      : in_(std::move(data)), maxBytes_(maxBytes) {}

  arrow::Status Close() override {
    return in_.Close();
  }

  bool closed() const override {
    return in_.closed();
  }

  arrow::Result<int64_t> Tell() const override {
    return in_.Tell();
  }

  arrow::Result<int64_t> Read(int64_t nbytes, void* out) override {
    requests_.push_back(nbytes);
    return in_.Read(std::min(nbytes, maxBytes_), out);
  }

  arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t nbytes) override {
    requests_.push_back(nbytes);
    return in_.Read(std::min(nbytes, maxBytes_));
  }

  // The byte count of each Read call, in call order.
  const std::vector<int64_t>& requests() const {
    return requests_;
  }

 private:
  arrow::io::BufferReader in_;
  const int64_t maxBytes_;
  std::vector<int64_t> requests_;
};

// Returns 'count' from its first Read without writing to 'out', then reports the end of the stream.
class FixedCountInputStream final : public arrow::io::InputStream {
 public:
  explicit FixedCountInputStream(int64_t count) : count_(count) {}

  arrow::Status Close() override {
    closed_ = true;
    return arrow::Status::OK();
  }

  bool closed() const override {
    return closed_;
  }

  arrow::Result<int64_t> Tell() const override {
    return 0;
  }

  arrow::Result<int64_t> Read(int64_t /*nbytes*/, void* /*out*/) override {
    return ++reads_ == 1 ? count_ : 0;
  }

  arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t /*nbytes*/) override {
    return arrow::Status::NotImplemented("FixedCountInputStream reads into a caller's buffer only");
  }

  int reads() const {
    return reads_;
  }

 private:
  const int64_t count_;
  bool closed_ = false;
  int reads_ = 0;
};

struct Layout {
  std::string name;
  Payload::Type type;
  std::shared_ptr<arrow::util::Codec> codec;
  std::vector<std::shared_ptr<arrow::Buffer>> buffers;
  std::vector<int8_t> bufferTypes;
};

// One layout per way a buffer body is written: uncompressed, codec-compressed, stored raw in a
// compressed payload because compression did not shrink it, and type-aware compressed. 'numRows'
// sizes the buffers only: each payload declares kNumRows rows.
std::vector<Layout> layouts(uint32_t numRows = kNumRows) {
  std::shared_ptr<arrow::util::Codec> codec = createCompressionCodec(arrow::Compression::LZ4_FRAME, CodecBackend::NONE);
  std::vector<uint64_t> smallValues(numRows);
  for (uint32_t i = 0; i < numRows; ++i) {
    smallValues[i] = i % 16;
  }
  return {
      {"uncompressed", Payload::kUncompressed, nullptr, makeBuffers(6, numRows), {}},
      {"codec", Payload::kCompressed, codec, makeBuffers(7, numRows), {}},
      {"raw in compressed", Payload::kCompressed, codec, {makeBuffer(1, 8), makeBuffer(16, 9)}, {}},
      {"type-aware",
       Payload::kCompressed,
       codec,
       {makeBuffer(numRows / 8, 10), arrow::Buffer::FromVector(std::move(smallValues))},
       {tac::kUnsupported, tac::kUInt64}},
  };
}

} // namespace

TEST(PayloadTest, allocatePaddedBuffer) {
  for (int64_t size : {0, 1, 63, 64, 512, 4096}) {
    auto buffer = allocatePaddedBuffer(size, arrow::default_memory_pool()).ValueOrDie();
    EXPECT_EQ(buffer->size(), size);
    EXPECT_GE(buffer->capacity() - buffer->size(), kSimdPadding);
    expectZeroPadding(*buffer);
  }
}

TEST(PayloadTest, resizeWithPaddingKeepsPadding) {
  auto buffer = allocatePaddedBuffer(512, arrow::default_memory_pool()).ValueOrDie();
  std::memset(buffer->mutable_data(), 0xab, 512);
  for (int64_t size : {520, 1024, 100}) {
    ASSERT_TRUE(resizeWithPadding(*buffer, size).ok());
    EXPECT_EQ(buffer->size(), size);
    EXPECT_GE(buffer->capacity() - buffer->size(), kSimdPadding);
    expectZeroPadding(*buffer);
  }
  // The leading bytes survive reallocation.
  EXPECT_EQ(buffer->data()[0], 0xab);
  EXPECT_EQ(buffer->data()[99], 0xab);
}

TEST(PayloadTest, deserializedUncompressedBuffersArePadded) {
  auto buffers = makeBuffers(1);
  auto result = roundTrip(buffers, Payload::kUncompressed, nullptr);
  ASSERT_EQ(result.size(), buffers.size());
  expectPadded(result);
  for (size_t i = 0; i < buffers.size(); ++i) {
    expectSameData(*result[i], *buffers[i]);
  }
}

TEST(PayloadTest, deserializedCompressedBuffersArePadded) {
  std::shared_ptr<arrow::util::Codec> codec = createCompressionCodec(arrow::Compression::LZ4_FRAME, CodecBackend::NONE);
  ASSERT_NE(codec, nullptr);
  auto buffers = makeBuffers(2);
  auto result = roundTrip(buffers, Payload::kCompressed, codec);
  ASSERT_EQ(result.size(), buffers.size());
  expectPadded(result);
  for (size_t i = 0; i < buffers.size(); ++i) {
    expectSameData(*result[i], *buffers[i]);
  }
}

TEST(PayloadTest, mergedBuffersArePadded) {
  auto* pool = arrow::default_memory_pool();
  auto sourceBuffers = roundTrip(makeBuffers(3), Payload::kUncompressed, nullptr);
  auto appendBuffers = roundTrip(makeBuffers(4), Payload::kUncompressed, nullptr);
  auto source = std::make_unique<InMemoryPayload>(kNumRows, &kIsValidityBuffer, nullptr, sourceBuffers);
  auto append = std::make_unique<InMemoryPayload>(kNumRows, &kIsValidityBuffer, nullptr, appendBuffers);

  auto merged = InMemoryPayload::merge(std::move(source), std::move(append), pool).ValueOrDie();
  ASSERT_EQ(merged->numRows(), 2 * kNumRows);
  std::vector<std::shared_ptr<arrow::Buffer>> mergedBuffers;
  for (uint32_t i = 0; i < merged->numBuffers(); ++i) {
    mergedBuffers.push_back(merged->readBufferAt(i).ValueOrDie());
  }
  expectPadded(mergedBuffers);
  // Merged validity is 1024 bytes and values are 64 KiB, both multiples of 64.
  EXPECT_EQ(mergedBuffers[0]->size(), 2 * kNumRows / 8);
  EXPECT_EQ(mergedBuffers[1]->size(), 2 * kNumRows * sizeof(int64_t));
}

TEST(PayloadTest, copiedBuffersArePadded) {
  auto payload = std::make_unique<InMemoryPayload>(kNumRows, &kIsValidityBuffer, nullptr, makeBuffers(5));
  ASSERT_TRUE(payload->copyBuffers(arrow::default_memory_pool()).ok());
  std::vector<std::shared_ptr<arrow::Buffer>> buffers;
  for (uint32_t i = 0; i < payload->numBuffers(); ++i) {
    buffers.push_back(payload->readBufferAt(i).ValueOrDie());
  }
  expectPadded(buffers);
}

TEST(PayloadTest, deserializeRejectsTruncatedPayload) {
  // The loop deserializes every prefix of a payload, so its cost grows with the square of the
  // payload size; 64 rows keep each payload small.
  for (const auto& layout : layouts(64)) {
    auto serialized = serialize(layout.buffers, layout.type, layout.codec, &layout.bufferTypes);
    // Longest prefix first, so the first cut lands in the body of the last buffer.
    for (int64_t size = serialized->size() - 1; size >= 0; --size) {
      arrow::io::BufferReader in(arrow::SliceBuffer(serialized, 0, size));
      auto status = deserialize(&in, layout.codec).status();
      if (!status.IsIOError()) {
        ADD_FAILURE() << layout.name << " payload cut to " << size << " of " << serialized->size()
                      << " bytes: " << status.ToString();
        break;
      }
    }
  }
}

TEST(PayloadTest, deserializeCompletesShortReads) {
  for (const auto& layout : layouts()) {
    auto serialized = serialize(layout.buffers, layout.type, layout.codec, &layout.bufferTypes);
    ShortReadInputStream in(serialized, 3);
    auto result = deserialize(&in, layout.codec);
    if (!result.ok()) {
      ADD_FAILURE() << layout.name << ": " << result.status().ToString();
      continue;
    }
    ASSERT_EQ(result->size(), layout.buffers.size()) << layout.name;
    for (size_t i = 0; i < layout.buffers.size(); ++i) {
      SCOPED_TRACE(layout.name + ", buffer " + std::to_string(i));
      expectSameData(*(*result)[i], *layout.buffers[i]);
    }
  }
}

// An uncompressed payload with one buffer whose header declares 'bodyLength' bytes, followed by the
// first 'written' bytes of that body.
std::shared_ptr<arrow::Buffer> oneBufferPayload(int64_t bodyLength, int64_t written) {
  auto out = arrow::io::BufferOutputStream::Create().ValueOrDie();
  const uint8_t type = Payload::kUncompressed;
  const uint32_t numBuffers = 1;
  EXPECT_TRUE(out->Write(&type, sizeof(type)).ok());
  EXPECT_TRUE(out->Write(&kNumRows, sizeof(kNumRows)).ok());
  EXPECT_TRUE(out->Write(&numBuffers, sizeof(numBuffers)).ok());
  EXPECT_TRUE(out->Write(&bodyLength, sizeof(bodyLength)).ok());
  EXPECT_TRUE(out->Write(makeBuffer(written, 12)).ok());
  return out->Finish().ValueOrDie();
}

TEST(PayloadTest, deserializeAsksAtMostMaxReadBytesPerRead) {
  // One byte over the bound.
  constexpr int64_t kBodyLength = kMaxReadBytes + 1;
  // A body cut after its first byte, and a complete one.
  for (int64_t written : {int64_t{1}, kBodyLength}) {
    SCOPED_TRACE("body of " + std::to_string(written) + " bytes");
    ShortReadInputStream in(oneBufferPayload(kBodyLength, written), kBodyLength);

    auto result = deserialize(&in, nullptr);

    if (written < kBodyLength) {
      EXPECT_TRUE(result.status().IsIOError()) << result.status().ToString();
    } else {
      ASSERT_TRUE(result.ok()) << result.status().ToString();
      ASSERT_EQ(result->size(), 1u);
      expectSameData(*(*result)[0], *makeBuffer(kBodyLength, 12));
    }
    for (auto request : in.requests()) {
      EXPECT_LE(request, kMaxReadBytes);
    }
  }
}

TEST(PayloadTest, readExactlyRejectsNegativeLength) {
  arrow::io::BufferReader in(makeBuffer(8, 11));
  uint8_t out[8];
  EXPECT_TRUE(readExactly(&in, -1, out).IsInvalid());
}

TEST(PayloadTest, readExactlyRejectsReadCountOutsideRequest) {
  constexpr int64_t kLength = 8;
  for (int64_t count : {int64_t{-1}, kLength + 1}) {
    SCOPED_TRACE("Read returns " + std::to_string(count));
    FixedCountInputStream in(count);
    uint8_t out[kLength];
    auto status = readExactly(&in, kLength, out);
    EXPECT_TRUE(status.IsIOError()) << status.ToString();
    // It stops at the bad count rather than reading on from a wrong offset.
    EXPECT_EQ(in.reads(), 1);
  }
}

} // namespace gluten
