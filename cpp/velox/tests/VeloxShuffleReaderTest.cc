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

// Regression tests for VeloxShuffleReader and its rss_sort deserializer
// using controllable fake arrow::io::InputStreams.
//
// Covers:
// - graceful EOS on an empty stream (e.g. an empty Celeborn partition);
// - EOS hit mid-page on a truncated compressed page;
// - a buggy upstream whose Read() returns an error status;
// - row and byte limits when merging pages, including pending page read-ahead;
// - uncompressed Presto pages spanning multiple read windows (nested struct
//   pre-scan, header crossing a refill boundary, checksummed pages) and the
//   single-window zero-copy fast path;
//

#include <gtest/gtest.h>

#include <arrow/buffer.h>
#include <arrow/io/interfaces.h>
#include <arrow/memory_pool.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "compute/VeloxBackend.h"
#include "config/GlutenConfig.h"
#include "memory/VeloxColumnarBatch.h"
#include "memory/VeloxMemoryManager.h"
#include "shuffle/VeloxShuffleReader.h"
#include "tests/utils/TestAllocationListener.h"
#include "tests/utils/TestStreamReader.h"
#include "utils/VeloxArrowUtils.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/serializers/PrestoSerializer.h"
#include "velox/type/Type.h"
#include "velox/vector/VectorStream.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox;
using namespace facebook::velox::test;

namespace gluten {

namespace {
// A minimal arrow::io::InputStream backed by a fixed in-memory payload. Once
// the payload is exhausted, Read returns 0 (EOS). With `errorRead`, Read
// returns an IOError instead, modeling a buggy upstream that fails the read.
// With `firstReadLimit` >= 0, only the FIRST Read is capped to that many bytes
// (subsequent reads are unbounded), modeling an upstream (e.g. a network
// stream) whose first chunk ends mid-page.
//
// To keep a possible reader-side infinite loop (readBytes -> next() -> EOS ->
// silently return -> spin) from hanging the test until the CI timeout, Read
// throws after kMaxConsecutiveEosReads consecutive EOS returns. Well-behaved
// readers probe EOS only a couple of times, so the cap never trips for them.
class FakeInputStream final : public arrow::io::InputStream {
 public:
  explicit FakeInputStream(std::vector<uint8_t> payload = {}, bool errorRead = false, int64_t firstReadLimit = -1)
      : payload_(std::move(payload)), errorRead_(errorRead), firstReadLimit_(firstReadLimit) {}

  arrow::Status Close() override {
    closed_ = true;
    return arrow::Status::OK();
  }
  arrow::Result<int64_t> Tell() const override {
    return pos_;
  }
  bool closed() const override {
    return closed_;
  }

  int64_t readCount() const {
    return readCount_;
  }

  arrow::Result<int64_t> Read(int64_t nbytes, void* out) override {
    ++readCount_;
    if (errorRead_) {
      return arrow::Status::IOError("fake upstream read failure");
    }
    int64_t toRead = std::min<int64_t>(nbytes, static_cast<int64_t>(payload_.size()) - pos_);
    if (readCount_ == 1 && firstReadLimit_ >= 0) {
      toRead = std::min<int64_t>(toRead, firstReadLimit_);
    }
    if (toRead > 0) {
      std::memcpy(out, payload_.data() + pos_, toRead);
      pos_ += toRead;
      consecutiveEosReads_ = 0;
    } else if (++consecutiveEosReads_ > kMaxConsecutiveEosReads) {
      // Throw a plain C++ exception as a loop guard: the EOS contract itself
      // must not be an error (a clean 0 return is legitimate), so this is the
      // only way to cut a possible spin short.
      throw std::runtime_error(
          "possible infinite loop: Read() returned 0 for " + std::to_string(kMaxConsecutiveEosReads) +
          " consecutive calls");
    }
    return toRead; // 0 == EOS when payload exhausted
  }

  arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t nbytes) override {
    GLUTEN_ASSIGN_OR_THROW(auto buffer, arrow::AllocateResizableBuffer(nbytes, arrow::default_memory_pool()));
    GLUTEN_ASSIGN_OR_THROW(int64_t bytesRead, Read(nbytes, buffer->mutable_data()));
    GLUTEN_THROW_NOT_OK(buffer->Resize(bytesRead, false));
    buffer->ZeroPadding();
    return std::move(buffer);
  }

 private:
  static constexpr int32_t kMaxConsecutiveEosReads = 100;

  std::vector<uint8_t> payload_;
  int64_t pos_{0};
  bool errorRead_{false};
  int64_t firstReadLimit_{-1};
  int64_t readCount_{0};
  int32_t consecutiveEosReads_{0};
  bool closed_{false};
};

// Append a little-endian POD value to `out` (Presto page header fields are
// machine byte order / little-endian on x86).
template <typename T>
void appendLe(std::vector<uint8_t>& out, T value) {
  T v = value;
  const auto* p = reinterpret_cast<const uint8_t*>(&v);
  out.insert(out.end(), p, p + sizeof(T));
}

// Build a truncated Presto compressed page: a valid 21-byte header declaring
// compressedSize bytes of body, but only `bodyBytes` bytes follow. The
// reader's compressed branch calls source->readBytes(buf, compressedSize);
// when EOS is hit mid-drain, RssSortShuffleReaderInputStream::readBytes loops to
// next(true) which must VELOX_FAIL instead of spinning.
//
// Header layout (PrestoHeader.cpp): numRows:int32, pageCodecMarker:int8,
// uncompressedSize:int32, compressedSize:int32, checksum:int64 == 21 bytes.
// pageCodecMarker = kCompressedBitMask (1), no checksum bit -> actualCheckSum
// stays 0 and matches header.checksum = 0 (PrestoSerializer.cpp:159).
std::vector<uint8_t> buildTruncatedCompressedPage(int32_t compressedSize, int32_t bodyBytes) {
  std::vector<uint8_t> out;
  out.reserve(21 + bodyBytes);
  appendLe<int32_t>(out, /*numRows=*/1);
  appendLe<int8_t>(out, /*pageCodecMarker=*/1); // kCompressedBitMask, no checksum
  appendLe<int32_t>(out, /*uncompressedSize=*/compressedSize + 64);
  appendLe<int32_t>(out, compressedSize);
  appendLe<int64_t>(out, /*checksum=*/0);
  for (int i = 0; i < bodyBytes; ++i) {
    out.push_back(static_cast<uint8_t>(i & 0xFF));
  }
  return out;
}
} // namespace

class VeloxShuffleReaderTest : public ::testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    if (!isRegisteredNamedVectorSerde("Presto")) {
      serializer::presto::PrestoVectorSerde::registerNamedVectorSerde();
    }
    auto listener = std::make_unique<TestAllocationListener>();
    std::unordered_map<std::string, std::string> conf{{kMemoryReservationBlockSize, "1"}, {kDebugModeEnabled, "true"}};
    VeloxBackend::create(std::move(listener), conf);
  }

  static void TearDownTestCase() {
    VeloxBackend::get()->tearDown();
  }

  std::shared_ptr<VeloxRssSortShuffleReaderDeserializer> makeDeserializer(
      std::shared_ptr<arrow::io::InputStream> in,
      const RowTypePtr& rowType = ROW({"c0"}, {INTEGER()}),
      int32_t batchSize = 1024,
      int64_t preferredBatchBytes = -1) {
    auto streamReader = std::make_shared<TestStreamReader>(std::move(in));
    return std::make_shared<VeloxRssSortShuffleReaderDeserializer>(
        streamReader,
        getDefaultMemoryManager(),
        rowType,
        batchSize,
        common::CompressionKind_NONE,
        deserializeTime_,
        preferredBatchBytes);
  }

  // Serializes `rowVector` into a single uncompressed Presto page
  // (21-byte header + payload), the exact wire format the rss-sort writer
  // produces. With `withChecksum`, a PrestoOutputStreamListener is attached so
  // the writer fills in the checksum bit and CRC (same mechanism as
  // VeloxHashShuffleWriter's complex-type flush). NOTE: must not use
  // gluten::BufferOutputStream here — its write() ignores the listener.
  std::vector<uint8_t> serializePage(const RowVectorPtr& rowVector, bool withChecksum = false) {
    serializer::presto::PrestoVectorSerde::PrestoOptions options;
    options.compressionKind = common::CompressionKind_NONE;
    auto serde = std::make_unique<serializer::presto::PrestoVectorSerde>();
    VectorStreamGroup group(pool(), serde.get());
    group.createStreamTree(asRowType(rowVector->type()), rowVector->size(), &options);
    group.append(rowVector);
    serializer::presto::PrestoOutputStreamListener listener;
    std::stringstream out;
    facebook::velox::OStreamOutputStream os(&out, withChecksum ? &listener : nullptr);
    group.flush(&os);
    const auto str = out.str();
    return std::vector<uint8_t>(str.begin(), str.end());
  }

  // ROW<c0: ARRAY<ROW<a: INTEGER>>> with `numArrays` arrays of
  // `elementsPerArray` dense elements each. The nested struct triggers the
  // Presto serde's pre-scan (tellp -> scan page -> seekp back).
  RowVectorPtr makeNestedArraysRowVector(vector_size_t numArrays, vector_size_t elementsPerArray) {
    const vector_size_t numElements = numArrays * elementsPerArray;
    auto offsets = AlignedBuffer::allocate<vector_size_t>(numArrays, pool());
    auto sizes = AlignedBuffer::allocate<vector_size_t>(numArrays, pool());
    auto* rawOffsets = offsets->asMutable<vector_size_t>();
    auto* rawSizes = sizes->asMutable<vector_size_t>();
    for (vector_size_t i = 0; i < numArrays; ++i) {
      rawOffsets[i] = i * elementsPerArray;
      rawSizes[i] = elementsPerArray;
    }
    auto elements = makeRowVector({makeFlatVector<int32_t>(numElements, [](vector_size_t row) { return row % 1024; })});
    auto arrayVector = std::make_shared<ArrayVector>(
        pool(), ARRAY(ROW({"a"}, {INTEGER()})), BufferPtr(nullptr), numArrays, offsets, sizes, elements);
    return makeRowVector({arrayVector});
  }

  int64_t deserializedPageBytes(const RowVectorPtr& rowVector) {
    auto page = serializePage(rowVector);
    auto in = std::make_shared<FakeInputStream>(std::move(page));
    auto deserializer = makeDeserializer(std::move(in), asRowType(rowVector->type()), /*batchSize=*/4096);
    auto batch = deserializer->next();
    return static_cast<int64_t>(VeloxColumnarBatch::from(pool(), batch)->getRowVector()->estimateFlatSize());
  }

  int64_t deserializeTime_{0};
};

// Empty stream (e.g. an empty Celeborn partition): construction must NOT
// throw; next() returns nullptr (graceful EOS).
TEST_F(VeloxShuffleReaderTest, EmptyStreamGracefulEos) {
  auto deserializer = makeDeserializer(std::make_shared<FakeInputStream>());
  EXPECT_EQ(deserializer->next(), nullptr);
}

// Truncated compressed page: header reads fine and construction succeeds,
// but next() drives PrestoVectorSerde::deserialize's compressed branch ->
// readBytes(compressedSize) -> next(true) on EOS -> VELOX_FAIL. Pre-fix this
// is the documented infinite loop; post-fix it throws. See the file header
// note for how FakeInputStream cuts the pre-fix loop short.
TEST_F(VeloxShuffleReaderTest, EosMidPageThrows) {
  auto payload = buildTruncatedCompressedPage(/*compressedSize=*/1000, /*bodyBytes=*/8);
  auto deserializer = makeDeserializer(std::make_shared<FakeInputStream>(std::move(payload)));

  VELOX_ASSERT_THROW(deserializer->next(), "Reading past end of RssSortShuffleReaderInputStream");
}

// A buggy upstream whose Read returns an error status. The reader must
// propagate it instead of swallowing it.
TEST_F(VeloxShuffleReaderTest, ErrorReadThrows) {
  auto deserializer = makeDeserializer(std::make_shared<FakeInputStream>(std::vector<uint8_t>{}, /*errorRead=*/true));

  EXPECT_THROW((void)deserializer->next(), GlutenException);
}

// Multi-window bug regression: uncompressed + nested struct + page spanning
// multiple read windows is the exact combination that reproduced the original
// failure (corrupted data / spurious "Reading past end" EOS). With the fix the
// page deserializes correctly.
TEST_F(VeloxShuffleReaderTest, UncompressedNestedStructPageSpansWindows) {
  constexpr vector_size_t kNumArrays = 20000;
  constexpr vector_size_t kElementsPerArray = 30;

  auto rowVector = makeNestedArraysRowVector(kNumArrays, kElementsPerArray);
  auto payload = serializePage(rowVector);
  // The page must be larger than the reader's read window (~1MB) to exercise
  // the multi-window slow path.
  ASSERT_GT(payload.size(), 1 << 20);

  auto deserializer =
      makeDeserializer(std::make_shared<FakeInputStream>(std::move(payload)), asRowType(rowVector->type()));
  auto batch = deserializer->next();
  ASSERT_NE(batch, nullptr);
  auto result = VeloxColumnarBatch::from(pool(), batch)->getRowVector();
  assertEqualVectors(rowVector, result);
  ASSERT_EQ(deserializer->next(), nullptr);
}

// Fast path: a small page that fits in one window is deserialized in-situ
// from the read window (zero copy).
TEST_F(VeloxShuffleReaderTest, SingleWindowPageZeroCopy) {
  constexpr vector_size_t kNumRows = 200;
  auto rowVector = makeRowVector(
      {makeFlatVector<int32_t>(kNumRows, [](vector_size_t row) { return static_cast<int32_t>(row * 7); })});

  auto payload = serializePage(rowVector);
  // Small page: header + payload well under 1MB -> zero-copy fast path.
  ASSERT_LT(payload.size(), 1 << 20);

  auto deserializer =
      makeDeserializer(std::make_shared<FakeInputStream>(std::move(payload)), asRowType(rowVector->type()));
  auto batch = deserializer->next();
  ASSERT_NE(batch, nullptr);
  auto result = VeloxColumnarBatch::from(pool(), batch)->getRowVector();
  assertEqualVectors(rowVector, result);
  ASSERT_EQ(deserializer->next(), nullptr);
}

// Slow path 2: the page header crosses a refill boundary. readPage() copies
// the header out (readBytes refills mid-header) and stitches it with the
// in-situ payload into a contiguous stream before deserializing.
TEST_F(VeloxShuffleReaderTest, HeaderCrossesRefillBoundary) {
  constexpr vector_size_t kArraysA = 1024;
  constexpr vector_size_t kArraysB = 100;
  constexpr vector_size_t kElementsPerArray = 30;

  auto rowVectorA = makeNestedArraysRowVector(kArraysA, kElementsPerArray);
  auto rowVectorB = makeNestedArraysRowVector(kArraysB, kElementsPerArray);
  auto pageA = serializePage(rowVectorA);
  auto pageB = serializePage(rowVectorB);

  std::vector<uint8_t> payload = pageA;
  payload.insert(payload.end(), pageB.begin(), pageB.end());
  // First window holds all of A plus only 10 bytes of B's header.
  const int64_t firstReadLimit = static_cast<int64_t>(pageA.size()) + 10;

  auto deserializer = makeDeserializer(
      std::make_shared<FakeInputStream>(std::move(payload), /*errorRead=*/false, firstReadLimit),
      asRowType(rowVectorA->type()));

  // Page A fits the window -> zero-copy fast path.
  auto batchA = deserializer->next();
  ASSERT_NE(batchA, nullptr);
  assertEqualVectors(rowVectorA, VeloxColumnarBatch::from(pool(), batchA)->getRowVector());

  // Page B's header crossed the refill boundary -> stitched mid path.
  auto batchB = deserializer->next();
  ASSERT_NE(batchB, nullptr);
  assertEqualVectors(rowVectorB, VeloxColumnarBatch::from(pool(), batchB)->getRowVector());

  ASSERT_EQ(deserializer->next(), nullptr);
}

// Checksummed page: the serde scans the payload via nextView() and seeks
// back to verify the CRC before deserializing.
TEST_F(VeloxShuffleReaderTest, PageDeserializesWithChecksum) {
  auto rowVector =
      makeRowVector({makeFlatVector<int32_t>(200, [](vector_size_t row) { return static_cast<int32_t>(row * 7); })});
  auto payload = serializePage(rowVector, /*withChecksum=*/true);

  auto deserializer =
      makeDeserializer(std::make_shared<FakeInputStream>(std::move(payload)), asRowType(rowVector->type()));
  auto batch = deserializer->next();
  ASSERT_NE(batch, nullptr);
  auto result = VeloxColumnarBatch::from(pool(), batch)->getRowVector();
  assertEqualVectors(rowVector, result);
  ASSERT_EQ(deserializer->next(), nullptr);
}

TEST_F(VeloxShuffleReaderTest, RespectsPreferredBatchBytes) {
  const std::string str512(512, 'x');
  const StringView sv512(str512.data(), str512.size());
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({3, 4}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({5, 6}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({7, 8}), makeFlatVector<StringView>({sv512, sv512})})};

  std::vector<uint8_t> payload;
  for (const auto& rv : inputs) {
    auto page = serializePage(rv);
    payload.insert(payload.end(), page.begin(), page.end());
  }

  const int64_t singlePageBytes = deserializedPageBytes(inputs[0]);
  const int64_t preferredBatchBytes = singlePageBytes * 2 + singlePageBytes / 2;
  auto deserializer = makeDeserializer(
      std::make_shared<FakeInputStream>(std::move(payload)),
      asRowType(inputs[0]->type()),
      /*batchSize=*/4096,
      preferredBatchBytes);

  auto sv4 = makeFlatVector<StringView>({sv512, sv512, sv512, sv512});
  auto expected0 = makeRowVector({makeFlatVector<int32_t>({1, 2, 3, 4}), sv4});
  auto expected1 = makeRowVector({makeFlatVector<int32_t>({5, 6, 7, 8}), sv4});

  auto batch0 = deserializer->next();
  ASSERT_NE(batch0, nullptr);
  assertEqualVectors(expected0, VeloxColumnarBatch::from(pool(), batch0)->getRowVector());

  auto batch1 = deserializer->next();
  ASSERT_NE(batch1, nullptr);
  assertEqualVectors(expected1, VeloxColumnarBatch::from(pool(), batch1)->getRowVector());

  ASSERT_EQ(deserializer->next(), nullptr);
}

TEST_F(VeloxShuffleReaderTest, PreferredBatchBytesExactBoundary) {
  auto first = makeRowVector({makeFlatVector<int32_t>({1, 2})});
  auto second = makeRowVector({makeFlatVector<int32_t>({3, 4})});
  auto merged = makeRowVector({makeFlatVector<int32_t>({1, 2, 3, 4})});
  auto payload = serializePage(first);
  auto secondPage = serializePage(second);
  payload.insert(payload.end(), secondPage.begin(), secondPage.end());

  // Exercise the reader factory as well as the deserializer's exact byte boundary.
  const auto schema = toArrowSchema(first->type(), pool());
  auto check = [&](int64_t limit, const std::vector<RowVectorPtr>& expected) {
    auto options = std::make_shared<ShuffleReaderOptions>();
    options->shuffleWriterType = ShuffleWriterType::kRssSortShuffle;
    options->compressionType = arrow::Compression::UNCOMPRESSED;
    options->preferredBatchBytes = limit;
    VeloxShuffleReader reader(schema, getDefaultMemoryManager(), options);
    auto stream = std::make_shared<TestStreamReader>(std::make_shared<FakeInputStream>(payload));
    auto iter = reader.read(stream, ShuffleReader::OutputType::kRowVector);
    for (const auto& rows : expected) {
      auto batch = iter->next();
      ASSERT_NE(batch, nullptr);
      assertEqualVectors(rows, VeloxColumnarBatch::from(pool(), batch)->getRowVector());
    }
    ASSERT_EQ(iter->next(), nullptr);
  };

  const int64_t twoPageBytes = deserializedPageBytes(first) + deserializedPageBytes(second);
  check(twoPageBytes, {merged});
  check(twoPageBytes - 1, {first, second});
}

TEST_F(VeloxShuffleReaderTest, SingleOversizedPageEmittedAsIs) {
  const std::string str512(512, 'y');
  const StringView sv512(str512.data(), str512.size());
  auto sv4 = makeFlatVector<StringView>({sv512, sv512, sv512, sv512});
  auto large = makeRowVector({makeFlatVector<int32_t>({1, 2, 3, 4}), sv4});
  auto small = makeRowVector({makeFlatVector<int32_t>({5, 6}), makeFlatVector<StringView>({"a", "b"})});

  auto payload = serializePage(large);
  auto pageSmall = serializePage(small);
  payload.insert(payload.end(), pageSmall.begin(), pageSmall.end());

  const int64_t preferredBatchBytes = deserializedPageBytes(large) / 2;
  auto deserializer = makeDeserializer(
      std::make_shared<FakeInputStream>(std::move(payload)),
      asRowType(large->type()),
      /*batchSize=*/4096,
      preferredBatchBytes);

  auto batch0 = deserializer->next();
  ASSERT_NE(batch0, nullptr);
  assertEqualVectors(large, VeloxColumnarBatch::from(pool(), batch0)->getRowVector());

  auto batch1 = deserializer->next();
  ASSERT_NE(batch1, nullptr);
  assertEqualVectors(small, VeloxColumnarBatch::from(pool(), batch1)->getRowVector());

  ASSERT_EQ(deserializer->next(), nullptr);
}

TEST_F(VeloxShuffleReaderTest, OversizedPendingPageDoesNotReadAhead) {
  auto first = makeRowVector({makeFlatVector<int32_t>({1, 2})});
  auto large = makeRowVector({makeFlatVector<int32_t>(1024, [](vector_size_t row) { return row; })});
  auto last = makeRowVector({makeFlatVector<int32_t>({3, 4})});
  const int64_t limit = deserializedPageBytes(large) / 2;
  ASSERT_LT(deserializedPageBytes(first), limit);

  auto payload = serializePage(first);
  auto largePage = serializePage(large);
  payload.insert(payload.end(), largePage.begin(), largePage.end());
  // End the first read window after the pending page so probing the last page requires another Read().
  const int64_t firstReadLimit = static_cast<int64_t>(payload.size());
  auto lastPage = serializePage(last);
  payload.insert(payload.end(), lastPage.begin(), lastPage.end());
  auto in = std::make_shared<FakeInputStream>(std::move(payload), /*errorRead=*/false, firstReadLimit);
  auto deserializer = makeDeserializer(in, asRowType(first->type()), /*batchSize=*/4096, limit);

  auto batch0 = deserializer->next();
  ASSERT_NE(batch0, nullptr);
  assertEqualVectors(first, VeloxColumnarBatch::from(pool(), batch0)->getRowVector());
  ASSERT_EQ(in->readCount(), 1);

  auto batch1 = deserializer->next();
  ASSERT_NE(batch1, nullptr);
  assertEqualVectors(large, VeloxColumnarBatch::from(pool(), batch1)->getRowVector());
  EXPECT_EQ(in->readCount(), 1);

  auto batch2 = deserializer->next();
  ASSERT_NE(batch2, nullptr);
  assertEqualVectors(last, VeloxColumnarBatch::from(pool(), batch2)->getRowVector());
  EXPECT_GT(in->readCount(), 1);
  ASSERT_EQ(deserializer->next(), nullptr);
}

TEST_F(VeloxShuffleReaderTest, PreferredBatchBytesZeroAndUnlimited) {
  const std::string str512(512, 'z');
  const StringView sv512(str512.data(), str512.size());
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({3, 4}), makeFlatVector<StringView>({sv512, sv512})})};

  std::vector<uint8_t> payload;
  for (const auto& rv : inputs) {
    auto page = serializePage(rv);
    payload.insert(payload.end(), page.begin(), page.end());
  }

  // 0 acts as an active zero-byte cap (no merging), matching VeloxBatchResizer and hash reader.
  {
    auto deserializer = makeDeserializer(
        std::make_shared<FakeInputStream>(payload),
        asRowType(inputs[0]->type()),
        /*batchSize=*/4096,
        /*preferredBatchBytes=*/0);
    for (const auto& expected : inputs) {
      auto batch = deserializer->next();
      ASSERT_NE(batch, nullptr);
      assertEqualVectors(expected, VeloxColumnarBatch::from(pool(), batch)->getRowVector());
    }
    ASSERT_EQ(deserializer->next(), nullptr);
  }

  // -1 disables the byte cap so all pages merge up to batchSize.
  {
    auto deserializer = makeDeserializer(
        std::make_shared<FakeInputStream>(payload),
        asRowType(inputs[0]->type()),
        /*batchSize=*/4096,
        /*preferredBatchBytes=*/-1);
    auto sv4 = makeFlatVector<StringView>({sv512, sv512, sv512, sv512});
    auto expected = makeRowVector({makeFlatVector<int32_t>({1, 2, 3, 4}), sv4});
    auto batch = deserializer->next();
    ASSERT_NE(batch, nullptr);
    assertEqualVectors(expected, VeloxColumnarBatch::from(pool(), batch)->getRowVector());
    ASSERT_EQ(deserializer->next(), nullptr);
  }
}

TEST_F(VeloxShuffleReaderTest, DoesNotOvershootBatchSize) {
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2, 3})}),
      makeRowVector({makeFlatVector<int32_t>({4, 5, 6})}),
      makeRowVector({makeFlatVector<int32_t>({7, 8, 9})})};

  std::vector<uint8_t> payload;
  for (const auto& rv : inputs) {
    auto page = serializePage(rv);
    payload.insert(payload.end(), page.begin(), page.end());
  }

  auto deserializer = makeDeserializer(
      std::make_shared<FakeInputStream>(std::move(payload)),
      asRowType(inputs[0]->type()),
      /*batchSize=*/5,
      /*preferredBatchBytes=*/-1);

  for (const auto& expected : inputs) {
    auto batch = deserializer->next();
    ASSERT_NE(batch, nullptr);
    assertEqualVectors(expected, VeloxColumnarBatch::from(pool(), batch)->getRowVector());
  }
  ASSERT_EQ(deserializer->next(), nullptr);
}

TEST_F(VeloxShuffleReaderTest, MergesManySmallMixedPagesWithUnalignedBooleansAndStrings) {
  constexpr int32_t kNumPages = 40;
  constexpr int32_t kBatchSize = 100;
  const std::string longPrefix(32, 's');
  std::vector<RowVectorPtr> inputs;
  std::vector<uint8_t> payload;
  for (int32_t p = 0; p < kNumPages; ++p) {
    // Odd row counts (3 or 5) force unaligned bit offsets for nullable and boolean columns across pages.
    const int32_t rows = (p % 2 == 0) ? 3 : 5;
    std::vector<std::optional<int32_t>> ints(rows);
    std::vector<std::optional<bool>> bools(rows);
    std::vector<std::optional<std::string>> strings(rows);
    for (int32_t r = 0; r < rows; ++r) {
      if ((p + r) % 4 == 0) {
        ints[r] = std::nullopt;
        bools[r] = std::nullopt;
        strings[r] = std::nullopt;
      } else {
        ints[r] = p * 10 + r;
        bools[r] = ((p + r) % 2 == 0);
        // Mix inlined (<=12B) and non-inlined (>12B) strings.
        if (r % 2 == 0) {
          std::string val = "s";
          val.append(std::to_string(p));
          strings[r] = std::move(val);
        } else {
          std::string val = longPrefix;
          val.append(std::to_string(p));
          val.push_back('_');
          val.append(std::to_string(r));
          strings[r] = std::move(val);
        }
      }
    }
    auto rv = makeRowVector(
        {makeNullableFlatVector<int32_t>(ints),
         makeNullableFlatVector<bool>(bools),
         makeNullableFlatVector<std::string>(strings)});
    auto page = serializePage(rv);
    payload.insert(payload.end(), page.begin(), page.end());
    inputs.push_back(std::move(rv));
  }

  auto deserializer = makeDeserializer(
      std::make_shared<FakeInputStream>(std::move(payload)),
      asRowType(inputs[0]->type()),
      kBatchSize,
      /*preferredBatchBytes=*/-1);

  RowVectorPtr combined;
  int32_t numBatches = 0;
  while (auto batch = deserializer->next()) {
    auto rv = VeloxColumnarBatch::from(pool(), batch)->getRowVector();
    EXPECT_LE(rv->size(), kBatchSize);
    if (!combined) {
      combined = rv;
    } else {
      combined->append(rv.get());
    }
    ++numBatches;
  }

  // 40 pages x avg 4 rows = 160 rows -> 2 batches with batchSize=100.
  ASSERT_EQ(numBatches, 2);
  RowVectorPtr expected = inputs[0];
  for (size_t i = 1; i < inputs.size(); ++i) {
    expected->append(inputs[i].get());
  }
  assertEqualVectors(expected, combined);
}

TEST_F(VeloxShuffleReaderTest, MergesComplexTypePages) {
  auto makeComplexPage = [&](int32_t base) {
    auto arr = makeNullableArrayVector<int32_t>({{{base, base + 1}}, std::nullopt, {{base + 2}}});
    auto map = makeMapVector<int32_t, int64_t>(
        {{{base, base * 10}}, {{base + 1, base * 10 + 1}, {base + 2, base * 10 + 2}}, {}});
    auto structType = ROW({"a", "b"}, {INTEGER(), VARCHAR()});
    auto structNulls = AlignedBuffer::allocate<bool>(3, pool(), bits::kNotNull);
    bits::setNull(structNulls->asMutable<uint64_t>(), 1);
    auto structVec = std::make_shared<RowVector>(
        pool(),
        structType,
        structNulls,
        3,
        std::vector<VectorPtr>{
            makeFlatVector<int32_t>({base, 0, base + 2}),
            makeFlatVector<StringView>({StringView("long_struct_string_alpha"), StringView(""), StringView("short")})});
    return makeRowVector({arr, map, structVec});
  };

  std::vector<RowVectorPtr> inputs = {makeComplexPage(1), makeComplexPage(10), makeComplexPage(20)};
  std::vector<uint8_t> payload;
  for (const auto& rv : inputs) {
    auto page = serializePage(rv);
    payload.insert(payload.end(), page.begin(), page.end());
  }

  auto deserializer = makeDeserializer(
      std::make_shared<FakeInputStream>(std::move(payload)),
      asRowType(inputs[0]->type()),
      /*batchSize=*/100,
      /*preferredBatchBytes=*/-1);

  auto batch = deserializer->next();
  ASSERT_NE(batch, nullptr);
  ASSERT_EQ(deserializer->next(), nullptr);

  RowVectorPtr expected = inputs[0];
  for (size_t i = 1; i < inputs.size(); ++i) {
    expected->append(inputs[i].get());
  }
  assertEqualVectors(expected, VeloxColumnarBatch::from(pool(), batch)->getRowVector());
}

TEST_F(VeloxShuffleReaderTest, MergesConstantAndDictionaryEncodedColumns) {
  auto makeEncodedPage = [&](int32_t base, const std::string& constStr) {
    auto constCol = BaseVector::createConstant(VARCHAR(), constStr, 4, pool());
    auto allNullCol = BaseVector::createNullConstant(BIGINT(), 4, pool());
    auto dictBase = makeFlatVector<int32_t>({base, base + 100});
    auto indices = AlignedBuffer::allocate<vector_size_t>(4, pool());
    auto* rawIdx = indices->asMutable<vector_size_t>();
    rawIdx[0] = 0;
    rawIdx[1] = 1;
    rawIdx[2] = 0;
    rawIdx[3] = 1;
    auto dictCol = BaseVector::wrapInDictionary(nullptr, indices, 4, dictBase);
    return makeRowVector({constCol, allNullCol, dictCol});
  };

  std::vector<RowVectorPtr> inputs = {
      makeEncodedPage(1, "constant_long_string_one"),
      makeEncodedPage(2, "constant_long_string_two"),
      makeEncodedPage(3, "short")};
  std::vector<uint8_t> payload;
  for (const auto& rv : inputs) {
    auto page = serializePage(rv);
    payload.insert(payload.end(), page.begin(), page.end());
  }

  auto deserializer = makeDeserializer(
      std::make_shared<FakeInputStream>(std::move(payload)),
      asRowType(inputs[0]->type()),
      /*batchSize=*/100,
      /*preferredBatchBytes=*/-1);

  auto batch = deserializer->next();
  ASSERT_NE(batch, nullptr);
  ASSERT_EQ(deserializer->next(), nullptr);

  RowVectorPtr expected = inputs[0];
  for (size_t i = 1; i < inputs.size(); ++i) {
    expected->append(inputs[i].get());
  }
  assertEqualVectors(expected, VeloxColumnarBatch::from(pool(), batch)->getRowVector());
}

TEST_F(VeloxShuffleReaderTest, MergesZeroColumnPages) {
  auto emptyType = ROW({}, {});
  std::vector<RowVectorPtr> inputs = {
      std::make_shared<RowVector>(pool(), emptyType, nullptr, 3, std::vector<VectorPtr>{}),
      std::make_shared<RowVector>(pool(), emptyType, nullptr, 5, std::vector<VectorPtr>{}),
      std::make_shared<RowVector>(pool(), emptyType, nullptr, 2, std::vector<VectorPtr>{})};
  std::vector<uint8_t> payload;
  for (const auto& rv : inputs) {
    auto page = serializePage(rv);
    payload.insert(payload.end(), page.begin(), page.end());
  }

  auto deserializer = makeDeserializer(
      std::make_shared<FakeInputStream>(std::move(payload)),
      emptyType,
      /*batchSize=*/100,
      /*preferredBatchBytes=*/-1);

  auto batch = deserializer->next();
  ASSERT_NE(batch, nullptr);
  EXPECT_EQ(batch->numRows(), 10);
  EXPECT_EQ(batch->numColumns(), 0);
  ASSERT_EQ(deserializer->next(), nullptr);
}

} // namespace gluten
