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

#include <arrow/io/memory.h>
#include <gtest/gtest.h>

#include <chrono>
#include <thread>

#include "bolt/shuffle/sparksql/BoltShuffleWriter.h"
#include "bolt/vector/tests/utils/VectorMaker.h"
#include "shuffle/BoltShuffleReaderWrapper.h"
#include "utils/BoltArrowUtils.h"

namespace gluten {
namespace {

using namespace bytedance::bolt;
namespace shuffle = bytedance::bolt::shuffle::sparksql;

class RecordingClient final : public shuffle::RssClient {
 public:
  int32_t pushPartitionData(int32_t, char* bytes, int64_t size) override {
    data.append(bytes, size);
    return size;
  }

  void stop() override {}

  std::string data;
};

class MemoryStreams final : public StreamReader {
 public:
  explicit MemoryStreams(std::vector<std::string> data) : data_(std::move(data)) {}

  std::shared_ptr<arrow::io::InputStream> readNextStream(arrow::MemoryPool*) override {
    if (next_ == data_.size()) {
      return nullptr;
    }
    return std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(data_[next_++]));
  }

 private:
  const std::vector<std::string> data_;
  size_t next_{0};
};

class BoltShuffleReaderWrapperTest : public ::testing::Test {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }

  memory::MemoryPool* pool() {
    return pool_.get();
  }

  RowVectorPtr input(int copies = 1) {
    const vector_size_t rows = 5 * copies;
    test::VectorMaker maker(pool());
    auto values = maker.flatVector<int64_t>(
        rows, [](auto row) { return row % 5 + 1; }, [](auto row) { return row % 5 == 1; });
    const std::vector<std::vector<int64_t>> pattern{{1, 2}, {}, {3}, {4, 5}, {6}};
    std::vector<std::vector<int64_t>> arrays;
    for (int copy = 0; copy < copies; ++copy) {
      arrays.insert(arrays.end(), pattern.begin(), pattern.end());
    }
    return std::make_shared<RowVector>(
        pool(),
        ROW({"value", "array"}, {BIGINT(), ARRAY(BIGINT())}),
        nullptr,
        rows,
        std::vector<VectorPtr>{values, maker.arrayVector(arrays)});
  }

  std::string write(
      const RowVectorPtr& data,
      arrow::Compression::type compression,
      shuffle::ShuffleWriterType writerType = shuffle::ShuffleWriterType::Cell,
      bool nativeNestedTypes = true) {
    auto client = std::make_shared<RecordingClient>();
    shuffle::ShuffleWriterOptions options;
    options.partitioning = shuffle::Partitioning::kHash;
    options.forceShuffleWriterType = static_cast<int32_t>(writerType);
    options.partitionWriterOptions.numPartitions = 1;
    options.partitionWriterOptions.partitionWriterType = shuffle::PartitionWriterType::kCeleborn;
    options.partitionWriterOptions.rssClient = client;
    options.partitionWriterOptions.compressionType = compression;
    options.cellOptions.nativeNestedTypes = nativeNestedTypes;
    auto pid = test::VectorMaker(pool()).flatVector<int32_t>(data->size(), [](auto) { return 0; });
    std::vector<VectorPtr> children{pid};
    children.insert(children.end(), data->children().begin(), data->children().end());
    auto withPid = std::make_shared<RowVector>(
        pool(),
        ROW({"pid", "value", "array"}, {INTEGER(), BIGINT(), ARRAY(BIGINT())}),
        nullptr,
        data->size(),
        std::move(children));
    constexpr int64_t memoryLimit = 64LL << 20;
    auto writer = shuffle::BoltShuffleWriter::createShuffleWriter(
        options,
        data->childrenSize(),
        data->size(),
        data->estimateFlatSize(),
        memoryLimit,
        pool(),
        arrow::default_memory_pool());
    auto status = writer->split(withPid, memoryLimit);
    BOLT_CHECK(status.ok(), "{}", status.ToString());
    status = writer->stop();
    BOLT_CHECK(status.ok(), "{}", status.ToString());
    return client->data;
  }

  ShuffleReaderInfo readerInfo(
      arrow::Compression::type compression = arrow::Compression::UNCOMPRESSED,
      int batchSize = 2,
      bool nativeNestedTypes = true) {
    ShuffleReaderInfo info;
    info.set_compression_type(arrow::util::Codec::GetCodecAsString(compression));
    info.set_codec("none");
    info.set_batch_size(batchSize);
    info.set_shuffle_batch_byte_size(shuffle::kDefaultShuffleBatchByteSize);
    info.set_partition_short_name("hash");
    info.set_num_partitions(1);
    info.set_forced_writer_type(static_cast<int32_t>(shuffle::ShuffleWriterType::Cell));
    info.set_cell_native_nested_types(nativeNestedTypes);
    return info;
  }

  void assertRows(
      const std::shared_ptr<ResultIterator>& iterator,
      const RowVectorPtr& expected,
      int copies = 1,
      int batchSize = 2) {
    int rows = 0;
    while (iterator->hasNext()) {
      auto batch = std::dynamic_pointer_cast<BoltColumnarBatch>(iterator->next());
      ASSERT_NE(batch, nullptr);
      ASSERT_LE(batch->numRows(), batchSize);
      const auto vector = batch->getRowVector();
      for (vector_size_t row = 0; row < vector->size(); ++row, ++rows) {
        ASSERT_LT(rows, copies * expected->size());
        ASSERT_TRUE(vector->equalValueAt(expected.get(), row, rows % expected->size()));
      }
    }
    ASSERT_EQ(rows, copies * expected->size());
  }

  std::shared_ptr<memory::MemoryPool> pool_{memory::MemoryManager::getInstance()->addLeafPool()};
};

TEST_F(BoltShuffleReaderWrapperTest, readsNestedCellAcrossStreams) {
  // Repeated rows exceed Cell's minimum compression size and yield compressed
  // frames in both native nested and adapter layouts.
  const auto data = input(100);
  for (const bool nativeNestedTypes : {true, false}) {
    for (const auto compression : {arrow::Compression::UNCOMPRESSED, arrow::Compression::LZ4_FRAME}) {
      const auto bytes = write(data, compression, shuffle::ShuffleWriterType::Cell, nativeNestedTypes);
      ASSERT_FALSE(bytes.empty());
      const auto info = readerInfo(compression, 32, nativeNestedTypes);
      BoltShuffleReaderWrapper reader(toArrowSchema(data->type(), pool()), info, arrow::default_memory_pool(), pool());
      auto iterator =
          reader.readStream(std::make_shared<MemoryStreams>(std::vector<std::string>{"", bytes, "", bytes}));
      assertRows(iterator, data, 2, 32);
      EXPECT_GT(reader.getDeserializeTime(), 0);
      if (compression == arrow::Compression::LZ4_FRAME) {
        EXPECT_GT(reader.getDecompressTime(), 0);
      } else {
        EXPECT_EQ(reader.getDecompressTime(), 0);
      }
      EXPECT_TRUE(reader.close().ok());
    }
  }
}

TEST_F(BoltShuffleReaderWrapperTest, readsV1FromSingleAndMultipleStreams) {
  const auto data = input();
  const auto bytes = write(data, arrow::Compression::UNCOMPRESSED, shuffle::ShuffleWriterType::V1);
  ASSERT_FALSE(bytes.empty());
  auto info = readerInfo(arrow::Compression::UNCOMPRESSED, data->size());
  info.set_forced_writer_type(static_cast<int32_t>(shuffle::ShuffleWriterType::V1));
  BoltShuffleReaderWrapper reader(toArrowSchema(data->type(), pool()), info, arrow::default_memory_pool(), pool());

  auto single = reader.readStream(std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(bytes)));
  assertRows(single, data, 1, data->size());
  auto empty = reader.readStream(std::make_shared<MemoryStreams>(std::vector<std::string>{}));
  EXPECT_FALSE(empty->hasNext());
  auto multiple = reader.readStream(std::make_shared<MemoryStreams>(std::vector<std::string>{bytes, bytes}));
  assertRows(multiple, data, 2, data->size());
  EXPECT_TRUE(reader.close().ok());
}

TEST_F(BoltShuffleReaderWrapperTest, readsSeparateStreamsAndClosesAnActiveReader) {
  const auto data = input();
  const auto bytes = write(data, arrow::Compression::UNCOMPRESSED);
  BoltShuffleReaderWrapper reader(
      toArrowSchema(data->type(), pool()), readerInfo(), arrow::default_memory_pool(), pool());
  for (int stream = 0; stream < 2; ++stream) {
    auto iterator = reader.readStream(std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(bytes)));
    assertRows(iterator, data);
  }
  const auto deserializeTime = reader.getDeserializeTime();
  auto iterator = reader.readStream(std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(bytes)));
  auto firstBatch = iterator->next();
  ASSERT_NE(firstBatch, nullptr);
  EXPECT_EQ(iterator->spillFixedSize(1024), 0);
  EXPECT_TRUE(reader.close().ok());
  EXPECT_FALSE(iterator->hasNext());
  EXPECT_GE(reader.getDeserializeTime(), deserializeTime);
  // Closing the reader must not invalidate batches already handed to Spark.
  auto vector = std::dynamic_pointer_cast<BoltColumnarBatch>(firstBatch)->getRowVector();
  EXPECT_TRUE(vector->equalValueAt(data.get(), 0, 0));
  EXPECT_TRUE(reader.close().ok());
}

TEST_F(BoltShuffleReaderWrapperTest, excludesStreamWaitFromDeserializeTime) {
  using namespace std::chrono;
  static constexpr milliseconds kWait{10};
  class DelayedEof final : public StreamReader {
   public:
    std::shared_ptr<arrow::io::InputStream> readNextStream(arrow::MemoryPool*) override {
      std::this_thread::sleep_for(kWait);
      return nullptr;
    }
  };

  BoltShuffleReaderWrapper reader(
      toArrowSchema(input()->type(), pool()), readerInfo(), arrow::default_memory_pool(), pool());
  const auto iterator = reader.readStream(std::make_shared<DelayedEof>());
  const auto start = steady_clock::now();
  EXPECT_FALSE(iterator->hasNext());
  const auto elapsed = steady_clock::now() - start;
  EXPECT_LE(reader.getDeserializeTime(), duration_cast<nanoseconds>(elapsed - kWait).count());
}

TEST_F(BoltShuffleReaderWrapperTest, reportsTruncatedCellInput) {
  const auto data = input();
  auto bytes = write(data, arrow::Compression::UNCOMPRESSED);
  ASSERT_FALSE(bytes.empty());
  bytes.pop_back();
  BoltShuffleReaderWrapper reader(
      toArrowSchema(data->type(), pool()), readerInfo(), arrow::default_memory_pool(), pool());
  auto iterator = reader.readStream(std::make_shared<arrow::io::BufferReader>(arrow::Buffer::FromString(bytes)));
  EXPECT_THROW(
      {
        while (iterator->hasNext()) {
          iterator->next();
        }
      },
      std::exception);
  EXPECT_TRUE(reader.close().ok());
}

} // namespace
} // namespace gluten
