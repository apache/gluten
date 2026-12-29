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

#include <algorithm>
#include <functional>
#include <memory>
#include <utility>

#include "bolt/row/RowFormat.h"
#include "bolt/shuffle/sparksql/BoltShuffleReader.h"
#include "bolt/shuffle/sparksql/ReaderStreamIterator.h"
#include "bolt/shuffle/sparksql/cell/CellShuffleReader.h"
#include "memory/BoltColumnarBatch.h"
#include "shuffle/ShuffleReader.h"
#include "shuffle/ShuffleReaderBase.h"
#include "utils/BoltArrowUtils.h"

namespace gluten {

class CellBatchIterator final : public ColumnarBatchIterator {
 public:
  explicit CellBatchIterator(std::weak_ptr<bytedance::bolt::shuffle::sparksql::BlockShuffleReader> reader)
      : reader_(std::move(reader)) {}

  std::shared_ptr<ColumnarBatch> next() override {
    auto reader = reader_.lock();
    if (!reader) {
      return nullptr;
    }
    auto batch = reader->next();
    return batch ? std::make_shared<BoltColumnarBatch>(std::move(batch)) : nullptr;
  }

  int64_t spillFixedSize(int64_t /*size*/) override {
    return 0L;
  }

 private:
  std::weak_ptr<bytedance::bolt::shuffle::sparksql::BlockShuffleReader> reader_;
};

class SingleInputStreamReader final : public StreamReader {
 public:
  explicit SingleInputStreamReader(std::shared_ptr<arrow::io::InputStream> in) : in_(std::move(in)) {}

  std::shared_ptr<arrow::io::InputStream> readNextStream(arrow::MemoryPool* /*pool*/) override {
    return std::exchange(in_, nullptr);
  }

 private:
  std::shared_ptr<arrow::io::InputStream> in_;
};

class CellReaderStreamIterator final : public bytedance::bolt::shuffle::sparksql::ReaderStreamIterator {
 public:
  explicit CellReaderStreamIterator(std::shared_ptr<StreamReader> streams) : streams_(std::move(streams)) {}

  std::shared_ptr<arrow::io::InputStream> nextStream(arrow::MemoryPool* pool) override {
    return streams_->readNextStream(pool);
  }

  void close() override {}
  void updateMetrics(int64_t, int64_t, int64_t, int64_t, int64_t, int64_t, int64_t, int64_t) override {}

 private:
  std::shared_ptr<StreamReader> streams_;
};

class BoltShuffleReaderIteratorWrapper : public ColumnarBatchIterator {
  using NextDeserializerFunc =
      std::function<std::unique_ptr<bytedance::bolt::shuffle::sparksql::BoltColumnarBatchDeserializer>()>;

 public:
  BoltShuffleReaderIteratorWrapper(NextDeserializerFunc nextDeserializer)
      : nextDeserializer_(std::move(nextDeserializer)), deserializer_(nullptr) {}

  ~BoltShuffleReaderIteratorWrapper() = default;

  // null means stream end
  virtual std::shared_ptr<ColumnarBatch> next() {
    if (deserializer_ == nullptr) {
      deserializer_ = nextDeserializer_();
      if (deserializer_ == nullptr) {
        return nullptr;
      }
    }
    do {
      auto nextBatch = deserializer_->next();
      if (nextBatch) {
        return std::make_shared<BoltColumnarBatch>(std::move(nextBatch));
      } else {
        // Closing the stream releases the Spark fetcher's current block.
        deserializer_.reset();
        deserializer_ = nextDeserializer_();
      }
    } while (deserializer_ != nullptr);
    return nullptr;
  }

  virtual int64_t spillFixedSize(int64_t size) {
    return 0L;
  }

 private:
  NextDeserializerFunc nextDeserializer_;
  std::unique_ptr<bytedance::bolt::shuffle::sparksql::BoltColumnarBatchDeserializer> deserializer_;
};

inline bytedance::bolt::shuffle::sparksql::ShuffleReaderOptions getOptionsFromInfo(const ShuffleReaderInfo& info) {
  // Convert codec string into lowercase.
  arrow::Compression::type compressionType;
  std::string comp = info.compression_type();
  if (comp.empty()) {
    compressionType = arrow::Compression::UNCOMPRESSED;
  } else {
    std::string lowerStr;
    std::transform(comp.begin(), comp.end(), std::back_inserter(lowerStr), ::tolower);
    GLUTEN_ASSIGN_OR_THROW(compressionType, arrow::util::Codec::GetCompressionType(lowerStr));
  }
  return bytedance::bolt::shuffle::sparksql::ShuffleReaderOptions{
      .compressionType = compressionType,
      .codecBackend = info.codec(),
      .batchSize = info.batch_size(),
      .shuffleBatchByteSize = info.shuffle_batch_byte_size() > 0
          ? info.shuffle_batch_byte_size()
          : bytedance::bolt::shuffle::sparksql::kDefaultShuffleBatchByteSize,
      .numPartitions = info.num_partitions(),
      .partitionShortName = info.partition_short_name(),
      .forceShuffleWriterType = info.forced_writer_type(),
      .rowFormat = info.row_format() == "dense" ? bytedance::bolt::row::RowFormat::DENSE
                                                : bytedance::bolt::row::RowFormat::COMPACT,
      .rowBasedShuffleThreshold = info.row_based_shuffle_threshold() > 0
          ? info.row_based_shuffle_threshold()
          : bytedance::bolt::shuffle::sparksql::kDefaultRowBasedShuffleThreshold,
      .preferCellShuffle = info.prefer_cell_shuffle(),
      .cellNativeNestedTypes = info.cell_native_nested_types()};
}

class BoltShuffleReaderWrapper final : public ShuffleReaderBase {
  using CellReader = bytedance::bolt::shuffle::sparksql::cell::CellShuffleReader;
  using BoltReader = bytedance::bolt::shuffle::sparksql::BoltShuffleReader;

 public:
  BoltShuffleReaderWrapper(
      std::shared_ptr<arrow::Schema> schema,
      const ShuffleReaderInfo& info,
      arrow::MemoryPool* pool,
      bytedance::bolt::memory::MemoryPool* boltPool)
      : options_(getOptionsFromInfo(info)),
        pool_(pool),
        boltPool_(boltPool),
        rowType_(bytedance::bolt::asRowType(fromArrowSchema(schema))),
        useCellReader_(bytedance::bolt::shuffle::sparksql::useCellShuffleReader(options_, rowType_->size())) {
    if (!useCellReader_) {
      shuffleReader_ = std::make_shared<BoltReader>(std::move(schema), options_, pool_, boltPool_);
    }
  }

  std::shared_ptr<ResultIterator> readStream(std::shared_ptr<arrow::io::InputStream> in) override {
    return readStream(std::make_shared<SingleInputStreamReader>(std::move(in)));
  }

  std::shared_ptr<ResultIterator> readStream(std::shared_ptr<StreamReader> streamReader) {
    if (useCellReader_) {
      return makeCellIterator(std::move(streamReader));
    }
    return std::make_shared<ResultIterator>(std::make_unique<BoltShuffleReaderIteratorWrapper>(
        [streamReader = std::move(streamReader), reader = shuffleReader_] {
          auto stream = streamReader->readNextStream(reader->getPool());
          return stream ? reader->readStream(std::move(stream)) : nullptr;
        }));
  }

  arrow::Status close() override {
    if (useCellReader_) {
      saveCellMetrics();
      return arrow::Status::OK();
    }
    return shuffleReader_->close();
  }

  int64_t getDecompressTime() const override {
    return useCellReader_
        ? cellDecompressTime_ + static_cast<int64_t>(cellReader_ ? cellReader_->decompressTimeNs() : 0)
        : shuffleReader_->getDecompressTime();
  }

  int64_t getIpcTime() const override {
    return useCellReader_ ? 0 : shuffleReader_->getIpcTime();
  }

  int64_t getDeserializeTime() const override {
    return useCellReader_
        ? cellDeserializeTime_ + static_cast<int64_t>(cellReader_ ? cellReader_->deserializeTimeNs() : 0)
        : shuffleReader_->getDeserializeTime();
  }

  arrow::MemoryPool* getPool() const override {
    return pool_;
  }

 private:
  std::shared_ptr<ResultIterator> makeCellIterator(std::shared_ptr<StreamReader> streamReader) {
    saveCellMetrics();
    cellReader_ = std::make_shared<CellReader>(
        std::make_shared<CellReaderStreamIterator>(std::move(streamReader)), rowType_, options_, pool_, boltPool_);
    return std::make_shared<ResultIterator>(std::make_unique<CellBatchIterator>(cellReader_));
  }

  void saveCellMetrics() {
    if (cellReader_) {
      const auto metrics = cellReader_->metrics();
      cellDecompressTime_ += static_cast<int64_t>(metrics.decompressTimeNs);
      cellDeserializeTime_ += static_cast<int64_t>(metrics.deserializeTimeNs);
      cellReader_.reset();
    }
  }

  const bytedance::bolt::shuffle::sparksql::ShuffleReaderOptions options_;
  arrow::MemoryPool* const pool_;
  bytedance::bolt::memory::MemoryPool* const boltPool_;
  const bytedance::bolt::RowTypePtr rowType_;
  const bool useCellReader_;
  int64_t cellDecompressTime_{0};
  int64_t cellDeserializeTime_{0};
  std::shared_ptr<bytedance::bolt::shuffle::sparksql::BlockShuffleReader> cellReader_;
  std::shared_ptr<BoltReader> shuffleReader_;
};

} // namespace gluten
