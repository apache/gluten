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

#include <arrow/ipc/writer.h>
#include <cstdint>
#include <limits>
#include <numeric>
#include <utility>

#include "bolt/row/RowFormat.h"
#include "bolt/shuffle/sparksql/BoltShuffleWriter.h"
#include "memory/BoltColumnarBatch.h"
#include "shuffle/RssClientWrapper.h"
#include "shuffle/ShuffleWriterBase.h"
#include "shuffle_writer_info.pb.h"
#include "utils/Exception.h"
#include "utils/StringUtil.h"

namespace gluten {

class BoltShuffleWriterWrapper : public ShuffleWriterBase {
 public:
  static bytedance::bolt::shuffle::sparksql::ShuffleWriterOptions getOptionsFromInfo(
      const ShuffleWriterInfo& info,
      std::shared_ptr<RssClient> rssClient) {
    auto shuffleWriterOptions = bytedance::bolt::shuffle::sparksql::ShuffleWriterOptions{
        .bufferSize = info.buffer_size(),
        .bufferReallocThreshold = info.realloc_threshold(),
        .partitioning = bytedance::bolt::shuffle::sparksql::toPartitioning(info.partitioning_name()),
        .taskAttemptId = info.task_attempt_id(),
        .startPartitionId = info.start_partition_id(),
        .forceShuffleWriterType = info.forced_writer_type(),
        .preferCellShuffle = info.prefer_cell_shuffle(),
        .useV2PreallocSizeThreshold = info.use_v2_prealloc_threshold(),
        .rowvectorModeCompressionMinColumns = info.row_compression_min_cols(),
        .rowvectorModeCompressionMaxBufferSize = info.row_compression_max_buffer(),
        .enableVectorCombination = info.enable_vector_combination(),
        .accumulateBatchMaxColumns = info.accumulate_batch_max_columns(),
        .accumulateBatchMaxBatches = info.accumulate_batch_max_batches(),
        .recommendedColumn2RowSize = info.recommended_c2r_size(),
        .shuffleCheckRatio = info.shuffle_check_ratio(),
        .rowFormat = info.row_format() == "dense" ? bytedance::bolt::row::RowFormat::DENSE
                                                  : bytedance::bolt::row::RowFormat::COMPACT,
        .rowBasedShuffleThreshold = info.row_based_shuffle_threshold() > 0
            ? info.row_based_shuffle_threshold()
            : bytedance::bolt::shuffle::sparksql::kDefaultRowBasedShuffleThreshold,
    };

    if (info.has_cell()) {
      const auto& cell = info.cell();
      const auto probeRowCount = cell.string_dictionary_probe_row_count();
      GLUTEN_CHECK(
          probeRowCount >= 0 && probeRowCount <= std::numeric_limits<uint32_t>::max(),
          "Cell string dictionary probe row count must be within [0, 4294967295]");
      auto& options = shuffleWriterOptions.cellOptions;
      options.enableStringDictionary = cell.enable_string_dictionary();
      options.stringDictionaryProbeRowCount = static_cast<uint32_t>(probeRowCount);
      options.enableNonTemporalStores = cell.enable_non_temporal_stores();
      options.streamCompression = cell.stream_compression();
      options.nativeNestedTypes = cell.native_nested_types();
      options.adaptiveCompression = cell.adaptive_compression();
      options.spillMemoryBytes = cell.spill_memory_bytes();
      options.cellMemorySpillRatio = cell.cell_memory_spill_ratio();
      options.cellSpillBytesPerStream = cell.cell_spill_bytes_per_stream();
    }

    // Convert codec string into lowercase.
    std::string codecLower;
    std::string codec = info.compression_codec();
    std::transform(codec.begin(), codec.end(), std::back_inserter(codecLower), ::tolower);
    GLUTEN_ASSIGN_OR_THROW(auto compressionType, arrow::util::Codec::GetCompressionType(codecLower));

    auto partitionWriterOptions = bytedance::bolt::shuffle::sparksql::PartitionWriterOptions{
        .numPartitions = info.num_partitions(),
        .mergeBufferSize = info.merge_buffer_size(),
        .mergeThreshold = info.merge_threshold(),
        .compressionThreshold = info.compression_threshold(),
        .compressionType = compressionType,
        .codecBackend = info.compression_backend(),
        .compressionLevel = info.compression_level(),
        .compressionMode = info.compression_mode(),
        .bufferedWrite = true,
        .numSubDirs = info.num_sub_dirs(),
        .pushBufferMaxSize = info.push_buffer_max_size() > 0
            ? info.push_buffer_max_size()
            : bytedance::bolt::shuffle::sparksql::kDefaultShuffleWriterBufferSize,
        .shuffleBufferSize = info.shuffle_batch_byte_size(),
        .rowvectorModeCompressionMinColumns = info.row_compression_min_cols(),
        .rowvectorModeCompressionMaxBufferSize = info.row_compression_max_buffer(),

        .partitionWriterType = bytedance::bolt::shuffle::sparksql::getPartitionWriterType(info.writer_type()),
        .dataFile = info.data_file(),
        .configuredDirs = gluten::splitPaths(info.local_dirs()),
        .rssClient = std::make_shared<RssClientWrapper>(rssClient),
    };
    shuffleWriterOptions.partitionWriterOptions = partitionWriterOptions;
    return shuffleWriterOptions;
  }

  static ShuffleWriterResult getResultFromMetrics(const bytedance::bolt::shuffle::sparksql::ShuffleWriterMetrics& m) {
    ShuffleWriterResult result;
    for (auto length : m.partitionLengths) {
      result.add_partitionlengths(length);
    }
    auto metrics = result.mutable_metrics();
    metrics->set_input_row_number(m.totalInputRowNumber);
    metrics->set_input_batches(m.totalInputBatches);
    metrics->set_split_time(m.splitTime);
    metrics->set_spill_time(m.totalEvictTime);
    metrics->set_spill_bytes(m.totalBytesEvicted);
    metrics->set_spill_files(m.totalSpillFiles);
    metrics->set_split_buffer_size(m.maxPartitionBufferSize);
    metrics->set_prealloc_size(m.avgPreallocSize);
    metrics->set_row_vector_mode_compress(m.rowVectorModeCompress);
    metrics->set_combined_vector_number(m.combinedVectorNumber);
    metrics->set_combined_vector_times(m.combineVectorTimes);
    metrics->set_compute_pid_time(m.computePidTime);
    metrics->set_compress_time(m.totalCompressTime);
    metrics->set_use_v2(m.useV2);
    metrics->set_convert_time(m.convertTime);
    metrics->set_flatten_time(m.flattenTime);
    metrics->set_data_size(m.dataSize);
    metrics->set_use_row_based(m.useRowBased);
    metrics->set_use_cell_shuffle(m.useCellShuffle);
    metrics->set_total_bytes_written(m.totalBytesWritten);
    metrics->set_total_write_time(m.totalWriteTime);
    metrics->set_shuffle_write_time(m.shuffleWriteTime);
    metrics->set_peak_bytes(m.peakBytes);
    return result;
  }

  BoltShuffleWriterWrapper(
      const ShuffleWriterInfo& info,
      std::shared_ptr<RssClient> rssClient,
      int32_t numColumnsExcludePid,
      int64_t firstBatchRowNumber,
      int64_t firstBatchFlatSize,
      bytedance::bolt::memory::MemoryPool* boltPool,
      arrow::MemoryPool* pool)
      : boltPool_(boltPool),
        shuffleWriter_(bytedance::bolt::shuffle::sparksql::BoltShuffleWriter::createShuffleWriter(
            getOptionsFromInfo(info, rssClient),
            numColumnsExcludePid,
            firstBatchRowNumber,
            firstBatchFlatSize,
            info.mem_limit(),
            boltPool,
            pool)) {}

  BoltShuffleWriterWrapper(std::shared_ptr<bytedance::bolt::shuffle::sparksql::BoltShuffleWriter> shuffleWriter)
      : boltPool_(shuffleWriter->boltPool()), shuffleWriter_(std::move(shuffleWriter)) {}

  arrow::Status split(std::shared_ptr<ColumnarBatch> cb, int64_t memLimit) override {
    // Note: if cb is a CompositeColumnarBatch, it will combine into one RowVector here.
    auto boltColumnBatch = BoltColumnarBatch::from(boltPool_, cb);
    BOLT_CHECK_NOT_NULL(boltColumnBatch);
    return shuffleWriter_->split(boltColumnBatch->getRowVector(), memLimit);
  }

  arrow::Status stop() override {
    return shuffleWriter_->stop();
  }

  int32_t numPartitions() const override {
    return shuffleWriter_->numPartitions();
  }

  int64_t partitionBufferSize() const override {
    return shuffleWriter_->partitionBufferSize();
  }

  int64_t maxPartitionBufferSize() const override {
    return shuffleWriter_->maxPartitionBufferSize();
  }

  int64_t peakBytesAllocated() const override {
    // JNI reads this after stop(), when every writer has finalized its metrics.
    return shuffleWriter_->metrics().peakBytes;
  }

  int64_t totalBytesWritten() const override {
    return shuffleWriter_->totalBytesWritten();
  }

  int64_t totalBytesEvicted() const override {
    return shuffleWriter_->totalBytesEvicted();
  }

  int64_t totalSpillFiles() const override {
    return shuffleWriter_->totalSpillFiles();
  }

  int64_t totalWriteTime() const override {
    return shuffleWriter_->totalWriteTime();
  }

  int64_t totalEvictTime() const override {
    return shuffleWriter_->totalEvictTime();
  }

  int64_t totalCompressTime() const override {
    return shuffleWriter_->totalCompressTime();
  }

  int64_t avgPeallocSize() const override {
    return shuffleWriter_->avgPeallocSize();
  }

  int64_t useV2() const override {
    return shuffleWriter_->useV2();
  }

  int64_t rowVectorModeCompress() const override {
    return shuffleWriter_->rowVectorModeCompress();
  }

  int64_t combinedVectorNumber() const override {
    return shuffleWriter_->combinedVectorNumber();
  }

  int64_t combineVectorTimes() const override {
    return shuffleWriter_->combineVectorTimes();
  }

  int64_t combineVectorCost() const override {
    return shuffleWriter_->combineVectorCost();
  }

  int64_t useRowBased() const override {
    return shuffleWriter_->useRowBased();
  }

  int64_t useCellShuffle() const override {
    return shuffleWriter_->useCellShuffle();
  }

  int64_t totalConvertTime() const override {
    return shuffleWriter_->totalConvertTime();
  }

  int64_t totalFlattenTime() const override {
    return shuffleWriter_->totalFlattenTime();
  }

  int64_t totalComputePidTime() const override {
    return shuffleWriter_->totalComputePidTime();
  }

  const std::vector<int64_t>& partitionLengths() const override {
    return shuffleWriter_->partitionLengths();
  }

  const std::vector<int64_t>& rawPartitionLengths() const override {
    return shuffleWriter_->rawPartitionLengths();
  }

  const uint64_t cachedPayloadSize() const override {
    return shuffleWriter_->cachedPayloadSize();
  }

  arrow::Status reclaimFixedSize(int64_t size, int64_t* actual) override {
    return shuffleWriter_->reclaimFixedSize(size, actual);
  }

  ~BoltShuffleWriterWrapper() override {}

 private:
  bytedance::bolt::memory::MemoryPool* const boltPool_;
  std::shared_ptr<bytedance::bolt::shuffle::sparksql::ShuffleWriter> shuffleWriter_;
};

} // namespace gluten
