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

#include "shuffle/BoltShuffleReaderWrapper.h"
#include "shuffle/BoltShuffleWriterWrapper.h"

#include <gtest/gtest.h>

namespace gluten {
namespace {

ShuffleWriterInfo makeWriterInfo() {
  ShuffleWriterInfo info;
  info.set_partitioning_name("hash");
  info.set_writer_type("local");
  info.set_compression_codec(arrow::util::Codec::GetCodecAsString(arrow::Compression::LZ4_FRAME));
  return info;
}

} // namespace

TEST(BoltShuffleOptionsTest, oldProducerPreservesCellDefaults) {
  const auto writer = BoltShuffleWriterWrapper::getOptionsFromInfo(makeWriterInfo(), nullptr);
  EXPECT_FALSE(writer.preferCellShuffle);
  EXPECT_TRUE(writer.cellOptions.enableStringDictionary);
  EXPECT_EQ(writer.cellOptions.stringDictionaryProbeRowCount, 64);
  EXPECT_FALSE(writer.cellOptions.enableNonTemporalStores);
  EXPECT_TRUE(writer.cellOptions.streamCompression);
  EXPECT_TRUE(writer.cellOptions.nativeNestedTypes);
  EXPECT_TRUE(writer.cellOptions.adaptiveCompression);
  EXPECT_EQ(writer.cellOptions.spillMemoryBytes, -1);
  EXPECT_DOUBLE_EQ(writer.cellOptions.cellMemorySpillRatio, 0.0);
  EXPECT_EQ(writer.cellOptions.cellSpillBytesPerStream, 512LL << 10);

  const auto reader = getOptionsFromInfo(ShuffleReaderInfo{});
  EXPECT_FALSE(reader.preferCellShuffle);
}

TEST(BoltShuffleOptionsTest, mapsExplicitCellOptions) {
  auto info = makeWriterInfo();
  info.set_prefer_cell_shuffle(true);
  auto* cell = info.mutable_cell();
  cell->set_enable_string_dictionary(false);
  cell->set_string_dictionary_probe_row_count(0);
  cell->set_enable_non_temporal_stores(true);
  cell->set_stream_compression(false);
  cell->set_native_nested_types(false);
  cell->set_adaptive_compression(false);
  cell->set_spill_memory_bytes(5LL << 30);
  cell->set_cell_memory_spill_ratio(0.375);
  cell->set_cell_spill_bytes_per_stream(6LL << 30);

  const auto writer = BoltShuffleWriterWrapper::getOptionsFromInfo(info, nullptr);
  EXPECT_TRUE(writer.preferCellShuffle);
  EXPECT_FALSE(writer.cellOptions.enableStringDictionary);
  EXPECT_EQ(writer.cellOptions.stringDictionaryProbeRowCount, 0);
  EXPECT_TRUE(writer.cellOptions.enableNonTemporalStores);
  EXPECT_FALSE(writer.cellOptions.streamCompression);
  EXPECT_FALSE(writer.cellOptions.nativeNestedTypes);
  EXPECT_FALSE(writer.cellOptions.adaptiveCompression);
  EXPECT_EQ(writer.cellOptions.spillMemoryBytes, 5LL << 30);
  EXPECT_DOUBLE_EQ(writer.cellOptions.cellMemorySpillRatio, 0.375);
  EXPECT_EQ(writer.cellOptions.cellSpillBytesPerStream, 6LL << 30);

  ShuffleReaderInfo readerInfo;
  readerInfo.set_prefer_cell_shuffle(true);
  readerInfo.set_cell_native_nested_types(false);
  const auto reader = getOptionsFromInfo(readerInfo);
  EXPECT_EQ(reader.preferCellShuffle, writer.preferCellShuffle);
  EXPECT_EQ(reader.cellNativeNestedTypes, writer.cellOptions.nativeNestedTypes);
}

TEST(BoltShuffleOptionsTest, checksUnsignedDictionaryProbeRange) {
  auto info = makeWriterInfo();
  for (const int64_t value : {0LL, (1LL << 32) - 1}) {
    info.mutable_cell()->set_string_dictionary_probe_row_count(value);
    const auto writer = BoltShuffleWriterWrapper::getOptionsFromInfo(info, nullptr);
    EXPECT_EQ(writer.cellOptions.stringDictionaryProbeRowCount, value);
  }
  for (const int64_t value : {-1LL, 1LL << 32}) {
    info.mutable_cell()->set_string_dictionary_probe_row_count(value);
    EXPECT_THROW(BoltShuffleWriterWrapper::getOptionsFromInfo(info, nullptr), GlutenException);
  }
}

} // namespace gluten
