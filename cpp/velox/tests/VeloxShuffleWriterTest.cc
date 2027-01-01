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

#include <arrow/c/bridge.h>
#include <arrow/io/api.h>
#include <arrow/util/io_util.h>

#include <cerrno>
#include <cstring>
#include <optional>

#include "shuffle/Payload.h"
#include "shuffle/VeloxHashShuffleWriter.h"
#include "shuffle/VeloxRssSortShuffleWriter.h"
#include "shuffle/VeloxSortShuffleWriter.h"
#include "tests/VeloxShuffleWriterTestBase.h"
#include "tests/utils/TestAllocationListener.h"
#include "tests/utils/TestStreamReader.h"
#include "tests/utils/TestUtils.h"
#include "utils/VeloxArrowUtils.h"

#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox;

namespace gluten {

namespace {
struct ShuffleTestParams {
  ShuffleWriterType shuffleWriterType;
  PartitionWriterType partitionWriterType;
  arrow::Compression::type compressionType;
  int32_t compressionThreshold{0};
  int32_t mergeBufferSize{0};
  int32_t diskWriteBufferSize{0};
  bool useRadixSort{false};
  bool enableDictionary{false};
  bool enableTypeAwareCompress{false};
  int64_t deserializerBufferSize{0};

  std::string toString() const {
    std::ostringstream out;
    out << "shuffleWriterType = " << ShuffleWriter::typeToString(shuffleWriterType)
        << ", partitionWriterType = " << PartitionWriter::typeToString(partitionWriterType)
        << ", compressionType = " << arrow::util::Codec::GetCodecAsString(compressionType)
        << ", compressionThreshold = " << compressionThreshold << ", mergeBufferSize = " << mergeBufferSize
        << ", compressionBufferSize = " << diskWriteBufferSize
        << ", useRadixSort = " << (useRadixSort ? "true" : "false")
        << ", enableDictionary = " << (enableDictionary ? "true" : "false")
        << ", enableTypeAwareCompress = " << (enableTypeAwareCompress ? "true" : "false")
        << ", deserializerBufferSize = " << deserializerBufferSize;
    return out.str();
  }
};

std::vector<RowVectorPtr> takeRows(
    const std::vector<RowVectorPtr>& sources,
    const std::vector<std::vector<int32_t>>& indices) {
  std::vector<RowVectorPtr> result;

  for (size_t i = 0; i < sources.size(); ++i) {
    if (indices[i].empty()) {
      result.push_back(sources[i]);
      continue;
    }

    auto copy = RowVector::createEmpty(sources[0]->type(), sources[0]->pool());
    for (const auto row : indices[i]) {
      GLUTEN_CHECK(row < sources[i]->size(), fmt::format("Index out of bound: {}", row));
      copy->append(sources[i]->slice(row, 1).get());
    }
    result.push_back(std::move(copy));
  }

  return result;
}

RowVectorPtr mergeRowVectors(const std::vector<RowVectorPtr>& sources) {
  RowVectorPtr result = RowVector::createEmpty(sources[0]->type(), sources[0]->pool());

  for (const auto& source : sources) {
    result->append(source.get());
  }

  return result;
}

std::vector<ShuffleTestParams> getTestParams() {
  static std::vector<ShuffleTestParams> params{};

  if (!params.empty()) {
    return params;
  }

  const std::vector<arrow::Compression::type> compressions = {
      arrow::Compression::UNCOMPRESSED, arrow::Compression::LZ4_FRAME, arrow::Compression::ZSTD};
  const std::vector<int32_t> compressionThresholds = {-1, 0, 3, 4, 10, 4096};
  const std::vector<int32_t> mergeBufferSizes = {0, 3, 4, 10, 4096};

  for (const auto& compression : compressions) {
    // Sort-based shuffle.
    for (const auto partitionWriterType : {PartitionWriterType::kLocal, PartitionWriterType::kRss}) {
      for (const auto diskWriteBufferSize : {4, 56, 32 * 1024}) {
        for (const bool useRadixSort : {true, false}) {
          for (const auto deserializerBufferSize : {static_cast<int64_t>(1L), kDefaultDeserializerBufferSize}) {
            params.push_back(ShuffleTestParams{
                .shuffleWriterType = ShuffleWriterType::kSortShuffle,
                .partitionWriterType = partitionWriterType,
                .compressionType = compression,
                .diskWriteBufferSize = diskWriteBufferSize,
                .useRadixSort = useRadixSort,
                .deserializerBufferSize = deserializerBufferSize});
          }
        }
      }
    }

    // Rss sort-based shuffle.
    params.push_back(ShuffleTestParams{
        .shuffleWriterType = ShuffleWriterType::kRssSortShuffle,
        .partitionWriterType = PartitionWriterType::kRss,
        .compressionType = compression});

    // Hash-based shuffle.
    for (const auto compressionThreshold : compressionThresholds) {
      // Local.
      for (const auto mergeBufferSize : mergeBufferSizes) {
        for (const bool enableDictionary : {true, false}) {
          for (const bool enableTypeAwareCompress : {true, false}) {
            params.push_back(ShuffleTestParams{
                .shuffleWriterType = ShuffleWriterType::kHashShuffle,
                .partitionWriterType = PartitionWriterType::kLocal,
                .compressionType = compression,
                .compressionThreshold = compressionThreshold,
                .mergeBufferSize = mergeBufferSize,
                .enableDictionary = enableDictionary,
                .enableTypeAwareCompress = enableTypeAwareCompress});
          }
        }
      }

      // Rss.
      params.push_back(ShuffleTestParams{
          .shuffleWriterType = ShuffleWriterType::kHashShuffle,
          .partitionWriterType = PartitionWriterType::kRss,
          .compressionType = compression,
          .compressionThreshold = compressionThreshold});
    }
  }

  return params;
}

std::shared_ptr<PartitionWriter> createPartitionWriter(
    PartitionWriterType partitionWriterType,
    uint32_t numPartitions,
    const std::string& dataFile,
    const std::vector<std::string>& localDirs,
    arrow::Compression::type compressionType,
    int32_t mergeBufferSize,
    int32_t compressionThreshold,
    bool enableDictionary,
    bool enableTypeAwareCompress = false) {
  GLUTEN_ASSIGN_OR_THROW(auto codec, arrow::util::Codec::Create(compressionType));
  switch (partitionWriterType) {
    case PartitionWriterType::kLocal: {
      auto options = std::make_shared<LocalPartitionWriterOptions>();
      options->mergeBufferSize = mergeBufferSize;
      options->compressionThreshold = compressionThreshold;
      options->enableDictionary = enableDictionary;
      options->enableTypeAwareCompress = enableTypeAwareCompress;
      return std::make_shared<LocalPartitionWriter>(
          numPartitions, std::move(codec), getDefaultMemoryManager(), options, dataFile, std::move(localDirs));
    }
    case PartitionWriterType::kRss: {
      auto options = std::make_shared<RssPartitionWriterOptions>();
      auto rssClient = std::make_unique<LocalRssClient>(dataFile);
      return std::make_shared<RssPartitionWriter>(
          numPartitions, std::move(codec), getDefaultMemoryManager(), options, std::move(rssClient));
    }
    default:
      throw GlutenException("Unsupported partition writer type.");
  }
}

class MultiStreamReader : public StreamReader {
 public:
  explicit MultiStreamReader(std::vector<std::shared_ptr<arrow::io::InputStream>> streams)
      : streams_(std::move(streams)) {}

  std::shared_ptr<arrow::io::InputStream> readNextStream(arrow::MemoryPool*) override {
    if (index_ >= streams_.size()) {
      return nullptr;
    }
    return std::move(streams_[index_++]);
  }

 private:
  std::vector<std::shared_ptr<arrow::io::InputStream>> streams_;
  size_t index_{0};
};

} // namespace

class VeloxShuffleWriterTestEnvironment : public ::testing::Environment {
 public:
  void SetUp() override {
    VeloxShuffleWriterTestBase::setUpVeloxBackend();
  }

  void TearDown() override {
    VeloxShuffleWriterTestBase::tearDownVeloxBackend();
  }
};

TEST(LocalPartitionWriterTest, openFailuresPreserveErrno) {
  GLUTEN_ASSIGN_OR_THROW(auto tempDir, arrow::internal::TemporaryDir::Make("shuffle-open-error-"));
  const auto dir = tempDir->path().ToString();
  GLUTEN_ASSIGN_OR_THROW(auto file, createTempShuffleFile(dir));
  const std::vector<std::pair<std::string, int>> failures{
      {dir, EISDIR}, {dir + "/missing/data", ENOENT}, {file + "/data", ENOTDIR}};

  for (const auto& [path, error] : failures) {
    SCOPED_TRACE(path);
    auto options = std::make_shared<LocalPartitionWriterOptions>();
    LocalPartitionWriter writer(1, nullptr, getDefaultMemoryManager(), options, path, {dir});
    ShuffleWriterMetrics metrics;
    int64_t evictBytes = 0;
    const auto status = writer.stop(&metrics, evictBytes);

    ASSERT_TRUE(status.IsIOError()) << status;
    EXPECT_EQ(arrow::internal::ErrnoFromStatus(status), error) << status;
    EXPECT_NE(status.message().find(path), std::string::npos) << status;
  }
}

class VeloxShuffleWriterTest : public ::testing::TestWithParam<ShuffleTestParams>, public VeloxShuffleWriterTestBase {
 protected:
  static std::shared_ptr<ShuffleWriterOptions> createShuffleWriterOptions(
      Partitioning partitioning,
      int32_t splitBufferSize) {
    std::shared_ptr<ShuffleWriterOptions> options;
    const auto& params = GetParam();
    switch (params.shuffleWriterType) {
      case ShuffleWriterType::kHashShuffle: {
        auto hashOptions = std::make_shared<HashShuffleWriterOptions>();
        hashOptions->splitBufferSize = splitBufferSize;
        options = hashOptions;
      } break;
      case ShuffleWriterType::kSortShuffle: {
        auto sortOptions = std::make_shared<SortShuffleWriterOptions>();
        sortOptions->diskWriteBufferSize = params.diskWriteBufferSize;
        sortOptions->useRadixSort = params.useRadixSort;
        options = sortOptions;
      } break;
      case ShuffleWriterType::kRssSortShuffle: {
        auto rssOptions = std::make_shared<RssSortShuffleWriterOptions>();
        rssOptions->splitBufferSize = splitBufferSize;
        rssOptions->compressionType = params.compressionType;
        options = rssOptions;
      } break;
      default:
        throw GlutenException("Unreachable");
    }
    options->partitioning = partitioning;

    return options;
  }

  virtual std::shared_ptr<ShuffleWriterOptions> defaultShuffleWriterOptions() = 0;

  std::shared_ptr<VeloxShuffleWriter> createShuffleWriter(
      uint32_t numPartitions,
      std::shared_ptr<ShuffleWriterOptions> shuffleWriterOptions = nullptr) {
    if (shuffleWriterOptions == nullptr) {
      shuffleWriterOptions = defaultShuffleWriterOptions();
    }

    const auto& params = GetParam();
    const auto partitionWriter = createPartitionWriter(
        params.partitionWriterType,
        numPartitions,
        dataFile_,
        localDirs_,
        params.compressionType,
        params.mergeBufferSize,
        params.compressionThreshold,
        params.enableDictionary,
        params.enableTypeAwareCompress);

    GLUTEN_ASSIGN_OR_THROW(
        auto shuffleWriter,
        VeloxShuffleWriter::create(
            params.shuffleWriterType, numPartitions, partitionWriter, shuffleWriterOptions, getDefaultMemoryManager()));

    return shuffleWriter;
  }

  void SetUp() override {
    std::cout << "Running test with param: " << GetParam().toString() << std::endl;
    VeloxShuffleWriterTestBase::setUpTestData();
  }

  void TearDown() override {
    if (file_ != nullptr && !file_->closed()) {
      GLUTEN_THROW_NOT_OK(file_->Close());
    }
  }

  static void checkFileExists(const std::string& fileName) {
    ASSERT_EQ(*arrow::internal::FileExists(*arrow::internal::PlatformFilename::FromString(fileName)), true);
  }

  std::shared_ptr<arrow::Schema> getArrowSchema(const facebook::velox::RowVectorPtr& rowVector) const {
    return toArrowSchema(rowVector->type(), getDefaultMemoryManager()->getLeafMemoryPool().get());
  }

  void setReadableFile(const std::string& fileName) {
    if (file_ != nullptr && !file_->closed()) {
      GLUTEN_THROW_NOT_OK(file_->Close());
    }
    GLUTEN_ASSIGN_OR_THROW(file_, arrow::io::ReadableFile::Open(fileName))
  }

  void getRowVectors(
      arrow::Compression::type compressionType,
      const RowTypePtr& rowType,
      std::vector<facebook::velox::RowVectorPtr>& vectors,
      std::shared_ptr<arrow::io::InputStream> in) {
    const auto schema = toArrowSchema(rowType, getDefaultMemoryManager()->getLeafMemoryPool().get());
    const auto options = std::make_shared<ShuffleReaderOptions>();
    options->compressionType = compressionType;
    // Set batchSize to a large value to make all batches are merged by reader.
    options->batchSize = kDefaultBatchSize;
    options->readerBufferSize = kDefaultReadBufferSize;
    options->deserializerBufferSize = GetParam().deserializerBufferSize;
    options->shuffleWriterType = GetParam().shuffleWriterType;

    const auto reader = std::make_shared<gluten::VeloxShuffleReader>(schema, getDefaultMemoryManager(), options);

    const auto iter =
        reader->read(std::make_shared<TestStreamReader>(std::move(in)), ShuffleReader::OutputType::kRowVector);
    while (iter->hasNext()) {
      auto vector = std::dynamic_pointer_cast<VeloxColumnarBatch>(iter->next())->getRowVector();
      vectors.emplace_back(vector);
    }
  }

  void shuffleWriteReadMultiBlocks(
      VeloxShuffleWriter& shuffleWriter,
      int32_t expectPartitionLength,
      const std::vector<std::vector<RowVectorPtr>>& expectedVectors) {
    ASSERT_NOT_OK(shuffleWriter.stop());

    checkFileExists(dataFile_);

    const auto& lengths = shuffleWriter.partitionLengths();
    ASSERT_EQ(lengths.size(), expectPartitionLength);

    int64_t lengthSum = std::accumulate(lengths.begin(), lengths.end(), 0);

    setReadableFile(dataFile_);
    ASSERT_EQ(*file_->GetSize(), lengthSum);
    for (int32_t i = 0; i < expectPartitionLength; i++) {
      if (expectedVectors[i].size() == 0) {
        ASSERT_EQ(lengths[i], 0);
      } else {
        std::vector<RowVectorPtr> deserializedVectors;
        GLUTEN_ASSIGN_OR_THROW(
            auto in, arrow::io::RandomAccessFile::GetStream(file_, i == 0 ? 0 : lengths[i - 1], lengths[i]));
        getRowVectors(GetParam().compressionType, asRowType(expectedVectors[i][0]->type()), deserializedVectors, in);

        const auto expectedVector = mergeRowVectors(expectedVectors[i]);
        const auto deserializedVector = mergeRowVectors(deserializedVectors);
        facebook::velox::test::assertEqualVectors(expectedVector, deserializedVector);
      }
    }
  }

  void testShuffleRoundTrip(
      VeloxShuffleWriter& shuffleWriter,
      const std::vector<std::shared_ptr<ColumnarBatch>>& batches,
      int32_t expectPartitionLength,
      const std::vector<std::vector<RowVectorPtr>>& expectedVectors) {
    for (const auto& batch : batches) {
      ASSERT_NOT_OK(shuffleWriter.write(batch, ShuffleWriter::kMinMemLimit));
    }
    shuffleWriteReadMultiBlocks(shuffleWriter, expectPartitionLength, expectedVectors);
  }

  void testShuffleRoundTrip(
      VeloxShuffleWriter& shuffleWriter,
      std::vector<RowVectorPtr> inputs,
      int32_t expectPartitionLength,
      std::vector<std::vector<facebook::velox::RowVectorPtr>> expectedVectors) {
    std::vector<std::shared_ptr<ColumnarBatch>> batches;
    for (const auto& input : inputs) {
      batches.emplace_back(std::make_shared<VeloxColumnarBatch>(input));
    }
    testShuffleRoundTrip(shuffleWriter, batches, expectPartitionLength, expectedVectors);
  }

  inline static TestAllocationListener* listener_{nullptr};

  std::shared_ptr<arrow::io::ReadableFile> file_;
};

class SinglePartitioningShuffleWriterTest : public VeloxShuffleWriterTest {
 protected:
  std::shared_ptr<ShuffleWriterOptions> defaultShuffleWriterOptions() override {
    return createShuffleWriterOptions(Partitioning::kSingle, 10);
  }
};

class HashPartitioningShuffleWriterTest : public VeloxShuffleWriterTest {
 protected:
  void SetUp() override {
    VeloxShuffleWriterTest::SetUp();

    children1_.insert((children1_.begin()), makeFlatVector<int32_t>({1, 2, 2, 2, 2, 1, 1, 1, 2, 1}));
    hashInputVector1_ = makeRowVector(children1_);
    children2_.insert((children2_.begin()), makeFlatVector<int32_t>({2, 2}));
    hashInputVector2_ = makeRowVector(children2_);
  }

  std::shared_ptr<ShuffleWriterOptions> defaultShuffleWriterOptions() override {
    return createShuffleWriterOptions(Partitioning::kHash, 4);
  }

  std::vector<uint32_t> hashPartitionIds_{1, 2};

  RowVectorPtr hashInputVector1_;
  RowVectorPtr hashInputVector2_;
};

class RangePartitioningShuffleWriterTest : public VeloxShuffleWriterTest {
 protected:
  void SetUp() override {
    VeloxShuffleWriterTest::SetUp();

    auto pid1 = makeRowVector({makeFlatVector<int32_t>({0, 1, 0, 1, 0, 1, 0, 1, 0, 1})});
    auto rangeVector1 = makeRowVector(inputVector1_->children());
    compositeBatch1_ = VeloxColumnarBatch::compose(
        pool(), {std::make_shared<VeloxColumnarBatch>(pid1), std::make_shared<VeloxColumnarBatch>(rangeVector1)});

    auto pid2 = makeRowVector({makeFlatVector<int32_t>({0, 1})});
    auto rangeVector2 = makeRowVector(inputVector2_->children());
    compositeBatch2_ = VeloxColumnarBatch::compose(
        pool(), {std::make_shared<VeloxColumnarBatch>(pid2), std::make_shared<VeloxColumnarBatch>(rangeVector2)});
  }

  std::shared_ptr<ShuffleWriterOptions> defaultShuffleWriterOptions() override {
    return createShuffleWriterOptions(Partitioning::kRange, 4);
  }

  std::shared_ptr<ColumnarBatch> compositeBatch1_;
  std::shared_ptr<ColumnarBatch> compositeBatch2_;
};

class RoundRobinPartitioningShuffleWriterTest : public VeloxShuffleWriterTest {
 protected:
  std::shared_ptr<ShuffleWriterOptions> defaultShuffleWriterOptions() override {
    return createShuffleWriterOptions(Partitioning::kRoundRobin, 4096);
  }
};

class VeloxShuffleReaderStreamMergeTest : public ::testing::Test, public VeloxShuffleWriterTestBase {
 protected:
  void SetUp() override {
    VeloxShuffleWriterTestBase::setUpTestData();
  }

  std::shared_ptr<arrow::io::InputStream> writeSinglePartitionStream(
      const RowVectorPtr& vector,
      bool enableDictionary = false) {
    return writeSinglePartitionStream(std::vector<RowVectorPtr>{vector}, enableDictionary);
  }

  std::shared_ptr<arrow::io::InputStream> writeSinglePartitionStream(
      const std::vector<RowVectorPtr>& vectors,
      bool enableDictionary = false) {
    GLUTEN_ASSIGN_OR_THROW(auto dataFile, createTempShuffleFile(localDirs_[0]));

    auto shuffleWriterOptions = std::make_shared<HashShuffleWriterOptions>();
    shuffleWriterOptions->partitioning = Partitioning::kSingle;
    shuffleWriterOptions->splitBufferSize = 1024;

    auto partitionWriter = createPartitionWriter(
        PartitionWriterType::kLocal, 1, dataFile, localDirs_, arrow::Compression::UNCOMPRESSED, 0, 0, enableDictionary);
    GLUTEN_ASSIGN_OR_THROW(
        auto shuffleWriter,
        VeloxShuffleWriter::create(
            ShuffleWriterType::kHashShuffle, 1, partitionWriter, shuffleWriterOptions, getDefaultMemoryManager()));

    for (const auto& vector : vectors) {
      GLUTEN_THROW_NOT_OK(
          shuffleWriter->write(std::make_shared<VeloxColumnarBatch>(vector), ShuffleWriter::kMinMemLimit));
    }
    GLUTEN_THROW_NOT_OK(shuffleWriter->stop());

    const auto& lengths = shuffleWriter->partitionLengths();
    VELOX_CHECK_EQ(lengths.size(), 1);

    std::shared_ptr<arrow::io::ReadableFile> file;
    GLUTEN_ASSIGN_OR_THROW(file, arrow::io::ReadableFile::Open(dataFile));
    readableFiles_.push_back(file);

    GLUTEN_ASSIGN_OR_THROW(auto in, arrow::io::RandomAccessFile::GetStream(file, 0, lengths[0]));
    return in;
  }

  std::shared_ptr<arrow::io::InputStream> makeDictionaryPayloadOnlyStream(uint32_t numRows) {
    GLUTEN_ASSIGN_OR_THROW(
        auto indices, arrow::AllocateResizableBuffer(sizeof(int32_t) * numRows, arrow::default_memory_pool()));
    std::vector<int32_t> rawIndices(numRows, 0);
    std::memcpy(indices->mutable_data(), rawIndices.data(), sizeof(int32_t) * numRows);
    std::shared_ptr<arrow::Buffer> indicesBuffer = std::move(indices);

    std::vector<std::shared_ptr<arrow::Buffer>> buffers{std::shared_ptr<arrow::Buffer>{}, indicesBuffer};
    static const std::vector<bool> kStringDictionaryPayloadValidity = {true, false};
    GLUTEN_ASSIGN_OR_THROW(
        auto payload,
        BlockPayload::fromBuffers(
            Payload::kUncompressed,
            numRows,
            std::move(buffers),
            &kStringDictionaryPayloadValidity,
            arrow::default_memory_pool(),
            nullptr));

    GLUTEN_ASSIGN_OR_THROW(auto os, arrow::io::BufferOutputStream::Create(1024, arrow::default_memory_pool()));
    static constexpr uint8_t kDictionaryPayload = static_cast<uint8_t>(BlockType::kDictionaryPayload);
    GLUTEN_THROW_NOT_OK(os->Write(&kDictionaryPayload, sizeof(kDictionaryPayload)));
    GLUTEN_THROW_NOT_OK(payload->serialize(os.get()));

    GLUTEN_ASSIGN_OR_THROW(auto buffer, os->Finish());
    return std::make_shared<arrow::io::BufferReader>(buffer);
  }

  std::vector<RowVectorPtr> readStreams(
      const RowTypePtr& rowType,
      int32_t batchSize,
      std::vector<std::shared_ptr<arrow::io::InputStream>> streams,
      std::optional<bool> enableStreamMerge = std::nullopt,
      std::optional<int64_t> preferredBatchBytes = std::nullopt) {
    const auto schema = toArrowSchema(rowType, getDefaultMemoryManager()->getLeafMemoryPool().get());
    const auto options = std::make_shared<ShuffleReaderOptions>();
    options->compressionType = arrow::Compression::UNCOMPRESSED;
    options->batchSize = batchSize;
    if (preferredBatchBytes.has_value()) {
      options->preferredBatchBytes = preferredBatchBytes.value();
    }
    options->readerBufferSize = kDefaultReadBufferSize;
    options->deserializerBufferSize = kDefaultDeserializerBufferSize;
    options->shuffleWriterType = ShuffleWriterType::kHashShuffle;
    options->enableHashShuffleReaderStreamMerge = enableStreamMerge.has_value() ? enableStreamMerge.value() : false;

    const auto reader = std::make_shared<gluten::VeloxShuffleReader>(schema, getDefaultMemoryManager(), options);

    const auto iter =
        reader->read(std::make_shared<MultiStreamReader>(std::move(streams)), ShuffleReader::OutputType::kRowVector);

    std::vector<RowVectorPtr> output;
    while (iter->hasNext()) {
      output.push_back(std::dynamic_pointer_cast<VeloxColumnarBatch>(iter->next())->getRowVector());
    }
    return output;
  }

  std::vector<std::shared_ptr<arrow::io::ReadableFile>> readableFiles_;
};

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderMergesWithinStream) {
  constexpr int32_t kBatchSize = 6;
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({
          makeFlatVector<int32_t>({1, 2}),
          makeFlatVector<bool>({true, false}),
          makeFlatVector<StringView>({"a", "bb"}),
          makeNullableFlatVector<int64_t>({10, std::nullopt}),
      }),
      makeRowVector({
          makeFlatVector<int32_t>({3, 4}),
          makeFlatVector<bool>({false, true}),
          makeFlatVector<StringView>({"ccc", "dddd"}),
          makeNullableFlatVector<int64_t>({std::nullopt, 40}),
      }),
      makeRowVector({
          makeFlatVector<int32_t>({5, 6}),
          makeFlatVector<bool>({true, true}),
          makeFlatVector<StringView>({"eeeee", "ffffff"}),
          makeNullableFlatVector<int64_t>({50, 60}),
      }),
      makeRowVector({
          makeFlatVector<int32_t>({7, 8}),
          makeFlatVector<bool>({false, false}),
          makeFlatVector<StringView>({"ggggggg", "hhhhhhhh"}),
          makeNullableFlatVector<int64_t>({std::nullopt, std::nullopt}),
      })};

  std::vector<std::shared_ptr<arrow::io::InputStream>> streams = {writeSinglePartitionStream(inputs)};

  auto output = readStreams(facebook::velox::asRowType(inputs[0]->type()), kBatchSize, std::move(streams), true);

  ASSERT_EQ(output.size(), 2);
  ASSERT_EQ(output[0]->size(), kBatchSize);
  ASSERT_EQ(output[1]->size(), inputs[3]->size());
  facebook::velox::test::assertEqualVectors(mergeRowVectors({inputs[0], inputs[1], inputs[2]}), output[0]);
  facebook::velox::test::assertEqualVectors(inputs[3], output[1]);
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderRespectsPreferredBatchBytes) {
  constexpr int32_t kBatchSize = 4096;
  const std::string payload512(512, 'x');
  const StringView sv512(payload512.data(), payload512.size());
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({3, 4}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({5, 6}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({7, 8}), makeFlatVector<StringView>({sv512, sv512})})};

  const auto rowType = facebook::velox::asRowType(inputs[0]->type());
  // Each input payload is slightly above 1 KiB. With a 2.5 KiB byte budget,
  // at most two payloads should be merged per output batch despite kBatchSize = 4096.
  auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, 2500);

  ASSERT_EQ(output.size(), 2);
  facebook::velox::test::assertEqualVectors(mergeRowVectors({inputs[0], inputs[1]}), output[0]);
  facebook::velox::test::assertEqualVectors(mergeRowVectors({inputs[2], inputs[3]}), output[1]);
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderPreferredBatchBytesOversizedPayload) {
  constexpr int32_t kBatchSize = 4096;
  const std::string payload512(512, 'x');
  const StringView sv512(payload512.data(), payload512.size());
  auto largeStrings = makeFlatVector<StringView>({sv512, sv512, sv512, sv512});
  auto large = makeRowVector({makeFlatVector<int32_t>({1, 2, 3, 4}), largeStrings});
  auto small1 = makeRowVector({makeFlatVector<int32_t>({5, 6}), makeFlatVector<StringView>({"a", "b"})});
  auto small2 = makeRowVector({makeFlatVector<int32_t>({7, 8}), makeFlatVector<StringView>({"c", "d"})});
  const auto rowType = facebook::velox::asRowType(large->type());

  // Oversized payload as the first block in the stream.
  {
    std::vector<RowVectorPtr> inputs = {large, small1};
    auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, 500);
    ASSERT_EQ(output.size(), 2);
    facebook::velox::test::assertEqualVectors(large, output[0]);
    facebook::velox::test::assertEqualVectors(small1, output[1]);
  }

  // Oversized payload carried over via pending after a smaller preceding block.
  // Verify with an unbuffered counting stream that emitting the already-full carried-over
  // payload performs zero read-ahead on the underlying stream.
  {
    class CountingInputStream final : public arrow::io::InputStream {
     public:
      explicit CountingInputStream(std::shared_ptr<arrow::io::InputStream> inner) : inner_(std::move(inner)) {}

      arrow::Status Close() override {
        return inner_->Close();
      }

      bool closed() const override {
        return inner_->closed();
      }

      arrow::Result<int64_t> Tell() const override {
        return inner_->Tell();
      }

      arrow::Result<int64_t> Read(int64_t nbytes, void* out) override {
        ++readCount_;
        return inner_->Read(nbytes, out);
      }

      arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t nbytes) override {
        ++readCount_;
        return inner_->Read(nbytes);
      }

      int64_t readCount() const {
        return readCount_;
      }

     private:
      std::shared_ptr<arrow::io::InputStream> inner_;
      int64_t readCount_{0};
    };

    std::vector<RowVectorPtr> inputs = {small1, large, small2};
    auto countingIn = std::make_shared<CountingInputStream>(writeSinglePartitionStream(inputs));

    const auto schema = toArrowSchema(rowType, getDefaultMemoryManager()->getLeafMemoryPool().get());
    const auto options = std::make_shared<ShuffleReaderOptions>();
    options->compressionType = arrow::Compression::UNCOMPRESSED;
    options->batchSize = kBatchSize;
    options->preferredBatchBytes = 500;
    options->readerBufferSize = 0;
    options->deserializerBufferSize = kDefaultDeserializerBufferSize;
    options->shuffleWriterType = ShuffleWriterType::kHashShuffle;
    options->enableHashShuffleReaderStreamMerge = true;

    const auto reader = std::make_shared<gluten::VeloxShuffleReader>(schema, getDefaultMemoryManager(), options);
    std::vector<std::shared_ptr<arrow::io::InputStream>> streams{countingIn};
    auto streamReader = std::make_shared<MultiStreamReader>(std::move(streams));
    const auto iter = reader->read(streamReader, ShuffleReader::OutputType::kRowVector);

    // Step iter->next() directly (without iter->hasNext() prefetch).
    auto batch0 = iter->next();
    ASSERT_NE(batch0, nullptr);
    auto rv0 = std::dynamic_pointer_cast<VeloxColumnarBatch>(batch0)->getRowVector();
    facebook::velox::test::assertEqualVectors(small1, rv0);
    const int64_t readsAfterFirst = countingIn->readCount();
    ASSERT_GT(readsAfterFirst, 0);

    // The carried-over oversized payload must be emitted without reading ahead from the stream.
    auto batch1 = iter->next();
    ASSERT_NE(batch1, nullptr);
    EXPECT_EQ(countingIn->readCount(), readsAfterFirst);
    auto rv1 = std::dynamic_pointer_cast<VeloxColumnarBatch>(batch1)->getRowVector();
    facebook::velox::test::assertEqualVectors(large, rv1);

    auto batch2 = iter->next();
    ASSERT_NE(batch2, nullptr);
    EXPECT_GT(countingIn->readCount(), readsAfterFirst);
    auto rv2 = std::dynamic_pointer_cast<VeloxColumnarBatch>(batch2)->getRowVector();
    facebook::velox::test::assertEqualVectors(small2, rv2);

    ASSERT_EQ(iter->next(), nullptr);
  }
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderPreferredBatchBytesZeroAndUnlimited) {
  constexpr int32_t kBatchSize = 4096;
  const std::string payload512(512, 'x');
  const StringView sv512(payload512.data(), payload512.size());
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({3, 4}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({5, 6}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({7, 8}), makeFlatVector<StringView>({sv512, sv512})})};
  const auto rowType = facebook::velox::asRowType(inputs[0]->type());

  // 0 acts as an active zero-byte cap (no merging), matching VeloxBatchResizer semantics.
  {
    auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, 0);
    ASSERT_EQ(output.size(), inputs.size());
    for (size_t i = 0; i < inputs.size(); ++i) {
      facebook::velox::test::assertEqualVectors(inputs[i], output[i]);
    }
  }

  // -1 disables the byte cap so all payloads merge up to kBatchSize.
  {
    auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, -1);
    ASSERT_EQ(output.size(), 1);
    facebook::velox::test::assertEqualVectors(mergeRowVectors(inputs), output[0]);
  }
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderPreferredBatchBytesExactBoundary) {
  constexpr int32_t kBatchSize = 4096;
  const std::string payload512(512, 'x');
  const StringView sv512(payload512.data(), payload512.size());
  // Each 2-row non-null payload has rawSize = 2*4 (int32) + 2*4 (lengths) + 2*512 (values) = 1040 bytes.
  // Merging two payloads produces exactly 2080 bytes.
  constexpr int64_t kTwoPayloadBytes = 2080;
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({3, 4}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({5, 6}), makeFlatVector<StringView>({sv512, sv512})}),
      makeRowVector({makeFlatVector<int32_t>({7, 8}), makeFlatVector<StringView>({sv512, sv512})})};
  const auto rowType = facebook::velox::asRowType(inputs[0]->type());

  // Exact equality allows merging two payloads into one batch.
  {
    auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, kTwoPayloadBytes);
    ASSERT_EQ(output.size(), 2);
    facebook::velox::test::assertEqualVectors(mergeRowVectors({inputs[0], inputs[1]}), output[0]);
    facebook::velox::test::assertEqualVectors(mergeRowVectors({inputs[2], inputs[3]}), output[1]);
  }

  // One byte below prevents merging any pair of payloads.
  {
    auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, kTwoPayloadBytes - 1);
    ASSERT_EQ(output.size(), 4);
    for (size_t i = 0; i < inputs.size(); ++i) {
      facebook::velox::test::assertEqualVectors(inputs[i], output[i]);
    }
  }
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderPreferredBatchBytesBitmapAccounting) {
  constexpr int32_t kBatchSize = 4096;
  // Each 2-row payload has bool values (1B) + int32 validity (1B) + int32 values (8B) = 10B.
  // Merging repacks bitmaps to BytesForBits(mergedRows): after 3 payloads (6 rows),
  // merged_->rawSize() is 1B + 1B + 24B = 26B rather than 30B, so a 36B budget still fits the 4th payload.
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<bool>({true, false}), makeNullableFlatVector<int32_t>({1, std::nullopt})}),
      makeRowVector({makeFlatVector<bool>({false, true}), makeNullableFlatVector<int32_t>({std::nullopt, 4})}),
      makeRowVector({makeFlatVector<bool>({true, true}), makeNullableFlatVector<int32_t>({5, std::nullopt})}),
      makeRowVector({makeFlatVector<bool>({false, false}), makeNullableFlatVector<int32_t>({std::nullopt, 8})})};
  const auto rowType = facebook::velox::asRowType(inputs[0]->type());

  auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, 36);
  ASSERT_EQ(output.size(), 1);
  facebook::velox::test::assertEqualVectors(mergeRowVectors(inputs), output[0]);
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderPreferredBatchBytesLateNullValidityAccounting) {
  constexpr int32_t kBatchSize = 4096;
  // Payload 0 has 16 non-null int32s (no validity bitmap -> 64B).
  // Payload 1 introduces a null in the int32 column (validity bitmap + 16 int32s -> 64B values),
  // so merging produces 32 rows with a 4B validity bitmap: 128 + 4 = 132B.
  std::vector<int32_t> vals0(16, 1);
  std::vector<std::optional<int32_t>> vals1(16, 2);
  vals1[3] = std::nullopt;
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>(vals0)}), makeRowVector({makeNullableFlatVector<int32_t>(vals1)})};
  const auto rowType = facebook::velox::asRowType(inputs[0]->type());

  // Budget of 131B must not merge the two payloads once the newly required validity bitmap is counted.
  {
    auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, 131);
    ASSERT_EQ(output.size(), 2);
    facebook::velox::test::assertEqualVectors(inputs[0], output[0]);
    facebook::velox::test::assertEqualVectors(inputs[1], output[1]);
  }

  // Exact budget of 132B allows merging into one batch.
  {
    auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, 132);
    ASSERT_EQ(output.size(), 1);
    facebook::velox::test::assertEqualVectors(mergeRowVectors(inputs), output[0]);
  }
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderSinglePassMergesManySmallPayloads) {
  constexpr int32_t kBatchSize = 256;
  constexpr int32_t kNumPayloads = 100;
  std::vector<RowVectorPtr> inputs;
  inputs.reserve(kNumPayloads);
  for (int32_t i = 0; i < kNumPayloads; ++i) {
    const std::string s = "row_" + std::to_string(i);
    if (i % 3 == 0) {
      inputs.push_back(makeRowVector(
          {makeNullableFlatVector<int32_t>({i * 4, std::nullopt, i * 4 + 2, i * 4 + 3}),
           makeFlatVector<bool>({true, false, true, false}),
           makeFlatVector<StringView>({StringView(s), StringView(s), StringView(s), StringView(s)})}));
    } else {
      inputs.push_back(makeRowVector(
          {makeFlatVector<int32_t>({i * 4, i * 4 + 1, i * 4 + 2, i * 4 + 3}),
           makeFlatVector<bool>({false, true, false, true}),
           makeFlatVector<StringView>({StringView(s), StringView(s), StringView(s), StringView(s)})}));
    }
  }
  const auto rowType = facebook::velox::asRowType(inputs[0]->type());

  // 100 payloads x 4 rows = 400 rows; with batchSize=256 -> 2 batches (64 payloads = 256 rows, 36 payloads = 144 rows).
  auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)}, true, -1);
  ASSERT_EQ(output.size(), 2);
  EXPECT_EQ(output[0]->size(), 256);
  EXPECT_EQ(output[1]->size(), 144);
  facebook::velox::test::assertEqualVectors(mergeRowVectors(inputs), mergeRowVectors(output));
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderDoesNotMergeByDefault) {
  constexpr int32_t kBatchSize = 100;
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2})}),
      makeRowVector({makeFlatVector<int32_t>({3, 4})}),
      makeRowVector({makeFlatVector<int32_t>({5, 6})})};

  const auto rowType = facebook::velox::asRowType(inputs[0]->type());
  auto output = readStreams(rowType, kBatchSize, {writeSinglePartitionStream(inputs)});

  ASSERT_EQ(output.size(), inputs.size());
  for (size_t i = 0; i < inputs.size(); ++i) {
    facebook::velox::test::assertEqualVectors(inputs[i], output[i]);
  }
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderMergesWithinEachStreamOnly) {
  constexpr int32_t kBatchSize = 100;
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2})}),
      makeRowVector({makeFlatVector<int32_t>({3, 4})}),
      makeRowVector({makeFlatVector<int32_t>({5, 6})}),
      makeRowVector({makeFlatVector<int32_t>({7, 8})})};

  std::vector<std::shared_ptr<arrow::io::InputStream>> streams = {
      writeSinglePartitionStream({inputs[0], inputs[1]}), writeSinglePartitionStream({inputs[2], inputs[3]})};

  auto output = readStreams(facebook::velox::asRowType(inputs[0]->type()), kBatchSize, std::move(streams), true);

  ASSERT_EQ(output.size(), 2);
  facebook::velox::test::assertEqualVectors(mergeRowVectors({inputs[0], inputs[1]}), output[0]);
  facebook::velox::test::assertEqualVectors(mergeRowVectors({inputs[2], inputs[3]}), output[1]);
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderDoesNotMergeAcrossStreams) {
  constexpr int32_t kBatchSize = 6;
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2})}),
      makeRowVector({makeFlatVector<int32_t>({3, 4})}),
      makeRowVector({makeFlatVector<int32_t>({5, 6})}),
      makeRowVector({makeFlatVector<int32_t>({7, 8})})};

  std::vector<std::shared_ptr<arrow::io::InputStream>> streams;
  streams.reserve(inputs.size());
  for (const auto& input : inputs) {
    streams.push_back(writeSinglePartitionStream(input));
  }

  auto output = readStreams(facebook::velox::asRowType(inputs[0]->type()), kBatchSize, std::move(streams), true);

  ASSERT_EQ(output.size(), inputs.size());
  for (size_t i = 0; i < inputs.size(); ++i) {
    facebook::velox::test::assertEqualVectors(inputs[i], output[i]);
  }
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderRejectsNonPositiveBatchSize) {
  auto input = makeRowVector({makeFlatVector<int32_t>({1})});
  const auto rowType = facebook::velox::asRowType(input->type());

  EXPECT_THROW((void)readStreams(rowType, 0, {}), GlutenException);
  EXPECT_THROW((void)readStreams(rowType, -1, {}), GlutenException);
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderCarriesOverPayloadThatWouldExceedBatchSize) {
  constexpr int32_t kBatchSize = 6;
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeFlatVector<int32_t>({1, 2, 3, 4})}),
      makeRowVector({makeFlatVector<int32_t>({5, 6, 7, 8})}),
      makeRowVector({makeFlatVector<int32_t>({9})})};

  std::vector<std::shared_ptr<arrow::io::InputStream>> streams = {writeSinglePartitionStream(inputs)};

  auto output = readStreams(facebook::velox::asRowType(inputs[0]->type()), kBatchSize, std::move(streams), true);

  ASSERT_EQ(output.size(), 2);
  facebook::velox::test::assertEqualVectors(inputs[0], output[0]);
  facebook::velox::test::assertEqualVectors(mergeRowVectors({inputs[1], inputs[2]}), output[1]);
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderFlushesMergedRowsBeforeDictionaryStream) {
  constexpr int32_t kBatchSize = 100;
  auto plainInput = makeRowVector({makeFlatVector<StringView>({"plain-1", "plain-2"})});
  auto dictionaryInput = makeRowVector({makeFlatVector<StringView>({"same", "same", "same", "same"})});
  std::vector<std::shared_ptr<arrow::io::InputStream>> streams = {
      writeSinglePartitionStream(plainInput), writeSinglePartitionStream(dictionaryInput, true)};

  auto output = readStreams(facebook::velox::asRowType(plainInput->type()), kBatchSize, std::move(streams), true);

  ASSERT_EQ(output.size(), 2);
  facebook::velox::test::assertEqualVectors(plainInput, output[0]);
  facebook::velox::test::assertEqualVectors(dictionaryInput, output[1]);
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderDoesNotMergeComplexTypeStreams) {
  constexpr int32_t kBatchSize = 100;
  std::vector<RowVectorPtr> inputs = {
      makeRowVector({makeArrayVector<int64_t>({{1, 2}, {3}})}),
      makeRowVector({makeArrayVector<int64_t>({{4}, {5, 6}})})};

  std::vector<std::shared_ptr<arrow::io::InputStream>> streams;
  streams.reserve(inputs.size());
  for (const auto& input : inputs) {
    streams.push_back(writeSinglePartitionStream(input));
  }

  auto output = readStreams(facebook::velox::asRowType(inputs[0]->type()), kBatchSize, std::move(streams), true);

  ASSERT_EQ(output.size(), inputs.size());
  facebook::velox::test::assertEqualVectors(inputs[0], output[0]);
  facebook::velox::test::assertEqualVectors(inputs[1], output[1]);
}

TEST_F(VeloxShuffleReaderStreamMergeTest, hashReaderDoesNotReuseDictionaryAcrossStreams) {
  auto dictionaryInput = makeRowVector({makeFlatVector<StringView>({"same", "same", "same", "same"})});
  std::vector<std::shared_ptr<arrow::io::InputStream>> streams = {
      writeSinglePartitionStream(dictionaryInput, true), makeDictionaryPayloadOnlyStream(2)};

  const auto rowType = facebook::velox::asRowType(dictionaryInput->type());
  const auto schema = toArrowSchema(rowType, getDefaultMemoryManager()->getLeafMemoryPool().get());
  const auto options = std::make_shared<ShuffleReaderOptions>();
  options->compressionType = arrow::Compression::UNCOMPRESSED;
  options->batchSize = kDefaultBatchSize;
  options->readerBufferSize = kDefaultReadBufferSize;
  options->deserializerBufferSize = kDefaultDeserializerBufferSize;
  options->shuffleWriterType = ShuffleWriterType::kHashShuffle;

  const auto reader = std::make_shared<gluten::VeloxShuffleReader>(schema, getDefaultMemoryManager(), options);

  const auto iter =
      reader->read(std::make_shared<MultiStreamReader>(std::move(streams)), ShuffleReader::OutputType::kRowVector);

  ASSERT_TRUE(iter->hasNext());
  facebook::velox::test::assertEqualVectors(
      dictionaryInput, std::dynamic_pointer_cast<VeloxColumnarBatch>(iter->next())->getRowVector());
  EXPECT_THROW((void)iter->hasNext(), GlutenException);
}

TEST_P(SinglePartitioningShuffleWriterTest, single) {
  if (GetParam().shuffleWriterType != ShuffleWriterType::kHashShuffle) {
    return;
  }

  // Split 1 RowVector.
  {
    auto shuffleWriter = createShuffleWriter(1);
    testShuffleRoundTrip(*shuffleWriter, {inputVector1_}, 1, {{inputVector1_}});
  }
  // Split > 1 RowVector.
  {
    auto shuffleWriter = createShuffleWriter(1);
    testShuffleRoundTrip(
        *shuffleWriter,
        {inputVector1_, inputVector2_, inputVector1_},
        1,
        {{inputVector1_, inputVector2_, inputVector1_}});
  }
  // Split null RowVector.
  {
    auto shuffleWriter = createShuffleWriter(1);
    auto vector = makeRowVector({
        makeNullableFlatVector<int32_t>({std::nullopt}),
        makeNullableFlatVector<StringView>({std::nullopt}),
    });
    testShuffleRoundTrip(*shuffleWriter, {vector}, 1, {{vector}});
  }
  // Other types.
  {
    auto shuffleWriter = createShuffleWriter(1);
    auto vector = makeRowVector({
        makeNullableFlatVector<int32_t>({std::nullopt, 1}),
        makeNullableFlatVector<StringView>({std::nullopt, "10"}),
        makeNullableFlatVector<int64_t>({232, 34567235}, DECIMAL(12, 4)),
        makeNullableFlatVector<int128_t>({232, 34567235}, DECIMAL(20, 4)),
        makeFlatVector<int32_t>(
            2, [](vector_size_t row) { return row % 2; }, nullEvery(5), DATE()),
        makeNullableFlatVector<int32_t>({std::nullopt, 1}),
        makeRowVector({
            makeFlatVector<int32_t>({1, 3}),
            makeNullableFlatVector<StringView>({std::nullopt, "de"}),
        }),
        makeNullableFlatVector<StringView>({std::nullopt, "10 I'm not inline string"}),
        makeArrayVector<int64_t>({
            {1, 2, 3, 4, 5},
            {1, 2, 3},
        }),
        makeMapVector<int32_t, StringView>({{{1, "str1000"}, {2, "str2000"}}, {{3, "str3000"}, {4, "str4000"}}}),
    });
    testShuffleRoundTrip(*shuffleWriter, {vector}, 1, {{vector}});
  }
}

TEST_P(HashPartitioningShuffleWriterTest, hashPart1Vector) {
  // Fixed-length input.
  {
    auto shuffleWriter = createShuffleWriter(2);

    std::vector<VectorPtr> data = {
        makeNullableFlatVector<int8_t>({1, 2, 3, std::nullopt}),
        makeNullableFlatVector<int16_t>({1, 2, 3, 4}),
        makeFlatVector<int64_t>({1, 2, 3, 4}),
        makeFlatVector<int64_t>({232, 34567235, 1212, 4567}, DECIMAL(12, 4)),
        makeFlatVector<int128_t>({232, 34567235, 1212, 4567}, DECIMAL(20, 4)),
        makeFlatVector<int32_t>(
            4, [](vector_size_t row) { return row % 2; }, nullEvery(5), DATE()),
        makeFlatVector<Timestamp>(
            4,
            [](vector_size_t row) {
              return Timestamp{row % 2, 0};
            },
            nullEvery(5))};

    const auto vector = makeRowVector(data);

    const auto blocksPid0 = takeRows({vector}, {{1, 3}});
    const auto blocksPid1 = takeRows({vector}, {{0, 2}});

    // Add partition id as the first column.
    data.insert(data.begin(), makeFlatVector<int32_t>({1, 2, 1, 2}));
    const auto input = makeRowVector(data);

    testShuffleRoundTrip(*shuffleWriter, {input}, 2, {blocksPid0, blocksPid1});
  }

  // Variable-length input.
  {
    auto shuffleWriter = createShuffleWriter(2);

    std::vector<VectorPtr> data = {
        makeFlatVector<StringView>({"nn", "", "fr", "juiu"}),
        makeNullableFlatVector<int8_t>({1, 2, 3, std::nullopt}),
        makeNullableFlatVector<StringView>({std::nullopt, "de", "10 I'm not inline string", "de"})};

    const auto vector = makeRowVector(data);

    const auto blocksPid0 = takeRows({vector}, {{0, 1, 3}});
    const auto blocksPid1 = takeRows({vector}, {{2}});

    // Add partition id as the first column.
    data.insert(data.begin(), makeFlatVector<int32_t>({2, 2, 1, 2}));
    const auto input = makeRowVector(data);

    testShuffleRoundTrip(*shuffleWriter, {input}, 2, {blocksPid0, blocksPid1});
  }
}

TEST_P(HashPartitioningShuffleWriterTest, hashPart1VectorComplexType) {
  auto shuffleWriter = createShuffleWriter(2);
  auto children = childrenComplex_;
  children.insert((children.begin()), makeFlatVector<int32_t>({1, 2}));
  auto vector = makeRowVector(children);
  auto firstBlock = takeRows({inputVectorComplex_}, {{1}});
  auto secondBlock = takeRows({inputVectorComplex_}, {{0}});

  testShuffleRoundTrip(*shuffleWriter, {vector}, 2, {firstBlock, secondBlock});
}

TEST_P(HashPartitioningShuffleWriterTest, hashPart3Vectors) {
  auto shuffleWriter = createShuffleWriter(2);

  auto blockPid2 = takeRows({inputVector1_, inputVector2_, inputVector1_}, {{1, 2, 3, 4, 8}, {0, 1}, {1, 2, 3, 4, 8}});
  auto blockPid1 = takeRows({inputVector1_, inputVector1_}, {{0, 5, 6, 7, 9}, {0, 5, 6, 7, 9}});

  testShuffleRoundTrip(
      *shuffleWriter, {hashInputVector1_, hashInputVector2_, hashInputVector1_}, 2, {blockPid2, blockPid1});
}

TEST_P(HashPartitioningShuffleWriterTest, rssCompressTime) {
  const auto& params = GetParam();
  if (params.shuffleWriterType != ShuffleWriterType::kHashShuffle ||
      params.partitionWriterType != PartitionWriterType::kRss ||
      params.compressionType == arrow::Compression::UNCOMPRESSED) {
    GTEST_SKIP() << "Only checks the hash shuffle writer with the RSS partition writer and a codec.";
  }
  auto shuffleWriter = createShuffleWriter(2);
  for (int i = 0; i < 8; ++i) {
    ASSERT_NOT_OK(splitRowVector(*shuffleWriter, hashInputVector1_));
  }
  ASSERT_NOT_OK(shuffleWriter->stop());
  // RSS evictions compress every block, so the compression time must be reported.
  EXPECT_GT(shuffleWriter->totalCompressTime(), 0);
}

TEST_P(HashPartitioningShuffleWriterTest, hashLargeVectors) {
  const int32_t expectedMaxBatchSize = 8;
  auto shuffleWriter = createShuffleWriter(2);

  // calculate maxBatchSize_
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, hashInputVector1_));
  if (GetParam().shuffleWriterType == ShuffleWriterType::kHashShuffle) {
    VELOX_CHECK_EQ(shuffleWriter->maxBatchSize(), expectedMaxBatchSize);
  }

  auto blockPid2 = takeRows({inputVector1_, inputVector2_, inputVector1_}, {{1, 2, 3, 4, 8}, {}, {1, 2, 3, 4, 8}});
  auto blockPid1 = takeRows({inputVector1_, inputVector1_}, {{0, 5, 6, 7, 9}, {0, 5, 6, 7, 9}});

  VELOX_CHECK(hashInputVector1_->size() > expectedMaxBatchSize);
  testShuffleRoundTrip(*shuffleWriter, {hashInputVector2_, hashInputVector1_}, 2, {blockPid2, blockPid1});
}

TEST_P(RangePartitioningShuffleWriterTest, range) {
  auto shuffleWriter = createShuffleWriter(2);

  auto blockPid1 = takeRows({inputVector1_, inputVector2_, inputVector1_}, {{0, 2, 4, 6, 8}, {0}, {0, 2, 4, 6, 8}});
  auto blockPid2 = takeRows({inputVector1_, inputVector2_, inputVector1_}, {{1, 3, 5, 7, 9}, {1}, {1, 3, 5, 7, 9}});

  testShuffleRoundTrip(
      *shuffleWriter, {compositeBatch1_, compositeBatch2_, compositeBatch1_}, 2, {blockPid1, blockPid2});
}

TEST_P(RoundRobinPartitioningShuffleWriterTest, roundRobin) {
  auto shuffleWriter = createShuffleWriter(2);

  auto blockPid1 = takeRows({inputVector1_, inputVector2_, inputVector1_}, {{0, 2, 4, 6, 8}, {0}, {0, 2, 4, 6, 8}});
  auto blockPid2 = takeRows({inputVector1_, inputVector2_, inputVector1_}, {{1, 3, 5, 7, 9}, {1}, {1, 3, 5, 7, 9}});

  testShuffleRoundTrip(*shuffleWriter, {inputVector1_, inputVector2_, inputVector1_}, 2, {blockPid1, blockPid2});
}

TEST_P(RoundRobinPartitioningShuffleWriterTest, preAllocForceRealloc) {
  if (GetParam().shuffleWriterType != ShuffleWriterType::kHashShuffle) {
    return;
  }

  auto shuffleWriterOptions = std::make_shared<HashShuffleWriterOptions>();
  shuffleWriterOptions->splitBufferSize = 4096;
  shuffleWriterOptions->splitBufferReallocThreshold = 0; // Force re-alloc on buffer size changed.
  auto shuffleWriter = createShuffleWriter(2, shuffleWriterOptions);

  // First spilt no null.
  auto inputNoNull = inputVectorNoNull_;
  // Second split has null. Continue filling current partition buffers.
  auto inputHasNull = inputVectorIntHasNull_;

  // Split first input no null.
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputNoNull));
  // Split second input, continue filling but update null.
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputHasNull));

  // Split first input again.
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputNoNull));
  // Check when buffer is full, evict current buffers and reuse.
  auto cachedPayloadSize = shuffleWriter->cachedPayloadSize();
  auto partitionBufferBeforeEvict = shuffleWriter->partitionBufferSize();
  int64_t evicted;
  ASSERT_NOT_OK(shuffleWriter->reclaimFixedSize(cachedPayloadSize, &evicted));
  // Check only cached data being spilled.
  ASSERT_EQ(evicted, cachedPayloadSize);
  VELOX_CHECK_EQ(shuffleWriter->partitionBufferSize(), partitionBufferBeforeEvict);

  // Split more data with null. New buffer size is larger.
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector1_));

  // Split more data with null. New buffer size is smaller.
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector2_));

  // Split more data with null. New buffer size is larger and current data is preserved.
  // Evict cached data first.
  ASSERT_NOT_OK(shuffleWriter->reclaimFixedSize(shuffleWriter->cachedPayloadSize(), &evicted));
  // Set a large buffer size.
  shuffleWriter->setPartitionBufferSize(100);
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector1_));
  // No data got evicted so the cached size is 0.
  ASSERT_EQ(shuffleWriter->cachedPayloadSize(), 0);

  ASSERT_NOT_OK(shuffleWriter->stop());
}

TEST_P(RoundRobinPartitioningShuffleWriterTest, preAllocForceReuse) {
  if (GetParam().shuffleWriterType != ShuffleWriterType::kHashShuffle) {
    return;
  }
  auto shuffleWriterOptions = std::make_shared<HashShuffleWriterOptions>();
  shuffleWriterOptions->splitBufferSize = 4096;
  shuffleWriterOptions->splitBufferReallocThreshold = 1; // Force reuse on buffer size changed.
  auto shuffleWriter = createShuffleWriter(2, shuffleWriterOptions);

  // First spilt no null.
  auto inputNoNull = inputVectorNoNull_;
  // Second split has null int, null string and non-null string,
  auto inputFixedWidthHasNull = inputVector1_;
  // Third split has null string.
  auto inputStringHasNull = inputVectorStringHasNull_;

  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputNoNull));
  // Split more data with null. Already filled + to be filled > buffer size, Buffer is resized larger.
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputFixedWidthHasNull));
  // Split more data with null. Already filled + to be filled > buffer size, newSize is smaller so buffer is not
  // resized.
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputStringHasNull));

  ASSERT_NOT_OK(shuffleWriter->stop());
}

TEST_P(RoundRobinPartitioningShuffleWriterTest, spillVerifyResult) {
  if (GetParam().shuffleWriterType != ShuffleWriterType::kHashShuffle) {
    return;
  }

  auto shuffleWriter = createShuffleWriter(2);

  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector1_));

  // Clear buffers and evict payloads and cache.
  for (auto pid : {0, 1}) {
    ASSERT_NOT_OK(shuffleWriter->evictPartitionBuffers(pid, true));
  }

  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector1_));

  // Evict all payloads and spill.
  int64_t evicted;
  auto cachedPayloadSize = shuffleWriter->cachedPayloadSize();
  auto partitionBufferSize = shuffleWriter->partitionBufferSize();
  ASSERT_NOT_OK(shuffleWriter->reclaimFixedSize(cachedPayloadSize + partitionBufferSize, &evicted));

  ASSERT_EQ(evicted, cachedPayloadSize + partitionBufferSize);

  // No more cached payloads after spill.
  ASSERT_EQ(shuffleWriter->cachedPayloadSize(), 0);
  ASSERT_EQ(shuffleWriter->partitionBufferSize(), 0);

  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector1_));

  auto blockPid1 =
      takeRows({inputVector1_, inputVector1_, inputVector1_}, {{0, 2, 4, 6, 8}, {0, 2, 4, 6, 8}, {0, 2, 4, 6, 8}});
  auto blockPid2 =
      takeRows({inputVector1_, inputVector1_, inputVector1_}, {{1, 3, 5, 7, 9}, {1, 3, 5, 7, 9}, {1, 3, 5, 7, 9}});

  // Stop and verify.
  shuffleWriteReadMultiBlocks(*shuffleWriter, 2, {blockPid1, blockPid2});
}

TEST_P(RoundRobinPartitioningShuffleWriterTest, sortMaxRows) {
  if (GetParam().shuffleWriterType != ShuffleWriterType::kSortShuffle) {
    return;
  }
  auto shuffleWriter = createShuffleWriter(2);

  // Set memLimit to 0 to force allocate a new buffer for each row.
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector1_, 0));

  auto blockPid1 = takeRows({inputVector1_}, {{0, 2, 4, 6, 8}});
  auto blockPid2 = takeRows({inputVector1_}, {{1, 3, 5, 7, 9}});
  shuffleWriteReadMultiBlocks(*shuffleWriter, 2, {blockPid1, blockPid2});
}

TEST_P(RoundRobinPartitioningShuffleWriterTest, sortSpill) {
  if (GetParam().shuffleWriterType != ShuffleWriterType::kSortShuffle) {
    return;
  }
  auto shuffleWriter = createShuffleWriter(2);

  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector1_, 0));
  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector1_, 0));

  int64_t evicted;
  ASSERT_NOT_OK(shuffleWriter->reclaimFixedSize(1024, &evicted));

  ASSERT_NOT_OK(splitRowVector(*shuffleWriter, inputVector1_, 0));

  auto blockPid1 =
      takeRows({inputVector1_, inputVector1_, inputVector1_}, {{0, 2, 4, 6, 8}, {0, 2, 4, 6, 8}, {0, 2, 4, 6, 8}});
  auto blockPid2 =
      takeRows({inputVector1_, inputVector1_, inputVector1_}, {{1, 3, 5, 7, 9}, {1, 3, 5, 7, 9}, {1, 3, 5, 7, 9}});

  // Stop and verify.
  shuffleWriteReadMultiBlocks(*shuffleWriter, 2, {blockPid1, blockPid2});
}

INSTANTIATE_TEST_SUITE_P(
    SinglePartitioningShuffleWriterGroup,
    SinglePartitioningShuffleWriterTest,
    ::testing::ValuesIn(getTestParams()));

INSTANTIATE_TEST_SUITE_P(
    RoundRobinPartitioningShuffleWriterGroup,
    RoundRobinPartitioningShuffleWriterTest,
    ::testing::ValuesIn(getTestParams()));

INSTANTIATE_TEST_SUITE_P(
    HashPartitioningShuffleWriterGroup,
    HashPartitioningShuffleWriterTest,
    ::testing::ValuesIn(getTestParams()));

INSTANTIATE_TEST_SUITE_P(
    RangePartitioningShuffleWriterGroup,
    RangePartitioningShuffleWriterTest,
    ::testing::ValuesIn(getTestParams()));

} // namespace gluten

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  ::testing::AddGlobalTestEnvironment(new gluten::VeloxShuffleWriterTestEnvironment);
  return RUN_ALL_TESTS();
}
