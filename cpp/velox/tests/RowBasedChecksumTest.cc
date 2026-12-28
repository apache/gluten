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

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <numeric>
#include <random>
#include <unordered_map>

#include "shuffle/ColumnarRowHasher.h"
#include "shuffle/VeloxHashShuffleWriter.h"
#include "tests/VeloxShuffleWriterTestBase.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"

using namespace facebook::velox;
using namespace facebook::velox::test;

namespace gluten {

namespace {
class DiscardingRssClient : public RssClient {
 public:
  int32_t pushPartitionData(int32_t /*partitionId*/, const char* /*bytes*/, int64_t size) override {
    return size;
  }

  void stop() override {}
};
} // namespace

class RowBasedChecksumTest : public VeloxShuffleWriterTestBase, public testing::Test {
 protected:
  static void SetUpTestSuite() {
    setUpVeloxBackend();
  }

  static void TearDownTestSuite() {
    tearDownVeloxBackend();
  }

  // Writes the batches, whose first column is the partition id unless the partitioning is round robin,
  // with the hash shuffle writer and returns its row-based checksums. Sets `maxBatchSize`, when given, to
  // the writer's limit after the last batch: a larger batch is split into slices.
  std::vector<int64_t> checksums(
      uint32_t numPartitions,
      const std::vector<RowVectorPtr>& batches,
      Partitioning partitioning = Partitioning::kHash,
      int32_t splitBufferSize = kDefaultShuffleWriterBufferSize,
      int32_t* maxBatchSize = nullptr) {
    auto options = std::make_shared<HashShuffleWriterOptions>();
    options->partitioning = partitioning;
    options->splitBufferSize = splitBufferSize;
    options->rowBasedChecksumEnabled = true;
    auto partitionWriter = std::make_shared<RssPartitionWriter>(
        numPartitions,
        nullptr,
        getDefaultMemoryManager(),
        std::make_shared<RssPartitionWriterOptions>(),
        std::make_shared<DiscardingRssClient>());
    GLUTEN_ASSIGN_OR_THROW(
        auto writer,
        VeloxHashShuffleWriter::create(numPartitions, partitionWriter, options, getDefaultMemoryManager()));
    for (const auto& batch : batches) {
      auto status = writer->write(std::make_shared<VeloxColumnarBatch>(batch), ShuffleWriter::kMinMemLimit);
      EXPECT_TRUE(status.ok()) << status.ToString();
    }
    if (maxBatchSize != nullptr) {
      *maxBatchSize = writer->maxBatchSize();
    }
    auto status = writer->stop();
    EXPECT_TRUE(status.ok()) << status.ToString();
    auto result = writer->rowBasedChecksums();
    // Throws, so a test that indexes the result fails instead of crashing.
    VELOX_CHECK_EQ(result.size(), numPartitions);
    return result;
  }

  using Longs = std::vector<std::optional<int64_t>>;
  using Strings = std::vector<std::optional<StringView>>;
  using Entries = std::vector<std::pair<int32_t, std::optional<StringView>>>;

  ArrayVectorPtr longArrays(const std::vector<std::optional<Longs>>& arrays) {
    return makeNullableArrayVector<int64_t>(arrays);
  }

  ArrayVectorPtr stringArrays(const std::vector<std::optional<Strings>>& arrays) {
    return makeNullableArrayVector<StringView>(arrays);
  }

  MapVectorPtr stringMaps(const std::vector<std::optional<Entries>>& maps) {
    return makeNullableMapVector<int32_t, StringView>(maps);
  }

  static std::vector<uint64_t> hashes(const RowVector& rows) {
    std::vector<uint64_t> result;
    ColumnarRowHasher().hashRows(rows, result);
    return result;
  }

  static std::vector<uint64_t> hashes(const RowVectorPtr& rows) {
    return hashes(*rows);
  }

  static uint64_t hashOf(const VectorPtr& column, vector_size_t row = 0) {
    return hashes(std::make_shared<RowVector>(
        column->pool(), ROW({"c0"}, {column->type()}), nullptr, column->size(), std::vector<VectorPtr>{column}))[row];
  }

  // The same values as `vector` behind a dictionary whose base holds them at odd positions and `junk`'s
  // values at even positions.
  VectorPtr dictionaryOverJunk(const VectorPtr& vector, const VectorPtr& junk) {
    const auto size = vector->size();
    auto base = BaseVector::create(vector->type(), 2 * size, pool());
    for (vector_size_t i = 0; i < size; ++i) {
      base->copy(junk.get(), 2 * i, i % junk->size(), 1);
      base->copy(vector.get(), 2 * i + 1, i, 1);
    }
    return wrapInDictionary(makeIndices(size, [](auto i) { return 2 * i + 1; }), size, base);
  }

  // One column of each supported kind, with nulls, 4 rows.
  std::vector<VectorPtr> allKindsColumns() {
    return {
        makeNullableFlatVector<bool>({true, std::nullopt, false, true}),
        makeNullableFlatVector<int8_t>({1, -1, std::nullopt, 4}),
        makeNullableFlatVector<int16_t>({std::nullopt, 2, -3, 4}),
        makeNullableFlatVector<int32_t>({1, 2, 3, std::nullopt}),
        makeNullableFlatVector<int64_t>({10, std::nullopt, 30, 40}),
        makeNullableFlatVector<int64_t>({12345, 2, std::nullopt, -1}, DECIMAL(10, 2)),
        makeNullableFlatVector<int128_t>({HugeInt::build(1, 2), std::nullopt, -3, 4}, DECIMAL(30, 3)),
        makeNullableFlatVector<float>({1.5f, std::nullopt, -0.0f, 3.25f}),
        makeNullableFlatVector<double>({std::nullopt, 2.5, -1e300, 0.1}),
        makeNullableFlatVector<int32_t>({18000, 1, std::nullopt, -5}, DATE()),
        makeNullableFlatVector<Timestamp>({Timestamp(1, 2), std::nullopt, Timestamp(-3, 999), Timestamp(0, 0)}),
        makeNullableFlatVector<StringView>({"a", "a string that is not inlined", std::nullopt, ""}),
        makeNullableFlatVector<StringView>({std::nullopt, "b", "binary value that is not inlined", ""}, VARBINARY()),
        longArrays({Longs{1, std::nullopt, 3}, std::nullopt, Longs{}, Longs{4}}),
        stringMaps(
            {Entries{{1, "x"}, {2, std::nullopt}},
             Entries{},
             std::nullopt,
             Entries{{3, "a string that is not inlined"}}}),
        makeRowVector(
            {makeNullableFlatVector<int64_t>({1, std::nullopt, 3, 4}),
             stringArrays({Strings{"p", std::nullopt}, Strings{}, Strings{"q"}, std::nullopt})},
            [](auto row) { return row == 3; }),
    };
  }

  // Six rows in two partitions; the first column is the partition id.
  RowVectorPtr sixRows() {
    return makeRowVector({
        makeFlatVector<int32_t>({0, 1, 0, 1, 0, 1}),
        makeFlatVector<int64_t>({1, 2, 3, 4, 5, 6}),
        makeNullableFlatVector<StringView>({"a", std::nullopt, "c", "a string that is not inlined", "e", "f"}),
        longArrays({Longs{1}, Longs{2, std::nullopt}, std::nullopt, Longs{}, Longs{5}, Longs{6, 7}}),
    });
  }
};

TEST_F(RowBasedChecksumTest, hashDoesNotDependOnEncoding) {
  auto columns = allKindsColumns();
  auto flat = makeRowVector(columns);
  auto expected = hashes(flat);

  // Dictionary over a base whose other rows hold different values.
  std::vector<VectorPtr> dictionary;
  for (const auto& column : columns) {
    auto reversed = wrapInDictionary(makeIndicesInReverse(column->size()), column->size(), column);
    dictionary.push_back(dictionaryOverJunk(column, reversed));
  }
  EXPECT_EQ(expected, hashes(makeRowVector(dictionary)));

  // Constant columns: every row hashes as the wrapped row.
  for (vector_size_t row = 0; row < flat->size(); ++row) {
    std::vector<VectorPtr> constant;
    for (const auto& column : columns) {
      constant.push_back(BaseVector::wrapInConstant(3, row, column));
    }
    EXPECT_EQ(std::vector<uint64_t>(3, expected[row]), hashes(makeRowVector(constant))) << "row " << row;
  }
}

TEST_F(RowBasedChecksumTest, hashDoesNotReadBytesUnderNulls) {
  // Top-level fixed-width and string values under a null.
  auto longs = makeNullableFlatVector<int64_t>({1, std::nullopt});
  auto longsGarbage = makeNullableFlatVector<int64_t>({1, std::nullopt});
  longsGarbage->mutableRawValues()[1] = 999;
  EXPECT_EQ(hashOf(longs, 1), hashOf(longsGarbage, 1));

  auto strings = makeNullableFlatVector<StringView>({"a", std::nullopt});
  auto stringsGarbage = makeNullableFlatVector<StringView>({"a", std::nullopt});
  stringsGarbage->mutableRawValues()[1] = StringView("garbage");
  EXPECT_EQ(hashOf(strings, 1), hashOf(stringsGarbage, 1));

  // An array element under a null.
  auto array = longArrays({Longs{1, std::nullopt, 3}});
  auto arrayGarbage = longArrays({Longs{1, std::nullopt, 3}});
  arrayGarbage->elements()->asFlatVector<int64_t>()->mutableRawValues()[1] = 77;
  EXPECT_EQ(hashOf(array), hashOf(arrayGarbage));

  // A map value under a null.
  auto map = makeMapVector<int32_t, int64_t>({{{1, 10}, {2, std::nullopt}}});
  auto mapGarbage = makeMapVector<int32_t, int64_t>({{{1, 10}, {2, std::nullopt}}});
  mapGarbage->mapValues()->asFlatVector<int64_t>()->mutableRawValues()[1] = 88;
  EXPECT_EQ(hashOf(map), hashOf(mapGarbage));

  // A struct field under a null, and the fields of a null struct.
  auto structField = makeRowVector({makeNullableFlatVector<int64_t>({std::nullopt})});
  auto structFieldGarbage = makeRowVector({makeNullableFlatVector<int64_t>({std::nullopt})});
  structFieldGarbage->childAt(0)->asFlatVector<int64_t>()->mutableRawValues()[0] = 5;
  EXPECT_EQ(hashOf(structField), hashOf(structFieldGarbage));
  auto nullStruct = makeRowVector({makeFlatVector<int64_t>({1, 2})}, [](auto row) { return row == 1; });
  auto nullStructGarbage = makeRowVector({makeFlatVector<int64_t>({1, 3})}, [](auto row) { return row == 1; });
  EXPECT_EQ(hashOf(nullStruct, 1), hashOf(nullStructGarbage, 1));

  // The offset and size of a null array.
  auto nullArray = longArrays({Longs{1, 2}, std::nullopt});
  auto nullArrayGarbage = longArrays({Longs{1, 2}, std::nullopt});
  nullArrayGarbage->setOffsetAndSize(1, 0, 2);
  EXPECT_EQ(hashOf(nullArray, 1), hashOf(nullArrayGarbage, 1));
}

TEST_F(RowBasedChecksumTest, hashSeesEveryContentChange) {
  auto rowHash = [&](const std::vector<VectorPtr>& columns) { return hashes(makeRowVector(columns))[0]; };
  auto nan1 = std::numeric_limits<double>::quiet_NaN();
  auto nan2 = std::bit_cast<double>(std::bit_cast<uint64_t>(nan1) | 1);

  // A null and a value.
  EXPECT_NE(hashOf(makeNullableFlatVector<int64_t>({std::nullopt})), hashOf(makeFlatVector<int64_t>({0})));
  EXPECT_NE(hashOf(makeNullableFlatVector<StringView>({std::nullopt})), hashOf(makeFlatVector<StringView>({""})));
  EXPECT_NE(
      hashOf(longArrays({std::nullopt})),
      hashOf(makeArrayVector({0}, makeFlatVector<int64_t>(std::vector<int64_t>{}))));
  // Exact floating-point bits.
  EXPECT_NE(hashOf(makeFlatVector<double>({0.0})), hashOf(makeFlatVector<double>({-0.0})));
  EXPECT_NE(hashOf(makeFlatVector<double>({nan1})), hashOf(makeFlatVector<double>({nan2})));
  EXPECT_NE(hashOf(makeFlatVector<float>({0.0f})), hashOf(makeFlatVector<float>({-0.0f})));
  // Column order, and a null moving to another column.
  EXPECT_NE(
      rowHash({makeFlatVector<int64_t>({1}), makeFlatVector<int64_t>({2})}),
      rowHash({makeFlatVector<int64_t>({2}), makeFlatVector<int64_t>({1})}));
  EXPECT_NE(
      rowHash({makeNullableFlatVector<int64_t>({std::nullopt}), makeFlatVector<int64_t>({5})}),
      rowHash({makeFlatVector<int64_t>({5}), makeNullableFlatVector<int64_t>({std::nullopt})}));
  // Array boundaries and map entries.
  EXPECT_NE(
      rowHash({makeArrayVector<int64_t>({{1, 2}}), makeArrayVector<int64_t>({{3}})}),
      rowHash({makeArrayVector<int64_t>({{1}}), makeArrayVector<int64_t>({{2, 3}})}));
  EXPECT_NE(hashOf(makeMapVector<int64_t, int64_t>({{{1, 2}}})), hashOf(makeMapVector<int64_t, int64_t>({{{2, 1}}})));
  // Parts of wide values; a timestamp counts to the nanosecond, as the writer keeps it.
  EXPECT_NE(
      hashOf(makeFlatVector<Timestamp>({Timestamp(1, 2000)})), hashOf(makeFlatVector<Timestamp>({Timestamp(1, 3000)})));
  EXPECT_NE(
      hashOf(makeFlatVector<Timestamp>({Timestamp(1, 2000)})), hashOf(makeFlatVector<Timestamp>({Timestamp(1, 2001)})));
  EXPECT_NE(hashOf(makeFlatVector<Timestamp>({Timestamp(1, 0)})), hashOf(makeFlatVector<Timestamp>({Timestamp(2, 0)})));
  EXPECT_NE(
      hashOf(makeFlatVector<int128_t>({HugeInt::build(1, 5)}, DECIMAL(30, 0))),
      hashOf(makeFlatVector<int128_t>({HugeInt::build(2, 5)}, DECIMAL(30, 0))));
  EXPECT_NE(
      hashOf(makeFlatVector<int128_t>({HugeInt::build(1, 5)}, DECIMAL(30, 0))),
      hashOf(makeFlatVector<int128_t>({HugeInt::build(1, 6)}, DECIMAL(30, 0))));
  // Bytes after an embedded NUL, in strings and in binary values.
  EXPECT_NE(
      hashOf(makeFlatVector<StringView>({StringView("a\0b", 3)})),
      hashOf(makeFlatVector<StringView>({StringView("a", 1)})));
  EXPECT_NE(
      hashOf(makeFlatVector<StringView>({StringView("a\0b", 3)}, VARBINARY())),
      hashOf(makeFlatVector<StringView>({StringView("a\0c", 3)}, VARBINARY())));
  // A column of only nulls (type UNKNOWN) still counts, alone and as array elements.
  EXPECT_NE(
      rowHash({makeFlatVector<int64_t>({5})}),
      rowHash({makeFlatVector<int64_t>({5}), BaseVector::createNullConstant(UNKNOWN(), 1, pool())}));
  EXPECT_NE(
      hashOf(makeArrayVector({0}, BaseVector::createNullConstant(UNKNOWN(), 1, pool()))),
      hashOf(makeArrayVector({0}, BaseVector::createNullConstant(UNKNOWN(), 2, pool()))));
  // A null struct and a struct whose only field is null, alone and inside an array.
  auto nullStruct = makeRowVector({makeNullableFlatVector<int64_t>({7})}, [](auto) { return true; });
  auto structOfNull = makeRowVector({makeNullableFlatVector<int64_t>({std::nullopt})});
  EXPECT_NE(hashOf(nullStruct), hashOf(structOfNull));
  EXPECT_NE(hashOf(makeArrayVector({0}, nullStruct)), hashOf(makeArrayVector({0}, structOfNull)));
}

// A value of type UNKNOWN is always null, and the hash writer writes no buffer for it, so its null bit
// does not count.
TEST_F(RowBasedChecksumTest, unknownValueHashesAsNullWhateverItsNullBit) {
  auto null = BaseVector::create(UNKNOWN(), 1, pool());
  auto clearedNullBit = BaseVector::create(UNKNOWN(), 1, pool());
  clearedNullBit->setNull(0, false);
  ASSERT_FALSE(clearedNullBit->isNullAt(0));
  EXPECT_EQ(hashOf(null), hashOf(clearedNullBit));
  EXPECT_EQ(hashOf(makeArrayVector({0}, null)), hashOf(makeArrayVector({0}, clearedNullBit)));
}

TEST_F(RowBasedChecksumTest, hashDoesNotDependOnSlicesOrNestedEncoding) {
  auto flat = makeRowVector(allKindsColumns());
  auto expected = hashes(flat);
  auto sliced = std::dynamic_pointer_cast<RowVector>(flat->slice(1, 2));
  EXPECT_EQ(std::vector<uint64_t>(expected.begin() + 1, expected.begin() + 3), hashes(sliced));
  auto shorterThanChildren = std::make_shared<RowVector>(pool(), flat->type(), nullptr, 2, flat->children());
  EXPECT_EQ(std::vector<uint64_t>(expected.begin(), expected.begin() + 2), hashes(shorterThanChildren));

  // Array elements behind a dictionary over junk.
  auto elements = makeNullableFlatVector<int64_t>({1, std::nullopt, 3, 4});
  auto flatArray = makeArrayVector({0, 2}, elements);
  auto junkElements = makeNullableFlatVector<int64_t>({9, 9, 9, 9});
  auto encodedElements = dictionaryOverJunk(elements, junkElements);
  auto encodedArray = makeArrayVector({0, 2}, encodedElements);
  EXPECT_EQ(hashOf(flatArray, 0), hashOf(encodedArray, 0));
  EXPECT_EQ(hashOf(flatArray, 1), hashOf(encodedArray, 1));

  // A null constant of a complex type hashes as nulls.
  for (const auto& type : std::vector<TypePtr>{ARRAY(BIGINT()), MAP(INTEGER(), VARCHAR()), ROW({"a"}, {BIGINT()})}) {
    auto nullConstant = BaseVector::createNullConstant(type, 3, pool());
    auto flatNulls = BaseVector::create(type, 3, pool());
    for (vector_size_t i = 0; i < 3; ++i) {
      flatNulls->setNull(i, true);
    }
    EXPECT_EQ(hashOf(flatNulls, 2), hashOf(nullConstant, 2)) << type->toString();
  }
}

TEST_F(RowBasedChecksumTest, flatMapHashDoesNotDependOnItsBatch) {
  // A flat map has no entry order of its own: it converts to entries in the order of the batch's
  // distinct keys, so {1: 10, 2: 20} converts to [2, 1] after a row {2: 20} and to [1, 2] alone.
  auto alone = makeFlatMapVector<int32_t, int64_t>({{{1, 10}, {2, 20}}});
  auto afterOther = makeFlatMapVector<int32_t, int64_t>({{{2, 20}}, {{1, 10}, {2, 20}}});
  auto aloneMap = alone->toMapVector();
  auto aloneKeys = aloneMap->mapKeys()->as<SimpleVector<int32_t>>();
  auto afterOtherMap = afterOther->toMapVector();
  auto afterOtherKeys = afterOtherMap->mapKeys()->as<SimpleVector<int32_t>>();
  const auto offset = afterOtherMap->offsetAt(1);
  ASSERT_EQ(1, aloneKeys->valueAt(0));
  ASSERT_EQ(2, afterOtherKeys->valueAt(offset));

  EXPECT_EQ(hashOf(alone, 0), hashOf(afterOther, 1));
  // Also as array elements.
  EXPECT_EQ(hashOf(makeArrayVector({0}, alone), 0), hashOf(makeArrayVector({0, 1}, afterOther), 1));
  // The hash still sees which value belongs to which key.
  EXPECT_NE(hashOf(alone, 0), hashOf(makeFlatMapVector<int32_t, int64_t>({{{1, 20}, {2, 10}}}), 0));
}

TEST_F(RowBasedChecksumTest, mapHashDoesNotDependOnItsEncodingOrEntryOrder) {
  // Flattening copies a flat map that is referenced elsewhere into a map, whose entries then follow the
  // batch's distinct keys: [2, 1] for {1: 10, 2: 20} after a row {2: 20}.
  auto alone = makeFlatMapVector<int32_t, int64_t>({{{1, 10}, {2, 20}}});
  auto afterOther = makeFlatMapVector<int32_t, int64_t>({{{2, 20}}, {{1, 10}, {2, 20}}});
  VectorPtr materialized = afterOther;
  BaseVector::flattenVector(materialized);
  ASSERT_EQ(VectorEncoding::Simple::MAP, materialized->encoding());
  auto materializedMap = materialized->as<MapVector>();
  ASSERT_EQ(2, materializedMap->mapKeys()->as<SimpleVector<int32_t>>()->valueAt(materializedMap->offsetAt(1)));

  const auto expected = hashOf(alone, 0);
  EXPECT_EQ(expected, hashOf(materialized, 1));
  EXPECT_EQ(expected, hashOf(makeMapVector<int32_t, int64_t>({{{1, 10}, {2, 20}}}), 0));
  EXPECT_EQ(expected, hashOf(makeMapVector<int32_t, int64_t>({{{2, 20}, {1, 10}}}), 0));
  // An empty map hashes the same in both encodings.
  EXPECT_EQ(hashOf(makeFlatMapVector<int32_t, int64_t>({{}}), 0), hashOf(makeMapVector<int32_t, int64_t>({{}}), 0));
  // The hash still sees which value belongs to which key.
  EXPECT_NE(expected, hashOf(makeMapVector<int32_t, int64_t>({{{1, 20}, {2, 10}}}), 0));
}

TEST_F(RowBasedChecksumTest, hashingAFlatMapCopiesNothing) {
  // An array that references one row of a large flat map: hashing it must not copy the whole flat map.
  std::vector<std::vector<std::pair<int32_t, std::optional<int64_t>>>> maps(10'000);
  for (int32_t i = 0; i < maps.size(); ++i) {
    maps[i] = {{i % 7, i}, {7 + i % 3, std::nullopt}};
  }
  auto flatMap = makeFlatMapVector<int32_t, int64_t>(maps);
  auto rows = makeRowVector({makeArrayVector({5, 6}, flatMap)->slice(0, 1)});

  const auto allocsBefore = pool()->stats().numAllocs;
  const auto hash = hashes(rows)[0];
  EXPECT_EQ(allocsBefore, pool()->stats().numAllocs);
  EXPECT_EQ(hash, hashOf(makeArrayVector({0}, makeMapVector<int32_t, int64_t>({{{5, 5}, {9, std::nullopt}}})), 0));
}

TEST_F(RowBasedChecksumTest, rowsWithAnAllValidNullBufferHashAsRows) {
  auto rows = makeRowVector({makeFlatVector<int64_t>({1, 2})});
  auto expected = hashes(rows);
  rows->mutableNulls(rows->size());
  ASSERT_TRUE(rows->mayHaveNulls());
  EXPECT_EQ(expected, hashes(rows));
}

TEST_F(RowBasedChecksumTest, partitionChecksumIsXorOfRotatedSum) {
  EXPECT_EQ(5, VeloxShuffleWriter::combineRowBasedChecksum(5, 0));
  EXPECT_EQ(int64_t{1} << 27, VeloxShuffleWriter::combineRowBasedChecksum(0, 1));
  // The SUM rotates left by 27 bits, so its top bits come back at the bottom.
  EXPECT_EQ(5, VeloxShuffleWriter::combineRowBasedChecksum(13, uint64_t{1} << 40));
}

TEST_F(RowBasedChecksumTest, writerChecksumIgnoresRowOrderBatchesAndEncoding) {
  // The same rows in another order and in two batches, one of them dictionary encoded.
  auto reordered1 = makeRowVector({
      makeFlatVector<int32_t>({1, 0, 1}),
      makeFlatVector<int64_t>({6, 5, 4}),
      makeNullableFlatVector<StringView>({"f", "e", "a string that is not inlined"}),
      longArrays({Longs{6, 7}, Longs{5}, Longs{}}),
  });
  auto reordered2 = makeRowVector({
      makeFlatVector<int32_t>({0, 1, 0}),
      makeFlatVector<int64_t>({3, 2, 1}),
      makeNullableFlatVector<StringView>({"c", std::nullopt, "a"}),
      longArrays({std::nullopt, Longs{2, std::nullopt}, Longs{1}}),
  });
  std::vector<VectorPtr> encoded2;
  for (const auto& column : reordered2->children()) {
    encoded2.push_back(dictionaryOverJunk(column, column));
  }
  auto expected = checksums(2, {sixRows()});
  ASSERT_EQ(2, expected.size());
  EXPECT_NE(0, expected[0]);
  EXPECT_NE(0, expected[1]);
  EXPECT_EQ(expected, checksums(2, {reordered1, makeRowVector(encoded2)}));
}

TEST_F(RowBasedChecksumTest, writerChecksumChangesOnlyWithThePartitionContent) {
  // A changed value in partition 1.
  auto changed = sixRows();
  changed->childAt(1)->asFlatVector<int64_t>()->set(5, 7);
  // Two rows of partition 0 swap their strings: the same values per column, in other rows.
  auto swapped = sixRows();
  auto* strings = swapped->childAt(2)->asFlatVector<StringView>();
  strings->set(0, "c");
  strings->set(2, "a");
  // A row of partition 0 three times: its XOR is that of the row once, so only the SUM tells them apart.
  auto once = makeRowVector({makeFlatVector<int32_t>({0, 1}), makeFlatVector<int64_t>({5, 6})});
  auto thrice = makeRowVector({makeFlatVector<int32_t>({0, 0, 0, 1}), makeFlatVector<int64_t>({5, 5, 5, 6})});

  auto expected = checksums(2, {sixRows()});
  auto changedChecksums = checksums(2, {changed});
  EXPECT_EQ(expected[0], changedChecksums[0]);
  EXPECT_NE(expected[1], changedChecksums[1]);

  auto swappedChecksums = checksums(2, {swapped});
  EXPECT_NE(expected[0], swappedChecksums[0]);
  EXPECT_EQ(expected[1], swappedChecksums[1]);

  auto onceChecksums = checksums(2, {once});
  auto thriceChecksums = checksums(2, {thrice});
  EXPECT_NE(onceChecksums[0], thriceChecksums[0]);
  EXPECT_EQ(onceChecksums[1], thriceChecksums[1]);
}

// The writer flattens its input, which copies a flat map referenced elsewhere into a map whose entries
// follow the batch's distinct keys, and keeps a flat map referenced only by the batch.
TEST_F(RowBasedChecksumTest, writerChecksumIgnoresHowAFlatMapIsBatchedOrMaterialized) {
  // Partition 0 holds {1: 10, 2: 20} and partition 1 holds {2: 20}, in one batch whose flat map the
  // test still references.
  auto shared = makeFlatMapVector<int32_t, int64_t>({{{2, 20}}, {{1, 10}, {2, 20}}});
  auto oneBatch = checksums(2, {makeRowVector({makeFlatVector<int32_t>({1, 0}), shared})});
  // The same rows in two batches: a flat map referenced only by its batch, and a map.
  auto twoBatches = checksums(
      2,
      {makeRowVector({makeFlatVector<int32_t>({0}), makeFlatMapVector<int32_t, int64_t>({{{1, 10}, {2, 20}}})}),
       makeRowVector({makeFlatVector<int32_t>({1}), makeMapVector<int32_t, int64_t>({{{2, 20}}})})});
  EXPECT_EQ(oneBatch, twoBatches);
}

// The values under a null array element, a null map value or a null struct field are not part of the
// row, and can differ between two runs of the same map task.
TEST_F(RowBasedChecksumTest, writerChecksumIgnoresValuesUnderNullElements) {
  auto rowsWithJunk = [&](int64_t junk) {
    auto array = longArrays({Longs{1, std::nullopt, 3}, Longs{4}});
    array->elements()->asFlatVector<int64_t>()->mutableRawValues()[1] = junk;
    auto map = makeMapVector<int32_t, int64_t>({{{1, std::nullopt}}, {{2, 5}}});
    map->mapValues()->asFlatVector<int64_t>()->mutableRawValues()[0] = junk;
    auto field = makeNullableFlatVector<int64_t>({std::nullopt, 6});
    field->mutableRawValues()[0] = junk;
    return makeRowVector({makeFlatVector<int32_t>({0, 1}), array, map, makeRowVector({field})});
  };
  EXPECT_EQ(checksums(2, {rowsWithJunk(11)}), checksums(2, {rowsWithJunk(22)}));
}

// Range partitioning keeps the batch's top-level null buffer when it drops the partition id column, so
// the hasher sees it.
TEST_F(RowBasedChecksumTest, writerChecksumIgnoresAnAllValidNullBuffer) {
  auto withNullBuffer = sixRows();
  withNullBuffer->mutableNulls(withNullBuffer->size());
  ASSERT_TRUE(withNullBuffer->nulls() != nullptr);
  EXPECT_EQ(checksums(2, {sixRows()}, Partitioning::kRange), checksums(2, {withNullBuffer}, Partitioning::kRange));
}

// Round robin reads no partition id column: rows go to partitions 0, 1, 0, ... in order, across batches.
TEST_F(RowBasedChecksumTest, writerChecksumFollowsTheRoundRobinAssignment) {
  // sixRows() assigns its rows to partitions 0, 1, 0, 1, 0, 1, as round robin does.
  auto expected = checksums(2, {sixRows()});
  auto withoutPid = [&](vector_size_t offset, vector_size_t length) {
    auto rows = std::dynamic_pointer_cast<RowVector>(sixRows()->slice(offset, length));
    return makeRowVector(std::vector<VectorPtr>(rows->children().begin() + 1, rows->children().end()));
  };
  EXPECT_EQ(expected, checksums(2, {withoutPid(0, 6)}, Partitioning::kRoundRobin));
  // The second batch starts at partition 1, where the first one stopped.
  EXPECT_EQ(expected, checksums(2, {withoutPid(0, 3), withoutPid(3, 3)}, Partitioning::kRoundRobin));
}

// The writer splits a batch larger than its limit into slices, and checksums each slice's rows.
TEST_F(RowBasedChecksumTest, writerChecksumIgnoresHowABatchIsSliced) {
  auto expected = checksums(2, {sixRows(), sixRows()});
  // The first batch sets the limit to one row per partition, so the second batch is sliced.
  int32_t maxBatchSize = 0;
  auto sliced = checksums(2, {sixRows(), sixRows()}, Partitioning::kHash, 1, &maxBatchSize);
  ASSERT_GT(maxBatchSize, 0);
  ASSERT_LT(maxBatchSize, sixRows()->size());
  EXPECT_EQ(expected, sliced);
}

namespace {

// The scalar types the Velox backend shuffles; the fuzzer nests them in arrays, maps and structs.
const std::vector<TypePtr>& fuzzScalarTypes() {
  static const std::vector<TypePtr> kTypes{
      BOOLEAN(),
      TINYINT(),
      SMALLINT(),
      INTEGER(),
      BIGINT(),
      REAL(),
      DOUBLE(),
      VARCHAR(),
      VARBINARY(),
      TIMESTAMP(),
      DATE(),
      DECIMAL(10, 2),
      DECIMAL(30, 5)};
  return kTypes;
}

// Random options per iteration: batch size, null ratio, string and container lengths. Timestamps are
// generated in microseconds, Spark's precision.
VectorFuzzer::Options fuzzerOptions(std::mt19937_64& rng) {
  static const std::vector<double> kNullRatios{0, 0.05, 0.3, 0.7, 1};
  VectorFuzzer::Options options;
  options.vectorSize = 1 + rng() % 200;
  options.nullRatio = kNullRatios[rng() % kNullRatios.size()];
  options.useRandomNullPattern = true;
  options.stringLength = 1 + rng() % 40;
  options.stringVariableLength = true;
  options.containerLength = 1 + rng() % 5;
  options.containerVariableLength = true;
  options.fuzzNonContiguousElements = true;
  options.complexElementsMaxSize = 2000;
  options.timestampPrecision = VectorFuzzer::Options::TimestampPrecision::kMicroSeconds;
  options.dataSpec = {true, true, true, true};
  return options;
}

template <TypeKind kind>
typename TypeTraits<kind>::NativeType junkValue(std::mt19937_64& rng) {
  using T = typename TypeTraits<kind>::NativeType;
  if constexpr (std::is_same_v<T, StringView>) {
    // At most 12 bytes, so the StringView holds them inline.
    static constexpr char kJunk[] = "junk-bytes!?";
    return StringView(kJunk, rng() % 13);
  } else if constexpr (std::is_same_v<T, Timestamp>) {
    return Timestamp(static_cast<int64_t>(rng() % 4'000'000'000) - 2'000'000'000, rng() % 1'000'000'000);
  } else if constexpr (std::is_same_v<T, int128_t>) {
    return HugeInt::build(rng(), rng());
  } else if constexpr (std::is_floating_point_v<T>) {
    using Bits = std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>;
    return std::bit_cast<T>(static_cast<Bits>(rng()));
  } else {
    return static_cast<T>(rng());
  }
}

template <TypeKind kind>
void writeJunkUnderScalarNulls(BaseVector& vector, std::mt19937_64& rng) {
  using T = typename TypeTraits<kind>::NativeType;
  auto* flat = vector.asChecked<FlatVector<T>>();
  for (vector_size_t i = 0; i < vector.size(); ++i) {
    if (!vector.isNullAt(i)) {
      continue;
    }
    if constexpr (kind == TypeKind::BOOLEAN) {
      bits::setBit(flat->template mutableRawValues<uint64_t>(), i, rng() % 2 == 1);
    } else {
      flat->mutableRawValues()[i] = junkValue<kind>(rng);
    }
  }
}

// Points each null array or map of `vector` at a random range of its elements.
void writeJunkUnderNullContainers(ArrayVectorBase& vector, vector_size_t numElements, std::mt19937_64& rng) {
  for (vector_size_t i = 0; i < vector.size(); ++i) {
    if (vector.isNullAt(i)) {
      const vector_size_t offset = numElements == 0 ? 0 : rng() % numElements;
      vector.setOffsetAndSize(i, offset, rng() % (numElements - offset + 1));
    }
  }
}

// Overwrites what lies under the nulls of a flat vector, at every level: the values under null scalars,
// the offsets and sizes of null arrays and maps, and the fields of null structs. A row hash must not
// read any of it.
void writeJunkUnderNulls(BaseVector& vector, VectorFuzzer& fuzzer, std::mt19937_64& rng) {
  switch (vector.typeKind()) {
    case TypeKind::ARRAY: {
      auto& array = *vector.asChecked<ArrayVector>();
      writeJunkUnderNullContainers(array, array.elements()->size(), rng);
      writeJunkUnderNulls(*array.elements(), fuzzer, rng);
      break;
    }
    case TypeKind::MAP: {
      auto& map = *vector.asChecked<MapVector>();
      writeJunkUnderNullContainers(map, map.mapKeys()->size(), rng);
      writeJunkUnderNulls(*map.mapKeys(), fuzzer, rng);
      writeJunkUnderNulls(*map.mapValues(), fuzzer, rng);
      break;
    }
    case TypeKind::ROW: {
      auto& row = *vector.asChecked<RowVector>();
      for (vector_size_t i = 0; i < row.size(); ++i) {
        if (!row.isNullAt(i)) {
          continue;
        }
        for (const auto& child : row.children()) {
          child->copy(fuzzer.fuzzFlat(child->type(), 1).get(), i, 0, 1);
        }
      }
      for (const auto& child : row.children()) {
        writeJunkUnderNulls(*child, fuzzer, rng);
      }
      break;
    }
    case TypeKind::UNKNOWN:
      break;
    default:
      VELOX_DYNAMIC_SCALAR_TYPE_DISPATCH(writeJunkUnderScalarNulls, vector.typeKind(), vector, rng);
  }
}

// A flat copy of `rows` at every level, with junk under its nulls.
RowVectorPtr flatCopyWithJunk(const RowVectorPtr& rows, VectorFuzzer& fuzzer, std::mt19937_64& rng) {
  auto copy = BaseVector::create<RowVector>(rows->type(), rows->size(), rows->pool());
  copy->copy(rows.get(), 0, 0, rows->size());
  writeJunkUnderNulls(*copy, fuzzer, rng);
  return copy;
}

// The first row whose hashes differ, or -1.
int64_t firstMismatch(const std::vector<uint64_t>& expected, const std::vector<uint64_t>& actual) {
  if (expected.size() != actual.size()) {
    return std::min(expected.size(), actual.size());
  }
  for (size_t i = 0; i < expected.size(); ++i) {
    if (expected[i] != actual[i]) {
      return i;
    }
  }
  return -1;
}

constexpr uint64_t kFuzzSeed = 20261218;
constexpr int32_t kFuzzIterations = 300;
constexpr int32_t kWriterFuzzIterations = 50;

// The seed of the first iteration: --gtest_random_seed when given, so a run can explore other inputs,
// otherwise a fixed seed.
uint64_t fuzzBaseSeed() {
  const auto flag = GTEST_FLAG_GET(random_seed);
  return flag != 0 ? static_cast<uint64_t>(flag) : kFuzzSeed;
}

} // namespace

// Random rows of nested types with nulls, in random encodings: a row's hash equals the hash of the same
// row in a flat copy with junk under every null, and does not depend on the batch the row is in.
TEST_F(RowBasedChecksumTest, fuzzHashDependsOnlyOnRowContent) {
  const auto baseSeed = fuzzBaseSeed();
  int64_t numRows = 0;
  for (int32_t iteration = 0; iteration < kFuzzIterations; ++iteration) {
    const auto seed = baseSeed + iteration;
    std::mt19937_64 rng(seed);
    VectorFuzzer fuzzer(fuzzerOptions(rng), pool(), seed);
    auto rowType = fuzzer.randRowType(fuzzScalarTypes(), 3);
    auto rows = fuzzer.fuzzInputRow(rowType);
    SCOPED_TRACE(fmt::format("seed {}, type {}, rows {}", seed, rowType->toString(), rows->size()));
    numRows += rows->size();

    const auto expected = hashes(rows);
    // Encoding and the bytes under nulls.
    ASSERT_EQ(-1, firstMismatch(expected, hashes(flatCopyWithJunk(rows, fuzzer, rng))));

    // Batch boundaries: the rows hashed in random slices.
    std::vector<uint64_t> sliced;
    for (vector_size_t offset = 0; offset < rows->size();) {
      const vector_size_t length = 1 + rng() % (rows->size() - offset);
      const auto slice = hashes(*std::dynamic_pointer_cast<RowVector>(rows->slice(offset, length)));
      sliced.insert(sliced.end(), slice.begin(), slice.end());
      offset += length;
    }
    ASSERT_EQ(-1, firstMismatch(expected, sliced));

    // Rows picked through a random dictionary over each column.
    const vector_size_t numPicked = rng() % (2 * rows->size());
    auto indices = makeIndices(numPicked, [&](auto /*row*/) { return rng() % rows->size(); });
    std::vector<VectorPtr> picked;
    for (const auto& child : rows->children()) {
      picked.push_back(BaseVector::wrapInDictionary(nullptr, indices, numPicked, child));
    }
    std::vector<uint64_t> expectedPicked;
    for (vector_size_t i = 0; i < numPicked; ++i) {
      expectedPicked.push_back(expected[indices->as<vector_size_t>()[i]]);
    }
    ASSERT_EQ(-1, firstMismatch(expectedPicked, hashes(makeRowVector(rowType->names(), picked))));
  }
  std::cout << "Hashed " << numRows << " random rows in " << kFuzzIterations << " batches, seeds " << baseSeed << " to "
            << baseSeed + kFuzzIterations - 1 << std::endl;
}

// Random rows that differ in value hash differently: counts rows of one schema whose hash equals the hash
// of an earlier row with a different value.
TEST_F(RowBasedChecksumTest, fuzzDistinctRowsHashDifferently) {
  const auto baseSeed = fuzzBaseSeed();
  int64_t numRows = 0;
  int64_t numCollisions = 0;
  for (int32_t iteration = 0; iteration < kFuzzIterations; ++iteration) {
    const auto seed = baseSeed + iteration;
    std::mt19937_64 rng(seed);
    auto options = fuzzerOptions(rng);
    options.vectorSize = 1000;
    VectorFuzzer fuzzer(options, pool(), seed);
    auto rowType = fuzzer.randRowType(fuzzScalarTypes(), 3);
    auto rows = fuzzer.fuzzInputFlatRow(rowType);
    SCOPED_TRACE(fmt::format("seed {}, type {}", seed, rowType->toString()));
    numRows += rows->size();

    const auto rowHashes = hashes(rows);
    std::unordered_map<uint64_t, vector_size_t> firstRowOfHash;
    for (vector_size_t row = 0; row < rows->size(); ++row) {
      auto [it, inserted] = firstRowOfHash.emplace(rowHashes[row], row);
      if (!inserted && !rows->equalValueAt(rows.get(), it->second, row)) {
        ++numCollisions;
        ADD_FAILURE() << "rows " << it->second << " and " << row << " differ but hash to " << rowHashes[row] << ": "
                      << rows->toString(it->second) << " vs " << rows->toString(row);
      }
    }
  }
  std::cout << "Hashed " << numRows << " random rows in " << kFuzzIterations << " schemas, seeds " << baseSeed << " to "
            << baseSeed + kFuzzIterations - 1 << ": " << numCollisions << " collisions" << std::endl;
}

// Random rows of nested types with nulls in random partitions: the hash writer reports, per partition,
// the checksum of the row hashes of the data columns, also for the same rows flat, with junk under every
// null, in a random order and in random batches, with hash and range partitioning.
TEST_F(RowBasedChecksumTest, fuzzWriterChecksumDependsOnlyOnPartitionContent) {
  const auto baseSeed = fuzzBaseSeed();
  for (int32_t iteration = 0; iteration < kWriterFuzzIterations; ++iteration) {
    const auto seed = baseSeed + iteration;
    std::mt19937_64 rng(seed);
    VectorFuzzer fuzzer(fuzzerOptions(rng), pool(), seed);
    auto rowType = fuzzer.randRowType(fuzzScalarTypes(), 3);
    auto rows = fuzzer.fuzzInputRow(rowType);
    const auto numRows = rows->size();
    const uint32_t numPartitions = 2 + rng() % 7;
    const auto partitioning = rng() % 2 == 0 ? Partitioning::kHash : Partitioning::kRange;
    SCOPED_TRACE(fmt::format(
        "seed {}, type {}, rows {}, partitions {}, {}",
        seed,
        rowType->toString(),
        numRows,
        numPartitions,
        partitioning == Partitioning::kHash ? "hash" : "range"));
    auto partitionIds = makeFlatVector<int32_t>(numRows, [&](auto /*row*/) { return rng() % numPartitions; });

    // The checksum of each partition from the hashes of its rows, without the partition id column.
    const auto rowHashes = hashes(rows);
    std::vector<uint64_t> xors(numPartitions, 0);
    std::vector<uint64_t> sums(numPartitions, 0);
    for (vector_size_t row = 0; row < numRows; ++row) {
      xors[partitionIds->valueAt(row)] ^= rowHashes[row];
      sums[partitionIds->valueAt(row)] += rowHashes[row];
    }
    std::vector<int64_t> expected;
    for (uint32_t partition = 0; partition < numPartitions; ++partition) {
      expected.push_back(VeloxShuffleWriter::combineRowBasedChecksum(xors[partition], sums[partition]));
    }

    auto withPartitionIds = [&](const RowVectorPtr& data) {
      std::vector<VectorPtr> columns{partitionIds};
      columns.insert(columns.end(), data->children().begin(), data->children().end());
      return makeRowVector(columns);
    };
    auto flat = withPartitionIds(flatCopyWithJunk(rows, fuzzer, rng));
    std::vector<vector_size_t> order(numRows);
    std::iota(order.begin(), order.end(), 0);
    std::shuffle(order.begin(), order.end(), rng);
    auto indices = makeIndices(numRows, [&](auto row) { return order[row]; });
    // The writer reads the partition id column flat.
    std::vector<VectorPtr> shuffledColumns{
        makeFlatVector<int32_t>(numRows, [&](auto row) { return partitionIds->valueAt(order[row]); })};
    for (size_t i = 1; i < flat->childrenSize(); ++i) {
      shuffledColumns.push_back(BaseVector::wrapInDictionary(nullptr, indices, numRows, flat->childAt(i)));
    }
    auto shuffled = makeRowVector(shuffledColumns);
    std::vector<RowVectorPtr> batches;
    for (vector_size_t offset = 0; offset < numRows;) {
      const vector_size_t length = 1 + rng() % (numRows - offset);
      batches.push_back(std::dynamic_pointer_cast<RowVector>(shuffled->slice(offset, length)));
      offset += length;
    }
    ASSERT_EQ(expected, checksums(numPartitions, {withPartitionIds(rows)}, partitioning));
    ASSERT_EQ(expected, checksums(numPartitions, batches, partitioning));
  }
}

} // namespace gluten
