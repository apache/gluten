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

#include <fmt/format.h>
#include <bit>
#include <limits>

#include "memory/VeloxColumnarBatch.h"
#include "utils/VeloxWriterUtils.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/vector/arrow/Bridge.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox;

namespace gluten {
class VeloxColumnarBatchTest : public ::testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    memory::MemoryManager::testingSetInstance(memory::MemoryManager::Options{});
  }
};

TEST_F(VeloxColumnarBatchTest, flattenTruncatedVector) {
  vector_size_t inputSize = 1'00;
  vector_size_t childSize = 1'000;
  auto mapVector = makeMapVector<int32_t, int64_t>(
      childSize, [](auto row) { return 1; }, [](auto row) { return row; }, [](auto row) { return row; });
  auto mapKeys = mapVector->mapKeys();
  auto mapValues = mapVector->mapValues();

  // First, make a row vector with the mapKeys and mapValues as children.
  // Make the row vector size less than the children size.
  auto input = std::make_shared<RowVector>(
      pool(),
      ROW({INTEGER(), BIGINT(), MAP(INTEGER(), BIGINT())}),
      nullptr,
      inputSize,
      std::vector<VectorPtr>{mapKeys, mapValues});

  auto batch = std::make_shared<VeloxColumnarBatch>(input);
  ASSERT_NO_THROW(batch->getFlattenedRowVector());

  // Allocate a dummy indices and wrap the original mapVector with it as a dictionary, to force it get decoded in
  // flattenVector.
  auto indices = allocateIndices(childSize, pool());
  auto* rawIndices = indices->asMutable<vector_size_t>();
  for (vector_size_t i = 0; i < childSize; i++) {
    rawIndices[i] = i;
  }
  auto encodedMapVector = BaseVector::wrapInDictionary(nullptr, indices, inputSize, mapVector);
  auto inputOfMap = makeRowVector({encodedMapVector});
  auto batchOfMap = std::make_shared<VeloxColumnarBatch>(inputOfMap);
  ASSERT_NO_THROW(batchOfMap->getFlattenedRowVector());
}

TEST_F(VeloxColumnarBatchTest, firstNullColumnIndex) {
  auto noNulls = makeFlatVector<int64_t>({1, 2, 3});
  auto withNull = makeNullableFlatVector<int64_t>({1, std::nullopt, 3});
  auto batch = std::make_shared<VeloxColumnarBatch>(makeRowVector({noNulls, withNull, noNulls}));

  ASSERT_EQ(batch->firstNullColumnIndex({}), -1);
  ASSERT_EQ(batch->firstNullColumnIndex({0, 2}), -1);
  ASSERT_EQ(batch->firstNullColumnIndex({1}), 0);
  ASSERT_EQ(batch->firstNullColumnIndex({0, 2, 1}), 2);
  ASSERT_ANY_THROW(batch->firstNullColumnIndex({3}));
  ASSERT_ANY_THROW(batch->firstNullColumnIndex({-1}));
}

TEST_F(VeloxColumnarBatchTest, firstNullColumnIndexIgnoresCachedNullCount) {
  // A stale cached null count of 0 must not hide a null in the nulls buffer.
  auto staleCount = makeNullableFlatVector<int64_t>({1, std::nullopt, 3});
  staleCount->setNullCount(0);
  ASSERT_EQ(std::make_shared<VeloxColumnarBatch>(makeRowVector({staleCount}))->firstNullColumnIndex({0}), 0);

  // A dictionary without nulls of its own, and with a null count of 0, over base values with a null.
  auto base = makeNullableFlatVector<int64_t>({std::nullopt, 1, 2});
  auto dictionary = wrapInDictionary(makeIndices({1, 0, 2}), 3, base);
  dictionary->setNullCount(0);
  ASSERT_EQ(std::make_shared<VeloxColumnarBatch>(makeRowVector({dictionary}))->firstNullColumnIndex({0}), 0);

  // The same base values, with indices that skip the null.
  auto dictionaryWithoutNull = wrapInDictionary(makeIndices({1, 2, 1}), 3, base);
  ASSERT_EQ(
      std::make_shared<VeloxColumnarBatch>(makeRowVector({dictionaryWithoutNull}))->firstNullColumnIndex({0}), -1);

  auto nullConstant = makeNullConstant(TypeKind::BIGINT, 3);
  ASSERT_EQ(std::make_shared<VeloxColumnarBatch>(makeRowVector({nullConstant}))->firstNullColumnIndex({0}), 0);
}

TEST_F(VeloxColumnarBatchTest, firstNullColumnIndexRowNullsAndTruncatedChildren) {
  // A null row is a null in every column.
  auto rowVector = makeRowVector({makeFlatVector<int64_t>({1, 2, 3})});
  rowVector->setNull(1, true);
  ASSERT_EQ(std::make_shared<VeloxColumnarBatch>(rowVector)->firstNullColumnIndex({0}), 0);

  // A null past the end of the batch, in a child longer than the batch, is not in the batch.
  auto child = makeNullableFlatVector<int64_t>({1, 2, std::nullopt});
  auto truncated = std::make_shared<RowVector>(pool(), ROW({BIGINT()}), nullptr, 2, std::vector<VectorPtr>{child});
  ASSERT_EQ(std::make_shared<VeloxColumnarBatch>(truncated)->firstNullColumnIndex({0}), -1);
}

TEST_F(VeloxColumnarBatchTest, partitionIdsForThreeAndFourCorrelatedKeys) {
  // 43,690 distinct values plus Hive's 50% reserve and one null ID give exactly 65,536 IDs
  // per key. The fourth multiplier overflows even though the actual tuples fit.
  constexpr vector_size_t kDistinct = 43'690;
  const auto valueAt = [](auto row) { return row % kDistinct; };
  auto key = makeFlatVector<int32_t>(kDistinct + 2, valueAt);
  auto last = makeFlatVector<int32_t>(kDistinct + 2, valueAt);
  last->setNull(kDistinct + 1, true);
  VeloxColumnarBatch batch(makeRowVector({key, key, key, last}));
  raw_vector<uint64_t> ids(pool());

  ASSERT_EQ(computePartitionIds(batch.select(pool(), {0, 1, 2})->getRowVector(), ids), kDistinct);
  ASSERT_EQ(ids.size(), kDistinct + 2);
  ASSERT_EQ(ids[kDistinct], 0);
  ASSERT_EQ(ids[kDistinct + 1], 1);

  ASSERT_EQ(computePartitionIds(batch.getRowVector(), ids), kDistinct + 1);
  ASSERT_EQ(ids.size(), kDistinct + 2);
  for (auto row = 0; row < kDistinct; ++row) {
    ASSERT_EQ(ids[row], row);
  }
  ASSERT_EQ(ids[kDistinct], 0);
  ASSERT_EQ(ids[kDistinct + 1], kDistinct);
}

TEST_F(VeloxColumnarBatchTest, partitionLimitCountsDistinctKeysNotRows) {
  constexpr vector_size_t kLimit = 65'536;
  constexpr vector_size_t kRows = kLimit + 1;
  raw_vector<uint64_t> ids(pool());

  auto repeated = makeFlatVector<int32_t>(
      kRows, [](auto) { return 7; }, nullEvery(2));
  ASSERT_EQ(computePartitionIds(makeRowVector({repeated}), ids), 2);
  ASSERT_EQ(ids.size(), kRows);
  for (auto row = 0; row < kRows; ++row) {
    ASSERT_EQ(ids[row], row % 2);
  }

  // The final null must reuse ID 0 even after all 65,536 partitions have been seen.
  auto key = makeFlatIdentityVector<int32_t>(kRows);
  key->setNull(0, true);
  key->setNull(kLimit, true);
  auto keys = makeRowVector({key});
  ASSERT_EQ(computePartitionIds(keys, ids), kLimit);
  ASSERT_EQ(ids.size(), kRows);
  for (auto row = 0; row < kLimit; ++row) {
    ASSERT_EQ(ids[row], row);
  }
  EXPECT_EQ(ids[kLimit], 0);

  key->set(kLimit, kLimit);
  VELOX_ASSERT_USER_THROW(computePartitionIds(keys, ids), "Exceeded limit of 65536 distinct partitions.");
}

TEST_F(VeloxColumnarBatchTest, partitionIdsForDateAndShortDecimal) {
  auto dates = makeNullableFlatVector<int32_t>({0, std::nullopt, 0, -1, 0, std::nullopt, 0, 0}, DATE());
  auto amounts = makeNullableFlatVector<int64_t>({0, 0, std::nullopt, 0, -125, 0, std::nullopt, 0}, DECIMAL(18, 2));
  raw_vector<uint64_t> ids(pool());

  ASSERT_EQ(computePartitionIds(makeRowVector({dates, amounts}), ids), 5);
  EXPECT_EQ(
      std::vector<uint64_t>(ids.data(), ids.data() + ids.size()), (std::vector<uint64_t>{0, 1, 2, 3, 4, 1, 2, 0}));
}

TEST_F(VeloxColumnarBatchTest, partitionIdsForFloatingPointKeys) {
  const auto check = [&](auto nan1, auto nan2) {
    using T = decltype(nan1);
    const auto infinity = std::numeric_limits<T>::infinity();
    auto base = makeNullableFlatVector<T>({0.0, -0.0, nan1, nan2, std::nullopt, infinity, -infinity, 1.5});
    auto key = wrapInDictionary(makeIndices({1, 0, 1, 2, 3, 2, 4, 4, 5, 6, 7, 7}), 12, base);
    raw_vector<uint64_t> ids(pool());
    ASSERT_EQ(computePartitionIds(makeRowVector({key}), ids), 8);
    EXPECT_EQ(
        std::vector<uint64_t>(ids.data(), ids.data() + ids.size()),
        (std::vector<uint64_t>{0, 1, 0, 2, 3, 2, 4, 4, 5, 6, 7, 7}));

    auto other = makeFlatVector<int32_t>({1, 1, 1, 1, 1, 1, 1, 2, 1, 1, 1, 2});
    ASSERT_EQ(computePartitionIds(makeRowVector({other, key}), ids), 10);
    EXPECT_EQ(
        std::vector<uint64_t>(ids.data(), ids.data() + ids.size()),
        (std::vector<uint64_t>{0, 1, 0, 2, 3, 2, 4, 5, 6, 7, 8, 9}));
  };
  check(std::bit_cast<float>(0x7fc00001u), std::bit_cast<float>(0x7fc00002u));
  check(std::bit_cast<double>(0x7ff8000000000001ULL), std::bit_cast<double>(0x7ff8000000000002ULL));
}

TEST_F(VeloxColumnarBatchTest, partitionIdsForMixedFloatingPointKeys) {
  auto floats = makeFlatVector<float>({0.0f, -0.0f, 0.0f, -0.0f, 0.0f, -0.0f});
  auto doubles = makeFlatVector<double>({0.0, 0.0, -0.0, -0.0, 0.0, -0.0});
  auto keys = makeRowVector({floats, doubles});
  keys->setNull(4, true);
  keys->setNull(5, true);
  raw_vector<uint64_t> ids(pool());
  ASSERT_EQ(computePartitionIds(keys, ids), 5);
  EXPECT_EQ(std::vector<uint64_t>(ids.data(), ids.data() + ids.size()), (std::vector<uint64_t>{0, 1, 2, 3, 4, 4}));

  auto unsupported = makeRowVector({floats, makeRowVector({doubles})});
  VELOX_ASSERT_USER_THROW(computePartitionIds(unsupported, ids), "Unsupported partition type: ROW");
}

TEST_F(VeloxColumnarBatchTest, partitionIdsForLongStrings) {
  // The IDs fit, but 2 MiB of distinct strings exceed VectorHasher's 1 MiB storage limit.
  constexpr vector_size_t kDistinct = 32'768;
  auto key =
      makeFlatVector<std::string>(kDistinct + 1, [](auto row) { return fmt::format("{:064d}", row % kDistinct); });
  raw_vector<uint64_t> ids(pool());

  ASSERT_EQ(computePartitionIds(makeRowVector({key}), ids), kDistinct);
  ASSERT_EQ(ids.size(), kDistinct + 1);
  for (auto row = 0; row <= kDistinct; ++row) {
    ASSERT_EQ(ids[row], row % kDistinct);
  }
}

TEST_F(VeloxColumnarBatchTest, partitionIdsForNullableDictionaryKeys) {
  auto base = makeNullableFlatVector<int64_t>({std::nullopt, 7});
  auto key = wrapInDictionary(makeIndices({0, 1, 0, 1, 0, 1}), 6, base);
  auto other = makeFlatVector<int16_t>({1, 1, 1, 2, 2, 1});
  auto keys = makeRowVector({key, other});
  raw_vector<uint64_t> ids(pool());

  ASSERT_EQ(computePartitionIds(keys, ids), 4);
  ASSERT_EQ(ids.size(), 6);
  EXPECT_EQ(std::vector<uint64_t>(ids.data(), ids.data() + ids.size()), (std::vector<uint64_t>{0, 1, 0, 2, 3, 1}));

  // A null row masks the child values, even if they are different.
  keys->setNull(1, true);
  keys->setNull(4, true);
  ASSERT_EQ(computePartitionIds(keys, ids), 4);
  EXPECT_EQ(ids[1], ids[4]);
  EXPECT_NE(ids[1], ids[5]);
}

TEST_F(VeloxColumnarBatchTest, compose) {
  auto left = std::make_shared<VeloxColumnarBatch>(makeRowVector({makeFlatVector<int64_t>({1, 2, 3})}));
  auto right = std::make_shared<VeloxColumnarBatch>(
      makeRowVector({"c1", "c2"}, {makeFlatVector<int32_t>({4, 5, 6}), makeFlatVector<std::string>({"a", "b", "c"})}));

  auto composed = VeloxColumnarBatch::compose(pool(), {left, right});
  ASSERT_EQ(composed->numColumns(), 3);
  ASSERT_EQ(composed->numRows(), 3);
  test::assertEqualVectors(
      makeRowVector(
          {makeFlatVector<int64_t>({1, 2, 3}),
           makeFlatVector<int32_t>({4, 5, 6}),
           makeFlatVector<std::string>({"a", "b", "c"})}),
      composed->getRowVector());

  auto shorter = std::make_shared<VeloxColumnarBatch>(makeRowVector({makeFlatVector<int64_t>({1, 2})}));
  ASSERT_ANY_THROW(VeloxColumnarBatch::compose(pool(), {left, shorter}));
}

TEST_F(VeloxColumnarBatchTest, composeRejectsRowNullsInAnyBatch) {
  auto plain = std::make_shared<VeloxColumnarBatch>(makeRowVector({makeFlatVector<int64_t>({1, 2, 3})}));
  auto rowVectorWithNull = makeRowVector({makeFlatVector<int64_t>({4, 5, 6})});
  rowVectorWithNull->setNull(1, true);
  auto withRowNull = std::make_shared<VeloxColumnarBatch>(rowVectorWithNull);

  auto expectNullBitsError = [&](const std::vector<std::shared_ptr<ColumnarBatch>>& batches) {
    try {
      VeloxColumnarBatch::compose(pool(), batches);
      FAIL() << "Expected compose to reject row nulls";
    } catch (const std::exception& e) {
      ASSERT_NE(std::string(e.what()).find("null bits"), std::string::npos) << e.what();
    }
  };
  // The first batch used to skip the check, so its row nulls were silently dropped.
  expectNullBitsError({withRowNull, plain});
  expectNullBitsError({plain, withRowNull});
}

} // namespace gluten
