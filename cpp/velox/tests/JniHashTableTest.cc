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

#include "jni/JniHashTable.h"
#include "compute/VeloxBackend.h"
#include "config/GlutenConfig.h"
#include "operators/hashjoin/HashTableTaskBuilder.h"
#include "tests/utils/TestAllocationListener.h"
#include "velox/exec/HashTableCache.h"

#include <gtest/gtest.h>

namespace gluten {

// This test binary, like the micro benchmark, runs without a JVM. JNI_OnLoad is therefore never
// invoked and JniHashTableContext::vm_ stays null.
//
// Looking up the build side of a broadcast hash join used to dereference that null JavaVM
// unconditionally, so converting any substrait plan carrying a non-empty `hashTableId` crashed the
// process. See https://github.com/apache/gluten/issues/12504.
class JniHashTableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_EQ(JniHashTableContext::getInstance().getJavaVM(), nullptr)
        << "This test asserts behaviour of a process with no JVM attached";
  }
};

TEST_F(JniHashTableTest, getJoinReportsMissWithoutJvm) {
  // Must report a miss rather than segfault. SubstraitToVeloxPlanConverter treats 0 as "no
  // pre-built table" and falls back to building one from the build side input.
  EXPECT_EQ(getJoin("no-such-broadcast-hash-table-id"), 0);
}

TEST_F(JniHashTableTest, callJavaGetReportsUnreachableCacheWithoutJvm) {
  // Keeps "the cache says there is no such table" distinguishable from "the cache cannot be
  // reached at all", rather than collapsing both into a handle of 0 at this level.
  EXPECT_FALSE(JniHashTableContext::getInstance().callJavaGet("any-id").has_value());
}

class BroadcastHashTableStorageTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    VeloxBackend::create(
        std::make_unique<TestAllocationListener>(), {{kSparkOverheadMemory, std::to_string(16 << 20)}});
  }

  static void TearDownTestSuite() {
    VeloxBackend::get()->tearDown();
  }

  std::shared_ptr<BroadcastHashTable> buildTable(
      const std::string& key,
      const std::shared_ptr<facebook::velox::memory::MemoryPool>& pool = defaultLeafVeloxMemoryPool(),
      folly::Executor* executor = nullptr) {
    using namespace facebook::velox;
    HashTableTaskBuildSpec spec;
    spec.joinType = core::JoinType::kInner;
    spec.buildType = ROW({"key"}, {BIGINT()});
    spec.joinKeys = {"key"};
    auto input = BaseVector::create<RowVector>(spec.buildType, 1, broadcastOverheadLeafPool().get());
    input->childAt(0)->asFlatVector<int64_t>()->set(0, 42);
    // Allocate the empty probe from the input pool so the first build fails inside HashBuild.
    return buildHashTableWithTask(
        key, spec, {input}, executor ? 2 : 1, executor, pool->root()->shared_from_this(), input->pool());
  }
};

TEST_F(BroadcastHashTableStorageTest, retryParallelBuildWithSameCacheKey) {
  auto* listener = static_cast<TestAllocationListener*>(getDefaultMemoryManager()->getListener());
  listener->updateLimit(0);
  listener->setThrowIfOOM(true);
  folly::CPUThreadPoolExecutor executor(2);
  const std::string key = "parallel-retry";
  EXPECT_THROW(buildTable(key, defaultLeafVeloxMemoryPool(), &executor), facebook::velox::VeloxException);
  auto retry = buildTable(key, broadcastOverheadLeafPool(), &executor);
  EXPECT_EQ(retry->hashTable()->numDistinct(), 1);
  EXPECT_TRUE(facebook::velox::exec::HashTableCache::instance()->exist(key));
  EXPECT_EQ(listener->currentBytes(), 0);
  listener->reset();
}

TEST_F(BroadcastHashTableStorageTest, restoreSharesSpillCapacity) {
  auto source = buildTable("serialize");
  std::vector<uint8_t> data(serializedHashTableSize(*source));
  serializeHashTableTo(*source, data.data(), data.size());
  auto pool = broadcastOverheadLeafPool();
  auto* spill = facebook::velox::memory::MemoryManager::getInstance()->spillPool();
  const int64_t bytes = 8 << 20;
  auto* dataInFlight = spill->allocate(bytes);
  EXPECT_THROW(pool->allocate(bytes), facebook::velox::VeloxException);
  spill->free(dataInFlight, bytes);
  auto* buffer = pool->allocate(bytes);
  pool->free(buffer, bytes);
  const auto usedBefore = pool->usedBytes();
  auto table = deserializeHashTable(data.data(), data.size(), true, false, pool);
  EXPECT_GT(pool->usedBytes(), usedBefore);
  table.reset();
  EXPECT_EQ(pool->usedBytes(), usedBefore);
}

TEST_F(BroadcastHashTableStorageTest, lastProbeRepaysStorage) {
  using namespace facebook::velox;
  const std::string key = "probe-reservation";
  auto table = buildTable(key);
  auto* listener = getDefaultMemoryManager()->getListener();

  auto ctx = core::QueryCtx::create();
  auto future = ContinueFuture::makeEmpty();
  auto probe = exec::HashTableCache::instance()->get(key, "probe", ctx.get(), &future)->table;
  ASSERT_NE(probe, nullptr);
  table.reset();
  EXPECT_FALSE(exec::HashTableCache::instance()->exist(key));
  EXPECT_GT(listener->currentBytes(), 0);
  EXPECT_EQ(probe->rows()->numRows(), 1);
  probe.reset();
  EXPECT_EQ(listener->currentBytes(), 0);
}

} // namespace gluten
