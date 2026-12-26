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
#include <folly/ScopeGuard.h>
#include "compute/VeloxBackend.h"
#include "config/GlutenConfig.h"
#include "jni/JavaException.h"
#include "operators/hashjoin/HashTableTaskBuilder.h"
#include "tests/utils/TestAllocationListener.h"
#include "tests/utils/TestJniEnvironment.h"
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

class BroadcastHashTableAllocationListener final : public AllocationListener {
 public:
  void allocationChanged(int64_t diff) override {
    if (diff > 0 && allocationError) {
      std::rethrow_exception(allocationError);
    }
    delegate.allocationChanged(diff);
  }

  int64_t currentBytes() override {
    return delegate.currentBytes();
  }

  TestAllocationListener delegate;
  std::exception_ptr allocationError;
};

class BroadcastHashTableStorageTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    VeloxBackend::create(
        std::make_unique<BroadcastHashTableAllocationListener>(), {{kSparkOverheadMemory, std::to_string(16 << 20)}});
  }

  static void TearDownTestSuite() {
    VeloxBackend::get()->tearDown();
  }

  static BroadcastHashTableAllocationListener& listener() {
    return *static_cast<BroadcastHashTableAllocationListener*>(getDefaultMemoryManager()->getListener());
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
  auto& allocationListener = listener().delegate;
  allocationListener.updateLimit(0);
  allocationListener.setThrowIfOOM(true);
  folly::CPUThreadPoolExecutor executor(2);
  const std::string key = "parallel-retry";
  EXPECT_THROW(buildTable(key, defaultLeafVeloxMemoryPool(), &executor), facebook::velox::VeloxException);
  auto retry = buildTable(key, broadcastOverheadLeafPool(), &executor);
  EXPECT_EQ(retry->hashTable()->numDistinct(), 1);
  EXPECT_TRUE(facebook::velox::exec::HashTableCache::instance()->exist(key));
  EXPECT_EQ(allocationListener.currentBytes(), 0);
  allocationListener.reset();
}

TEST_F(BroadcastHashTableStorageTest, releasesSparkReservationBeforeOverheadRetry) {
  TestJniEnvironment jni;
  _jclass outOfMemoryClass;
  jni.objectClasses.emplace(&jni.original, &outOfMemoryClass);
  auto& allocationListener = listener();
  getDefaultMemoryManager()->shrink(0);
  const auto baseline = allocationListener.currentBytes();
  int attempts = 0;

  auto table = buildHashTableWithFallback(
      jni.env(), &outOfMemoryClass, [&](const auto& pool) -> std::shared_ptr<BroadcastHashTable> {
        if (++attempts == 1) {
          EXPECT_EQ(pool, defaultLeafVeloxMemoryPool());
          constexpr int64_t firstBytes = 64;
          auto* buffer = pool->allocate(firstBytes);
          auto releaseBuffer = folly::makeGuard([&] { pool->free(buffer, firstBytes); });
          EXPECT_GT(allocationListener.currentBytes(), baseline);

          allocationListener.allocationError = std::make_exception_ptr(JavaException(jni.env(), &jni.original));
          auto clearError = folly::makeGuard([&] { allocationListener.allocationError = nullptr; });
          // Keep the first allocation live so another allocation of the pool's capacity must grow it.
          const int64_t nextBytes = pool->root()->capacity();
          auto* unexpectedBuffer = pool->allocate(nextBytes);
          pool->free(unexpectedBuffer, nextBytes);
          ADD_FAILURE() << "Expected the listener to deny the second reservation";
          return nullptr;
        }

        EXPECT_EQ(pool, broadcastOverheadLeafPool());
        EXPECT_EQ(allocationListener.currentBytes(), baseline);
        return buildTable("overhead-after-partial-reservation", pool);
      });

  EXPECT_EQ(attempts, 2);
  ASSERT_NE(table, nullptr);
  EXPECT_EQ(table->hashTable()->numDistinct(), 1);
}

TEST_F(BroadcastHashTableStorageTest, propagatesNonOomFailureWithoutRetry) {
  TestJniEnvironment jni;
  _jclass outOfMemoryClass;
  _jclass otherExceptionClass;
  jni.objectClasses.emplace(&jni.original, &otherExceptionClass);
  int attempts = 0;

  try {
    buildHashTableWithFallback(
        jni.env(), &outOfMemoryClass, [&](const auto& pool) -> std::shared_ptr<BroadcastHashTable> {
          if (++attempts == 1) {
            EXPECT_EQ(pool, defaultLeafVeloxMemoryPool());
            throw JavaException(jni.env(), &jni.original);
          }
          ADD_FAILURE() << "Unexpected retry after a non-OOM exception";
          return nullptr;
        });
    ADD_FAILURE() << "Expected the original non-OOM exception";
  } catch (const JavaException& error) {
    error.throwToJava(jni.env());
    EXPECT_EQ(jni.pending, &jni.original);
    jni.env()->ExceptionClear();
  }
  EXPECT_EQ(attempts, 1);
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
