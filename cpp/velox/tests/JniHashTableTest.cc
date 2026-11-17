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

class BroadcastHashTableStorageTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    auto listener = std::make_unique<TestAllocationListener>();
    listener->updateLimit(0);
    listener->setThrowIfOOM(true);
    VeloxBackend::create(std::move(listener), {});
  }

  static void TearDownTestSuite() {
    VeloxBackend::get()->tearDown();
  }

  void SetUp() override {
    repaidHandles.clear();
    functions.CallStaticVoidMethodV = [](JNIEnv*, jclass, jmethodID, va_list args) {
      repaidHandles.push_back(va_arg(args, jlong));
    };
    jni.env()->functions = &functions;
    jni.workerEnv()->functions = &functions;
    JavaVM* vm;
    ASSERT_EQ(jni.env()->GetJavaVM(&vm), JNI_OK);
    initVeloxJniHashTable(jni.env(), vm);
  }

  void TearDown() override {
    finalizeVeloxJniHashTable(jni.env());
  }

  TestJniEnvironment jni;
  JNINativeInterface_ functions = *jni.env()->functions;
  static inline std::vector<jlong> repaidHandles;

  std::shared_ptr<BroadcastHashTable> buildTable(const std::string& key) {
    using namespace facebook::velox;
    HashTableTaskBuildSpec spec;
    spec.joinType = core::JoinType::kInner;
    spec.buildType = ROW({"key"}, {BIGINT()});
    spec.joinKeys = {"key"};
    auto pool = broadcastLeafVeloxMemoryPool();
    auto input = BaseVector::create<RowVector>(spec.buildType, 1, pool.get());
    input->childAt(0)->asFlatVector<int64_t>()->set(0, 42);
    return buildHashTableWithTask(
        key,
        spec,
        {input},
        1,
        nullptr,
        VeloxBackend::get()->getBroadcastMemoryManager()->getAggregateMemoryPool(),
        pool.get());
  }

  std::vector<uint8_t> serializedTable() {
    auto table = buildTable("serialize");
    std::vector<uint8_t> data(serializedHashTableSize(*table));
    serializeHashTableTo(*table, data.data(), data.size());
    return data;
  }
};

TEST_F(BroadcastHashTableStorageTest, restoreUsesBroadcastPool) {
  auto data = serializedTable();
  auto pool = broadcastLeafVeloxMemoryPool();
  const auto usedBefore = pool->usedBytes();
  auto table = deserializeHashTable(data.data(), data.size(), true, false);
  EXPECT_GT(table->memoryUsage(), 0);
  EXPECT_GT(pool->usedBytes(), usedBefore);
  table.reset();
  EXPECT_EQ(pool->usedBytes(), usedBefore);
}

TEST_F(BroadcastHashTableStorageTest, failedRestoreFreesMemory) {
  auto data = serializedTable();
  auto pool = broadcastLeafVeloxMemoryPool();
  const auto usedBefore = pool->usedBytes();
  // Add an extra byte to trigger a failure after the table has been allocated.
  data.push_back(0);
  EXPECT_THROW(deserializeHashTable(data.data(), data.size(), true, false), std::exception);
  EXPECT_EQ(pool->usedBytes(), usedBefore);
}

TEST_F(BroadcastHashTableStorageTest, lastProbeRepaysStorage) {
  using namespace facebook::velox;
  const std::string key = "probe-reservation";
  auto table = buildTable(key);
  const auto handle = BroadcastHashTable::saveNew(table);

  auto ctx = core::QueryCtx::create();
  auto future = ContinueFuture::makeEmpty();
  auto probe = exec::HashTableCache::instance()->get(key, "probe", ctx.get(), &future)->table;
  ASSERT_NE(probe, nullptr);
  ObjectStore::release(handle);
  table.reset();
  EXPECT_FALSE(exec::HashTableCache::instance()->exist(key));
  EXPECT_TRUE(repaidHandles.empty());
  EXPECT_EQ(probe->rows()->numRows(), 1);
  std::thread([probe = std::move(probe)]() mutable { probe.reset(); }).join();
  EXPECT_EQ(repaidHandles, std::vector<jlong>{handle});
}

} // namespace gluten
