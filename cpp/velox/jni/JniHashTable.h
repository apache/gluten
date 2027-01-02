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

#include <folly/Executor.h>
#include <jni.h>
#include <exception>
#include <optional>
#include "jni/JniError.h"
#include "jni/VeloxJavaException.h"
#include "memory/ColumnarBatch.h"
#include "memory/VeloxMemoryManager.h"
#include "operators/hashjoin/BroadcastHashTable.h"
#include "utils/ObjectStore.h"
#include "velox/exec/HashTable.h"

namespace gluten {

// Wrapper class to encapsulate JNI-related static objects for hash table operations.
// This avoids exposing global variables in the gluten namespace.
class JniHashTableContext {
 public:
  static JniHashTableContext& getInstance() {
    static JniHashTableContext instance;
    return instance;
  }

  // Delete copy and move constructors/operators
  JniHashTableContext(const JniHashTableContext&) = delete;
  JniHashTableContext& operator=(const JniHashTableContext&) = delete;
  JniHashTableContext(JniHashTableContext&&) = delete;
  JniHashTableContext& operator=(JniHashTableContext&&) = delete;

  void initialize(JNIEnv* env, JavaVM* javaVm);
  void finalize(JNIEnv* env);

  JavaVM* getJavaVM() const {
    return vm_;
  }

  ObjectStore* getHashTableObjStore() const {
    return hashTableObjStore_.get();
  }

  // Returns the handle registered under the given id by the JVM side
  // VeloxBroadcastBuildSideCache, or std::nullopt when that cache cannot be reached at all because
  // no JVM is attached to this process. The latter is the case for the standalone micro benchmark
  // and the native unit tests, where JNI_OnLoad never runs.
  std::optional<jlong> callJavaGet(const std::string& id) const;

  // Returns the key the JVM side VeloxBroadcastBuildSideCache uses for the hash table of
  // 'hashTableId' in the SQL execution of the current task, or std::nullopt when no JVM is
  // attached to this process.
  std::optional<std::string> callJavaCacheKey(const std::string& hashTableId) const;

 private:
  JniHashTableContext() : hashTableObjStore_(ObjectStore::create()) {}

  ~JniHashTableContext() {
    // Note: The destructor is called at program exit (after main() returns).
    // By this time, JNI_OnUnload should have already been called, which invokes
    // finalize() to clean up JNI global references while the JVM is still valid.
    // The singleton itself (including hashTableObjStore_) will be destroyed here.
  }

  JavaVM* vm_{nullptr};
  std::unique_ptr<ObjectStore> hashTableObjStore_;
  jclass jniVeloxBroadcastBuildSideCache_{nullptr};
  jmethodID jniGet_{nullptr};
  jmethodID jniTaskCacheKey_{nullptr};
};

template <typename F>
auto buildHashTableWithFallback(JNIEnv* env, jclass outOfMemoryClass, F&& build) {
  try {
    return build(defaultLeafVeloxMemoryPool());
  } catch (const std::exception& e) {
    // Return unused capacity from the failed attempt before starting another build.
    getDefaultMemoryManager()->shrink(0);
    const auto java = findJavaExceptionCause(e, unwrapVeloxException);
    if (!java || !java->exception.isInstanceOf(env, outOfMemoryClass)) {
      throw;
    }
    try {
      return build(broadcastOverheadLeafPool());
    } catch (const std::exception& failure) {
      handleJniException(env, failure);
      java->exception.addSuppressedToPending(env);
      // Carry the decorated throwable through unwinding with no pending JNI exception.
      JavaException::check(env);
      throw;
    }
  }
}

// Builds the hash table by running Velox HashBuild in a dedicated task, see
// buildHashTableWithTask(). The table is also added to HashTableCache under
// 'hashTableId'. 'memoryPool' converts 'batches' to Velox vectors.
std::shared_ptr<BroadcastHashTable> nativeHashTableBuild(
    const std::string& hashTableId,
    const std::vector<std::string>& joinKeys,
    const std::vector<std::string>& filterBuildColumns,
    bool filterPropagatesNulls,
    std::vector<std::string> names,
    std::vector<facebook::velox::TypePtr> veloxTypeList,
    int joinType,
    bool hasMixedJoinCondition,
    bool isExistenceJoin,
    bool isNullAwareAntiJoin,
    int64_t bloomFilterPushdownSize,
    uint32_t minTableRowsForParallelJoinBuild,
    uint32_t joinBuildVectorHasherMaxNumDistinct,
    uint32_t abandonHashBuildDedupMinRows,
    uint32_t abandonHashBuildDedupMinPct,
    std::vector<std::shared_ptr<ColumnarBatch>>& batches,
    uint32_t numThreads,
    folly::Executor* executor,
    std::shared_ptr<facebook::velox::memory::MemoryPool> queryPool,
    std::shared_ptr<facebook::velox::memory::MemoryPool> memoryPool);

// Returns the cache key of the hash table of the join with 'hashTableId' in the SQL execution of
// the current task. Runs of the same plan share 'hashTableId', so the key also names the execution
// to keep the tables of different runs apart. Returns 'hashTableId' when no JVM is attached.
std::string getJoinCacheKey(const std::string& hashTableId);

// Returns the handle of the pre-built hash table registered under 'cacheKey', see
// getJoinCacheKey(), or 0 if there is none. Safe to call from a process with no JVM attached, in
// which case it always returns 0.
long getJoin(const std::string& cacheKey);

// Return the exact serialized hash table size for direct buffer allocation.
size_t serializedHashTableSize(const BroadcastHashTable& hashTable);

// Serialize hash table directly to a caller-provided buffer.
void serializeHashTableTo(const BroadcastHashTable& hashTable, uint8_t* data, size_t size);

// Deserialize hash table from broadcast data with explicit ignoreNullKeys parameter
std::shared_ptr<BroadcastHashTable> deserializeHashTable(
    const uint8_t* data,
    size_t size,
    bool ignoreNullKeys,
    bool joinHasNullKeys,
    std::shared_ptr<facebook::velox::memory::MemoryPool> pool);

// Initialize the JNI hash table context
inline void initVeloxJniHashTable(JNIEnv* env, JavaVM* javaVm) {
  JniHashTableContext::getInstance().initialize(env, javaVm);
}

// Finalize the JNI hash table context
inline void finalizeVeloxJniHashTable(JNIEnv* env) {
  JniHashTableContext::getInstance().finalize(env);
}

// Get hash table object store
inline ObjectStore* getHashTableObjStore() {
  return JniHashTableContext::getInstance().getHashTableObjStore();
}

} // namespace gluten
