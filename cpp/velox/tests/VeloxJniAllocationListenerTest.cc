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

#include <cstdarg>
#include <string_view>
#include <utility>
#include <vector>

#include "compute/VeloxBackend.h"
#include "config/GlutenConfig.h"
#include "jni/JniError.h"
#include "jni/VeloxAllocationListener.h"
#include "substrait/SubstraitToVeloxPlanValidator.h"
#include "tests/utils/TestJniEnvironment.h"

namespace gluten {
namespace {
using facebook::velox::VeloxException;

template <typename F>
bool atJniBoundary(JNIEnv* env, F&& call) {
  JNI_METHOD_START
  call();
  return true;
  JNI_METHOD_END(false)
}

class VeloxJniAllocationListenerTest : public ::testing::Test {
 protected:
  static inline TestJniEnvironment jni;
  static inline JavaVM* vm;
  static inline _jthrowable listenerObject;
  static inline char reserveId, unreserveId;
  static inline jthrowable reserveError, unreserveError;
  static inline jlong javaBytes;
  static inline std::vector<jlong> calls;
  static inline const JNINativeInterface_* original;
  static inline JNINativeInterface_ functions;

  static void SetUpTestSuite() {
    original = jni.env()->functions;
    functions = *original;
    functions.GetMethodID = [](JNIEnv* env, jclass cls, const char* name, const char* signature) {
      if (std::string_view(name) == "reserve") {
        return reinterpret_cast<jmethodID>(&reserveId);
      }
      if (std::string_view(name) == "unreserve") {
        return reinterpret_cast<jmethodID>(&unreserveId);
      }
      return original->GetMethodID(env, cls, name, signature);
    };
    functions.CallLongMethodV = [](JNIEnv* env, jobject, jmethodID method, va_list args) -> jlong {
      EXPECT_FALSE(env->ExceptionCheck()) << "Called Java with an exception pending";
      const auto bytes = va_arg(args, jlong);
      const bool reserve = method == reinterpret_cast<jmethodID>(&reserveId);
      calls.push_back(reserve ? bytes : -bytes);
      if (!reserve || !reserveError) {
        // Like the JVM test listener, unreserve repays before it throws.
        javaBytes += reserve ? bytes : -bytes;
      }
      if (const auto error = std::exchange(reserve ? reserveError : unreserveError, nullptr)) {
        env->Throw(error);
      }
      return bytes;
    };
    jni.env()->functions = jni.workerEnv()->functions = &functions;
    ASSERT_EQ(jni.env()->GetJavaVM(&vm), JNI_OK);
    getJniCommonState()->ensureInitialized(jni.env());
    getJniErrorState()->ensureInitialized(jni.env());
    VeloxBackend::create(createVeloxJniAllocationListener(vm, &listenerObject), {{kSessionTimezone, "UTC"}});
  }

  static void TearDownTestSuite() {
    VeloxBackend::get()->tearDown();
    getJniErrorState()->close();
    getJniCommonState()->close();
    jni.env()->functions = jni.workerEnv()->functions = original;
  }

  void SetUp() override {
    calls.clear();
    javaBytes = 0;
  }

  void TearDown() override {
    reserveError = unreserveError = jni.pending = nullptr;
  }

  static std::unique_ptr<AllocationListener> taskListener(const std::string& backend = kVeloxBackendKind) {
    return createJniAllocationListener(backend, vm, &listenerObject);
  }

  static auto& backendConf() {
    return *VeloxBackend::get()->getBackendConf();
  }

  static void allocate(VeloxMemoryManager& manager, int64_t bytes) {
    auto* pool = manager.getLeafMemoryPool().get();
    pool->free(pool->allocate(bytes), bytes);
  }

  template <typename F>
  static void expectWrapped(F&& call) {
    bool systemError = false;
    bool hasWrappedCause = false;
    const auto returned = atJniBoundary(jni.env(), [&] {
      try {
        call();
      } catch (const VeloxException& error) {
        systemError = error.exceptionType() == VeloxException::Type::kSystem;
        hasWrappedCause = error.wrappedException() != nullptr;
        throw;
      }
    });
    EXPECT_FALSE(returned);
    EXPECT_TRUE(systemError);
    EXPECT_TRUE(hasWrappedCause);
    EXPECT_EQ(jni.pending, &jni.original);
    jni.pending = nullptr;
  }
};

TEST_F(VeloxJniAllocationListenerTest, javaReservationsAreWrappedAtTheCallback) {
  VeloxMemoryManager manager(kVeloxBackendKind, taskListener(), backendConf());
  reserveError = &jni.original;
  expectWrapped([] { VeloxBackend::get()->getGlobalMemoryManager()->getListener()->allocationChanged(64); });
  reserveError = &jni.original;
  expectWrapped([&] { allocate(manager, 64); });
  reserveError = &jni.original;
  expectWrapped([&] {
    void* buffer = nullptr;
    if (manager.allocator()->allocate(64, &buffer)) {
      manager.allocator()->free(buffer, 64);
    }
  });
  auto other = taskListener("other-backend");
  reserveError = &jni.original;
  EXPECT_THROW(other->allocationChanged(64), JavaException);
}

TEST_F(VeloxJniAllocationListenerTest, globalReservationFailureIsNotAnUnsupportedPlanOrExpression) {
  auto* manager = getDefaultMemoryManager();
  auto pool = manager->getLeafMemoryPool();
  SubstraitToVeloxPlanValidator validator(pool.get());
  ::substrait::Plan plan;
  auto* project = plan.add_relations()->mutable_root()->mutable_input()->mutable_project();
  ::substrait::Type row;
  row.mutable_struct_()->add_types()->mutable_i64();
  project->mutable_advanced_extension()->mutable_enhancement()->PackFrom(row);
  auto* expression = project->add_expressions();
  expression->mutable_literal()->mutable_list()->add_values()->set_i64(1);

  const auto check = [&](auto validate) {
    // Drop cached capacity so materializing the array literal must ask the global listener.
    pool->release();
    manager->shrink(0);
    reserveError = &jni.original;
    EXPECT_FALSE(atJniBoundary(jni.env(), [&] { validate(); }));
    EXPECT_EQ(jni.pending, &jni.original);
    jni.pending = nullptr;
    EXPECT_TRUE(validate());
  };
  check([&] { return validator.validate(plan); });
  check([&] { return validator.validate(*expression, facebook::velox::ROW({}), {}); });
}

TEST_F(VeloxJniAllocationListenerTest, nextJavaChargeAfterThrowingUnreserveMatchesThePlainListener) {
  constexpr int64_t block = kMemoryReservationBlockSizeDefault;
  for (const auto& backend : {std::string("plain"), std::string(kVeloxBackendKind)}) {
    SCOPED_TRACE(backend);
    auto listener = taskListener(backend);
    BlockAllocationListener blocks(listener.get(), block);
    StdMemoryAllocator heap;
    ListenableMemoryAllocator allocator(&heap, &blocks);
    void* buffer = nullptr;
    ASSERT_TRUE(allocator.allocate(block, &buffer));
    ASSERT_EQ(javaBytes, block);
    unreserveError = &jni.original;
    EXPECT_FALSE(atJniBoundary(jni.env(), [&] { allocator.free(buffer, block); }));
    EXPECT_EQ(jni.pending, &jni.original);
    jni.pending = nullptr;
    ASSERT_EQ(javaBytes, 0);
    calls.clear();
    ASSERT_TRUE(allocator.allocate(block, &buffer));
    EXPECT_EQ(calls, std::vector<jlong>{block});
    EXPECT_EQ(javaBytes, block);
    allocator.free(buffer, block);
    EXPECT_EQ(javaBytes, 0);
  }
}

TEST_F(VeloxJniAllocationListenerTest, detachReleasesGlobalRefImmediatelyWhenPoolsOutliveManager) {
  const auto refsBefore = jni.globalRefs.size();
  auto manager = std::make_unique<VeloxMemoryManager>(kVeloxBackendKind, taskListener(), backendConf());
  ASSERT_EQ(jni.globalRefs.size(), refsBefore + 1);

  std::weak_ptr<facebook::velox::memory::MemoryPool> weakRoot = manager->getAggregateMemoryPool();
  auto child = manager->getAggregateMemoryPool()->addLeafChild("straggler");
  void* buf = child->allocate(1 << 20);
  ASSERT_NE(buf, nullptr);
  calls.clear();

  // Destroying the manager while child still holds a live allocation must immediately release
  // the JNI global ref instead of pinning the Java ReservationListener until process exit.
  manager.reset();
  EXPECT_EQ(jni.globalRefs.size(), refsBefore);
  EXPECT_FALSE(weakRoot.expired());

  // Subsequent free must not call back into Java unreserve.
  child->free(buf, 1 << 20);
  EXPECT_TRUE(calls.empty());

  // Subsequent grow must fail fast without calling back into Java reserve.
  EXPECT_THROW(child->allocate(2 * kMemoryReservationBlockSizeDefault), facebook::velox::VeloxRuntimeError);
  EXPECT_TRUE(calls.empty());

  child.reset();
  VeloxMemoryManager::reapOrphanPools();
  EXPECT_TRUE(weakRoot.expired());
}

} // namespace
} // namespace gluten
