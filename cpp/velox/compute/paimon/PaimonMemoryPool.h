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

#include <folly/ScopeGuard.h>
#include <exception>
#include <limits>
#include <mutex>
#include <utility>

#include "paimon/memory/memory_pool.h"
#include "velox/common/base/Exceptions.h"
#include "velox/common/memory/MemoryPool.h"

namespace gluten {

class PaimonMemoryPool final : public ::paimon::MemoryPool {
 public:
  explicit PaimonMemoryPool(std::shared_ptr<facebook::velox::memory::MemoryPool> pool) : pool_(std::move(pool)) {}

  // Restore the first Velox error on the reader thread before interpreting an
  // SDK failure as a rejected predicate. Successful reads need no locking.
  template <typename F>
  auto call(F&& operation) {
    try {
      auto result = operation();
      if (!result.ok()) {
        rethrowAllocationError();
      }
      return result;
    } catch (const std::bad_alloc&) {
      // Direct SDK allocations can bypass Arrow's conversion to a status.
      rethrowAllocationError();
      throw;
    }
  }

  void* Malloc(uint64_t size, uint64_t alignment) override {
    return resize(0, size, [&] { return allocator_->Malloc(size, alignment); });
  }

  void* Realloc(void* ptr, size_t oldSize, size_t newSize, uint64_t alignment) override {
    return resize(oldSize, newSize, [&] { return allocator_->Realloc(ptr, oldSize, newSize, alignment); });
  }

  void Free(void* ptr, uint64_t size) override {
    if (!ptr) {
      return;
    }
    allocator_->Free(ptr, size);
    if (size != 0) {
      pool_->reportExternalFree(size);
    }
  }

  uint64_t CurrentUsage() const override {
    return allocator_->CurrentUsage();
  }
  uint64_t MaxMemoryUsage() const override {
    return allocator_->MaxMemoryUsage();
  }

 private:
  void rethrowAllocationError() {
    std::lock_guard lock(mutex_);
    if (allocationError_) {
      std::rethrow_exception(allocationError_);
    }
  }

  // Reserve growth before the SDK allocates. Its allocator supports alignments
  // greater than the fixed alignment of the operator's Velox pool.
  template <typename F>
  void* resize(uint64_t oldSize, uint64_t size, F&& allocate) {
    const auto growth = size > oldSize ? size - oldSize : 0;
    if (growth) {
      try {
        VELOX_CHECK_LE(size, std::numeric_limits<int64_t>::max());
        pool_->reportExternalAllocation(growth);
      } catch (...) {
        // Paimon's Arrow adapter only catches bad_alloc on Parquet workers.
        std::lock_guard lock(mutex_);
        if (!allocationError_) {
          allocationError_ = std::current_exception();
        }
        throw std::bad_alloc();
      }
    }
    auto rollback = folly::makeGuard([&] {
      if (growth) {
        pool_->reportExternalFree(growth);
      }
    });
    void* ptr = allocate();
    if (size && !ptr) {
      throw std::bad_alloc();
    }
    rollback.dismiss();
    if (oldSize > size) {
      pool_->reportExternalFree(oldSize - size);
    }
    return ptr;
  }

  const std::unique_ptr<::paimon::MemoryPool> allocator_{::paimon::GetMemoryPool()};
  const std::shared_ptr<facebook::velox::memory::MemoryPool> pool_;
  std::mutex mutex_;
  std::exception_ptr allocationError_;
};

} // namespace gluten
