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

#include "VeloxMemoryManager.h"
#ifdef ENABLE_JEMALLOC_STATS
#include <jemalloc/jemalloc.h>
#endif

#include <atomic>
#include <shared_mutex>

#include <folly/ScopeGuard.h>
#include <folly/SharedMutex.h>

#include "compute/VeloxBackend.h"

#include "velox/common/memory/MallocAllocator.h"
#include "velox/common/memory/MemoryPool.h"
#include "velox/common/process/StackTrace.h"
#include "velox/exec/MemoryReclaimer.h"

#include "config/VeloxConfig.h"
#include "memory/ArrowMemoryPool.h"
#include "utils/Exception.h"

namespace gluten {

using namespace facebook;

struct VeloxMemoryManager::OrphanPoolNode {
  OrphanPoolNode* next{nullptr};
  std::shared_ptr<facebook::velox::memory::MemoryPool> aggregatePool;
  std::shared_ptr<facebook::velox::memory::MemoryPool> leafPool;
  std::vector<std::shared_ptr<facebook::velox::memory::MemoryPool>> heldPools;

  bool hasReservedBytes() const {
    for (const auto& pool : heldPools) {
      if (pool && pool->reservedBytes() != 0) {
        return true;
      }
    }
    if (leafPool && leafPool->reservedBytes() != 0) {
      return true;
    }
    if (aggregatePool && aggregatePool->reservedBytes() != 0) {
      return true;
    }
    return false;
  }

  bool hasPools() const {
    return aggregatePool != nullptr || leafPool != nullptr || !heldPools.empty();
  }
};

class VeloxMemoryManager::OrphanPoolRegistry {
 public:
  static OrphanPoolRegistry& instance() {
    static auto* registry = new OrphanPoolRegistry();
    return *registry;
  }

  void add(OrphanPoolNode* node) noexcept {
    auto* expected = head_.load(std::memory_order_relaxed);
    do {
      node->next = expected;
    } while (!head_.compare_exchange_weak(expected, node, std::memory_order_release, std::memory_order_relaxed));
  }

  size_t reap() {
    if (head_.load(std::memory_order_acquire) == nullptr) {
      return 0;
    }
    auto* current = head_.exchange(nullptr, std::memory_order_acq_rel);
    size_t remaining = 0;
    while (current != nullptr) {
      auto* next = current->next;
      current->next = nullptr;
      if (!current->hasReservedBytes()) {
        current->heldPools.clear();
        current->leafPool.reset();
        current->aggregatePool.reset();
        delete current;
      } else {
        add(current);
        ++remaining;
      }
      current = next;
    }
    return remaining;
  }

 private:
  std::atomic<OrphanPoolNode*> head_{nullptr};
};

std::unordered_map<std::string, std::string> getExtraArbitratorConfigs(
    const facebook::velox::config::ConfigBase& backendConf) {
  auto reservationBlockSize =
      backendConf.get<uint64_t>(kMemoryReservationBlockSize, kMemoryReservationBlockSizeDefault);
  auto memInitCapacity = backendConf.get<uint64_t>(kVeloxMemInitCapacity, kVeloxMemInitCapacityDefault);
  auto memReclaimMaxWaitMs = backendConf.get<uint64_t>(kVeloxMemReclaimMaxWaitMs, kVeloxMemReclaimMaxWaitMsDefault);

  std::unordered_map<std::string, std::string> extraArbitratorConfigs;
  extraArbitratorConfigs[std::string(kMemoryPoolInitialCapacity)] = folly::to<std::string>(memInitCapacity) + "B";
  extraArbitratorConfigs[std::string(kMemoryPoolTransferCapacity)] = folly::to<std::string>(reservationBlockSize) + "B";
  extraArbitratorConfigs[std::string(kMemoryReclaimMaxWaitMs)] = folly::to<std::string>(memReclaimMaxWaitMs) + "ms";

  return extraArbitratorConfigs;
}

namespace {

/// Thread-safe wrapper around a per-task AllocationListener that supports non-blocking,
/// re-entrancy-safe detachment when the owning VeloxMemoryManager is destroyed while
/// native memory pools are still referenced by background threads or delayed buffers.
///
/// Once detached:
/// - Positive allocation requests fail fast with VELOX_MEM_ALLOC_ERROR instead of calling
///   into a finished Spark TaskMemoryManager or allocating unbounded off-heap memory.
/// - Negative (free/shrink) callbacks become no-ops so native memory can still be freed
///   safely without touching freed Java/Spark state.
/// - The underlying delegate (and its JNI global ref) is dropped outside the lock so any
///   in-flight JNI callback completes safely without deadlock or use-after-DeleteGlobalRef.
class DetachableAllocationListener final : public AllocationListener {
 public:
  explicit DetachableAllocationListener(std::unique_ptr<AllocationListener> delegate)
      : delegate_(std::shared_ptr<AllocationListener>(std::move(delegate))) {}

  void allocationChanged(int64_t diff) override {
    if (diff == 0) {
      return;
    }
    std::shared_ptr<AllocationListener> delegate;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      delegate = delegate_;
    }
    if (!delegate) {
      if (diff > 0) {
        VELOX_MEM_ALLOC_ERROR("VeloxMemoryManager has been released.");
      }
      return;
    }
    delegate->allocationChanged(diff);
  }

  int64_t currentBytes() override {
    std::shared_ptr<AllocationListener> delegate;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      delegate = delegate_;
    }
    return delegate ? delegate->currentBytes() : 0;
  }

  int64_t peakBytes() override {
    std::shared_ptr<AllocationListener> delegate;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      delegate = delegate_;
    }
    return delegate ? delegate->peakBytes() : 0;
  }

  void detach() override {
    std::shared_ptr<AllocationListener> old;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      old = std::move(delegate_);
    }
    if (old) {
      old->detach();
    }
  }

 private:
  mutable std::mutex mutex_;
  std::shared_ptr<AllocationListener> delegate_;
};

/// Process-wide MemoryArbitrator that routes each root MemoryPool to its own task-scoped
/// AllocationListener and arbitration configs.
///
/// Locking discipline: mutex_ ONLY protects the pendingContexts_ and entries_ maps. Every
/// pool operation (growPool, shrinkPool, reclaim) and every listener_->allocationChanged()
/// callback runs strictly OUTSIDE mutex_ to prevent ABBA / writer-starvation deadlocks when
/// Spark's reserve() triggers a re-entrant shrink() or reclaim() on the same thread.
class RoutingListenableArbitrator final : public velox::memory::MemoryArbitrator {
 public:
  struct PoolContext {
    std::shared_ptr<AllocationListener> listener;
    uint64_t transferCapacity{kDefaultMemoryPoolTransferCapacity};
    uint64_t reclaimMaxWaitMs{3600000};
  };

  RoutingListenableArbitrator(const Config& config, uint64_t defaultTransferCapacity, uint64_t defaultReclaimMaxWaitMs)
      : MemoryArbitrator(config),
        defaultTransferCapacity_(defaultTransferCapacity),
        defaultReclaimMaxWaitMs_(defaultReclaimMaxWaitMs) {}

  std::string kind() const override {
    return kind_;
  }

  void shutdown() override {}

  void registerPoolContext(const std::string& poolName, PoolContext context) {
    std::unique_lock guard{mutex_};
    const auto [_, inserted] = pendingContexts_.emplace(poolName, std::move(context));
    VELOX_CHECK(inserted, "Duplicate pending pool context for {}", poolName);
  }

  void unregisterPendingPoolContext(const std::string& poolName) noexcept {
    std::unique_lock guard{mutex_};
    pendingContexts_.erase(poolName);
  }

  void addPool(const std::shared_ptr<velox::memory::MemoryPool>& pool) override {
    VELOX_CHECK_EQ(pool->capacity(), 0);

    std::unique_lock guard{mutex_};
    auto it = pendingContexts_.find(pool->name());
    PoolContext ctx;
    if (it != pendingContexts_.end()) {
      ctx = std::move(it->second);
      pendingContexts_.erase(it);
    } else {
      ctx = PoolContext{
          .listener = AllocationListener::noop(),
          .transferCapacity = defaultTransferCapacity_,
          .reclaimMaxWaitMs = defaultReclaimMaxWaitMs_};
    }
    const auto [_, inserted] = entries_.emplace(pool.get(), PoolEntry{pool->weak_from_this(), std::move(ctx)});
    VELOX_CHECK(inserted, "Duplicate root pool registered in RoutingListenableArbitrator: {}", pool->name());
  }

  void removePool(velox::memory::MemoryPool* pool) override {
    // removePool() is invoked from MemoryPoolImpl::~MemoryPoolImpl() (via dropPool()),
    // which is implicitly noexcept(true). Never throw from this path or the process will
    // immediately std::terminate().
    if (pool->reservedBytes() != 0) {
      LOG(ERROR) << "Memory pool " << pool->name() << " still has " << pool->reservedBytes()
                 << " reserved bytes on removal.";
    }

    PoolContext ctx;
    bool found = false;
    {
      std::unique_lock guard{mutex_};
      auto it = entries_.find(pool);
      if (it != entries_.end()) {
        ctx = std::move(it->second.context);
        entries_.erase(it);
        found = true;
      }
    }
    if (!found) {
      LOG(ERROR) << "Memory pool " << pool->name() << " not found in RoutingListenableArbitrator on removal.";
    }

    try {
      const uint64_t freeBytes = shrinkPool(pool, 0);
      if (freeBytes > 0 && ctx.listener != nullptr) {
        ctx.listener->allocationChanged(-static_cast<int64_t>(freeBytes));
      }
    } catch (const std::exception& e) {
      LOG(ERROR) << "Caught exception while shrinking pool " << pool->name() << " on removal: " << e.what();
    }
  }

  void growCapacity(velox::memory::MemoryPool* pool, uint64_t targetBytes) override {
    // Set arbitration context to allow memory over-use during recursive arbitration.
    // See MemoryPoolImpl::maybeIncrementReservation.
    velox::memory::ScopedMemoryArbitrationContext ctx{};
    auto* root = pool->root();
    PoolContext poolCtx = lookupContextOrThrow(root);
    growCapacityInternal(root, targetBytes, poolCtx);
  }

  uint64_t shrinkCapacity(velox::memory::MemoryPool* pool, uint64_t targetBytes) override {
    auto* root = pool->root();
    PoolContext poolCtx = lookupContextOrThrow(root);
    return shrinkCapacityInternal(root, targetBytes, poolCtx.listener.get());
  }

  uint64_t shrinkCapacity(uint64_t targetBytes, bool allowSpill, bool allowAbort) override {
    velox::memory::ScopedMemoryArbitrationContext ctx{};
    std::vector<std::pair<std::shared_ptr<velox::memory::MemoryPool>, PoolContext>> snapshot;
    {
      std::shared_lock guard{mutex_};
      snapshot.reserve(entries_.size());
      for (const auto& [_, entry] : entries_) {
        if (auto locked = entry.pool.lock()) {
          snapshot.emplace_back(std::move(locked), entry.context);
        }
      }
    }
    uint64_t totalReclaimed = 0;
    for (auto& [pool, poolCtx] : snapshot) {
      if (targetBytes > 0 && totalReclaimed >= targetBytes) {
        break;
      }
      const uint64_t remaining = targetBytes == 0 ? 0 : targetBytes - totalReclaimed;
      if (allowSpill) {
        facebook::velox::exec::MemoryReclaimer::Stats status;
        pool->reclaim(remaining, poolCtx.reclaimMaxWaitMs, status);
      }
      totalReclaimed += shrinkCapacityInternal(pool.get(), 0, poolCtx.listener.get());
    }
    return totalReclaimed;
  }

  uint64_t reclaimAndShrink(velox::memory::MemoryPool* pool, uint64_t targetBytes) {
    velox::memory::ScopedMemoryArbitrationContext ctx{};
    auto* root = pool->root();
    PoolContext poolCtx = lookupContextOrThrow(root);
    facebook::velox::exec::MemoryReclaimer::Stats status;
    root->reclaim(targetBytes, poolCtx.reclaimMaxWaitMs, status);
    return shrinkCapacityInternal(root, 0, poolCtx.listener.get());
  }

  Stats stats() const override {
    return Stats{};
  }

  std::string toString() const override {
    return fmt::format("ARBITRATOR[{}] CAPACITY {} {}", kind_, velox::succinctBytes(capacity()), stats().toString());
  }

 private:
  struct PoolEntry {
    std::weak_ptr<velox::memory::MemoryPool> pool;
    PoolContext context;
  };

  PoolContext lookupContextOrThrow(velox::memory::MemoryPool* root) const {
    std::shared_lock guard{mutex_};
    auto it = entries_.find(root);
    VELOX_CHECK(
        it != entries_.end(), "Root memory pool {} is not registered in RoutingListenableArbitrator", root->name());
    return it->second.context;
  }

  void growCapacityInternal(velox::memory::MemoryPool* pool, uint64_t bytes, const PoolContext& poolCtx) {
    // Since
    // https://github.com/facebookincubator/velox/pull/9557/files#diff-436e44b7374032f8f5d7eb45869602add6f955162daa2798d01cc82f8725724dL812-L820,
    // We should pass bytes as parameter "reservationBytes" when calling ::grow.
    auto freeBytes = pool->freeBytes();
    if (freeBytes > bytes) {
      if (growPool(pool, 0, bytes)) {
        return;
      }
    }
    const uint64_t reclaimedFreeBytes = shrinkPool(pool, 0);
    const uint64_t neededBytes =
        reclaimedFreeBytes >= bytes ? 0 : velox::bits::roundUp(bytes - reclaimedFreeBytes, poolCtx.transferCapacity);
    if (neededBytes > 0) {
      try {
        poolCtx.listener->allocationChanged(static_cast<int64_t>(neededBytes));
      } catch (const std::exception&) {
        VLOG(2) << "RoutingListenableArbitrator growCapacityInternal failed, stacktrace: "
                << velox::process::StackTrace().toString();
        // If allocationChanged failed, we need to free the reclaimed bytes.
        if (reclaimedFreeBytes > 0) {
          try {
            poolCtx.listener->allocationChanged(-static_cast<int64_t>(reclaimedFreeBytes));
          } catch (const std::exception& unreserveErr) {
            LOG(WARNING) << "Failed to unreserve reclaimed bytes after growCapacity failure: " << unreserveErr.what();
          }
        }
        std::rethrow_exception(std::current_exception());
      }
    }
    auto ret = growPool(pool, reclaimedFreeBytes + neededBytes, bytes);
    VELOX_CHECK(
        ret,
        "{} failed to grow {} bytes, current state {}",
        pool->name(),
        velox::succinctBytes(bytes),
        pool->toString());
  }

  uint64_t shrinkCapacityInternal(velox::memory::MemoryPool* pool, uint64_t bytes, AllocationListener* listener) {
    uint64_t freeBytes = shrinkPool(pool, bytes);
    if (freeBytes > 0) {
      listener->allocationChanged(-static_cast<int64_t>(freeBytes));
    }
    return freeBytes;
  }

  const uint64_t defaultTransferCapacity_;
  const uint64_t defaultReclaimMaxWaitMs_;

  mutable folly::SharedMutex mutex_;
  inline static std::string kind_ = "GLUTEN";
  std::unordered_map<std::string, PoolContext> pendingContexts_;
  std::unordered_map<velox::memory::MemoryPool*, PoolEntry> entries_;
};

/// Process-wide immortal Velox MemoryManager shared by all VeloxMemoryManager instances.
/// Keeping the MemoryManager process-scoped eliminates per-task MemoryManager destruction
/// (which SIGABRTs via ~MemoryManager()'s VELOX_FAIL whenever any pool is still alive),
/// removes global ArbitratorFactoryRegister contention and redundant per-task allocators/
/// system pools, and guarantees orphaned pools never observe a dangling manager pointer.
struct SharedVeloxMemoryManager {
  velox::memory::MemoryManager* memoryManager;
  RoutingListenableArbitrator* arbitrator;
};

SharedVeloxMemoryManager& getSharedVeloxMemoryManager(const facebook::velox::config::ConfigBase& backendConf) {
  static SharedVeloxMemoryManager* instance = [&]() {
    constexpr const char* kArbitratorKind = "GLUTEN_ROUTING";
    const auto defaultTransferCapacity =
        backendConf.get<uint64_t>(kMemoryReservationBlockSize, kMemoryReservationBlockSizeDefault);
    const auto defaultReclaimMaxWaitMs =
        backendConf.get<uint64_t>(kVeloxMemReclaimMaxWaitMs, kVeloxMemReclaimMaxWaitMsDefault);
    const bool registered = velox::memory::MemoryArbitrator::registerFactory(
        kArbitratorKind,
        [defaultTransferCapacity, defaultReclaimMaxWaitMs](
            const velox::memory::MemoryArbitrator::Config& config) -> std::unique_ptr<velox::memory::MemoryArbitrator> {
          return std::make_unique<RoutingListenableArbitrator>(
              config, defaultTransferCapacity, defaultReclaimMaxWaitMs);
        });
    GLUTEN_CHECK(registered, "Failed to register RoutingListenableArbitrator factory");
    auto unregisterGuard =
        folly::makeGuard([&]() { velox::memory::MemoryArbitrator::unregisterFactory(kArbitratorKind); });

    velox::memory::MemoryManager::Options mmOptions;
    mmOptions.alignment = velox::memory::MemoryAllocator::kDefaultAlignment;
    mmOptions.trackDefaultUsage = true;
    // Task-level leak reporting and deferred reclamation are handled by VeloxMemoryManager.
    // The shared process-wide manager itself is intentionally immortal.
    mmOptions.checkUsageLeak = false;
    mmOptions.coreOnAllocationFailureEnabled = false;
    mmOptions.allocatorCapacity = velox::memory::kMaxMemory;
    mmOptions.mallocContiguousEnabled =
        backendConf.get<bool>(kMallocContiguousEnabled, kMallocContiguousEnabledDefault);
    mmOptions.arbitratorKind = kArbitratorKind;
    mmOptions.extraArbitratorConfigs = getExtraArbitratorConfigs(backendConf);

    auto* mm = new velox::memory::MemoryManager(mmOptions);
    auto* arb = dynamic_cast<RoutingListenableArbitrator*>(mm->arbitrator());
    GLUTEN_CHECK(arb != nullptr, "Shared Velox MemoryManager arbitrator is not RoutingListenableArbitrator");
    return new SharedVeloxMemoryManager{mm, arb};
  }();
  return *instance;
}

MemoryUsageStats collectVeloxMemoryUsageStats(const velox::memory::MemoryPool* pool) {
  MemoryUsageStats stats;
  stats.set_current(pool->usedBytes());
  stats.set_peak(pool->peakBytes());
  // walk down root and all children
  pool->visitChildren([&](velox::memory::MemoryPool* pool) -> bool {
    stats.mutable_children()->emplace(pool->name(), collectVeloxMemoryUsageStats(pool));
    return true;
  });
  return stats;
}

MemoryUsageStats collectGlutenAllocatorMemoryUsageStats(
    const std::unordered_map<std::string, std::weak_ptr<ArrowMemoryPool>>& arrowPools) {
  MemoryUsageStats stats;
  int64_t totalBytes = 0;
  int64_t peakBytes = 0;

  for (const auto& [name, ptr] : arrowPools) {
    auto pool = ptr.lock();
    if (pool == nullptr) {
      continue;
    }

    MemoryUsageStats poolStats;
    const auto allocated = pool->bytes_allocated();
    const auto peak = pool->max_memory();
    poolStats.set_current(allocated);
    poolStats.set_peak(peak);

    stats.mutable_children()->emplace(name, poolStats);

    totalBytes += allocated;
    peakBytes = std::max(peakBytes, peak);
  }

  stats.set_current(totalBytes);
  stats.set_peak(peakBytes);
  return stats;
}

void logMemoryUsageStats(
    MemoryUsageStats stats,
    const std::string& name,
    const std::string& logPrefix,
    std::stringstream& ss) {
  ss << logPrefix << "+- " << name << " (used: " << velox::succinctBytes(stats.current())
     << ", peak: " << velox::succinctBytes(stats.peak()) << ")\n";
  if (stats.children_size() > 0) {
    for (auto it = stats.children().begin(); it != stats.children().end(); ++it) {
      logMemoryUsageStats(it->second, it->first, logPrefix + "   ", ss);
    }
  }
}

int64_t shrinkVeloxMemoryPool(velox::memory::MemoryManager* mm, velox::memory::MemoryPool* pool, int64_t size) {
  std::string poolName{pool->root()->name() + "/" + pool->name()};
  std::string logPrefix{"Shrink[" + poolName + "]: "};
  VLOG(2) << logPrefix << "Trying to shrink " << size << " bytes of data...";
  VLOG(2) << logPrefix << "Pool has reserved " << pool->usedBytes() << "/" << pool->root()->reservedBytes() << "/"
          << pool->root()->capacity() << "/" << pool->root()->maxCapacity() << " bytes.";
  if (VLOG_IS_ON(2)) {
    std::stringstream ss;
    ss << logPrefix << "Velox memory usage stats:\n";
    logMemoryUsageStats(collectVeloxMemoryUsageStats(pool), poolName, logPrefix, ss);
    VLOG(2) << ss.str();
  }
  VLOG(2) << logPrefix << "Shrinking...";
  auto shrunken = mm->arbitrator()->shrinkCapacity(pool, 0);
  VLOG(2) << logPrefix << shrunken << " bytes released from shrinking.";
  return shrunken;
}

void holdInternal(
    std::vector<std::shared_ptr<facebook::velox::memory::MemoryPool>>& heldVeloxPools,
    const velox::memory::MemoryPool* pool) {
  pool->visitChildren([&](velox::memory::MemoryPool* child) -> bool {
    auto shared = child->shared_from_this();
    heldVeloxPools.push_back(shared);
    holdInternal(heldVeloxPools, child);
    return true;
  });
}

} // namespace

VeloxMemoryManager::VeloxMemoryManager(
    const std::string& kind,
    std::unique_ptr<AllocationListener> listener,
    const facebook::velox::config::ConfigBase& backendConf)
    : MemoryManager(kind),
      listener_(std::make_shared<DetachableAllocationListener>(std::move(listener))),
      pools_(std::make_unique<OrphanPoolNode>()) {
  OrphanPoolRegistry::instance().reap();

  auto reservationBlockSize =
      backendConf.get<uint64_t>(kMemoryReservationBlockSize, kMemoryReservationBlockSizeDefault);
  auto memReclaimMaxWaitMs = backendConf.get<uint64_t>(kVeloxMemReclaimMaxWaitMs, kVeloxMemReclaimMaxWaitMsDefault);

  blockListener_ = std::make_shared<BlockAllocationListener>(listener_, reservationBlockSize);
  defaultArrowPool_ = std::make_shared<ArrowMemoryPool>(blockListener_);
  arrowPools_.emplace("default", defaultArrowPool_);

  auto& shared = getSharedVeloxMemoryManager(backendConf);
  veloxMemoryManager_ = shared.memoryManager;

  static std::atomic<uint64_t> rootPoolId{0};
  const std::string rootPoolName = "root." + std::to_string(rootPoolId.fetch_add(1, std::memory_order_relaxed));

  shared.arbitrator->registerPoolContext(
      rootPoolName,
      RoutingListenableArbitrator::PoolContext{
          .listener = listener_, .transferCapacity = reservationBlockSize, .reclaimMaxWaitMs = memReclaimMaxWaitMs});
  auto pendingGuard = folly::makeGuard([&]() { shared.arbitrator->unregisterPendingPoolContext(rootPoolName); });

  pools_->aggregatePool = veloxMemoryManager_->addRootPool(
      rootPoolName,
      velox::memory::kMaxMemory, // the 3rd capacity
      facebook::velox::memory::MemoryReclaimer::create());
  pendingGuard.dismiss();

  pools_->leafPool = pools_->aggregatePool->addLeafChild("default_leaf");
}

std::shared_ptr<facebook::velox::memory::MemoryPool> VeloxMemoryManager::getAggregateMemoryPool() const {
  return pools_->aggregatePool;
}

std::shared_ptr<facebook::velox::memory::MemoryPool> VeloxMemoryManager::getLeafMemoryPool() const {
  return pools_->leafPool;
}

std::shared_ptr<arrow::MemoryPool> VeloxMemoryManager::getOrCreateArrowMemoryPool(const std::string& name) {
  std::lock_guard<std::mutex> l(mutex_);
  if (const auto it = arrowPools_.find(name); it != arrowPools_.end()) {
    if (auto pool = it->second.lock()) {
      return pool;
    }
    arrowPools_.erase(name);
  }

  auto pool = std::make_shared<ArrowMemoryPool>(blockListener_);
  arrowPools_.emplace(name, pool);
  return pool;
}

const MemoryUsageStats VeloxMemoryManager::collectMemoryUsageStats() const {
  MemoryUsageStats stats;
  stats.set_current(listener_->currentBytes());
  stats.set_peak(listener_->peakBytes());
  {
    std::lock_guard<std::mutex> l(mutex_);
    stats.mutable_children()->emplace("gluten::MemoryAllocator", collectGlutenAllocatorMemoryUsageStats(arrowPools_));
  }
  stats.mutable_children()->emplace(
      pools_->aggregatePool->name(), collectVeloxMemoryUsageStats(pools_->aggregatePool.get()));
  return stats;
}

const int64_t VeloxMemoryManager::shrink(int64_t size) {
  return shrinkVeloxMemoryPool(veloxMemoryManager_, pools_->aggregatePool.get(), size);
}

uint64_t VeloxMemoryManager::reclaim(uint64_t targetBytes) {
  auto* arbitrator = dynamic_cast<RoutingListenableArbitrator*>(veloxMemoryManager_->arbitrator());
  VELOX_CHECK_NOT_NULL(arbitrator);
  return arbitrator->reclaimAndShrink(pools_->aggregatePool.get(), targetBytes);
}

void VeloxMemoryManager::hold() {
  holdInternal(pools_->heldPools, pools_->aggregatePool.get());
}

size_t VeloxMemoryManager::reapOrphanPools() {
  return OrphanPoolRegistry::instance().reap();
}

bool VeloxMemoryManager::tryDestructSafe() {
  // Velox memory pools are considered safe to drop when no allocations are reserved.
  // If any pool still has reservedBytes() != 0, a live Buffer or exported ArrowArray may hold
  // a raw MemoryPool* pointing to it; dropping the pool now would cause a use-after-free.
  if (pools_->hasReservedBytes()) {
    return false;
  }

  pools_->heldPools.clear();
  pools_->leafPool.reset();

  if (pools_->aggregatePool != nullptr) {
    std::weak_ptr<facebook::velox::memory::MemoryPool> weakRoot = pools_->aggregatePool;
    pools_->aggregatePool.reset();
    if (!weakRoot.expired()) {
      VLOG(2) << "Attempt to destruct VeloxMemoryManager found external references still holding the root pool.";
      return false;
    }
  }

  // Applies similar rule for Arrow memory pools.
  bool arrowPoolOutstanding = false;
  {
    std::lock_guard<std::mutex> l(mutex_);
    arrowPoolOutstanding =
        !arrowPools_.empty() && std::any_of(arrowPools_.begin(), arrowPools_.end(), [&](const auto& entry) {
          auto pool = entry.second.lock();
          if (pool == nullptr) {
            return false;
          }
          return pool->bytes_allocated() != 0;
        });
    if (!arrowPoolOutstanding) {
      arrowPools_.clear();
    }
  }
  if (arrowPoolOutstanding) {
    VLOG(2) << "Attempt to destruct VeloxMemoryManager failed because there are still outstanding Arrow memory pools.";
    return false;
  }

  // Successfully destructed.
  return true;
}

VeloxMemoryManager::~VeloxMemoryManager() {
  OrphanPoolRegistry::instance().reap();
  const bool destructed = tryDestructSafe();
  if (!destructed) {
    const std::string poolName =
        pools_->aggregatePool != nullptr ? pools_->aggregatePool->name() : "<already-released>";
    const uint64_t reservedBytes = pools_->aggregatePool != nullptr ? pools_->aggregatePool->reservedBytes() : 0;
    LOG(ERROR) << "Failed to cleanly release Velox memory manager (rootPool=" << poolName
               << ", reservedBytes=" << reservedBytes
               << ") as there are still outstanding memory resources. Detaching allocation listener"
               << (pools_->hasPools() ? " and deferring pool reclamation." : ".");

    // Detach the Java/Spark listener immediately so we do not pin JNI global references or
    // allow straggler threads to reserve against a finished TaskMemoryManager.
    listener_->detach();

    // If pools still have live reservations, defer their destruction via the lock-free,
    // zero-allocation OrphanPoolRegistry until the reservations drain to zero.
    // If only external shared_ptrs keep the root pool alive (pools_ is already empty), the
    // root pool will self-destruct and unregister automatically when the last external ref drops.
    if (pools_->hasPools()) {
      OrphanPoolRegistry::instance().add(pools_.release());
    }
  }
#ifdef ENABLE_JEMALLOC_STATS
  malloc_stats_print(nullptr, nullptr, nullptr);
#endif
}

VeloxMemoryManager* getDefaultMemoryManager() {
  return VeloxBackend::get()->getGlobalMemoryManager();
}

std::shared_ptr<velox::memory::MemoryPool> defaultLeafVeloxMemoryPool() {
  return getDefaultMemoryManager()->getLeafMemoryPool();
}

} // namespace gluten
