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

#include "VeloxRuntime.h"

#include <arrow/c/bridge.h>
#include <arrow/c/helpers.h>
#include <operators/plannodes/RowVectorStream.h>

#include <algorithm>
#include <condition_variable>
#include <filesystem>
#include <mutex>
#include <unordered_map>

#include <folly/ScopeGuard.h>

#include "VeloxBackend.h"
#include "compute/ResultIterator.h"
#include "compute/Runtime.h"
#include "compute/VeloxPlanConverter.h"
#include "compute/delta/DeltaConnector.h"
#include "config/VeloxConfig.h"
#include "operators/plannodes/IteratorSplit.h"
#include "operators/serializer/VeloxRowToColumnarConverter.h"
#include "shuffle/VeloxShuffleReader.h"
#include "shuffle/VeloxShuffleWriter.h"
#include "utils/ConfigExtractor.h"
#include "utils/VeloxArrowUtils.h"
#include "utils/VeloxWholeStageDumper.h"
#include "velox/common/process/StackTrace.h"
#include "velox/vector/arrow/Bridge.h"

DECLARE_bool(velox_exception_user_stacktrace_enabled);
DECLARE_bool(velox_memory_use_hugepages);
DECLARE_bool(velox_memory_pool_capacity_transfer_across_tasks);

#ifdef ENABLE_HDFS
#include "operators/writer/VeloxParquetDataSourceHDFS.h"
#endif

#ifdef ENABLE_S3
#include "operators/writer/VeloxParquetDataSourceS3.h"
#endif

#ifdef ENABLE_GCS
#include "operators/writer/VeloxParquetDataSourceGCS.h"
#endif

#ifdef ENABLE_ABFS
#include "operators/writer/VeloxParquetDataSourceABFS.h"
#endif

#ifdef GLUTEN_ENABLE_GPU
#include "operators/serializer/VeloxGpuColumnarBatchSerializer.h"
#endif

#ifdef ENABLE_KAFKA
#include "operators/reader/KafkaSplitInfo.h"
#endif

using namespace facebook;

namespace gluten {

namespace {

class HookedExecutor final : public folly::Executor, public std::enable_shared_from_this<HookedExecutor> {
 public:
  HookedExecutor(
      folly::Executor* parent,
      std::string name,
      std::shared_ptr<ThreadInitializer> initializer,
      bool debug,
      std::chrono::milliseconds joinTimeout)
      : parent_(parent),
        name_(std::move(name)),
        initializer_(std::move(initializer)),
        debug_(debug),
        joinTimeout_(joinTimeout),
        state_(std::make_shared<State>()) {}

  // NOTE: Do not call join() in ~HookedExecutor(). If shutdownAndJoin() times out, a straggler
  // task's captured shared_ptr<HookedExecutor> keeps this object alive until the task completes
  // on a worker thread, at which point ~HookedExecutor() runs on that worker thread.
  ~HookedExecutor() override = default;

  void shutdownAndJoin() {
    state_->shuttingDown.store(true, std::memory_order_seq_cst);
    if (!join()) {
      LOG(WARNING) << "Timed out waiting for hooked executor " << name_ << " to finish after " << joinTimeout_.count()
                   << " ms.";
      if (debug_) {
        dumpOutstandingTasks();
      }
    }
  }

  uint8_t getNumPriorities() const override {
    return parent_ == nullptr ? 1 : parent_->getNumPriorities();
  }

  const std::string& name() const {
    return name_;
  }

  void dumpOutstandingTasks() const {
    if (!debug_) {
      return;
    }
    std::lock_guard<std::mutex> lock(state_->taskMutex);
    if (state_->inFlightTasks.empty()) {
      LOG(WARNING) << "Hooked executor " << name_ << " timed out with no tracked in-flight tasks.";
      return;
    }
    for (const auto& [taskId, info] : state_->inFlightTasks) {
      const auto elapsedMs =
          std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - info.enqueueTime)
              .count();
      LOG(WARNING) << "Outstanding task in hooked executor " << name_ << ": taskId=" << taskId
                   << ", elapsedMs=" << elapsedMs << ", priority=" << static_cast<int32_t>(info.priority)
                   << ", submitStacktrace:\n"
                   << info.submitStacktrace;
    }
  }

 private:
  struct TaskInfo {
    std::chrono::steady_clock::time_point enqueueTime;
    int8_t priority;
    std::string submitStacktrace;
  };

  struct State {
    std::atomic<bool> shuttingDown{false};
    std::atomic<uint64_t> nextTaskId{0};
    std::atomic<size_t> inFlight{0};
    std::mutex mutex;
    std::condition_variable cv;
    std::mutex taskMutex;
    std::unordered_map<uint64_t, TaskInfo> inFlightTasks;
  };

  bool join() {
    std::unique_lock<std::mutex> lock(state_->mutex);
    return state_->cv.wait_for(
        lock, joinTimeout_, [&] { return state_->inFlight.load(std::memory_order_seq_cst) == 0; });
  }

  void decrementInFlight() noexcept {
    if (state_->inFlight.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      std::lock_guard<std::mutex> lock(state_->mutex);
      state_->cv.notify_all();
    }
  }

  void submit(folly::Func func, std::optional<int8_t> priority) {
    GLUTEN_CHECK(parent_ != nullptr, "Parent executor is null.");
    if (state_->shuttingDown.load(std::memory_order_acquire)) {
      VLOG(2) << "Dropping task submitted to shutting-down hooked executor " << name_;
      return;
    }
    state_->inFlight.fetch_add(1, std::memory_order_seq_cst);
    // Re-check after incrementing inFlight so shutdownAndJoin() cannot observe inFlight == 0
    // while a concurrent submit() slips past shuttingDown.
    if (state_->shuttingDown.load(std::memory_order_seq_cst)) {
      decrementInFlight();
      VLOG(2) << "Dropping task submitted to shutting-down hooked executor " << name_;
      return;
    }
    const auto taskId = state_->nextTaskId.fetch_add(1, std::memory_order_relaxed);
    try {
      auto wrapped = wrap(std::move(func), priority.value_or(0), taskId);
      if (priority.has_value()) {
        parent_->addWithPriority(std::move(wrapped), *priority);
      } else {
        parent_->add(std::move(wrapped));
      }
    } catch (...) {
      if (debug_) {
        std::lock_guard<std::mutex> lock(state_->taskMutex);
        state_->inFlightTasks.erase(taskId);
      }
      decrementInFlight();
      throw;
    }
  }

 public:
  void add(folly::Func func) override {
    submit(std::move(func), std::nullopt);
  }

  void addWithPriority(folly::Func func, int8_t priority) override {
    submit(std::move(func), priority);
  }

  folly::Func wrap(folly::Func func, int8_t priority, uint64_t taskId) {
    auto self = shared_from_this();
    auto initializer = initializer_;
    auto state = state_;
    const auto taskName = name_ + std::to_string(taskId);
    if (debug_) {
      TaskInfo info{
          .enqueueTime = std::chrono::steady_clock::now(),
          .priority = priority,
          .submitStacktrace = velox::process::StackTrace().toString()};
      std::lock_guard<std::mutex> lock(state->taskMutex);
      state->inFlightTasks[taskId] = std::move(info);
    }
    const auto debug = debug_;
    return [func = std::move(func),
            self = std::move(self),
            initializer = std::move(initializer),
            state,
            debug,
            taskId,
            taskName]() mutable {
      auto markDone = folly::makeGuard([&] {
        if (debug) {
          std::lock_guard<std::mutex> lock(state->taskMutex);
          state->inFlightTasks.erase(taskId);
        }
        if (state->inFlight.fetch_sub(1, std::memory_order_acq_rel) == 1) {
          std::lock_guard<std::mutex> lock(state->mutex);
          state->cv.notify_all();
        }
      });
      GLUTEN_CHECK(initializer != nullptr, "ThreadInitializer is null.");
      initializer->initialize(taskName);
      auto invokeDestroyer = folly::makeGuard([&] { initializer->destroy(taskName); });
      // Destroy the submitted callable and all of its captures before
      // decrementing inFlight_. Some async tasks capture AsyncLoadHolder,
      // which keeps a MemoryPool alive until the callable itself is
      // destroyed. If we decrement inFlight_ first, HookedExecutor can
      // appear drained and let VeloxRuntime teardown proceed while the
      // holder is still alive, causing MemoryManager destruction to race
      // with outstanding task-owned resources.
      auto localFunc = std::move(func);
      localFunc();
    };
  }

  folly::Executor* parent_;
  std::string name_;
  std::shared_ptr<ThreadInitializer> initializer_;
  bool debug_;
  std::chrono::milliseconds joinTimeout_;
  std::shared_ptr<State> state_;
};

std::shared_ptr<folly::Executor> makeHookedExecutor(
    folly::Executor* parent,
    const std::string& name,
    std::shared_ptr<ThreadInitializer> initializer,
    bool debug,
    std::chrono::milliseconds joinTimeout) {
  if (parent == nullptr) {
    return nullptr;
  }
  return std::make_shared<HookedExecutor>(parent, name, std::move(initializer), debug, joinTimeout);
}

void shutdownHookedExecutor(std::shared_ptr<folly::Executor>& executor) {
  if (auto hooked = std::dynamic_pointer_cast<HookedExecutor>(executor)) {
    hooked->shutdownAndJoin();
  }
  executor.reset();
}

std::string makeScopedConnectorId(const std::string& base, uint64_t runtimeId) {
  return fmt::format("{}-runtime-{}", base, runtimeId);
}

VeloxConnectorIds makeScopedConnectorIds(uint64_t runtimeId) {
  return VeloxConnectorIds{
      .hive = makeScopedConnectorId(kHiveConnectorId, runtimeId),
      .iceberg = makeScopedConnectorId(kIcebergConnectorId, runtimeId),
      .delta = makeScopedConnectorId(delta::DeltaConnectorFactory::kDeltaConnectorName, runtimeId),
      .iterator = makeScopedConnectorId(kIteratorConnectorId, runtimeId),
      .kafka = makeScopedConnectorId(kKafkaConnectorId, runtimeId),
      .cudfHive = makeScopedConnectorId(kCudfHiveConnectorId, runtimeId)};
}

} // namespace

VeloxRuntime::VeloxRuntime(
    const std::string& kind,
    VeloxMemoryManager* vmm,
    ThreadManager* threadManager,
    const std::unordered_map<std::string, std::string>& confMap)
    : Runtime(kind, vmm, threadManager, confMap) {
  // Refresh session config.
  veloxCfg_ =
      std::make_shared<facebook::velox::config::ConfigBase>(std::unordered_map<std::string, std::string>(confMap_));
  debugModeEnabled_ = veloxCfg_->get<bool>(kDebugModeEnabled, false);
  FLAGS_minloglevel = veloxCfg_->get<uint32_t>(kGlogSeverityLevel, FLAGS_minloglevel);
  FLAGS_v = veloxCfg_->get<uint32_t>(kGlogVerboseLevel, FLAGS_v);
  FLAGS_velox_exception_user_stacktrace_enabled =
      veloxCfg_->get<bool>(kEnableUserExceptionStacktrace, FLAGS_velox_exception_user_stacktrace_enabled);
  FLAGS_velox_exception_system_stacktrace_enabled =
      veloxCfg_->get<bool>(kEnableSystemExceptionStacktrace, FLAGS_velox_exception_system_stacktrace_enabled);
  FLAGS_velox_memory_use_hugepages = veloxCfg_->get<bool>(kMemoryUseHugePages, FLAGS_velox_memory_use_hugepages);
  FLAGS_velox_memory_pool_capacity_transfer_across_tasks = veloxCfg_->get<bool>(
      kMemoryPoolCapacityTransferAcrossTasks, FLAGS_velox_memory_pool_capacity_transfer_across_tasks);

  static std::atomic<uint64_t> runtimeId{0};
  connectorIds_ = makeScopedConnectorIds(runtimeId++);

  initializeExecutors();
  registerConnectors();
}

VeloxRuntime::~VeloxRuntime() {
  // Destroy runtime-owned objects (e.g., WholeStageResultIterator/Velox Tasks and ColumnarBatches)
  // before unregistering scoped connectors and shutting down HookedExecutors. Otherwise any unclosed
  // object remaining in Runtime::objStore_ would destruct in ~Runtime() after executors are gone.
  objStore_.reset();
  emptySchemaBatchLoopUp_.clear();
  unregisterConnectors();
  shutdownHookedExecutor(executor_);
  shutdownHookedExecutor(spillExecutor_);
  shutdownHookedExecutor(ioExecutor_);
}

void VeloxRuntime::initializeExecutors() {
  const auto timeoutMs =
      veloxCfg_->get<int32_t>(kVeloxAsyncTimeoutOnTaskStopping, kVeloxAsyncTimeoutOnTaskStoppingDefault);
  const auto timeout = std::chrono::milliseconds(timeoutMs);
  auto initializer = threadManager_->getThreadInitializer();
  executor_ =
      makeHookedExecutor(VeloxBackend::get()->executor(), kind_ + ".executor", initializer, debugModeEnabled_, timeout);
  spillExecutor_ = makeHookedExecutor(
      VeloxBackend::get()->spillExecutor(), kind_ + ".spill", initializer, debugModeEnabled_, timeout);
  ioExecutor_ =
      makeHookedExecutor(VeloxBackend::get()->ioExecutor(), kind_ + ".io", initializer, debugModeEnabled_, timeout);
}

void VeloxRuntime::registerConnectors() {
  auto* backend = VeloxBackend::get();
  connectorIds_.hiveRegistered =
      velox::connector::registerConnector(backend->createHiveConnector(connectorIds_.hive, ioExecutor_.get()));
  GLUTEN_CHECK(connectorIds_.hiveRegistered, "Failed to register scoped hive connector: " + connectorIds_.hive);
  GLUTEN_CHECK(
      velox::connector::hasConnector(connectorIds_.hive),
      "Scoped hive connector not found after registration: " + connectorIds_.hive);

  connectorIds_.icebergRegistered =
      velox::connector::registerConnector(backend->createIcebergConnector(connectorIds_.iceberg, ioExecutor_.get()));
  GLUTEN_CHECK(
      connectorIds_.icebergRegistered, "Failed to register scoped Iceberg connector: " + connectorIds_.iceberg);
  GLUTEN_CHECK(
      velox::connector::hasConnector(connectorIds_.iceberg),
      "Scoped Iceberg connector not found after registration: " + connectorIds_.iceberg);

  connectorIds_.deltaRegistered =
      velox::connector::registerConnector(backend->createDeltaConnector(connectorIds_.delta, ioExecutor_.get()));
  GLUTEN_CHECK(connectorIds_.deltaRegistered, "Failed to register scoped delta connector: " + connectorIds_.delta);
  GLUTEN_CHECK(
      velox::connector::hasConnector(connectorIds_.delta),
      "Scoped delta connector not found after registration: " + connectorIds_.delta);

  const auto valueStreamDynamicFilterEnabled =
      veloxCfg_->get<bool>(kValueStreamDynamicFilterEnabled, kValueStreamDynamicFilterEnabledDefault);
  connectorIds_.iteratorRegistered = velox::connector::registerConnector(
      backend->createValueStreamConnector(connectorIds_.iterator, valueStreamDynamicFilterEnabled));
  GLUTEN_CHECK(
      connectorIds_.iteratorRegistered, "Failed to register scoped iterator connector: " + connectorIds_.iterator);
  GLUTEN_CHECK(
      velox::connector::hasConnector(connectorIds_.iterator),
      "Scoped iterator connector not found after registration: " + connectorIds_.iterator);

#ifdef ENABLE_KAFKA
  connectorIds_.kafkaRegistered =
      velox::connector::registerConnector(backend->createKafkaConnector(connectorIds_.kafka));
  GLUTEN_CHECK(connectorIds_.kafkaRegistered, "Failed to register scoped Kafka connector: " + connectorIds_.kafka);
  GLUTEN_CHECK(
      velox::connector::hasConnector(connectorIds_.kafka),
      "Scoped Kafka connector not found after registration: " + connectorIds_.kafka);
#endif

#ifdef GLUTEN_ENABLE_GPU
  if (veloxCfg_->get<bool>(kCudfEnableTableScan, kCudfEnableTableScanDefault) &&
      veloxCfg_->get<bool>(kCudfEnabled, kCudfEnabledDefault)) {
    connectorIds_.cudfHiveRegistered = velox::connector::registerConnector(
        backend->createCudfHiveConnector(connectorIds_.cudfHive, ioExecutor_.get()));
    GLUTEN_CHECK(
        connectorIds_.cudfHiveRegistered, "Failed to register scoped cudf hive connector: " + connectorIds_.cudfHive);
    GLUTEN_CHECK(
        velox::connector::hasConnector(connectorIds_.cudfHive),
        "Scoped cudf hive connector not found after registration: " + connectorIds_.cudfHive);
  }
#endif
}

void VeloxRuntime::unregisterConnectors() {
#ifdef GLUTEN_ENABLE_GPU
  if (connectorIds_.cudfHiveRegistered) {
    velox::connector::unregisterConnector(connectorIds_.cudfHive);
    connectorIds_.cudfHiveRegistered = false;
  }
#endif
#ifdef ENABLE_KAFKA
  if (connectorIds_.kafkaRegistered) {
    velox::connector::unregisterConnector(connectorIds_.kafka);
    connectorIds_.kafkaRegistered = false;
  }
#endif
  if (connectorIds_.iteratorRegistered) {
    velox::connector::unregisterConnector(connectorIds_.iterator);
    connectorIds_.iteratorRegistered = false;
  }
  if (connectorIds_.deltaRegistered) {
    velox::connector::unregisterConnector(connectorIds_.delta);
    connectorIds_.deltaRegistered = false;
  }
  if (connectorIds_.hiveRegistered) {
    velox::connector::unregisterConnector(connectorIds_.hive);
    connectorIds_.hiveRegistered = false;
  }
  if (connectorIds_.icebergRegistered) {
    velox::connector::unregisterConnector(connectorIds_.iceberg);
    connectorIds_.icebergRegistered = false;
  }
}

void VeloxRuntime::parsePlan(const uint8_t* data, int32_t size) {
  if (debugModeEnabled_ || dumper_ != nullptr) {
    try {
      auto planJson = substraitFromPbToJson("Plan", data, size);
      if (dumper_ != nullptr) {
        dumper_->dumpPlan(planJson);
      }

      LOG_IF(INFO, debugModeEnabled_ && taskInfo_.has_value())
          << std::string(50, '#') << " received substrait::Plan: " << taskInfo_.value() << std::endl
          << planJson;
    } catch (const std::exception& e) {
      LOG(WARNING) << "Error converting substrait::Plan to JSON: " << e.what();
    }
  }

  GLUTEN_CHECK(parseProtobuf(data, size, &substraitPlan_) == true, "Parse substrait plan failed");
}

void VeloxRuntime::parseSplitInfo(const uint8_t* data, int32_t size, int32_t splitIndex) {
  auto splitInfo = VeloxPlanConverter::parseSplitInfo(veloxCfg_.get(), data, size);
  if (debugModeEnabled_ || dumper_ != nullptr) {
    std::string_view splitType = "ReadRel.LocalFiles";
#ifdef ENABLE_KAFKA
    if (std::dynamic_pointer_cast<KafkaSplitInfo>(splitInfo)) {
      splitType = "ReadRel.ExtensionTable";
    }
#endif
    try {
      auto splitJson = substraitFromPbToJson(splitType, data, size);
      if (dumper_ != nullptr) {
        dumper_->dumpInputSplit(splitIndex, splitJson);
      }
      LOG_IF(INFO, debugModeEnabled_ && taskInfo_.has_value())
          << std::string(50, '#') << " received substrait::" << splitType << ": " << taskInfo_.value() << std::endl
          << splitJson;
    } catch (const std::exception& e) {
      LOG(WARNING) << "Error converting substrait::" << splitType << " to JSON: " << e.what();
    }
  }
  scanSplitInfos_.emplace_back(std::move(splitInfo));
}

void VeloxRuntime::getInfoAndIds(
    const std::unordered_map<velox::core::PlanNodeId, std::shared_ptr<SplitInfo>>& splitInfoMap,
    const std::unordered_set<velox::core::PlanNodeId>& leafPlanNodeIds,
    std::vector<std::shared_ptr<SplitInfo>>& scanInfos,
    std::vector<velox::core::PlanNodeId>& scanIds,
    std::vector<velox::core::PlanNodeId>& streamIds) {
  int32_t streamIdx = 0;
  for (const auto& leafPlanNodeId : leafPlanNodeIds) {
    auto it = splitInfoMap.find(leafPlanNodeId);
    if (it == splitInfoMap.end()) {
      throw std::runtime_error("Could not find leafPlanNodeId.");
    }
    auto splitInfo = it->second;
    // Based on the current code, indexing of streams and files follow different orders:
    // 1. Streams follow "iterator:<idx>" in the substrait plan;
    // 2. Files follow the traversal order in the plan node tree.
    // FIXME: Why we didn't have a unified design?
    switch (splitInfo->leafType) {
      case SplitInfo::LeafType::SPLIT_AWARE_STREAM:
        streamIds.emplace_back(ValueStreamConnectorFactory::nodeIdOf(streamIdx++));
        break;
      case SplitInfo::LeafType::TABLE_SCAN:
        scanInfos.emplace_back(splitInfo);
        scanIds.emplace_back(leafPlanNodeId);
        break;
      case SplitInfo::LeafType::TRIVIAL_LEAF:
        break;
    }
  }
}

std::string VeloxRuntime::planString(bool details, const std::unordered_map<std::string, std::string>& sessionConf) {
  auto veloxMemoryPool = gluten::defaultLeafVeloxMemoryPool();
  VeloxPlanConverter veloxPlanConverter(
      veloxMemoryPool.get(), veloxCfg_.get(), {}, connectorIds_, std::nullopt, std::nullopt, true);
  auto veloxPlan = veloxPlanConverter.toVeloxPlan(substraitPlan_, {});
  return veloxPlan->toString(details, true);
}

VeloxMemoryManager* VeloxRuntime::memoryManager() {
  auto vmm = dynamic_cast<VeloxMemoryManager*>(memoryManager_);
  GLUTEN_CHECK(vmm != nullptr, "Not a Velox memory manager");
  return vmm;
}

std::shared_ptr<ResultIterator> VeloxRuntime::createResultIterator(
    const std::string& spillDir,
    const std::vector<std::shared_ptr<ResultIterator>>& inputs) {
  LOG_IF(INFO, debugModeEnabled_) << "VeloxRuntime session config:" << printConfig(confMap_);

  VeloxPlanConverter veloxPlanConverter(
      memoryManager()->getLeafMemoryPool().get(),
      veloxCfg_.get(),
      inputs,
      connectorIds_,
      *localWriteFilesTempPath(),
      *localWriteFileName());
  veloxPlan_ = veloxPlanConverter.toVeloxPlanWithSplitInfos(substraitPlan_, std::move(scanSplitInfos_));
  LOG_IF(INFO, debugModeEnabled_ && taskInfo_.has_value())
      << "############### Velox plan for task " << taskInfo_.value() << " ###############" << std::endl
      << veloxPlan_->toString(true, true);

  // Scan node can be required.
  std::vector<std::shared_ptr<SplitInfo>> scanInfos;
  std::vector<velox::core::PlanNodeId> scanIds;
  std::vector<velox::core::PlanNodeId> streamIds;

  // Separate the scan ids and stream ids, and get the scan infos.
  getInfoAndIds(veloxPlanConverter.splitInfos(), veloxPlan_->leafPlanNodeIds(), scanInfos, scanIds, streamIds);

  auto wholeStageIter = std::make_unique<WholeStageResultIterator>(
      memoryManager(),
      veloxPlan_,
      scanIds,
      scanInfos,
      streamIds,
      executor_.get(),
      spillExecutor_.get(),
      connectorIds_,
      spillDir,
      veloxCfg_,
      taskInfo_.has_value() ? taskInfo_.value() : SparkTaskInfo{});

  auto remainingInputIterators = veloxPlanConverter.remainingInputIterators();
  if (!remainingInputIterators.empty()) {
    // Converts remaining input iterators to splits and add them to the task.
    wholeStageIter->addIteratorSplits(remainingInputIterators);
  }

  return std::make_shared<ResultIterator>(std::move(wholeStageIter), this);
}

void VeloxRuntime::noMoreSplits(ResultIterator* iter) {
  auto* splitAwareIter = dynamic_cast<gluten::SplitAwareColumnarBatchIterator*>(iter->getInputIter());
  if (splitAwareIter == nullptr) {
    throw GlutenException("Iterator does not support split management");
  }
  splitAwareIter->noMoreSplits();
}

void VeloxRuntime::requestBarrier(ResultIterator* iter) {
  auto* splitAwareIter = dynamic_cast<gluten::SplitAwareColumnarBatchIterator*>(iter->getInputIter());
  if (splitAwareIter == nullptr) {
    throw GlutenException("Iterator does not support split management");
  }
  splitAwareIter->requestBarrier();
}

std::shared_ptr<ColumnarToRowConverter> VeloxRuntime::createColumnar2RowConverter(int64_t column2RowMemThreshold) {
  auto veloxPool = memoryManager()->getLeafMemoryPool();
  return std::make_shared<VeloxColumnarToRowConverter>(veloxPool, column2RowMemThreshold);
}

std::shared_ptr<ColumnarBatch> VeloxRuntime::createOrGetEmptySchemaBatch(int32_t numRows) {
  auto& lookup = emptySchemaBatchLoopUp_;
  if (lookup.find(numRows) == lookup.end()) {
    auto veloxPool = memoryManager()->getLeafMemoryPool();
    const std::shared_ptr<VeloxColumnarBatch>& batch =
        VeloxColumnarBatch::from(veloxPool.get(), gluten::createZeroColumnBatch(numRows));
    lookup.emplace(numRows, batch); // the batch will be released after Spark task ends
  }
  return lookup.at(numRows);
}

std::shared_ptr<ColumnarBatch> VeloxRuntime::select(
    std::shared_ptr<ColumnarBatch> batch,
    const std::vector<int32_t>& columnIndices) {
  auto veloxPool = memoryManager()->getLeafMemoryPool();
  auto veloxBatch = gluten::VeloxColumnarBatch::from(veloxPool.get(), batch);
  auto outputBatch = veloxBatch->select(veloxPool.get(), std::move(columnIndices));
  return outputBatch;
}

std::shared_ptr<RowToColumnarConverter> VeloxRuntime::createRow2ColumnarConverter(struct ArrowSchema* cSchema) {
  auto veloxPool = memoryManager()->getLeafMemoryPool();
  return std::make_shared<VeloxRowToColumnarConverter>(cSchema, veloxPool);
}

std::shared_ptr<IcebergWriter> VeloxRuntime::createIcebergWriter(
    RowTypePtr rowType,
    int32_t format,
    const std::string& outputDirectory,
    facebook::velox::common::CompressionKind compressionKind,
    int32_t partitionId,
    int64_t taskId,
    const std::string& operationId,
    std::shared_ptr<const facebook::velox::connector::hive::iceberg::IcebergPartitionSpec> spec,
    const gluten::IcebergNestedField& protoField,
    const std::unordered_map<std::string, std::string>& sparkConfs) {
  auto veloxPool = memoryManager()->getLeafMemoryPool();
  auto connectorPool = memoryManager()->getAggregateMemoryPool();
  return std::make_shared<IcebergWriter>(
      rowType,
      format,
      outputDirectory,
      compressionKind,
      partitionId,
      taskId,
      operationId,
      spec,
      protoField,
      sparkConfs,
      veloxPool,
      connectorPool);
}

std::shared_ptr<ShuffleWriter> VeloxRuntime::createShuffleWriter(
    int32_t numPartitions,
    const std::shared_ptr<PartitionWriter>& partitionWriter,
    const std::shared_ptr<ShuffleWriterOptions>& options) {
  GLUTEN_ASSIGN_OR_THROW(
      std::shared_ptr<ShuffleWriter> shuffleWriter,
      VeloxShuffleWriter::create(options->shuffleWriterType, numPartitions, partitionWriter, options, memoryManager()));
  return shuffleWriter;
}

std::shared_ptr<VeloxDataSource> VeloxRuntime::createDataSource(
    const std::string& filePath,
    std::shared_ptr<arrow::Schema> schema) {
  static std::atomic_uint32_t id{0UL};
  auto veloxPool = memoryManager()->getAggregateMemoryPool()->addAggregateChild("datasource." + std::to_string(id++));
  // Pass a dedicate pool for S3 and GCS sinks as can't share veloxPool
  // with parquet writer.
  // FIXME: Check file formats?
  auto sinkPool = memoryManager()->getLeafMemoryPool();
  if (isSupportedHDFSPath(filePath)) {
#ifdef ENABLE_HDFS
    return std::make_shared<VeloxParquetDataSourceHDFS>(filePath, veloxPool, sinkPool, schema);
#else
    throw std::runtime_error(
        "The write path is hdfs path but the HDFS haven't been enabled when writing parquet data in velox runtime!");
#endif
  } else if (isSupportedS3SdkPath(filePath)) {
#ifdef ENABLE_S3
    return std::make_shared<VeloxParquetDataSourceS3>(filePath, veloxPool, sinkPool, schema);
#else
    throw std::runtime_error(
        "The write path is S3 path but the S3 haven't been enabled when writing parquet data in velox runtime!");
#endif
  } else if (isSupportedGCSPath(filePath)) {
#ifdef ENABLE_GCS
    return std::make_shared<VeloxParquetDataSourceGCS>(filePath, veloxPool, sinkPool, schema);
#else
    throw std::runtime_error(
        "The write path is GCS path but the GCS haven't been enabled when writing parquet data in velox runtime!");
#endif
  } else if (isSupportedABFSPath(filePath)) {
#ifdef ENABLE_ABFS
    return std::make_shared<VeloxParquetDataSourceABFS>(filePath, veloxPool, sinkPool, schema);
#else
    throw std::runtime_error(
        "The write path is ABFS path but the ABFS haven't been enabled when writing parquet data in velox runtime!");
#endif
  }
  return std::make_shared<VeloxParquetDataSource>(filePath, veloxPool, sinkPool, schema);
}

std::shared_ptr<ShuffleReader> VeloxRuntime::createShuffleReader(
    std::shared_ptr<arrow::Schema> schema,
    const std::shared_ptr<ShuffleReaderOptions>& options) {
  return std::make_shared<gluten::VeloxShuffleReader>(schema, memoryManager(), options);
}

std::shared_ptr<ShuffleReader> VeloxRuntime::createShuffleReader(
    ArrowSchema* schema,
    const std::shared_ptr<ShuffleReaderOptions>& options) {
  // Arrow C++ drops field metadata on map keys and values during schema import.
  const auto release = folly::makeGuard([&] { ArrowSchemaRelease(schema); });
  auto rowType = velox::asRowType(velox::importFromArrow(*schema));
  GLUTEN_ASSIGN_OR_THROW(auto imported, arrow::ImportSchema(schema));
  return std::make_shared<VeloxShuffleReader>(imported, memoryManager(), options, std::move(rowType));
}

std::unique_ptr<ColumnarBatchSerializer> VeloxRuntime::createColumnarBatchSerializer(struct ArrowSchema* cSchema) {
  auto arrowPool = memoryManager()->defaultArrowMemoryPool();
  auto veloxPool = memoryManager()->getLeafMemoryPool();
#ifdef GLUTEN_ENABLE_GPU
  if (veloxCfg_->get<bool>(kCudfEnabled, kCudfEnabledDefault)) {
    return std::make_unique<VeloxGpuColumnarBatchSerializer>(arrowPool, veloxPool, cSchema);
  }
#endif
  auto compressionKind =
      veloxCfg_->get<std::string>(kColumnarBatchSerializerCompression, kColumnarBatchSerializerCompressionDefault);
  return std::make_unique<VeloxColumnarBatchSerializer>(arrowPool, veloxPool, cSchema, compressionKind);
}

void VeloxRuntime::enableDumping() {
  auto saveDir = veloxCfg_->get<std::string>(kGlutenSaveDir);
  GLUTEN_CHECK(saveDir.has_value(), kGlutenSaveDir + " is not set");

  auto taskInfo = getSparkTaskInfo();
  GLUTEN_CHECK(taskInfo.has_value(), "Task info is not set. Please set task info before enabling dumping.");

  dumper_ = std::make_shared<VeloxWholeStageDumper>(
      taskInfo.value(), saveDir.value(), veloxCfg_->get<int64_t>(kSparkBatchSize, 4096), memoryManager());

  dumper_->dumpConf(getConfMap());
}
} // namespace gluten
