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
#include <algorithm>
#include <filesystem>

#include "VeloxBackend.h"

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/task_queue/UnboundedBlockingQueue.h>

#include "compute/delta/DeltaConnector.h"
#ifdef ENABLE_PAIMON_CPP
#include "compute/paimon/PaimonConnector.h"
#include "compute/paimon/PaimonSplit.h"
#endif
#include "operators/functions/RegistrationAllFunctions.h"
#include "operators/plannodes/RowVectorStream.h"
#include "utils/ConfigExtractor.h"

#ifdef ENABLE_GLUTEN_VCPKG
#include "utils/TlsTrustStore.h"
#endif

#ifdef ENABLE_KAFKA
#include "operators/reader/KafkaConnector.h"
#endif

#ifdef GLUTEN_ENABLE_QAT
#include "utils/qat/QatCodec.h"
#endif
#ifdef GLUTEN_ENABLE_GPU
#include "cudf/CudfFunctions.h"
#include "cudf/GpuLock.h"
#include "operators/plannodes/CudfVectorStream.h"
#include "velox/experimental/cudf/CudfConfig.h"
#include "velox/experimental/cudf/connectors/hive/CudfHiveConnector.h"
#include "velox/experimental/cudf/exec/SparkAggregateFunctions.h"
#include "velox/experimental/cudf/exec/ToCudf.h"
#include "velox/experimental/cudf/expression/SparkFunctions.h"
#endif

#include "compute/VeloxRuntime.h"
#include "config/VeloxConfig.h"
#ifdef ENABLE_S3
#include "filesystem/GlutenS3FileSystem.h"
#endif
#include "jni/JniError.h"
#include "jni/JniFileSystem.h"
#include "jni/VeloxAllocationListener.h"
#include "jni/VeloxErrorMetadata.h"
#include "jni/VeloxInputIterator.h"
#include "jni/VeloxJavaException.h"
#include "memory/GlutenBufferedInputBuilder.h"
#include "operators/functions/SparkExprToSubfieldFilterParser.h"
#include "operators/plannodes/RowVectorStream.h"
#include "shuffle/ArrowShuffleDictionaryWriter.h"
#include "udf/UdfLoader.h"
#include "utils/Exception.h"
#include "utils/VeloxWriterUtils.h"
#include "velox/common/caching/SsdCache.h"
#include "velox/common/file/FileSystems.h"
#include "velox/connectors/common/BufferedInputBuilder.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/HiveDataSource.h"
#include "velox/connectors/hive/iceberg/IcebergConnector.h"
#include "velox/connectors/hive/storage_adapters/abfs/RegisterAbfsFileSystem.h" // @manual
#include "velox/connectors/hive/storage_adapters/gcs/RegisterGcsFileSystem.h" // @manual
#include "velox/connectors/hive/storage_adapters/hdfs/HdfsFileSystem.h"
#include "velox/connectors/hive/storage_adapters/hdfs/RegisterHdfsFileSystem.h" // @manual
#include "velox/dwio/orc/reader/OrcReader.h"
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/dwio/text/RegisterTextReader.h"
#include "velox/serializers/PrestoSerializer.h"

DECLARE_bool(velox_exception_user_stacktrace_enabled);
DECLARE_int32(velox_memory_num_shared_leaf_pools);
DECLARE_bool(velox_memory_use_hugepages);
DECLARE_bool(velox_ssd_odirect);
DECLARE_bool(velox_memory_pool_capacity_transfer_across_tasks);
DECLARE_int32(cache_prefetch_min_pct);

using namespace facebook;

namespace gluten {

namespace {
MemoryManager* veloxMemoryManagerFactory(const std::string& kind, std::unique_ptr<AllocationListener> listener) {
  return new VeloxMemoryManager(kind, std::move(listener), *VeloxBackend::get()->getBackendConf());
}

void veloxMemoryManagerReleaser(MemoryManager* memoryManager) {
  delete memoryManager;
}

Runtime* veloxRuntimeFactory(
    const std::string& kind,
    MemoryManager* memoryManager,
    ThreadManager* threadManager,
    const std::unordered_map<std::string, std::string>& sessionConf) {
  auto* vmm = dynamic_cast<VeloxMemoryManager*>(memoryManager);
  GLUTEN_CHECK(vmm != nullptr, "Not a Velox memory manager");
  return new VeloxRuntime(kind, vmm, threadManager, sessionConf);
}

void veloxRuntimeReleaser(Runtime* runtime) {
  delete runtime;
}

class VeloxThreadManager : public ThreadManager {
 public:
  VeloxThreadManager(const std::string& kind, std::unique_ptr<ThreadInitializer> initializer)
      : ThreadManager(kind), initializer_(std::shared_ptr<ThreadInitializer>(std::move(initializer))) {}

  ThreadInitializer* getThreadInitializer() override {
    return initializer_.get();
  }

 private:
  std::shared_ptr<ThreadInitializer> initializer_;
};

ThreadManager* veloxThreadManagerFactory(const std::string& kind, std::unique_ptr<ThreadInitializer> initializer) {
  return new VeloxThreadManager(kind, std::move(initializer));
}

void veloxThreadManagerReleaser(ThreadManager* threadManager) {
  delete threadManager;
}

void registerVeloxExceptionUnwrapper() {
  static const JniExceptionUnwrapperRegistration registration(unwrapVeloxException);
  static const JniExceptionMetadataRegistration metadataRegistration(describeVeloxError);
}

bool hasCudaDevice() {
#ifdef GLUTEN_ENABLE_GPU
  int count = 0;
  cudaError_t err = cudaGetDeviceCount(&count);
  return err == cudaSuccess && count > 0;
#else
  return false;
#endif
}
} // namespace

void VeloxBackend::init(
    std::unique_ptr<AllocationListener> listener,
    const std::unordered_map<std::string, std::string>& conf) {
  backendConf_ =
      std::make_shared<facebook::velox::config::ConfigBase>(std::unordered_map<std::string, std::string>(conf));

  // Init glog and log level.
  if (!backendConf_->get<bool>(kDebugModeEnabled, false)) {
    FLAGS_v = backendConf_->get<uint32_t>(kGlogVerboseLevel, kGlogVerboseLevelDefault);
    FLAGS_minloglevel = backendConf_->get<uint32_t>(kGlogSeverityLevel, kGlogSeverityLevelDefault);
  } else {
    if (backendConf_->valueExists(kGlogVerboseLevel)) {
      FLAGS_v = backendConf_->get<uint32_t>(kGlogVerboseLevel, kGlogVerboseLevelDefault);
    } else {
      FLAGS_v = kGlogVerboseLevelMaximum;
    }
  }
  FLAGS_logtostderr = true;
  google::InitGoogleLogging("gluten");

#ifdef ENABLE_GLUTEN_VCPKG
  // Make sure the statically linked OpenSSL can find trusted certificates before any filesystem creates an HTTP client.
  // This may call setenv(), which is not safe against concurrent getenv()/setenv() calls from other threads, so it is
  // done here, once per process, before the memory manager, the filesystems and the other components are set up.
  ensureTlsTrustStore();
#endif

  globalMemoryManager_ = std::make_unique<VeloxMemoryManager>(kVeloxBackendKind, std::move(listener), *backendConf_);

  // Register backend factories and JNI hooks.
#ifdef ENABLE_PAIMON_CPP
  PaimonConnectorSplit::registerSerDe();
#endif
  MemoryManager::registerFactory(kVeloxBackendKind, veloxMemoryManagerFactory, veloxMemoryManagerReleaser);
  ThreadManager::registerFactory(kVeloxBackendKind, veloxThreadManagerFactory, veloxThreadManagerReleaser);
  Runtime::registerFactory(kVeloxBackendKind, veloxRuntimeFactory, veloxRuntimeReleaser);
  registerJniInputIteratorFactory(kVeloxBackendKind, createVeloxJniInputIterator);
  registerJniAllocationListenerFactory(kVeloxBackendKind, createVeloxJniAllocationListener);
  registerVeloxExceptionUnwrapper();

  if (backendConf_->get<bool>(kDebugModeEnabled, false)) {
    LOG(INFO) << "VeloxBackend config:" << printConfig(backendConf_->rawConfigs());
  }

  // Allow growing buffer in another task through its memory pool.
  FLAGS_velox_memory_pool_capacity_transfer_across_tasks =
      backendConf_->get<bool>(kMemoryPoolCapacityTransferAcrossTasks, true);

  // Avoid creating too many shared leaf pools.
  FLAGS_velox_memory_num_shared_leaf_pools = 0;

  // Set velox_exception_user_stacktrace_enabled.
  FLAGS_velox_exception_user_stacktrace_enabled =
      backendConf_->get<bool>(kEnableUserExceptionStacktrace, kEnableUserExceptionStacktraceDefault);

  // Set velox_exception_system_stacktrace_enabled.
  FLAGS_velox_exception_system_stacktrace_enabled =
      backendConf_->get<bool>(kEnableSystemExceptionStacktrace, kEnableSystemExceptionStacktraceDefault);

  // Set velox_memory_use_hugepages.
  FLAGS_velox_memory_use_hugepages = backendConf_->get<bool>(kMemoryUseHugePages, kMemoryUseHugePagesDefault);

  // Set cache_prefetch_min_pct default as 0 to force all loads are prefetched in DirectBufferInput.
  FLAGS_cache_prefetch_min_pct = backendConf_->get<int>(kCachePrefetchMinPct, 0);

  hiveConnectorConfig_ = createHiveConnectorConfig(backendConf_);

  // Setup and register.
  velox::filesystems::registerLocalFileSystem();

#ifdef ENABLE_HDFS
  velox::filesystems::registerHdfsFileSystem();
#endif
#ifdef ENABLE_S3
  registerGlutenS3FileSystem();
#endif
#ifdef ENABLE_GCS
  velox::filesystems::registerGcsFileSystem();
#endif
#ifdef ENABLE_ABFS
  velox::filesystems::registerAbfsFileSystem();
  velox::filesystems::registerAzureClientProvider(*hiveConnectorConfig_);
#endif

#ifdef GLUTEN_ENABLE_GPU
  if (backendConf_->get<bool>(kCudfEnabled, kCudfEnabledDefault)) {
    if (hasCudaDevice()) {
      configureGpuTaskConcurrency(backendConf_->get<uint32_t>(kCudfConcurrentGpuTasks, kCudfConcurrentGpuTasksDefault));
      std::unordered_map<std::string, std::string> options = {
          {velox::cudf_velox::CudfConfig::kCudfEnabled, "true"},
          {velox::cudf_velox::CudfConfig::kCudfDebugEnabled, backendConf_->get(kDebugCudf, kDebugCudfDefault)},
          {velox::cudf_velox::CudfConfig::kCudfMemoryResource,
           backendConf_->get(kCudfMemoryResource, kCudfMemoryResourceDefault)},
          {velox::cudf_velox::CudfConfig::kCudfMemoryPercent,
           backendConf_->get(kCudfMemoryPercent, kCudfMemoryPercentDefault)},
          {velox::cudf_velox::CudfConfig::kCudfAllowCpuFallback,
           backendConf_->get(kCudfAllowCpuFallback, kCudfAllowCpuFallbackDefault)}};
      auto& cudfConfig = velox::cudf_velox::CudfConfig::getInstance();
      cudfConfig.initialize(std::move(options));
      velox::cudf_velox::registerCudf();
      velox::exec::Operator::registerOperator(std::make_unique<CudfVectorStreamOperatorTranslator>());
      velox::cudf_velox::registerSparkFunctions("");
      velox::cudf_velox::registerSparkAggregateFunctions("");
      registerCudfFunctions();
    } else {
      LOG(WARNING) << "No Cuda device found. Skip Cudf initialization.";
    }
  }
#endif

  const int32_t numTaskSlotsPerExecutor = [&]() {
    if (!backendConf_->valueExists(kNumTaskSlotsPerExecutor)) {
      LOG(WARNING) << kNumTaskSlotsPerExecutor << " is not set. Falling back to 1.";
      return 1;
    }
    return backendConf_->get<int32_t>(kNumTaskSlotsPerExecutor).value();
  }();
  GLUTEN_CHECK(
      numTaskSlotsPerExecutor >= 0,
      kNumTaskSlotsPerExecutor + " was set to negative number " + std::to_string(numTaskSlotsPerExecutor) +
          ", this should not happen.");

  const auto spillThreadNum = backendConf_->get<uint32_t>(kSpillThreadNum, kSpillThreadNumDefaultValue);
  if (spillThreadNum > 0) {
    spillExecutor_ = std::make_unique<folly::CPUThreadPoolExecutor>(spillThreadNum);
  }

  const auto ioThreads = backendConf_->get<int32_t>(kVeloxIOThreads, numTaskSlotsPerExecutor);
  GLUTEN_CHECK(
      ioThreads >= 0,
      kVeloxIOThreads + " was set to negative number " + std::to_string(ioThreads) + ", this should not happen.");
  if (ioThreads > 0) {
    ioExecutor_ =
        std::make_unique<folly::CPUThreadPoolExecutor>(ioThreads, folly::CPUThreadPoolExecutor::makeLifoSemQueue());
  }

  const int32_t broadcastHashTableBuildThreads = std::max<int32_t>(1, [&]() {
    if (!backendConf_->valueExists(kBroadcastHashTableBuildThreads)) {
      LOG(WARNING) << kBroadcastHashTableBuildThreads << " is not set. Falling back to " << kNumTaskSlotsPerExecutor
                   << " (" << numTaskSlotsPerExecutor << ").";
      return numTaskSlotsPerExecutor;
    }
    return backendConf_->get<int32_t>(kBroadcastHashTableBuildThreads).value();
  }());
  if (broadcastHashTableBuildThreads > 1) {
    broadcastHashTableBuildExecutor_ = std::make_unique<folly::CPUThreadPoolExecutor>(broadcastHashTableBuildThreads);
  }

  initJolFilesystem();

  velox::dwio::common::registerFileSinks();
  velox::parquet::registerParquetReaderFactory();
  velox::dwio::common::registerWriterFactory(std::make_shared<GlutenParquetWriterFactory>());
  velox::orc::registerOrcReaderFactory();
  velox::text::registerTextReaderFactory();
  velox::connector::BufferedInputBuilder::registerBuilder(std::make_shared<GlutenBufferedInputBuilder>());

  // Register Velox functions
  registerAllFunctions();
  // Must follow registerAllFunctions(): velox::functions::sparksql::registerFunctions() registers Velox's
  // Spark parser, which would otherwise replace Gluten's.
  velox::exec::ExprToSubfieldFilterParser::registerParser(std::make_unique<SparkExprToSubfieldFilterParser>(
      backendConf_->get<bool>(kScanBloomFilterPushdownEnabled, kScanBloomFilterPushdownEnabledDefault)));
  if (!facebook::velox::isRegisteredVectorSerde()) {
    // serde, for spill
    facebook::velox::serializer::presto::PrestoVectorSerde::registerVectorSerde();
  }
  if (!isRegisteredNamedVectorSerde("Presto")) {
    // RSS shuffle serde.
    facebook::velox::serializer::presto::PrestoVectorSerde::registerNamedVectorSerde();
  }

  initUdf();

  // Initialize Velox-side memory manager for current process. The memory manager
  // will be used during spill calls so we don't track it with Spark off-heap memory instead
  // we rely on overhead memory. If we track it with off-heap memory, recursive reservations from
  // Spark off-heap memory pool will be conducted to cause unexpected OOMs.
  auto sparkOverhead = backendConf_->get<int64_t>(kSparkOverheadMemory);
  int64_t memoryManagerCapacity;
  if (sparkOverhead.has_value()) {
    // Get configurable ratio for Velox global memory manager capacity
    auto capacityRatio = backendConf_->get<double>(kMemoryManagerCapacityRatio);
    double ratio = capacityRatio.has_value() ? capacityRatio.value() : kMemoryManagerCapacityRatioDefault;

    if (ratio <= 0.0 || ratio > 1.0) {
      LOG(WARNING) << "Invalid memory manager capacity ratio: " << ratio
                   << ". Using default: " << kMemoryManagerCapacityRatioDefault;
      ratio = kMemoryManagerCapacityRatioDefault;
    }

    memoryManagerCapacity = static_cast<int64_t>(sparkOverhead.value() * ratio);
    LOG(INFO) << "Using memory manager capacity ratio: " << ratio << " (overhead: " << sparkOverhead.value()
              << ", capacity: " << memoryManagerCapacity << ")";
  } else {
    memoryManagerCapacity = facebook::velox::memory::kMaxMemory;
  }
  LOG(INFO) << "Setting global Velox memory manager with capacity: " << memoryManagerCapacity;
  facebook::velox::memory::MemoryManager::Options options;
  options.allocatorCapacity = memoryManagerCapacity;
  options.mallocContiguousEnabled = backendConf_->get<bool>(kMallocContiguousEnabled, kMallocContiguousEnabledDefault);
  facebook::velox::memory::initializeMemoryManager(options);

  // local cache persistent relies on the cache pool from root memory pool so we need to init this
  // after the memory manager instanced
  initCache();

  registerShuffleDictionaryWriterFactory([](MemoryManager* memoryManager, arrow::util::Codec* codec) {
    return std::make_unique<ArrowShuffleDictionaryWriter>(memoryManager, codec);
  });
}

facebook::velox::cache::AsyncDataCache* VeloxBackend::getAsyncDataCache() const {
  return asyncDataCache_.get();
}

ReaderThreadPool* VeloxBackend::getReaderThreadPool() {
  static std::once_flag readerThreadPoolInit;
  std::call_once(readerThreadPoolInit, [this] {
    const auto numThreads =
        backendConf_->get<int32_t>(kGpuAsyncShuffleReaderThreads, kGpuAsyncShuffleReaderThreadsDefault);
    readerThreadPool_ = std::make_unique<ReaderThreadPool>(numThreads);
  });
  return readerThreadPool_.get();
}

// JNI-or-local filesystem, for spilling-to-heap if we have extra JVM heap spaces
void VeloxBackend::initJolFilesystem() {
  int64_t maxSpillFileSize = backendConf_->get<int64_t>(kMaxSpillFileSize, kMaxSpillFileSizeDefault);

  // FIXME It's known that if spill compression is disabled, the actual spill file size may
  //   in crease beyond this limit a little (maximum 64 rows which is by default
  //   one compression page)
  registerJolFileSystem(maxSpillFileSize);
}

std::unique_ptr<facebook::velox::cache::SsdCache> VeloxBackend::initSsdCache(uint64_t ssdCacheSize) {
  FLAGS_velox_ssd_odirect = backendConf_->get<bool>(kVeloxSsdODirectEnabled, false);
  int32_t ssdCacheShards = backendConf_->get<int32_t>(kVeloxSsdCacheShards, kVeloxSsdCacheShardsDefault);
  int32_t ssdCacheIOThreads = backendConf_->get<int32_t>(kVeloxSsdCacheIOThreads, kVeloxSsdCacheIOThreadsDefault);
  std::string ssdCachePathPrefix = backendConf_->get<std::string>(kVeloxSsdCachePath, kVeloxSsdCachePathDefault);
  uint64_t ssdCheckpointIntervalSize = backendConf_->get<uint64_t>(kVeloxSsdCheckpointIntervalBytes, 0);
  bool disableFileCow = backendConf_->get<bool>(kVeloxSsdDisableFileCow, false);
  bool checksumEnabled = backendConf_->get<bool>(kVeloxSsdCheckSumEnabled, false);
  bool checksumReadVerificationEnabled = backendConf_->get<bool>(kVeloxSsdCheckSumReadVerificationEnabled, false);

  cachePathPrefix_ = ssdCachePathPrefix;
  cacheFilePrefix_ = getCacheFilePrefix();
  std::string ssdCachePath = ssdCachePathPrefix + "/" + cacheFilePrefix_;
  ssdCacheExecutor_ = std::make_unique<folly::IOThreadPoolExecutor>(ssdCacheIOThreads);
  const cache::SsdCache::Config config(
      ssdCachePath,
      ssdCacheSize,
      ssdCacheShards,
      ssdCacheExecutor_.get(),
      ssdCheckpointIntervalSize,
      disableFileCow,
      checksumEnabled,
      checksumReadVerificationEnabled);
  auto ssd = std::make_unique<velox::cache::SsdCache>(config);
  std::error_code ec;
  const std::filesystem::space_info si = std::filesystem::space(ssdCachePathPrefix, ec);
  if (si.available < ssdCacheSize) {
    VELOX_FAIL(
        "not enough space for ssd cache in " + ssdCachePath + " cache size: " + std::to_string(ssdCacheSize) +
        "free space: " + std::to_string(si.available));
  }
  LOG(INFO) << "Initializing SSD cache with: " << config.toString();
  return ssd;
}

void VeloxBackend::initCache() {
  if (backendConf_->get<bool>(kVeloxCacheEnabled, false)) {
    uint64_t memCacheSize = backendConf_->get<uint64_t>(kVeloxMemCacheSize, kVeloxMemCacheSizeDefault);
    uint64_t ssdCacheSize = backendConf_->get<uint64_t>(kVeloxSsdCacheSize, kVeloxSsdCacheSizeDefault);

    velox::memory::MemoryAllocator::Options options;
    options.capacity = memCacheSize;
    // MmapAllocator tracks memory in 4 KB pages and refuses to start when the system page size differs (e.g. 64 KB
    // pages on aarch64 kernels); fall back to MallocAllocator there.
    if (velox::memory::MmapAllocator::isPageSizeSupported()) {
      cacheAllocator_ = std::make_shared<velox::memory::MmapAllocator>(options);
    } else {
      LOG(WARNING) << "System page size " << velox::memory::MmapAllocator::systemPageSize()
                   << " is not supported by MmapAllocator; using MallocAllocator for AsyncDataCache";
      cacheAllocator_ = std::make_shared<velox::memory::MallocAllocator>(options);
    }
    if (ssdCacheSize == 0) {
      LOG(INFO) << "AsyncDataCache will do memory caching only as ssd cache size is 0";
      // TODO: this is not tracked by Spark.
      asyncDataCache_ = velox::cache::AsyncDataCache::create(cacheAllocator_.get());
    } else {
      // TODO: this is not tracked by Spark.
      auto ssd = initSsdCache(ssdCacheSize);
      asyncDataCache_ = velox::cache::AsyncDataCache::create(cacheAllocator_.get(), std::move(ssd));
    }

    VELOX_CHECK_NOT_NULL(dynamic_cast<velox::cache::AsyncDataCache*>(asyncDataCache_.get()));
    LOG(INFO) << "AsyncDataCache is ready";
  }
}

std::shared_ptr<facebook::velox::connector::Connector> VeloxBackend::createHiveConnector(
    const std::string& connectorId,
    folly::Executor* ioExecutor) const {
  return std::make_shared<velox::connector::hive::HiveConnector>(connectorId, hiveConnectorConfig_, ioExecutor);
}

#ifdef ENABLE_PAIMON_CPP
std::shared_ptr<facebook::velox::connector::Connector> VeloxBackend::createPaimonConnector(
    const std::string& connectorId,
    folly::Executor* ioExecutor) const {
  return std::make_shared<PaimonConnector>(connectorId, hiveConnectorConfig_, ioExecutor);
}
#endif

std::shared_ptr<facebook::velox::connector::Connector> VeloxBackend::createDeltaConnector(
    const std::string& connectorId,
    folly::Executor* ioExecutor) const {
  return std::make_shared<delta::DeltaConnector>(connectorId, hiveConnectorConfig_, ioExecutor);
}

std::shared_ptr<facebook::velox::connector::Connector> VeloxBackend::createIcebergConnector(
    const std::string& connectorId,
    folly::Executor* ioExecutor) const {
  return std::make_shared<velox::connector::hive::iceberg::IcebergConnector>(
      connectorId, hiveConnectorConfig_, ioExecutor);
}

std::shared_ptr<facebook::velox::connector::Connector> VeloxBackend::createValueStreamConnector(
    const std::string& connectorId,
    bool dynamicFilterEnabled) const {
  return std::make_shared<ValueStreamConnector>(connectorId, hiveConnectorConfig_, dynamicFilterEnabled);
}

#ifdef ENABLE_KAFKA
std::shared_ptr<facebook::velox::connector::Connector> VeloxBackend::createKafkaConnector(
    const std::string& connectorId) const {
  return std::make_shared<KafkaConnector>(connectorId, hiveConnectorConfig_);
}
#endif

#ifdef GLUTEN_ENABLE_GPU
std::shared_ptr<facebook::velox::connector::Connector> VeloxBackend::createCudfHiveConnector(
    const std::string& connectorId,
    folly::Executor* ioExecutor) const {
  facebook::velox::cudf_velox::connector::hive::CudfHiveConnectorFactory factory;
  return factory.newConnector(connectorId, hiveConnectorConfig_, ioExecutor);
}
#endif

void VeloxBackend::initUdf() {
  auto got = backendConf_->get<std::string>(kVeloxUdfLibraryPaths, "");
  if (!got.empty()) {
    auto udfLoader = UdfLoader::getInstance();
    udfLoader->loadUdfLibraries(got);
    udfLoader->registerUdf();
  }
}

std::unique_ptr<VeloxBackend> VeloxBackend::instance_ = nullptr;

void VeloxBackend::create(
    std::unique_ptr<AllocationListener> listener,
    const std::unordered_map<std::string, std::string>& conf) {
  instance_ = std::unique_ptr<VeloxBackend>(new VeloxBackend(std::move(listener), conf));
}

VeloxBackend* VeloxBackend::get() {
  if (!instance_) {
    LOG(WARNING) << "VeloxBackend instance is null, please invoke VeloxBackend#create before use.";
    throw GlutenException("VeloxBackend instance is null.");
  }
  return instance_.get();
}

void VeloxBackend::tearDown() {
#ifdef ENABLE_HDFS
  for (const auto& [_, filesystem] : facebook::velox::filesystems::registeredFilesystems) {
    filesystem->close();
  }
#endif
#ifdef ENABLE_S3
  finalizeGlutenS3FileSystem();
#endif

  // Destruct IOThreadPoolExecutor will join all threads.
  // On threads exit, thread local variables can be constructed with referencing global variables.
  // So, we need to destruct IOThreadPoolExecutor and stop the threads before global variables get destructed.
  executor_.reset();
  spillExecutor_.reset();
  ioExecutor_.reset();
  ssdCacheExecutor_.reset();
  broadcastHashTableBuildExecutor_.reset();
  globalMemoryManager_.reset();

  // dump cache stats on exit if enabled
  if (dynamic_cast<facebook::velox::cache::AsyncDataCache*>(asyncDataCache_.get())) {
    LOG(INFO) << asyncDataCache_->toString();
    // cachePathPrefix_ is only set when the SSD cache is enabled.
    if (!cachePathPrefix_.empty()) {
      for (const auto& entry : std::filesystem::directory_iterator(cachePathPrefix_)) {
        if (entry.path().filename().string().find(cacheFilePrefix_) != std::string::npos) {
          LOG(INFO) << "Removing cache file " << entry.path().filename().string();
          std::filesystem::remove(cachePathPrefix_ + "/" + entry.path().filename().string());
        }
      }
    }
    asyncDataCache_->shutdown();
  }
}

} // namespace gluten
