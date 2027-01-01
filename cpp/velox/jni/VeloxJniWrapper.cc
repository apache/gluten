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

#ifdef ENABLE_PAIMON_CPP
#include "compute/paimon/PaimonConnector.h"
#include "paimon/factories/factory_creator.h"
#include "paimon/format/file_format_factory.h"
#endif
#include <jni.h>

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/futures/Future.h>
#include <glog/logging.h>
#include <jni/JniCommon.h>
#include <velox/connectors/hive/PartitionIdGenerator.h>
#include <velox/exec/OperatorUtils.h>
#include <velox/vector/SimpleVector.h>

#include <exception>
#include <type_traits>
#include "JniUdf.h"
#include "compute/Runtime.h"
#include "compute/VeloxBackend.h"
#include "compute/VeloxExpressionEvaluator.h"
#include "compute/VeloxRuntime.h"
#include "config/GlutenConfig.h"
#include "config/VeloxConfig.h"
#include "jni/JniError.h"
#include "jni/JniFileSystem.h"
#include "jni/JniHashTable.h"
#include "jni/VeloxAllocationListener.h"
#include "memory/AllocationListener.h"
#include "memory/VeloxColumnarBatch.h"
#include "memory/VeloxMemoryManager.h"
#include "operators/hashjoin/BroadcastHashTable.h"
#include "shuffle/rss/RssPartitionWriter.h"
#include "substrait/SubstraitToVeloxPlanValidator.h"
#include "utils/ObjectStore.h"
#include "utils/VeloxBatchResizer.h"
#include "velox/common/base/BloomFilter.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/hyperloglog/HllUtils.h"
#include "velox/exec/HashTable.h"
#include "velox/exec/HashTableCache.h"
#include "velox/functions/lib/HllAccumulator.h"

#ifdef GLUTEN_ENABLE_GPU
#include "cudf/CudfPlanValidator.h"
#include "utils/GpuBufferBatchResizer.h"
#endif

using namespace gluten;
using namespace facebook;

namespace {
using VeloxHll = velox::common::hll::HllAccumulator<int64_t, false, velox::memory::MemoryPool>;

void checkHllBytes(velox::StringView data) {
  using namespace velox::common::hll;
  GLUTEN_CHECK(data.size() >= 4, "Truncated HLL buffer");
  const auto* bytes = reinterpret_cast<const uint8_t*>(data.data());
  const int indexBits = bytes[1];
  GLUTEN_CHECK(indexBits >= 4 && indexBits <= 16, "Invalid HLL bucket count");
  if (bytes[0] == kPrestoSparseV2) {
    const int entries = bytes[2] | (bytes[3] << 8);
    GLUTEN_CHECK(entries <= INT16_MAX && data.size() == 4 + 4 * entries, "Invalid sparse HLL size");
  } else {
    GLUTEN_CHECK(bytes[0] == kPrestoDenseV2, "Unexpected type of HLL");
    const int overflowOffset = 3 + (1 << (indexBits - 1));
    GLUTEN_CHECK(data.size() >= overflowOffset + 2, "Truncated dense HLL buffer");
    const int overflows = bytes[overflowOffset] | (bytes[overflowOffset + 1] << 8);
    GLUTEN_CHECK(overflows <= INT16_MAX && data.size() == overflowOffset + 2 + 3 * overflows, "Invalid dense HLL size");
  }
}

std::string readHllBytes(JNIEnv* env, jbyteArray input) {
  const auto size = env->GetArrayLength(input);
  std::string bytes(size, '\0');
  if (size != 0) {
    env->GetByteArrayRegion(input, 0, size, reinterpret_cast<jbyte*>(bytes.data()));
    checkException(env);
  }
  checkHllBytes(velox::StringView(bytes));
  return bytes;
}

jclass infoCls;
jmethodID infoClsInitMethod;

jclass blockStripesClass;
jmethodID blockStripesConstructor;

jclass batchWriteMetricsClass;
jmethodID batchWriteMetricsConstructor;

template <typename PartitionChannels>
auto makePartitionIdGenerator(
    const facebook::velox::RowTypePtr& inputType,
    PartitionChannels&& partitionChannels,
    uint32_t maxPartitions,
    facebook::velox::memory::MemoryPool* pool) {
  using PartitionIdGenerator = facebook::velox::connector::hive::PartitionIdGenerator;
  using ChannelsType = std::decay_t<PartitionChannels>;
  if constexpr (std::is_constructible_v<
                    PartitionIdGenerator,
                    const facebook::velox::RowTypePtr&,
                    ChannelsType,
                    uint32_t,
                    facebook::velox::memory::MemoryPool*,
                    bool>) {
    return PartitionIdGenerator(
        inputType, std::forward<PartitionChannels>(partitionChannels), maxPartitions, pool, false);
  } else {
    return PartitionIdGenerator(inputType, std::forward<PartitionChannels>(partitionChannels), maxPartitions, pool);
  }
}
} // namespace

#ifdef __cplusplus
extern "C" {
#endif

jint JNI_OnLoad(JavaVM* vm, void*) {
  JNIEnv* env;
  if (vm->GetEnv(reinterpret_cast<void**>(&env), jniVersion) != JNI_OK) {
    return JNI_ERR;
  }

  getJniCommonState()->ensureInitialized(env);
  getJniErrorState()->ensureInitialized(env);
  initVeloxJniFileSystem(env);
  initVeloxJniUDF(env);
  initVeloxJniHashTable(env, vm);

  infoCls = createGlobalClassReferenceOrError(env, "org/apache/gluten/validate/NativePlanValidationInfo");
  infoClsInitMethod = getMethodIdOrError(env, infoCls, "<init>", "(ILjava/lang/String;)V");

  blockStripesClass = createGlobalClassReferenceOrError(env, "org/apache/spark/sql/execution/datasources/BlockStripes");
  blockStripesConstructor = getMethodIdOrError(env, blockStripesClass, "<init>", "(J[J[II[[B)V");

  batchWriteMetricsClass = createGlobalClassReferenceOrError(env, "org/apache/gluten/metrics/BatchWriteMetrics");
  batchWriteMetricsConstructor = getMethodIdOrError(env, batchWriteMetricsClass, "<init>", "(JIJJ)V");

  DLOG(INFO) << "Loaded Velox backend.";

  return jniVersion;
}

void JNI_OnUnload(JavaVM* vm, void*) {
  JNIEnv* env;
  vm->GetEnv(reinterpret_cast<void**>(&env), jniVersion);

  env->DeleteGlobalRef(blockStripesClass);
  env->DeleteGlobalRef(infoCls);
  finalizeVeloxJniUDF(env);
  finalizeVeloxJniFileSystem(env);
  finalizeVeloxJniHashTable(env);
  getJniErrorState()->close();
  getJniCommonState()->close();
  google::ShutdownGoogleLogging();
}

JNIEXPORT void JNICALL Java_org_apache_gluten_init_NativeBackendInitializer_initialize( // NOLINT
    JNIEnv* env,
    jclass,
    jobject jListener,
    jbyteArray conf) {
  JNI_METHOD_START
  JavaVM* vm;
  if (env->GetJavaVM(&vm) != JNI_OK) {
    throw GlutenException("Unable to get JavaVM instance");
  }
  auto safeArray = getByteArrayElementsSafe(env, conf);
  // Create a global allocation listener that reserves global off-heap memory from Java-side GlobalOffHeapMemory utility
  // class.
  auto listener = createVeloxJniAllocationListener(vm, jListener);
  auto sparkConf = parseConfMap(env, safeArray.elems(), safeArray.length());
  VeloxBackend::create(std::move(listener), sparkConf);
  JNI_METHOD_END()
}

JNIEXPORT void JNICALL Java_org_apache_gluten_init_NativeBackendInitializer_shutdown( // NOLINT
    JNIEnv* env,
    jclass) {
  JNI_METHOD_START
  VeloxBackend::get()->tearDown();
  JNI_METHOD_END()
}

JNIEXPORT void JNICALL Java_org_apache_gluten_udf_UdfJniWrapper_registerFunctionSignatures( // NOLINT
    JNIEnv* env,
    jclass) {
  JNI_METHOD_START
  jniRegisterFunctionSignatures(env);
  JNI_METHOD_END()
}

JNIEXPORT jobject JNICALL
Java_org_apache_gluten_vectorized_PlanEvaluatorJniWrapper_nativeValidateWithFailureReason( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jbyteArray planArray) {
  JNI_METHOD_START
  const auto ctx = getRuntime(env, wrapper);
  const auto safeArray = getByteArrayElementsSafe(env, planArray);
  const auto planData = safeArray.elems();
  const auto planSize = env->GetArrayLength(planArray);
  const auto runtime = dynamic_cast<VeloxRuntime*>(ctx);
  if (runtime->debugModeEnabled()) {
    try {
      const auto jsonPlan = substraitFromPbToJson("Plan", planData, planSize);
      LOG(INFO) << std::string(50, '#') << " received substrait::Plan: for validation";
      LOG(INFO) << jsonPlan;
    } catch (const std::exception& e) {
      LOG(WARNING) << "Error converting Substrait plan for validation to JSON: " << e.what();
    }
  }

  const auto pool = defaultLeafVeloxMemoryPool().get();
  SubstraitToVeloxPlanValidator planValidator(pool);
  ::substrait::Plan subPlan;
  parseProtobuf(planData, planSize, &subPlan);

  try {
    const auto isSupported = planValidator.validate(subPlan);
    const auto logs = planValidator.getValidateLog();
    std::string concatLog;
    for (int i = 0; i < logs.size(); i++) {
      concatLog += logs[i] + "@";
    }
    return env->NewObject(infoCls, infoClsInitMethod, isSupported, env->NewStringUTF(concatLog.c_str()));
  } catch (std::invalid_argument& e) {
    LOG(INFO) << "Failed to validate substrait plan because " << e.what();
    return env->NewObject(infoCls, infoClsInitMethod, false, env->NewStringUTF(""));
  }
  JNI_METHOD_END(nullptr)
}

JNIEXPORT jboolean JNICALL Java_org_apache_gluten_vectorized_PlanEvaluatorJniWrapper_nativeValidateExpression( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jbyteArray exprArray,
    jbyteArray inputTypeArray,
    jobjectArray mappings) {
  JNI_METHOD_START
  auto safeExprArray = getByteArrayElementsSafe(env, exprArray);
  auto safeInputTypeArray = getByteArrayElementsSafe(env, inputTypeArray);
  auto exprData = safeExprArray.elems();
  auto exprSize = env->GetArrayLength(exprArray);
  auto inputTypeData = safeInputTypeArray.elems();
  auto inputTypeSize = env->GetArrayLength(inputTypeArray);

  ::substrait::Expression expression;
  parseProtobuf(exprData, exprSize, &expression);
  ::substrait::Type inputSubstraitType;
  parseProtobuf(inputTypeData, inputTypeSize, &inputSubstraitType);

  // Get the function mappings.
  auto mappingSize = env->GetArrayLength(mappings);
  std::unordered_map<uint64_t, std::string> functionMappings;
  for (jsize i = 0; i < mappingSize; ++i) {
    jbyteArray mapping = (jbyteArray)env->GetObjectArrayElement(mappings, i);
    auto safeMappingArray = getByteArrayElementsSafe(env, mapping);
    auto mappingData = safeMappingArray.elems();
    auto mappingSize = env->GetArrayLength(mapping);

    ::substrait::extensions::SimpleExtensionDeclaration mappingDecl;
    parseProtobuf(mappingData, mappingSize, &mappingDecl);

    const auto& sFmap = mappingDecl.extension_function();
    auto id = sFmap.function_anchor();
    auto name = sFmap.name();
    functionMappings.emplace(id, name);
    env->DeleteLocalRef(mapping);
  }

  auto pool = defaultLeafVeloxMemoryPool().get();
  SubstraitToVeloxPlanValidator planValidator(pool);
  auto inputType = SubstraitParser::parseType(inputSubstraitType);
  if (inputType->kind() != TypeKind::ROW) {
    throw GlutenException("Input type is not a RowType.");
  }
  auto rowType = std::dynamic_pointer_cast<const RowType>(inputType);
  try {
    return planValidator.validate(expression, rowType, std::move(functionMappings));
  } catch (std::invalid_argument& e) {
    return false;
  }
  JNI_METHOD_END(false)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_columnarbatch_VeloxColumnarBatchJniWrapper_from( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong handle) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto runtime = dynamic_cast<VeloxRuntime*>(ctx);

  auto batch = ObjectStore::retrieve<ColumnarBatch>(handle);
  auto newBatch = VeloxColumnarBatch::from(runtime->memoryManager()->getLeafMemoryPool().get(), batch);
  return ctx->saveObject(newBatch);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_columnarbatch_VeloxColumnarBatchJniWrapper_compose( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlongArray batchHandles) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto runtime = dynamic_cast<VeloxRuntime*>(ctx);

  int handleCount = env->GetArrayLength(batchHandles);
  auto safeArray = getLongArrayElementsSafe(env, batchHandles);

  std::vector<std::shared_ptr<ColumnarBatch>> batches;
  batches.reserve(handleCount);
  for (int i = 0; i < handleCount; ++i) {
    int64_t handle = safeArray.elems()[i];
    auto batch = ObjectStore::retrieve<ColumnarBatch>(handle);
    batches.push_back(batch);
  }
  auto newBatch = VeloxColumnarBatch::compose(runtime->memoryManager()->getLeafMemoryPool().get(), std::move(batches));
  return ctx->saveObject(newBatch);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_columnarbatch_VeloxColumnarBatchJniWrapper_repeatedThenCompose( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong repeatedBatchHandle,
    jlong nonRepeatedBatchHandle,
    jintArray rowId2RowNums) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto runtime = dynamic_cast<VeloxRuntime*>(ctx);

  int rowId2RowNumsSize = env->GetArrayLength(rowId2RowNums);
  auto safeRowId2RowNumsArray = getIntArrayElementsSafe(env, rowId2RowNums);

  auto veloxPool = runtime->memoryManager()->getLeafMemoryPool();
  vector_size_t rowNums = 0;
  for (int i = 0; i < rowId2RowNumsSize; ++i) {
    rowNums += safeRowId2RowNumsArray.elems()[i];
  }

  // Create a indices vector.
  // The indices will be used to create a dictionary vector for the first batch.
  auto repeatedIndices = AlignedBuffer::allocate<vector_size_t>(rowNums, veloxPool.get(), 0);
  auto* rawRepeatedIndices = repeatedIndices->asMutable<vector_size_t>();
  int lastRowIndexEnd = 0;
  for (int i = 0; i < rowId2RowNumsSize; ++i) {
    auto rowNum = safeRowId2RowNumsArray.elems()[i];
    std::fill(rawRepeatedIndices + lastRowIndexEnd, rawRepeatedIndices + lastRowIndexEnd + rowNum, i);
    lastRowIndexEnd += rowNum;
  }

  auto repeatedBatch = ObjectStore::retrieve<ColumnarBatch>(repeatedBatchHandle);
  auto nonRepeatedBatch = ObjectStore::retrieve<ColumnarBatch>(nonRepeatedBatchHandle);
  GLUTEN_CHECK(rowNums == nonRepeatedBatch->numRows(), "Row numbers after repeated do not match the expected size");

  // wrap repeatedBatch's rowVector in dictionary vector.
  auto vb = std::dynamic_pointer_cast<VeloxColumnarBatch>(repeatedBatch);
  auto rowVector = vb->getRowVector();
  std::vector<VectorPtr> outputs(rowVector->childrenSize());
  for (int i = 0; i < outputs.size(); i++) {
    outputs[i] = BaseVector::wrapInDictionary(nullptr /*nulls*/, repeatedIndices, rowNums, rowVector->childAt(i));
  }
  auto newRowVector =
      std::make_shared<RowVector>(veloxPool.get(), rowVector->type(), BufferPtr(nullptr), rowNums, std::move(outputs));
  repeatedBatch = std::make_shared<VeloxColumnarBatch>(std::move(newRowVector));
  auto newBatch = VeloxColumnarBatch::compose(veloxPool.get(), {std::move(repeatedBatch), std::move(nonRepeatedBatch)});
  return ctx->saveObject(newBatch);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_utils_VeloxBloomFilterJniWrapper_empty( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jint capacity) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto filter = std::make_shared<velox::BloomFilter<std::allocator<uint64_t>>>();
  filter->reset(capacity);
  GLUTEN_CHECK(filter->isSet(), "Bloom-filter is not initialized");
  return ctx->saveObject(filter);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_utils_VeloxBloomFilterJniWrapper_init( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jbyteArray data) {
  JNI_METHOD_START
  auto safeArray = getByteArrayElementsSafe(env, data);
  auto ctx = getRuntime(env, wrapper);
  auto filter = std::make_shared<velox::BloomFilter<std::allocator<uint64_t>>>();
  uint8_t* serialized = safeArray.elems();
  filter->merge(reinterpret_cast<char*>(serialized));
  return ctx->saveObject(filter);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_utils_VeloxBloomFilterJniWrapper_insertLong( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong handle,
    jlong item) {
  JNI_METHOD_START
  auto filter = ObjectStore::retrieve<velox::BloomFilter<std::allocator<uint64_t>>>(handle);
  GLUTEN_CHECK(filter->isSet(), "Bloom-filter is not initialized");
  filter->insert(folly::hasher<int64_t>()(item));
  JNI_METHOD_END()
}

JNIEXPORT jboolean JNICALL Java_org_apache_gluten_utils_VeloxBloomFilterJniWrapper_mightContainLong( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong handle,
    jlong item) {
  JNI_METHOD_START
  auto filter = ObjectStore::retrieve<velox::BloomFilter<std::allocator<uint64_t>>>(handle);
  GLUTEN_CHECK(filter->isSet(), "Bloom-filter is not initialized");
  bool out = filter->mayContain(folly::hasher<int64_t>()(item));
  return out;
  JNI_METHOD_END(false)
}

JNIEXPORT jboolean JNICALL
Java_org_apache_gluten_utils_VeloxBloomFilterJniWrapper_mightContainLongOnSerializedBloom( // NOLINT
    JNIEnv* env,
    jclass,
    jlong address,
    jlong item) {
  JNI_METHOD_START
  bool out = velox::BloomFilter<>::mayContain(reinterpret_cast<const char*>(address), folly::hasher<int64_t>()(item));
  return out;
  JNI_METHOD_END(false)
}

namespace {
static std::vector<char> serialize(BloomFilter<std::allocator<uint64_t>>* bf) {
  uint32_t size = bf->serializedSize();
  std::vector<char> buffer;
  buffer.reserve(size);
  char* data = buffer.data();
  bf->serialize(data);
  return buffer;
}
} // namespace

JNIEXPORT void JNICALL Java_org_apache_gluten_utils_VeloxBloomFilterJniWrapper_mergeFrom( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong handle,
    jlong other) {
  JNI_METHOD_START
  auto to = ObjectStore::retrieve<velox::BloomFilter<std::allocator<uint64_t>>>(handle);
  auto from = ObjectStore::retrieve<velox::BloomFilter<std::allocator<uint64_t>>>(other);
  GLUTEN_CHECK(to->isSet(), "Bloom-filter is not initialized");
  GLUTEN_CHECK(from->isSet(), "Bloom-filter is not initialized");
  std::vector<char> serialized = serialize(from.get());
  to->merge(serialized.data());
  JNI_METHOD_END()
}

JNIEXPORT jbyteArray JNICALL Java_org_apache_gluten_utils_VeloxBloomFilterJniWrapper_serialize( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong handle) {
  JNI_METHOD_START
  auto filter = ObjectStore::retrieve<velox::BloomFilter<std::allocator<uint64_t>>>(handle);
  GLUTEN_CHECK(filter->isSet(), "Bloom-filter is not initialized");
  std::vector<char> buffer = serialize(filter.get());
  auto size = buffer.capacity();
  jbyteArray out = env->NewByteArray(size);
  env->SetByteArrayRegion(out, 0, size, reinterpret_cast<jbyte*>(buffer.data()));
  return out;
  JNI_METHOD_END(nullptr)
}

JNIEXPORT jbyteArray JNICALL Java_org_apache_gluten_utils_VeloxHllJniWrapper_merge( // NOLINT
    JNIEnv* env,
    jclass,
    jdouble relativeSD,
    jbyteArray left,
    jbyteArray right,
    jlongArray hashes,
    jint numHashes) {
  JNI_METHOD_START
  auto* pool = &velox::memory::deprecatedSharedLeafPool();
  velox::common::hll::checkMaxStandardError(relativeSD);
  std::unique_ptr<VeloxHll> accumulator;
  if (left != nullptr) {
    const auto data = readHllBytes(env, left);
    accumulator = VeloxHll::deserialize(data.data(), pool);
  } else {
    accumulator = std::make_unique<VeloxHll>(velox::common::hll::toIndexBitLength(relativeSD), pool);
  }
  if (right != nullptr) {
    const auto data = readHllBytes(env, right);
    accumulator->mergeWith(velox::StringView(data), pool);
  }
  if (numHashes > 0) {
    GLUTEN_CHECK(hashes != nullptr && numHashes <= env->GetArrayLength(hashes), "Invalid HLL input size");
    std::vector<jlong> pending(numHashes);
    env->GetLongArrayRegion(hashes, 0, numHashes, pending.data());
    checkException(env);
    for (const auto hash : pending) {
      accumulator->insertHash(hash);
    }
  }
  std::string bytes(accumulator->serializedSize(), '\0');
  accumulator->serialize(bytes.data());
  auto result = env->NewByteArray(bytes.size());
  if (result == nullptr) {
    return nullptr;
  }
  env->SetByteArrayRegion(result, 0, bytes.size(), reinterpret_cast<const jbyte*>(bytes.data()));
  return result;
  JNI_METHOD_END(nullptr)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_utils_VeloxHllJniWrapper_cardinality( // NOLINT
    JNIEnv* env,
    jclass,
    jbyteArray state) {
  JNI_METHOD_START
  GLUTEN_CHECK(state != nullptr, "Missing HLL buffer");
  const auto bytes = readHllBytes(env, state);
  if (velox::common::hll::SparseHlls::canDeserialize(bytes.data())) {
    return velox::common::hll::SparseHlls::cardinality(bytes.data());
  }
  return velox::common::hll::DenseHlls::cardinality(bytes.data());
  JNI_METHOD_END(0)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_VeloxExpressionEvaluator_nativeCreate( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jbyteArray expression) {
  JNI_METHOD_START
  auto* runtime = dynamic_cast<VeloxRuntime*>(getRuntime(env, wrapper));
  GLUTEN_CHECK(runtime != nullptr, "Expression evaluation requires a Velox runtime");
  GLUTEN_CHECK(expression != nullptr, "ExtendedExpression must not be null");
  const auto size = env->GetArrayLength(expression);
  GLUTEN_CHECK(size > 0, "ExtendedExpression must not be empty");
  std::vector<uint8_t> data(size);
  env->GetByteArrayRegion(expression, 0, size, reinterpret_cast<jbyte*>(data.data()));
  checkException(env);
  return runtime->saveObject(runtime->createExpressionEvaluator(data.data(), size));
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_VeloxExpressionEvaluator_nativePrepareInput( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong evaluatorHandle,
    jlong batchHandle) {
  JNI_METHOD_START
  auto* runtime = getRuntime(env, wrapper);
  auto evaluator = ObjectStore::retrieve<VeloxExpressionEvaluator>(evaluatorHandle);
  auto input = ObjectStore::retrieve<ColumnarBatch>(batchHandle);
  std::shared_ptr<ColumnarBatch> prepared = evaluator->prepareInput(input);
  return runtime->saveObject(std::move(prepared));
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_VeloxExpressionEvaluator_nativeEvaluate( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong evaluatorHandle,
    jlong batchHandle) {
  JNI_METHOD_START
  auto* runtime = getRuntime(env, wrapper);
  auto evaluator = ObjectStore::retrieve<VeloxExpressionEvaluator>(evaluatorHandle);
  auto input = ObjectStore::retrieve<ColumnarBatch>(batchHandle);
  std::shared_ptr<ColumnarBatch> output = evaluator->evaluate(input);
  return runtime->saveObject(std::move(output));
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jboolean JNICALL
Java_org_apache_gluten_vectorized_VeloxExpressionEvaluator_nativeInvalidatePreparedStringEncoding( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong evaluatorHandle,
    jlong preparedHandle) {
  JNI_METHOD_START
  getRuntime(env, wrapper);
  auto evaluator = ObjectStore::retrieve<VeloxExpressionEvaluator>(evaluatorHandle);
  auto input = ObjectStore::retrieve<VeloxExpressionEvaluator::PreparedInput>(preparedHandle);
  return evaluator->invalidateStringEncodingForBenchmark(*input) ? JNI_TRUE : JNI_FALSE;
  JNI_METHOD_END(JNI_FALSE)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_VeloxExpressionEvaluator_nativePrepare( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong evaluatorHandle,
    jlong batchHandle) {
  JNI_METHOD_START
  auto* runtime = getRuntime(env, wrapper);
  auto evaluator = ObjectStore::retrieve<VeloxExpressionEvaluator>(evaluatorHandle);
  auto input = ObjectStore::retrieve<ColumnarBatch>(batchHandle);
  return runtime->saveObject(std::make_shared<VeloxExpressionEvaluator::PreparedInput>(evaluator->prepare(input)));
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_VeloxExpressionEvaluator_nativeEvaluatePrepared( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong evaluatorHandle,
    jlong preparedHandle) {
  JNI_METHOD_START
  auto* runtime = getRuntime(env, wrapper);
  auto evaluator = ObjectStore::retrieve<VeloxExpressionEvaluator>(evaluatorHandle);
  auto input = ObjectStore::retrieve<VeloxExpressionEvaluator::PreparedInput>(preparedHandle);
  std::shared_ptr<ColumnarBatch> output = evaluator->evaluate(*input);
  return runtime->saveObject(std::move(output));
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_VeloxExpressionEvaluator_nativeClose( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong evaluatorHandle) {
  JNI_METHOD_START
  getRuntime(env, wrapper);
  ObjectStore::release(evaluatorHandle);
  JNI_METHOD_END()
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_utils_VeloxBatchResizerJniWrapper_create( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jint minOutputBatchSize,
    jint maxOutputBatchSize,
    jlong preferredBatchBytes,
    jboolean enableCopyRanges,
    jobject jIter) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto pool = dynamic_cast<VeloxMemoryManager*>(ctx->memoryManager())->getLeafMemoryPool();
  auto iter = makeJniColumnarBatchIterator(env, jIter, ctx);
  auto appender = std::make_shared<ResultIterator>(std::make_unique<VeloxBatchResizer>(
      pool.get(),
      minOutputBatchSize,
      maxOutputBatchSize,
      preferredBatchBytes,
      std::move(iter),
      enableCopyRanges == JNI_TRUE));
  return ctx->saveObject(appender);
  JNI_METHOD_END(kInvalidObjectHandle)
}

#ifdef GLUTEN_ENABLE_GPU
JNIEXPORT jlong JNICALL Java_org_apache_gluten_utils_GpuBufferBatchResizerJniWrapper_create( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jint minOutputBatchSize,
    jlong maxPrefetchBatchBytes,
    jobject jIter) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto arrowPool = dynamic_cast<VeloxMemoryManager*>(ctx->memoryManager())->defaultArrowMemoryPool();
  auto pool = dynamic_cast<VeloxMemoryManager*>(ctx->memoryManager())->getLeafMemoryPool();
  auto iter = makeJniColumnarBatchIterator(env, jIter, ctx);
  auto appender = std::make_shared<ResultIterator>(std::make_unique<GpuBufferBatchResizer>(
      arrowPool, pool.get(), minOutputBatchSize, maxPrefetchBatchBytes, std::move(iter)));
  return ctx->saveObject(appender);
  JNI_METHOD_END(kInvalidObjectHandle)
}
#endif

JNIEXPORT jboolean JNICALL
Java_org_apache_gluten_utils_VeloxFileSystemValidationJniWrapper_allSupportedByRegisteredFileSystems( // NOLINT
    JNIEnv* env,
    jclass,
    jobjectArray stringArray) {
  JNI_METHOD_START
  int size = env->GetArrayLength(stringArray);
  for (int i = 0; i < size; i++) {
    jstring string = (jstring)(env->GetObjectArrayElement(stringArray, i));
    std::string path = jStringToCString(env, string);
    if (!velox::filesystems::isPathSupportedByRegisteredFileSystems(path)) {
      return false;
    }
    env->DeleteLocalRef(string);
  }
  return true;
  JNI_METHOD_END(false)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_datasource_VeloxDataSourceJniWrapper_init( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jstring filePath,
    jlong cSchema,
    jbyteArray options) {
  JNI_METHOD_START
  auto ctx = gluten::getRuntime(env, wrapper);
  auto runtime = dynamic_cast<VeloxRuntime*>(ctx);

  ObjectHandle handle = kInvalidObjectHandle;

  if (cSchema == -1) {
    // Only inspect the schema and not write
    handle = ctx->saveObject(runtime->createDataSource(jStringToCString(env, filePath), nullptr));
  } else {
    auto safeArray = gluten::getByteArrayElementsSafe(env, options);
    auto datasourceOptions = gluten::parseConfMap(env, safeArray.elems(), safeArray.length());
    auto& sparkConf = ctx->getConfMap();
    datasourceOptions.insert(sparkConf.begin(), sparkConf.end());
    auto schema = gluten::arrowGetOrThrow(arrow::ImportSchema(reinterpret_cast<struct ArrowSchema*>(cSchema)));
    handle = ctx->saveObject(runtime->createDataSource(jStringToCString(env, filePath), schema));
    auto datasource = ObjectStore::retrieve<VeloxDataSource>(handle);
    datasource->init(datasourceOptions);
  }

  return handle;
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_datasource_VeloxDataSourceJniWrapper_inspectSchema( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong dsHandle,
    jlong cSchema) {
  JNI_METHOD_START
  auto datasource = ObjectStore::retrieve<VeloxDataSource>(dsHandle);
  datasource->inspectSchema(reinterpret_cast<struct ArrowSchema*>(cSchema));
  JNI_METHOD_END()
}

JNIEXPORT void JNICALL Java_org_apache_gluten_datasource_VeloxDataSourceJniWrapper_close( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong dsHandle) {
  JNI_METHOD_START
  auto datasource = ObjectStore::retrieve<VeloxDataSource>(dsHandle);
  datasource->close();
  ObjectStore::release(dsHandle);
  JNI_METHOD_END()
}

JNIEXPORT void JNICALL Java_org_apache_gluten_datasource_VeloxDataSourceJniWrapper_writeBatch( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong dsHandle,
    jlong batchHandle) {
  JNI_METHOD_START
  auto datasource = ObjectStore::retrieve<VeloxDataSource>(dsHandle);
  auto batch = ObjectStore::retrieve<ColumnarBatch>(batchHandle);
  datasource->write(batch);
  JNI_METHOD_END()
}

JNIEXPORT jobject JNICALL
Java_org_apache_gluten_datasource_VeloxDataSourceJniWrapper_splitBlockByPartitionAndBucket( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong batchHandle,
    jintArray partitionColIndices,
    jboolean hasBucket,
    jboolean reservePartitionColumns) {
  JNI_METHOD_START

  GLUTEN_CHECK(!hasBucket, "Bucketing not supported by splitBlockByPartitionAndBucket");

  const auto ctx = gluten::getRuntime(env, wrapper);
  const auto batch = ObjectStore::retrieve<ColumnarBatch>(batchHandle);

  auto partitionKeyArray = gluten::getIntArrayElementsSafe(env, partitionColIndices);
  int numPartitionKeys = partitionKeyArray.length();
  std::vector<uint32_t> partitionColIndicesVec;
  for (int i = 0; i < numPartitionKeys; ++i) {
    const auto partitionColumnIndex = partitionKeyArray.elems()[i];
    GLUTEN_CHECK(partitionColumnIndex < batch->numColumns(), "Partition column index overflow");
    partitionColIndicesVec.emplace_back(partitionColumnIndex);
  }

  std::vector<int32_t> outputColIndicesVec;
  for (int i = 0; i < batch->numColumns(); ++i) {
    if (std::find(partitionColIndicesVec.begin(), partitionColIndicesVec.end(), i) == partitionColIndicesVec.end()) {
      outputColIndicesVec.emplace_back(i);
    }
  }
  if (reservePartitionColumns) {
    // Match GlutenDeltaFileFormatWriter's dataColumns ++ partitionColumns. Its statsColumnIndices
    // refer to this order, not the input batch order.
    outputColIndicesVec.insert(outputColIndicesVec.end(), partitionColIndicesVec.begin(), partitionColIndicesVec.end());
  }

  auto pool = dynamic_cast<VeloxMemoryManager*>(ctx->memoryManager())->getLeafMemoryPool();
  const auto veloxBatch = VeloxColumnarBatch::from(pool.get(), batch);
  const auto inputRowVector = veloxBatch->getRowVector();
  const auto numRows = inputRowVector->size();

  auto idGen = makePartitionIdGenerator(asRowType(inputRowVector->type()), partitionColIndicesVec, 65536, pool.get());
  raw_vector<uint64_t> partitionIds{};
  idGen.run(inputRowVector, partitionIds);
  GLUTEN_CHECK(partitionIds.size() == numRows, "Mismatched number of partition ids");
  const auto numPartitions = static_cast<int32_t>(idGen.numPartitions());

  std::vector<vector_size_t> partitionSizes(numPartitions);
  std::vector<BufferPtr> partitionRows(numPartitions);
  std::vector<vector_size_t*> rawPartitionRows(numPartitions);
  std::fill(partitionSizes.begin(), partitionSizes.end(), 0);

  for (auto row = 0; row < numRows; ++row) {
    const auto partitionId = partitionIds[row];
    ++partitionSizes[partitionId];
  }

  for (int partitionId = 0; partitionId < numPartitions; ++partitionId) {
    partitionRows[partitionId] = allocateIndices(partitionSizes[partitionId], pool.get());
    rawPartitionRows[partitionId] = partitionRows[partitionId]->asMutable<vector_size_t>();
  }

  std::vector<vector_size_t> partitionNextRowOffset(numPartitions);
  std::fill(partitionNextRowOffset.begin(), partitionNextRowOffset.end(), 0);
  for (auto row = 0; row < numRows; ++row) {
    const auto partitionId = partitionIds[row];
    rawPartitionRows[partitionId][partitionNextRowOffset[partitionId]] = row;
    ++partitionNextRowOffset[partitionId];
  }

  jobjectArray partitionHeadingRowBytesArray = env->NewObjectArray(numPartitions, env->FindClass("[B"), nullptr);
  std::vector<jlong> partitionBatchHandles(numPartitions);

  for (int partitionId = 0; partitionId < numPartitions; ++partitionId) {
    const vector_size_t partitionSize = partitionSizes[partitionId];
    if (partitionSize == 0) {
      continue;
    }

    const RowVectorPtr rowVector = partitionSize == inputRowVector->size()
        ? inputRowVector
        : exec::wrap(partitionSize, partitionRows[partitionId], inputRowVector);

    const std::shared_ptr<VeloxColumnarBatch> partitionBatch = std::make_shared<VeloxColumnarBatch>(rowVector);
    const auto outputBatch = partitionBatch->select(pool.get(), outputColIndicesVec);
    partitionBatchHandles[partitionId] = ctx->saveObject(outputBatch);
    const auto headingRow = partitionBatch->toUnsafeRow(0);
    const auto headingRowBytes = headingRow.data();
    const auto headingRowNumBytes = headingRow.size();

    jbyteArray jHeadingRowBytes = env->NewByteArray(headingRowNumBytes);
    env->SetByteArrayRegion(jHeadingRowBytes, 0, headingRowNumBytes, reinterpret_cast<const jbyte*>(headingRowBytes));
    env->SetObjectArrayElement(partitionHeadingRowBytesArray, partitionId, jHeadingRowBytes);
  }

  jlongArray partitionBatchArray = env->NewLongArray(numPartitions);
  env->SetLongArrayRegion(partitionBatchArray, 0, numPartitions, partitionBatchHandles.data());

  jobject blockStripes = env->NewObject(
      blockStripesClass,
      blockStripesConstructor,
      batchHandle,
      partitionBatchArray,
      nullptr,
      batch->numColumns(),
      partitionHeadingRowBytesArray);
  return blockStripes;
  JNI_METHOD_END(nullptr)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_columnarbatch_VeloxColumnarBatchJniWrapper_slice( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong veloxBatchHandle,
    jint offset,
    jint limit) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto batch = ObjectStore::retrieve<ColumnarBatch>(veloxBatchHandle);

  auto numRows = batch->numRows();
  if (limit >= numRows) {
    return veloxBatchHandle;
  }

  auto veloxBatch = std::dynamic_pointer_cast<VeloxColumnarBatch>(batch);
  VELOX_CHECK_NOT_NULL(veloxBatch, "Expected VeloxColumnarBatch but got a different type.");

  auto rowVector = veloxBatch->getRowVector();
  auto prunedVector = rowVector->slice(offset, limit);

  auto prunedRowVector = std::dynamic_pointer_cast<facebook::velox::RowVector>(prunedVector);
  VELOX_CHECK_NOT_NULL(prunedRowVector, "Expected RowVector but got a different type.");

  auto prunedBatch = std::make_shared<VeloxColumnarBatch>(prunedRowVector);

  jlong prunedHandle = ctx->saveObject(prunedBatch);
  return prunedHandle;

  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jint JNICALL Java_org_apache_gluten_columnarbatch_VeloxColumnarBatchJniWrapper_firstNullColumnIndex( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong veloxBatchHandle,
    jintArray columnOrdinals) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto runtime = dynamic_cast<VeloxRuntime*>(ctx);
  auto batch = ObjectStore::retrieve<ColumnarBatch>(veloxBatchHandle);
  auto safeColumnOrdinals = getIntArrayElementsSafe(env, columnOrdinals);

  if (safeColumnOrdinals.length() == 0 || batch->numRows() == 0) {
    return -1;
  }

  auto veloxBatch = VeloxColumnarBatch::from(runtime->memoryManager()->getLeafMemoryPool().get(), batch);
  const std::vector<int32_t> columnIndices(
      safeColumnOrdinals.elems(), safeColumnOrdinals.elems() + safeColumnOrdinals.length());
  return veloxBatch->firstNullColumnIndex(columnIndices);
  JNI_METHOD_END(-1)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_monitor_VeloxMemoryProfiler_start( // NOLINT
    JNIEnv* env,
    jclass) {
  JNI_METHOD_START
#ifdef ENABLE_JEMALLOC_STATS
  bool active = true;
  mallctl("prof.active", nullptr, nullptr, &active, sizeof(bool));
#endif
  JNI_METHOD_END()
}

JNIEXPORT void JNICALL Java_org_apache_gluten_monitor_VeloxMemoryProfiler_dump( // NOLINT
    JNIEnv* env,
    jclass) {
  JNI_METHOD_START
#ifdef ENABLE_JEMALLOC_STATS
  mallctl("prof.dump", nullptr, nullptr, nullptr, 0);
#endif
  JNI_METHOD_END()
}

JNIEXPORT void JNICALL Java_org_apache_gluten_monitor_VeloxMemoryProfiler_stop( // NOLINT
    JNIEnv* env,
    jclass) {
  JNI_METHOD_START
#ifdef ENABLE_JEMALLOC_STATS
  bool active = false;
  mallctl("prof.active", nullptr, nullptr, &active, sizeof(bool));
#endif
  JNI_METHOD_END()
}

JNIEXPORT jlong JNICALL
Java_org_apache_gluten_vectorized_CelebornPartitionWriterJniWrapper_createPartitionWriter( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jint numPartitions,
    jstring codecJstr,
    jstring codecBackendJstr,
    jint compressionLevel,
    jint compressionBufferSize,
    jint pushBufferMaxSize,
    jlong sortBufferMaxSize,
    jobject partitionPusher) {
  JNI_METHOD_START
  JavaVM* vm;
  if (env->GetJavaVM(&vm) != JNI_OK) {
    throw GlutenException("Unable to get JavaVM instance");
  }

  const auto ctx = getRuntime(env, wrapper);

  jclass celebornPartitionPusherClass =
      createGlobalClassReferenceOrError(env, "org/apache/spark/shuffle/CelebornPartitionPusher");
  jmethodID celebornPushPartitionDataMethod =
      getMethodIdOrError(env, celebornPartitionPusherClass, "pushPartitionData", "(I[BI)I");
  std::shared_ptr<JavaRssClient> celebornClient =
      std::make_shared<JavaRssClient>(vm, partitionPusher, celebornPushPartitionDataMethod);

  auto partitionWriterOptions = std::make_shared<RssPartitionWriterOptions>(
      compressionBufferSize,
      pushBufferMaxSize > 0 ? pushBufferMaxSize : kDefaultPushMemoryThreshold,
      sortBufferMaxSize > 0 ? sortBufferMaxSize : kDefaultSortBufferThreshold);

  auto partitionWriter = std::make_shared<RssPartitionWriter>(
      numPartitions,
      createCompressionCodec(
          getCompressionType(env, codecJstr), getCodecBackend(env, codecBackendJstr), compressionLevel),
      ctx->memoryManager(),
      partitionWriterOptions,
      celebornClient);

  return ctx->saveObject(partitionWriter);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jlong JNICALL
Java_org_apache_gluten_vectorized_UnifflePartitionWriterJniWrapper_createPartitionWriter( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jint numPartitions,
    jstring codecJstr,
    jstring codecBackendJstr,
    jint compressionLevel,
    jint compressionBufferSize,
    jint pushBufferMaxSize,
    jlong sortBufferMaxSize,
    jobject partitionPusher) {
  JNI_METHOD_START
  JavaVM* vm;
  if (env->GetJavaVM(&vm) != JNI_OK) {
    throw GlutenException("Unable to get JavaVM instance");
  }

  const auto ctx = getRuntime(env, wrapper);

  jclass unifflePartitionPusherClass =
      createGlobalClassReferenceOrError(env, "org/apache/spark/shuffle/writer/PartitionPusher");
  jmethodID unifflePushPartitionDataMethod =
      getMethodIdOrError(env, unifflePartitionPusherClass, "pushPartitionData", "(I[BI)I");
  std::shared_ptr<JavaRssClient> uniffleClient =
      std::make_shared<JavaRssClient>(vm, partitionPusher, unifflePushPartitionDataMethod);

  auto partitionWriterOptions = std::make_shared<RssPartitionWriterOptions>(
      compressionBufferSize,
      pushBufferMaxSize > 0 ? pushBufferMaxSize : kDefaultPushMemoryThreshold,
      sortBufferMaxSize > 0 ? sortBufferMaxSize : kDefaultSortBufferThreshold);

  auto partitionWriter = std::make_shared<RssPartitionWriter>(
      numPartitions,
      createCompressionCodec(
          getCompressionType(env, codecJstr), getCodecBackend(env, codecBackendJstr), compressionLevel),
      ctx->memoryManager(),
      partitionWriterOptions,
      uniffleClient);

  return ctx->saveObject(partitionWriter);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jobjectArray JNICALL
Java_org_apache_gluten_execution_PaimonReadJniWrapper_registeredFormats(JNIEnv* env, jclass) {
  JNI_METHOD_START
  std::vector<std::string> formats;
#ifdef ENABLE_PAIMON_CPP
  const auto creator = ::paimon::FactoryCreator::GetInstance();
  for (const auto& id : creator->GetRegisteredType()) {
    if (dynamic_cast<::paimon::FileFormatFactory*>(creator->Create(id)) != nullptr) {
      formats.push_back(id);
    }
  }
#endif
  auto result = env->NewObjectArray(formats.size(), env->FindClass("java/lang/String"), nullptr);
  for (size_t i = 0; i < formats.size(); ++i) {
    auto value = env->NewStringUTF(formats[i].c_str());
    env->SetObjectArrayElement(result, i, value);
    env->DeleteLocalRef(value);
  }
  return result;
  JNI_METHOD_END(nullptr)
}

JNIEXPORT jstring JNICALL
Java_org_apache_gluten_execution_PaimonReadJniWrapper_validateRead(JNIEnv* env, jclass, jbyteArray tableSpec) {
  JNI_METHOD_START
#ifdef ENABLE_PAIMON_CPP
  auto bytes = getByteArrayElementsSafe(env, tableSpec);
  auto reason = PaimonConnector::validateRead(reinterpret_cast<const char*>(bytes.elems()), bytes.length());
  return reason ? env->NewStringUTF(reason->c_str()) : nullptr;
#else
  return env->NewStringUTF("Gluten was built without ENABLE_PAIMON_CPP");
#endif
  JNI_METHOD_END(nullptr)
}

JNIEXPORT jboolean JNICALL Java_org_apache_gluten_config_ConfigJniWrapper_isEnhancedFeaturesEnabled( // NOLINT
    JNIEnv* env,
    jclass) {
  return true;
}

#ifdef GLUTEN_ENABLE_GPU
JNIEXPORT jboolean JNICALL Java_org_apache_gluten_cudf_VeloxCudfPlanValidatorJniWrapper_validate( // NOLINT
    JNIEnv* env,
    jclass,
    jbyteArray planArr) {
  JNI_METHOD_START
  auto safePlanArray = getByteArrayElementsSafe(env, planArr);
  auto planSize = env->GetArrayLength(planArr);
  ::substrait::Plan substraitPlan;
  parseProtobuf(safePlanArray.elems(), planSize, &substraitPlan);
  // get the task and driver, validate the plan, if return all operator except table scan is offloaded, validate true.
  return CudfPlanValidator::validate(substraitPlan);
  JNI_METHOD_END(false)
}
#endif

JNIEXPORT jlong JNICALL Java_org_apache_gluten_execution_IcebergWriteJniWrapper_init( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong cSchema,
    jint format,
    jstring directory,
    jstring codecJstr,
    jint partitionId,
    jlong taskId,
    jstring operationId,
    jbyteArray partition,
    jbyteArray fieldBytes) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto runtime = dynamic_cast<VeloxRuntime*>(ctx);
  auto backendConf = VeloxBackend::get()->getBackendConf()->rawConfigs();
  auto sparkConf = ctx->getConfMap();
  sparkConf.merge(backendConf);
  auto safeArray = gluten::getByteArrayElementsSafe(env, partition);
  auto arrowSchema = reinterpret_cast<struct ArrowSchema*>(cSchema);
  auto rowType = asRowType(importFromArrow(*arrowSchema));
  ArrowSchemaRelease(arrowSchema);
  auto spec = parseIcebergPartitionSpec(safeArray.elems(), safeArray.length(), rowType);
  auto safeArrayField = gluten::getByteArrayElementsSafe(env, fieldBytes);
  gluten::IcebergNestedField protoField;
  gluten::parseProtobuf(safeArrayField.elems(), safeArrayField.length(), &protoField);
  return ctx->saveObject(runtime->createIcebergWriter(
      rowType,
      format,
      jStringToCString(env, directory),
      facebook::velox::common::stringToCompressionKind(jStringToCString(env, codecJstr)),
      partitionId,
      taskId,
      jStringToCString(env, operationId),
      spec,
      protoField,
      sparkConf));
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_execution_IcebergWriteJniWrapper_write( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong writerHandle,
    jlong batchHandle) {
  JNI_METHOD_START
  auto batch = ObjectStore::retrieve<ColumnarBatch>(batchHandle);
  auto writer = ObjectStore::retrieve<IcebergWriter>(writerHandle);
  writer->write(*(std::dynamic_pointer_cast<VeloxColumnarBatch>(batch)));
  JNI_METHOD_END()
}

JNIEXPORT jobjectArray JNICALL Java_org_apache_gluten_execution_IcebergWriteJniWrapper_commit( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong writerHandle) {
  JNI_METHOD_START
  auto writer = ObjectStore::retrieve<IcebergWriter>(writerHandle);
  auto commitMessages = writer->commit();
  jobjectArray ret =
      env->NewObjectArray(commitMessages.size(), env->FindClass("java/lang/String"), env->NewStringUTF(""));
  for (auto i = 0; i < commitMessages.size(); i++) {
    env->SetObjectArrayElement(ret, i, env->NewStringUTF(commitMessages[i].data()));
  }
  return ret;

  JNI_METHOD_END(nullptr)
}

JNIEXPORT jobject JNICALL Java_org_apache_gluten_execution_IcebergWriteJniWrapper_metrics( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jlong writerHandle) {
  JNI_METHOD_START
  auto writer = ObjectStore::retrieve<IcebergWriter>(writerHandle);
  auto writeStats = writer->writeStats();
  jobject writeMetrics = env->NewObject(
      batchWriteMetricsClass,
      batchWriteMetricsConstructor,
      writeStats.numWrittenBytes,
      writeStats.numWrittenFiles,
      writeStats.writeIOTimeNs,
      writeStats.writeWallNs);
  return writeMetrics;

  JNI_METHOD_END(nullptr)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_HashJoinBuilder_nativeBuild( // NOLINT
    JNIEnv* env,
    jobject wrapper,
    jstring tableId,
    jlongArray batchHandles,
    jobjectArray joinKeys,
    jobjectArray filterBuildColumns,
    jboolean filterPropagatesNulls,
    jint joinType,
    jboolean hasMixedJoinCondition,
    jboolean isExistenceJoin,
    jbyteArray namedStruct,
    jboolean isNullAwareAntiJoin,
    jlong bloomFilterPushdownSize,
    jint numThreads) {
  JNI_METHOD_START
  auto ctx = getRuntime(env, wrapper);
  auto* runtime = dynamic_cast<VeloxRuntime*>(ctx);
  GLUTEN_CHECK(runtime != nullptr, "Not a Velox runtime");
  const auto& queryConf = *(runtime->veloxCfg());
  const auto minTableRowsForParallelJoinBuild =
      queryConf.get<uint32_t>(kMinTableRowsForParallelJoinBuild, kMinTableRowsForParallelJoinBuildDefault);
  const auto joinBuildVectorHasherMaxNumDistinct =
      queryConf.get<uint32_t>(kJoinBuildVectorHasherMaxNumDistinct, kJoinBuildVectorHasherMaxNumDistinctDefault);
  const auto abandonHashBuildDedupMinRows =
      queryConf.get<uint32_t>(kAbandonDedupHashMapMinRows, kAbandonDedupHashMapMinRowsDefault);
  const auto abandonHashBuildDedupMinPct =
      queryConf.get<uint32_t>(kAbandonDedupHashMapMinPct, kAbandonDedupHashMapMinPctDefault);
  const auto hashTableId = jStringToCString(env, tableId);

  // Convert Java String array to C++ vector<string>
  std::vector<std::string> hashJoinKeys;
  jsize joinKeysCount = env->GetArrayLength(joinKeys);
  hashJoinKeys.reserve(joinKeysCount);
  for (jsize i = 0; i < joinKeysCount; ++i) {
    jstring jkey = (jstring)env->GetObjectArrayElement(joinKeys, i);
    hashJoinKeys.emplace_back(jStringToCString(env, jkey));
  }

  std::vector<std::string> filterColumns;
  if (filterBuildColumns != nullptr) {
    jsize filterColumnsCount = env->GetArrayLength(filterBuildColumns);
    filterColumns.reserve(filterColumnsCount);
    for (jsize i = 0; i < filterColumnsCount; ++i) {
      jstring jcol = (jstring)env->GetObjectArrayElement(filterBuildColumns, i);
      filterColumns.emplace_back(jStringToCString(env, jcol));
    }
  }

  const auto inputType = gluten::getByteArrayElementsSafe(env, namedStruct);
  std::string structString{
      reinterpret_cast<const char*>(inputType.elems()), static_cast<std::string::size_type>(inputType.length())};

  substrait::NamedStruct substraitStruct;
  substraitStruct.ParseFromString(structString);

  std::vector<facebook::velox::TypePtr> veloxTypeList;
  veloxTypeList = SubstraitParser::parseNamedStruct(substraitStruct);

  const auto& substraitNames = substraitStruct.names();

  std::vector<std::string> names;
  names.reserve(substraitNames.size());
  for (const auto& name : substraitNames) {
    names.emplace_back(name);
  }

  std::vector<std::shared_ptr<ColumnarBatch>> cb;
  int handleCount = env->GetArrayLength(batchHandles);
  auto safeArray = getLongArrayElementsSafe(env, batchHandles);
  for (int i = 0; i < handleCount; ++i) {
    int64_t handle = safeArray.elems()[i];
    cb.push_back(ObjectStore::retrieve<ColumnarBatch>(handle));
  }

  // Use a dedicated CPU thread pool for the parallel hash-table build. The build is CPU-bound,
  // so it must not run on the io executor which is reserved for async IO tasks.
  auto* executor = VeloxBackend::get()->broadcastHashTableBuildExecutor();
  // The build vectors and the table use global pools: the table outlives the
  // runtime when it is cached or serialized and broadcast.
  auto hashTable = nativeHashTableBuild(
      hashTableId,
      hashJoinKeys,
      filterColumns,
      filterPropagatesNulls,
      names,
      veloxTypeList,
      joinType,
      hasMixedJoinCondition,
      isExistenceJoin,
      isNullAwareAntiJoin,
      bloomFilterPushdownSize,
      minTableRowsForParallelJoinBuild,
      joinBuildVectorHasherMaxNumDistinct,
      abandonHashBuildDedupMinRows,
      abandonHashBuildDedupMinPct,
      cb,
      executor == nullptr ? 1 : std::max(numThreads, 1),
      executor,
      getDefaultMemoryManager()->getAggregateMemoryPool(),
      defaultLeafVeloxMemoryPool());
  return gluten::getHashTableObjStore()->save(hashTable);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_HashJoinBuilder_cloneHashTable( // NOLINT
    JNIEnv* env,
    jclass,
    jstring cacheKey,
    jlong tableHandler) {
  JNI_METHOD_START
  auto cacheKeyStr = jStringToCString(env, cacheKey);
  auto hashTable = ObjectStore::retrieve<gluten::BroadcastHashTable>(tableHandler);
  auto* cache = facebook::velox::exec::HashTableCache::instance();
  if (!cache->exist(cacheKeyStr)) {
    cache->add(cacheKeyStr, hashTable->hashTable(), hashTable->joinHasNullKeys(), defaultLeafVeloxMemoryPool());
  }

  return gluten::getHashTableObjStore()->save(hashTable);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_HashJoinBuilder_clearHashTable( // NOLINT
    JNIEnv* env,
    jclass,
    jstring cacheKey,
    jlong tableHandler) {
  JNI_METHOD_START
  auto cacheKeyStr = jStringToCString(env, cacheKey);
  facebook::velox::exec::HashTableCache::instance()->drop(cacheKeyStr);
  ObjectStore::release(tableHandler);
  JNI_METHOD_END()
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_HashJoinBuilder_deserializeHashTableDirect( // NOLINT
    JNIEnv* env,
    jclass,
    jstring cacheKey,
    jlong address,
    jint size,
    jboolean ignoreNullKeys,
    jboolean joinHasNullKeys) {
  JNI_METHOD_START
  auto cacheKeyStr = jStringToCString(env, cacheKey);
  auto hashTable = gluten::deserializeHashTable(
      reinterpret_cast<const uint8_t*>(address),
      static_cast<size_t>(size),
      static_cast<bool>(ignoreNullKeys),
      static_cast<bool>(joinHasNullKeys));
  auto* cache = facebook::velox::exec::HashTableCache::instance();
  if (!cache->exist(cacheKeyStr)) {
    cache->add(cacheKeyStr, hashTable->hashTable(), hashTable->joinHasNullKeys(), defaultLeafVeloxMemoryPool());
  }
  return gluten::getHashTableObjStore()->save(hashTable);
  JNI_METHOD_END(kInvalidObjectHandle)
}

JNIEXPORT jboolean JNICALL Java_org_apache_gluten_vectorized_HashJoinBuilder_getHashTableIgnoreNullKeys( // NOLINT
    JNIEnv* env,
    jclass,
    jlong hashTableHandle) {
  JNI_METHOD_START
  const auto& hashTable = ObjectStore::retrieve<gluten::BroadcastHashTable>(hashTableHandle)->hashTable();
  VELOX_CHECK_NOT_NULL(hashTable, "Hash table cannot be null");
  return static_cast<jboolean>(dynamic_cast<facebook::velox::exec::HashTable<true>*>(hashTable.get()) != nullptr);
  JNI_METHOD_END(false)
}

JNIEXPORT jboolean JNICALL Java_org_apache_gluten_vectorized_HashJoinBuilder_getHashTableJoinHasNullKeys( // NOLINT
    JNIEnv* env,
    jclass,
    jlong hashTableHandle) {
  JNI_METHOD_START
  auto hashTable = ObjectStore::retrieve<gluten::BroadcastHashTable>(hashTableHandle);
  return static_cast<jboolean>(hashTable->joinHasNullKeys());
  JNI_METHOD_END(false)
}

JNIEXPORT jlong JNICALL
Java_org_apache_gluten_vectorized_HashJoinBuilder_getHashTableBloomFilterBlocksByteSize( // NOLINT
    JNIEnv* env,
    jclass,
    jlong hashTableHandle) {
  JNI_METHOD_START
  const auto& hashTable = ObjectStore::retrieve<gluten::BroadcastHashTable>(hashTableHandle)->hashTable();
  VELOX_CHECK_NOT_NULL(hashTable, "Hash table cannot be null");

  auto* baseTable = dynamic_cast<facebook::velox::exec::BaseHashTable*>(hashTable.get());
  VELOX_CHECK_NOT_NULL(baseTable, "Hash table must derive from BaseHashTable");

  int64_t bloomFilterBlocksByteSize = 0;
  for (const auto& hasher : baseTable->hashers()) {
    const auto& bloomFilter = hasher->getBloomFilter();
    if (bloomFilter == nullptr) {
      continue;
    }
    auto* bfFilter = dynamic_cast<facebook::velox::common::BigintValuesUsingBloomFilter*>(bloomFilter.get());
    if (bfFilter != nullptr) {
      bloomFilterBlocksByteSize += bfFilter->blocksByteSize();
    }
  }
  return static_cast<jlong>(bloomFilterBlocksByteSize);
  JNI_METHOD_END(0L)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_HashJoinBuilder_getHashTableMemoryUsage( // NOLINT
    JNIEnv* env,
    jclass,
    jlong hashTableHandle) {
  JNI_METHOD_START
  auto hashTable = ObjectStore::retrieve<gluten::BroadcastHashTable>(hashTableHandle);
  return static_cast<jlong>(hashTable->memoryUsage());
  JNI_METHOD_END(0L)
}

JNIEXPORT jlong JNICALL Java_org_apache_gluten_vectorized_HashJoinBuilder_serializedHashTableSizeDirect( // NOLINT
    JNIEnv* env,
    jclass,
    jlong hashTableHandle) {
  JNI_METHOD_START
  auto hashTable = ObjectStore::retrieve<gluten::BroadcastHashTable>(hashTableHandle);
  return static_cast<jlong>(gluten::serializedHashTableSize(*hashTable));
  JNI_METHOD_END(0L)
}

JNIEXPORT void JNICALL Java_org_apache_gluten_vectorized_HashJoinBuilder_serializeHashTableDirect( // NOLINT
    JNIEnv* env,
    jclass,
    jlong hashTableHandle,
    jlong address,
    jlong size) {
  JNI_METHOD_START
  auto hashTable = ObjectStore::retrieve<gluten::BroadcastHashTable>(hashTableHandle);
  VELOX_CHECK_GT(address, 0, "Serialized hash table buffer address must be positive");
  VELOX_CHECK_GE(size, 0, "Serialized hash table buffer size must be non-negative");
  const auto serializedSize = gluten::serializedHashTableSize(*hashTable);
  VELOX_CHECK_EQ(static_cast<size_t>(size), serializedSize, "Hash table buffer size mismatch");
  gluten::serializeHashTableTo(*hashTable, reinterpret_cast<uint8_t*>(address), serializedSize);
  JNI_METHOD_END()
}

#ifdef __cplusplus
}
#endif
