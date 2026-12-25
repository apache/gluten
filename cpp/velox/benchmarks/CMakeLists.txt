# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set(VELOX_BENCHMARK_COMMON_SRCS common/BenchmarkUtils.cc)
add_library(velox_benchmark_common STATIC ${VELOX_BENCHMARK_COMMON_SRCS})
target_include_directories(
  velox_benchmark_common PUBLIC ${CMAKE_SOURCE_DIR}/velox
                                ${CMAKE_SOURCE_DIR}/core)
target_link_libraries(velox_benchmark_common
                      PUBLIC gluten_velox_impl benchmark::benchmark glog::glog)
function(add_velox_benchmark BM_EXEC BM_FILE)
  add_executable(${BM_EXEC} ${BM_FILE})
  target_link_libraries(
    ${BM_EXEC} PRIVATE velox_benchmark_common gluten_velox_impl
                       gluten_core_impl ${GLUTEN_VELOX_TEST_LIBRARIES})
  if(ENABLE_GPU)
    target_link_libraries(${BM_EXEC} PRIVATE velox_curl)
  endif()
endfunction()

# Generic benchmark
add_velox_benchmark(generic_benchmark GenericBenchmark.cc)

add_velox_benchmark(parquet_write_benchmark ParquetWriteBenchmark.cc)

add_velox_benchmark(plan_validator_util PlanValidatorUtil.cc)

add_velox_benchmark(velox_batch_resizer_benchmark VeloxBatchResizerBenchmark.cc)

add_velox_benchmark(shuffle_batch_merge_benchmark ShuffleBatchMergeBenchmark.cc)

if(ENABLE_S3)
  add_velox_benchmark(s3_async_upload_benchmark S3AsyncUploadBenchmark.cc)
endif()

add_velox_benchmark(delta_bitmap_benchmark DeltaBitmapBenchmark.cc)
