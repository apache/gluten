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

function(add_velox_test TEST_EXEC)
  set(options)
  set(one_value_args)
  set(multi_value_args SOURCES)
  cmake_parse_arguments(ARG "${options}" "${one_value_args}"
                        "${multi_value_args}" ${ARGN})

  if(ARG_SOURCES)
    set(SOURCES ${ARG_SOURCES})
  else()
    message(FATAL_ERROR "No sources specified for test ${TEST_NAME}")
  endif()
  add_executable(${TEST_EXEC} ${SOURCES} ${VELOX_TEST_COMMON_SRCS})
  target_include_directories(${TEST_EXEC} PRIVATE ${CMAKE_SOURCE_DIR}/velox
                                                  ${CMAKE_SOURCE_DIR}/src)
  target_compile_definitions(
    ${TEST_EXEC}
    PRIVATE GLUTEN_VELOX_TEST_DATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/data")
  target_link_libraries(
    ${TEST_EXEC}
    gluten_velox_impl
    gluten_core_impl
    ${GLUTEN_VELOX_TEST_LIBRARIES}
    ${GLUTEN_ROARING_LINK_LIBRARY}
    GTest::gtest
    GTest::gtest_main)
  if(ENABLE_GPU)
    target_link_libraries(${TEST_EXEC} velox_curl)
  endif()
  gtest_discover_tests(${TEST_EXEC} DISCOVERY_MODE PRE_TEST DISCOVERY_TIMEOUT
                       60)
endfunction()

if(ENABLE_GPU)
  import_library(
    facebook::velox::velox_cudf_expression
    ${VELOX_BUILD_PATH}/velox/experimental/cudf/expression/libvelox_cudf_expression.a
  )
  import_library(
    facebook::velox::velox_cudf_exec
    ${VELOX_BUILD_PATH}/velox/experimental/cudf/exec/libvelox_cudf_exec.a)
  import_library(
    facebook::velox::velox_cudf_vector
    ${VELOX_BUILD_PATH}/velox/experimental/cudf/vector/libvelox_cudf_vector.a)
  import_library(
    facebook::velox::velox_cudf_hive_connector
    ${VELOX_BUILD_PATH}/velox/experimental/cudf/connectors/hive/libvelox_cudf_hive_connector.a
  )

  function(add_velox_gpu_test TEST_EXEC)
    set(options)
    set(one_value_args)
    set(multi_value_args SOURCES)
    cmake_parse_arguments(ARG "${options}" "${one_value_args}"
                          "${multi_value_args}" ${ARGN})

    if(ARG_SOURCES)
      set(SOURCES ${ARG_SOURCES})
    else()
      message(FATAL_ERROR "No sources specified for test ${TEST_NAME}")
    endif()
    add_executable(${TEST_EXEC} ${SOURCES} ${VELOX_TEST_COMMON_SRCS})
    target_include_directories(${TEST_EXEC} PRIVATE ${CMAKE_SOURCE_DIR}/velox
                                                    ${CMAKE_SOURCE_DIR}/src)
    target_compile_definitions(
      ${TEST_EXEC}
      PUBLIC LIBCUDACXX_ENABLE_EXPERIMENTAL_MEMORY_RESOURCE
      PRIVATE GLUTEN_VELOX_TEST_DATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/data")
    target_link_libraries(
      ${TEST_EXEC}
      PUBLIC facebook::velox::velox_cudf_expression
             facebook::velox::velox_cudf_exec
             facebook::velox::velox_cudf_vector
             facebook::velox::velox_cudf_hive_connector)
    target_link_libraries(
      ${TEST_EXEC}
      PRIVATE gluten_velox_impl
              gluten_core_impl
              ${GLUTEN_VELOX_TEST_LIBRARIES}
              ${GLUTEN_ROARING_LINK_LIBRARY}
              cudf::cudf
              velox_curl
              GTest::gtest
              GTest::gtest_main)
    gtest_discover_tests(
      ${TEST_EXEC} DISCOVERY_MODE PRE_TEST
      PROPERTIES LABELS "cuda_driver"
      TIMEOUT 3000)
  endfunction()

  add_velox_gpu_test(velox_gpu_shuffle_writer_test SOURCES
                     VeloxGpuShuffleWriterTest.cc)
  add_velox_gpu_test(velox_gpu_lock_test SOURCES GpuLockTest.cc)
  add_velox_gpu_test(velox_gpu_cudf_functions_test SOURCES CudfFunctionsTest.cc)
  add_velox_gpu_test(velox_cudf_value_stream_test SOURCES
                     CudfValueStreamTest.cc)
endif()

set(VELOX_TEST_COMMON_SRCS JsonToProtoConverter.cc FilePathGenerator.cc)

add_velox_test(velox_shuffle_writer_test SOURCES VeloxShuffleWriterTest.cc)

add_velox_test(velox_hash_shuffle_writer_input_encoding_test SOURCES
               VeloxHashShuffleWriterInputEncodingTest.cc)

add_velox_test(velox_hash_shuffle_writer_buffer_sizing_test SOURCES
               VeloxHashShuffleWriterBufferSizingTest.cc)

add_velox_test(velox_shuffle_writer_spill_test SOURCES
               VeloxShuffleWriterSpillTest.cc)

add_velox_test(velox_rss_sort_shuffle_writer_test SOURCES
               VeloxRssSortShuffleWriterTest.cc)

add_velox_test(velox_sort_shuffle_writer_test SOURCES
               VeloxSortShuffleWriterTest.cc)

add_velox_test(velox_shuffle_reader_test SOURCES VeloxShuffleReaderTest.cc)

# TODO: ORC is not well supported. add_velox_test(orc_test SOURCES OrcTest.cc)
add_velox_test(
  velox_operators_test
  SOURCES
  VeloxColumnarToRowTest.cc
  VeloxRowToColumnarTest.cc
  VeloxColumnarBatchSerializerTest.cc
  VeloxColumnarBatchTest.cc
  VeloxBatchResizerTest.cc
  ValueStreamDynamicFilterTest.cc)
add_velox_test(
  velox_plan_conversion_test
  SOURCES
  Substrait2VeloxPlanConversionTest.cc
  Substrait2VeloxPlanValidatorTest.cc
  Substrait2VeloxValuesNodeConversionTest.cc
  SubstraitExtensionCollectorTest.cc
  SubstraitVeloxExprConverterTest.cc
  VeloxSubstraitRoundTripTest.cc
  VeloxSubstraitSignatureTest.cc
  VeloxToSubstraitTypeTest.cc)
add_velox_test(
  spark_functions_test SOURCES SparkFunctionTest.cc FunctionTest.cc
  IncrementMetricFunctionTest.cc DynamicFilterUtilsTest.cc)
add_velox_test(runtime_test SOURCES RuntimeTest.cc)
add_velox_test(velox_backend_test SOURCES VeloxBackendTest.cc)
add_velox_test(config_extractor_test SOURCES ConfigExtractorTest.cc)
add_velox_test(velox_expression_evaluator_test SOURCES
               VeloxExpressionEvaluatorTest.cc)
add_velox_test(velox_java_exception_test SOURCES VeloxJavaExceptionTest.cc)
add_velox_test(velox_error_metadata_test SOURCES VeloxErrorMetadataTest.cc)
add_velox_test(velox_jni_allocation_listener_test SOURCES
               VeloxJniAllocationListenerTest.cc)
add_velox_test(velox_memory_test SOURCES MemoryManagerTest.cc)
add_velox_test(buffer_outputstream_test SOURCES BufferOutputStreamTest.cc)
add_velox_test(velox_whole_stage_dumper_test SOURCES
               VeloxWholeStageDumperTest.cc)
if(ENABLE_S3)
  add_velox_test(gluten_s3_file_system_test SOURCES GlutenS3FileSystemTest.cc)
endif()
add_velox_test(scoped_timer_test SOURCES ScopedTimerTest.cc)
add_velox_test(common_test SOURCES CommonTest.cc)
if(ENABLE_GLUTEN_VCPKG)
  add_velox_test(tls_trust_store_test SOURCES TlsTrustStoreTest.cc)
endif()
add_velox_test(row_based_checksum_test SOURCES RowBasedChecksumTest.cc)
add_velox_test(jni_hash_table_test SOURCES JniHashTableTest.cc)
if(BUILD_EXAMPLES)
  add_velox_test(my_udf_test SOURCES MyUdfTest.cc)
  # UDF loading exercises the production shared library, so use the same
  # runtime.
  set_property(
    TARGET my_udf_test
    PROPERTY LINK_LIBRARIES velox ${GLUTEN_VELOX_TEST_LIBRARIES} GTest::gtest
             GTest::gtest_main)
endif()

if(ENABLE_ENHANCED_FEATURES)
  add_velox_test(velox_iceberg_test SOURCES iceberg/IcebergWriteTest.cc)
endif()

if(ENABLE_KAFKA)
  add_velox_test(
    velox_kafka_connector_test
    SOURCES
    KafkaConnectorTest.cc
    ${CMAKE_CURRENT_SOURCE_DIR}/../../../gluten-ut/native/KafkaPollTimeoutTest.cc
  )
endif()

# Velox's demo RPC functions, compiled from its test sources (Velox builds them
# only with VELOX_BUILD_TESTING).
set(VELOX_RPC_DEMO_SRCS
    ${VELOX_HOME}/velox/exec/rpc/tests/DemoRPCFunction.cpp
    ${VELOX_HOME}/velox/exec/rpc/tests/DemoBatchRPCFunction.cpp
    ${VELOX_HOME}/velox/exec/rpc/tests/ResponseSimulator.cpp)
add_velox_test(
  velox_rpc_serial_execution_test SOURCES RpcSerialExecutionTest.cc
  ${VELOX_RPC_DEMO_SRCS}
  ${VELOX_HOME}/velox/exec/rpc/tests/DemoRPCFunctionRegistration.cpp)
add_velox_test(velox_rpc_whole_stage_test SOURCES RpcWholeStageTest.cc
               ${VELOX_RPC_DEMO_SRCS})

# The tests below build and load shared libraries with GNU ld options and check
# glibc's dlopen() errors.
if(CMAKE_SYSTEM_NAME MATCHES "Darwin")
  return()
endif()

# A plugin built the way an RPC function library is: against libvelox.so's
# exported symbols (Velox and folly), never Velox's static libraries, whose
# registries would be separate copies the operator never sees.
add_library(
  rpc_demo_plugin SHARED
  ${VELOX_RPC_DEMO_SRCS}
  ${VELOX_HOME}/velox/exec/rpc/tests/DemoRPCFunctionRegistration.cpp
  RpcDemoPluginRegistration.cc)
target_include_directories(
  rpc_demo_plugin
  PRIVATE $<TARGET_PROPERTY:gluten_velox_impl,INTERFACE_INCLUDE_DIRECTORIES>)
target_compile_definitions(
  rpc_demo_plugin
  PRIVATE $<TARGET_PROPERTY:gluten_velox_impl,INTERFACE_COMPILE_DEFINITIONS>)
# fmt and glog are linked privately: vcpkg builds them with hidden visibility,
# so libvelox.so cannot export them.
find_package(fmt CONFIG REQUIRED)
target_link_libraries(rpc_demo_plugin $<TARGET_FILE:velox> fmt::fmt glog::glog)
target_link_options(rpc_demo_plugin PRIVATE "-Wl,--exclude-libs,ALL")
add_dependencies(rpc_demo_plugin velox)

# Libraries the loader must refuse: one with a symbol nothing defines (linked
# with undefined symbols allowed), one whose registerExtensions() throws.
add_library(rpc_unresolved_plugin SHARED RpcUnresolvedPlugin.cc)
target_link_options(rpc_unresolved_plugin PRIVATE "-Wl,--allow-shlib-undefined"
                    "-Wl,-z,undefs")
add_library(rpc_failing_plugin SHARED RpcFailingPlugin.cc)
# Depends on rpc_failing_plugin and has no registerExtensions() of its own.
add_library(rpc_failing_dependent_plugin SHARED RpcFailingDependentPlugin.cc)
target_link_libraries(rpc_failing_dependent_plugin rpc_failing_plugin)
# A library whose registerExtensions() counts its calls, and one that depends on
# it and has none of its own.
add_library(rpc_counting_plugin SHARED RpcCountingPlugin.cc)
add_library(rpc_dependent_plugin SHARED RpcDependentPlugin.cc)
target_link_libraries(rpc_dependent_plugin rpc_counting_plugin)

# Loads plugins into a process that holds libvelox.so, as a Spark executor does.
add_executable(velox_rpc_plugin_load_test RpcPluginLoadTest.cc)
target_include_directories(
  velox_rpc_plugin_load_test
  PRIVATE $<TARGET_PROPERTY:gluten_velox_impl,INTERFACE_INCLUDE_DIRECTORIES>)
target_compile_definitions(
  velox_rpc_plugin_load_test
  PRIVATE
    $<TARGET_PROPERTY:gluten_velox_impl,INTERFACE_COMPILE_DEFINITIONS>
    RPC_DEMO_PLUGIN_PATH="$<TARGET_FILE:rpc_demo_plugin>"
    RPC_UNRESOLVED_PLUGIN_PATH="$<TARGET_FILE:rpc_unresolved_plugin>"
    RPC_FAILING_PLUGIN_PATH="$<TARGET_FILE:rpc_failing_plugin>"
    RPC_COUNTING_PLUGIN_PATH="$<TARGET_FILE:rpc_counting_plugin>"
    RPC_DEPENDENT_PLUGIN_PATH="$<TARGET_FILE:rpc_dependent_plugin>"
    RPC_FAILING_DEPENDENT_PLUGIN_PATH="$<TARGET_FILE:rpc_failing_dependent_plugin>"
)
target_link_libraries(
  velox_rpc_plugin_load_test $<TARGET_FILE:velox> $<TARGET_FILE:gluten>
  fmt::fmt GTest::gtest ${CMAKE_DL_LIBS})
add_dependencies(
  velox_rpc_plugin_load_test
  velox
  rpc_demo_plugin
  rpc_unresolved_plugin
  rpc_failing_plugin
  rpc_failing_dependent_plugin
  rpc_counting_plugin
  rpc_dependent_plugin)
gtest_discover_tests(velox_rpc_plugin_load_test DISCOVERY_MODE PRE_TEST)

# Substrait RPCRel conversion, validation and execution, in a process that holds
# libvelox.so as a Spark executor does, so that RPC function libraries loaded at
# runtime share its registries.
add_executable(velox_rpc_substrait_test RpcSubstraitTest.cc)
target_include_directories(
  velox_rpc_substrait_test
  PRIVATE $<TARGET_PROPERTY:gluten_velox_impl,INTERFACE_INCLUDE_DIRECTORIES>)
target_compile_definitions(
  velox_rpc_substrait_test
  PRIVATE $<TARGET_PROPERTY:gluten_velox_impl,INTERFACE_COMPILE_DEFINITIONS>
          RPC_DEMO_PLUGIN_PATH="$<TARGET_FILE:rpc_demo_plugin>"
          GLUTEN_VELOX_TEST_DATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/data")
target_link_libraries(
  velox_rpc_substrait_test $<TARGET_FILE:velox> $<TARGET_FILE:gluten> fmt::fmt
  GTest::gtest ${CMAKE_DL_LIBS})
add_dependencies(velox_rpc_substrait_test velox rpc_demo_plugin)
gtest_discover_tests(velox_rpc_substrait_test DISCOVERY_MODE PRE_TEST)

# A shared folly (a build without vcpkg) is not part of libvelox.so: the
# executables link it, and the one copy in the process is still shared with
# libvelox.so. A static folly is exported by libvelox.so (symbols.map), and
# linking it here would add a second copy.
get_target_property(GLUTEN_FOLLY_TYPE Folly::folly TYPE)
if(GLUTEN_FOLLY_TYPE STREQUAL "SHARED_LIBRARY")
  target_link_libraries(velox_rpc_plugin_load_test Folly::folly)
  target_link_libraries(velox_rpc_substrait_test Folly::folly)
endif()
