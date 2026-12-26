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

add_test_case(round_robin_partitioner_test SOURCES RoundRobinPartitionerTest.cc)
add_test_case(partition_id_pass_through_partitioner_test SOURCES
              PartitionIdPassThroughPartitionerTest.cc)
add_test_case(object_store_test SOURCES ObjectStoreTest.cc)
add_test_case(memory_allocator_test SOURCES MemoryAllocatorTest.cc)
add_test_case(ffor_codec_test SOURCES FForCodecTest.cc)
add_test_case(print_config_test SOURCES PrintConfigTest.cc)
add_test_case(payload_test SOURCES PayloadTest.cc)
add_test_case(java_exception_test SOURCES JavaExceptionTest.cc)
add_test_case(jni_class_name_test SOURCES JniClassNameTest.cc)
add_test_case(jni_thread_exit_test SOURCES JniThreadExitTest.cc)
add_test_case(java_exception_allocation_test SOURCES
              JavaExceptionAllocationTest.cc)
add_test_case(compressed_input_stream_test SOURCES CompressedInputStreamTest.cc)
