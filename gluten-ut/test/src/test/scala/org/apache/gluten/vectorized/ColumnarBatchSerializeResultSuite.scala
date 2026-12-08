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
package org.apache.gluten.vectorized

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.execution.unsafe.{JniUnsafeByteBuffer, UnsafeByteArray}

import org.mockito.Mockito.{mock, when}

import java.util.Collections

import scala.collection.JavaConverters._

class ColumnarBatchSerializeResultSuite extends SparkFunSuite {
  private def offHeapResult(sizes: Long*): ColumnarBatchSerializeResult = {
    val buffers = sizes.map {
      size =>
        val bytes = mock(classOf[UnsafeByteArray])
        when(bytes.size()).thenReturn(size)
        val buffer = mock(classOf[JniUnsafeByteBuffer])
        when(buffer.toUnsafeByteArray()).thenReturn(bytes)
        buffer
    }
    new ColumnarBatchSerializeResult(true, 1L, buffers.asJava)
  }

  test("sum off-heap size metadata beyond Integer.MAX_VALUE") {
    val result = offHeapResult(Integer.MAX_VALUE.toLong, 1L)
    assert(result.sizeInBytes() === Integer.MAX_VALUE.toLong + 1L)
  }

  test("sum three GiB of off-heap size metadata without allocating buffers") {
    val oneGiB = 1L << 30
    val result = offHeapResult(oneGiB, oneGiB, oneGiB)
    assert(result.sizeInBytes() === 3L * oneGiB)
  }

  test("sum three GiB of on-heap batches using one shared MiB array") {
    // Only one MiB is allocated: every JNI stub result references the same immutable test data.
    val bytes = new Array[Byte](1 << 20)
    val buffer = mock(classOf[JniUnsafeByteBuffer])
    when(buffer.toByteArray()).thenReturn(bytes)
    val result = new ColumnarBatchSerializeResult(
      false,
      1L,
      Collections.nCopies(3 * 1024, buffer))

    assert(result.sizeInBytes() === 3L << 30)
  }

  test("preserve empty and small byte counts") {
    assert(ColumnarBatchSerializeResult.EMPTY.sizeInBytes() === 0L)
    val emptyOnHeap = new ColumnarBatchSerializeResult(false, 0L, Collections.emptyList())
    assert(emptyOnHeap.sizeInBytes() === 0L)
    assert(offHeapResult(7L, 11L).sizeInBytes() === 18L)

    val buffer = mock(classOf[JniUnsafeByteBuffer])
    when(buffer.toByteArray()).thenReturn(new Array[Byte](8))
    val smallOnHeap = new ColumnarBatchSerializeResult(false, 1L, Collections.nCopies(3, buffer))
    assert(smallOnHeap.sizeInBytes() === 24L)
  }
}
