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
package org.apache.gluten.vectorized;

import org.apache.spark.sql.execution.unsafe.JniUnsafeByteBuffer;
import org.apache.spark.sql.execution.unsafe.UnsafeByteArray;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ColumnarBatchSerializeResultTest {
  private static ColumnarBatchSerializeResult offHeapResult(long... sizes) {
    List<JniUnsafeByteBuffer> buffers = new ArrayList<>();
    for (long size : sizes) {
      UnsafeByteArray bytes = mock(UnsafeByteArray.class);
      when(bytes.size()).thenReturn(size);
      JniUnsafeByteBuffer buffer = mock(JniUnsafeByteBuffer.class);
      when(buffer.toUnsafeByteArray()).thenReturn(bytes);
      buffers.add(buffer);
    }
    return new ColumnarBatchSerializeResult(true, 1L, buffers);
  }

  private static ColumnarBatchSerializeResult onHeapResult(int count, int size) {
    JniUnsafeByteBuffer buffer = mock(JniUnsafeByteBuffer.class);
    // Reuse one array for all batches so the test only allocates one batch of data.
    when(buffer.toByteArray()).thenReturn(new byte[size]);
    return new ColumnarBatchSerializeResult(false, 1L, Collections.nCopies(count, buffer));
  }

  @Test
  public void allowsTotalAboveIntMax() {
    assertEquals(Integer.MAX_VALUE + 1L, offHeapResult(Integer.MAX_VALUE, 1L).sizeInBytes());
  }

  @Test
  public void rejectsSingleBufferAboveIntMax() {
    assertThrows(ArithmeticException.class, () -> offHeapResult(Integer.MAX_VALUE + 1L));
  }

  @Test
  public void sumsThreeGiBOffHeap() {
    long oneGiB = 1L << 30;
    assertEquals(3 * oneGiB, offHeapResult(oneGiB, oneGiB, oneGiB).sizeInBytes());
  }

  @Test
  public void sumsThreeGiBOnHeap() {
    assertEquals(3L << 30, onHeapResult(3 * 1024, 1 << 20).sizeInBytes());
  }

  @Test
  public void preservesEmptyAndSmallSizes() {
    assertEquals(0L, ColumnarBatchSerializeResult.EMPTY.sizeInBytes());
    assertEquals(
        0L, new ColumnarBatchSerializeResult(false, 0L, Collections.emptyList()).sizeInBytes());
    assertEquals(18L, offHeapResult(7L, 11L).sizeInBytes());
    assertEquals(24L, onHeapResult(3, 8).sizeInBytes());
  }
}
