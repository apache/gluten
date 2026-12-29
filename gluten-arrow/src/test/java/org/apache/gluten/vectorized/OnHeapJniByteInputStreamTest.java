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

import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;

import static org.junit.Assert.assertEquals;

public class OnHeapJniByteInputStreamTest {
  private static final long OVER_2_GIB = Integer.MAX_VALUE + 1L;

  @Test
  public void testReadOver2GiB() {
    long destAddress = 4096L;
    RecordingStream stream = new RecordingStream(new VirtualInputStream(OVER_2_GIB), destAddress);
    assertEquals(OVER_2_GIB, stream.read(destAddress, OVER_2_GIB));
    assertEquals(OVER_2_GIB, stream.copied);
    assertEquals(OVER_2_GIB, stream.tell());
  }

  @Test
  public void testReadOver2GiBStopsAtEndOfStream() {
    RecordingStream stream = new RecordingStream(new ByteArrayInputStream(new byte[100]), 0L);
    assertEquals(100L, stream.read(0L, OVER_2_GIB));
    assertEquals(100L, stream.copied);
    assertEquals(0L, stream.read(0L, OVER_2_GIB));
  }

  /** Records the off-heap copies instead of doing them, and checks they are contiguous. */
  private static class RecordingStream extends OnHeapJniByteInputStream {
    private final long destAddress;
    private long copied = 0L;

    RecordingStream(InputStream in, long destAddress) {
      super(in);
      this.destAddress = destAddress;
    }

    @Override
    public void memCopyFromHeap(byte[] source, long destAddress, int size) {
      assertEquals(this.destAddress + copied, destAddress);
      copied += size;
    }
  }

  /** Pretends to hold {@code size} bytes without materializing them. */
  private static class VirtualInputStream extends InputStream {
    private long remaining;

    VirtualInputStream(long size) {
      this.remaining = size;
    }

    @Override
    public int read() {
      throw new UnsupportedOperationException();
    }

    @Override
    public int read(byte[] b, int off, int len) {
      if (remaining == 0) {
        return -1;
      }
      int n = (int) Math.min(len, remaining);
      remaining -= n;
      return n;
    }
  }
}
