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

import io.netty.util.internal.PlatformDependent;
import org.apache.spark.network.util.LimitedInputStream;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.ReadableByteChannel;
import java.nio.file.Files;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class LowCopyFileSegmentJniByteInputStreamTest {
  private static final long OVER_2_GIB = Integer.MAX_VALUE + 1L;

  @Rule public TemporaryFolder tmp = new TemporaryFolder();

  private void checkReadOver2GiB(int maxChunkSize) throws Exception {
    byte[] data = new byte[100];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) i;
    }
    File file = tmp.newFile();
    Files.write(file.toPath(), data);
    // The segment claims to be larger than 2 GiB, while the file only holds 100 bytes.
    LimitedInputStream in = new LimitedInputStream(new FileInputStream(file), OVER_2_GIB);
    LowCopyFileSegmentJniByteInputStream stream =
        new LowCopyFileSegmentJniByteInputStream(in, maxChunkSize);
    try {
      ByteBuffer dest = ByteBuffer.allocateDirect(data.length);
      long destAddress = PlatformDependent.directBufferAddress(dest);
      assertEquals(data.length, stream.read(destAddress, OVER_2_GIB));
      assertEquals(data.length, stream.tell());
      byte[] actual = new byte[data.length];
      dest.get(actual);
      assertArrayEquals(data, actual);
    } finally {
      stream.close();
    }
  }

  @Test
  public void testReadOver2GiB() throws Exception {
    checkReadOver2GiB(Integer.MAX_VALUE);
  }

  @Test
  public void testReadOver2GiBInMultipleChunks() throws Exception {
    checkReadOver2GiB(16);
  }

  @Test
  public void testShortReadBeforeEndOfData() throws Exception {
    byte[] data = new byte[100];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) i;
    }
    File file = tmp.newFile();
    Files.write(file.toPath(), data);
    FileInputStream fin = new FileInputStream(file);
    FileChannel fileChannel = fin.getChannel();
    // Returns at most 7 bytes per read, like a read that returns early before the data ends.
    ReadableByteChannel shortReads =
        new ReadableByteChannel() {
          @Override
          public int read(ByteBuffer dst) throws IOException {
            int limit = dst.limit();
            dst.limit(Math.min(limit, dst.position() + 7));
            try {
              return fileChannel.read(dst);
            } finally {
              dst.limit(limit);
            }
          }

          @Override
          public boolean isOpen() {
            return fileChannel.isOpen();
          }

          @Override
          public void close() throws IOException {
            fileChannel.close();
          }
        };
    LowCopyFileSegmentJniByteInputStream stream =
        new LowCopyFileSegmentJniByteInputStream(fin, shortReads, data.length, Integer.MAX_VALUE);
    try {
      ByteBuffer dest = ByteBuffer.allocateDirect(data.length);
      long destAddress = PlatformDependent.directBufferAddress(dest);
      assertEquals(data.length, stream.read(destAddress, data.length));
      assertEquals(data.length, stream.tell());
      byte[] actual = new byte[data.length];
      dest.get(actual);
      assertArrayEquals(data, actual);
    } finally {
      stream.close();
    }
  }
}
