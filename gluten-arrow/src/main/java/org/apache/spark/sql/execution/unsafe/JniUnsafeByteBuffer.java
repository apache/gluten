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
package org.apache.spark.sql.execution.unsafe;

import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.spark.unsafe.Platform;

/**
 * A temperate unsafe byte buffer implementation that is created and operated from C++ via JNI. The
 * buffer has to be converted either to a Java on-heap byte array or to a Java off-heap unsafe byte
 * array after Java code receives this object.
 */
public class JniUnsafeByteBuffer implements AutoCloseable {
  private ArrowBuf buffer;
  private long size;
  private boolean released = false;

  private JniUnsafeByteBuffer(long size, BufferAllocator allocator) {
    this.buffer = allocator.buffer(size);
    this.size = size;
  }

  public static JniUnsafeByteBuffer allocate(long size) {
    return allocate(size, ArrowBufferAllocators.globalInstance());
  }

  // Invoked by C++ code via JNI.
  public static JniUnsafeByteBuffer allocate(long size, BufferAllocator allocator) {
    return new JniUnsafeByteBuffer(size, allocator);
  }

  // Invoked by C++ code via JNI.
  public long address() {
    ensureOpen();
    return buffer.memoryAddress();
  }

  // Invoked by C++ code via JNI.
  public long size() {
    ensureOpen();
    return size;
  }

  private synchronized void ensureOpen() {
    if (released) {
      throw new IllegalStateException("Already released");
    }
  }

  @Override
  public synchronized void close() {
    if (released) {
      return;
    }
    buffer.close();
    released = true;
    buffer = null;
    size = 0;
  }

  public synchronized byte[] toByteArray() {
    ensureOpen();
    try {
      final byte[] values = new byte[Math.toIntExact(size)];
      Platform.copyMemory(
          null, buffer.memoryAddress(), values, Platform.BYTE_ARRAY_OFFSET, values.length);
      return values;
    } finally {
      close();
    }
  }

  public synchronized UnsafeByteArray toUnsafeByteArray() {
    ensureOpen();
    try {
      // UnsafeByteArray retains its own reference before we release this one.
      return new UnsafeByteArray(buffer, size);
    } finally {
      close();
    }
  }
}
