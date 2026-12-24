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
package org.apache.gluten.memory.arrow.alloc;

import org.apache.gluten.memory.memtarget.ThrowOnOomMemoryTarget;
import org.apache.gluten.memory.memtarget.ThrowOnOomMemoryTarget.OutOfMemoryException;

import org.apache.arrow.memory.AllocationManager;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Allocates broadcast buffers from Spark's global off-heap storage first. On storage OOM, it uses
 * the Velox broadcast overhead leaf pool, which shares the process-wide allocator with spill. The
 * last Arrow reference releases the buffer to its original source.
 */
public final class BroadcastAllocationManager extends AllocationManager {
  private static final Logger LOG = LoggerFactory.getLogger(BroadcastAllocationManager.class);
  private static final Factory FACTORY =
      new Factory() {
        @Override
        public AllocationManager create(BufferAllocator owner, long size) {
          ArrowBuf globalBuffer = null;
          long address;
          try {
            globalBuffer =
                ThrowOnOomMemoryTarget.withoutGcRetry(
                    () -> ArrowBufferAllocators.globalInstance().buffer(size));
            address = globalBuffer.memoryAddress();
          } catch (OutOfMemoryException exhausted) {
            LOG.warn(
                "Spark global off-heap storage could not satisfy a {}-byte broadcast buffer "
                    + "allocation. Retrying with the Velox broadcast overhead pool.",
                size);
            try {
              address = allocateFromBroadcastOverheadPool(size);
            } catch (Throwable failure) {
              if (failure != exhausted) {
                failure.addSuppressed(exhausted);
              }
              throw failure;
            }
          }
          try {
            return new BroadcastAllocationManager(owner, size, address, globalBuffer);
          } catch (Throwable t) {
            release(globalBuffer, address, size);
            throw t;
          }
        }

        @Override
        public ArrowBuf empty() {
          return ArrowBufferAllocators.globalInstance().getEmpty();
        }
      };
  public static final BufferAllocator ALLOCATOR =
      new RootAllocator(RootAllocator.configBuilder().allocationManagerFactory(FACTORY).build());

  private final long size;
  private final long address;
  private final ArrowBuf globalBuffer;

  private BroadcastAllocationManager(
      BufferAllocator owner, long size, long address, ArrowBuf globalBuffer) {
    super(owner);
    this.size = size;
    this.address = address;
    this.globalBuffer = globalBuffer;
  }

  @Override
  public long getSize() {
    return size;
  }

  @Override
  protected long memoryAddress() {
    return address;
  }

  @Override
  protected void release0() {
    release(globalBuffer, address, size);
  }

  private static void release(ArrowBuf globalBuffer, long address, long size) {
    if (globalBuffer != null) {
      globalBuffer.close();
    } else {
      freeToBroadcastOverheadPool(address, size);
    }
  }

  private static native long allocateFromBroadcastOverheadPool(long size);

  private static native void freeToBroadcastOverheadPool(long address, long size);
}
