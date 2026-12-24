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

import org.apache.gluten.config.GlutenConfig;
import org.apache.gluten.memory.SimpleMemoryUsageRecorder;
import org.apache.gluten.memory.memtarget.MemoryTarget;
import org.apache.gluten.memory.memtarget.ThrowOnOomMemoryTarget.OutOfMemoryException;

import org.apache.arrow.memory.AllocationListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;

public class ManagedAllocationListener implements AllocationListener, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ManagedAllocationListener.class);
  private static final long BORROW_RETRY_DELAY_MILLIS = 10L;

  public static long BLOCK_SIZE = GlutenConfig.get().memoryReservationBlockSize();

  private final MemoryTarget target;
  private final SimpleMemoryUsageRecorder sharedUsage;

  private final AtomicBoolean closed = new AtomicBoolean(false);

  private long bytesReserved = 0L;
  private long blocksReserved = 0L;

  public ManagedAllocationListener(MemoryTarget target, SimpleMemoryUsageRecorder sharedUsage) {
    this.target = target;
    this.sharedUsage = sharedUsage;
  }

  @Override
  public void onPreAllocation(long size) {
    if (closed.get()) {
      LOG.warn("ManagedAllocationListener: already closed");
      return;
    }
    updateReservation(size);
  }

  @Override
  public void onRelease(long size) {
    if (closed.get()) {
      LOG.warn("ManagedAllocationListener: already closed");
      return;
    }
    updateReservation(-size);
  }

  private void updateReservation(long bytesToAdd) {
    // Keep grants private to this call until they cover the allocation. Borrowing can trigger
    // spilling or GC, so releases must be able to proceed while we wait for memory.
    long acquired = 0;
    boolean retried = false;
    try {
      // For a fixed allocation size, the number of additional blocks can only be
      // floor(size / BLOCK_SIZE) or ceil(size / BLOCK_SIZE). Even with concurrent
      // allocations and releases, at most two successful borrows are needed.
      while (true) {
        long missing;
        synchronized (this) {
          long newBytes = bytesReserved + bytesToAdd;
          long newBlocks = newBytes == 0 ? 0 : (newBytes - 1) / BLOCK_SIZE + 1;
          long required = (newBlocks - blocksReserved) * BLOCK_SIZE;
          missing = required - acquired;
          if (missing <= 0) {
            bytesReserved = newBytes;
            blocksReserved = newBlocks;
            acquired -= required;
            return;
          }
        }

        // Recheck the block count after borrowing, including when the borrow fails.
        long granted;
        try {
          granted = target.borrow(missing);
        } catch (OutOfMemoryException e) {
          if (retried) {
            throw e;
          }
          retried = true;
          // Give concurrent allocations time to commit before recalculating the missing blocks.
          Thread.sleep(BORROW_RETRY_DELAY_MILLIS);
          continue;
        }
        acquired += granted;
        sharedUsage.inc(granted);
        if (granted != missing) {
          throw new IllegalStateException("Expected a full reservation");
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException("Interrupted while waiting for a memory reservation", e);
    } finally {
      // Return released blocks, surplus grants, or earlier grants if a later borrow failed.
      if (acquired > 0) {
        sharedUsage.inc(-target.repay(acquired));
      }
    }
  }

  @Override
  public void close() throws Exception {
    closed.set(true);
  }
}
