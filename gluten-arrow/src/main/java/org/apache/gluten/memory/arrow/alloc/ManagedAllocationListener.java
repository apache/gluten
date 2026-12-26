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

  public static long BLOCK_SIZE = GlutenConfig.get().memoryReservationBlockSize();

  private final MemoryTarget target;
  private final SimpleMemoryUsageRecorder sharedUsage;

  private final AtomicBoolean closed = new AtomicBoolean(false);

  // Guarded by this. Borrowers stay registered until they commit or return their grants.
  private int borrowsInProgress;
  private long bytesReserved = 0L;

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
    try {
      reserve(size);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException("Interrupted while waiting for a memory reservation", e);
    }
  }

  @Override
  public void onRelease(long size) {
    if (closed.get()) {
      LOG.warn("ManagedAllocationListener: already closed");
      return;
    }
    long toRepay;
    synchronized (this) {
      toRepay = -blockDelta(-size);
      bytesReserved -= size;
    }
    try {
      repay(toRepay);
    } finally {
      synchronized (this) {
        notifyAll();
      }
    }
  }

  private void reserve(long size) throws InterruptedException {
    long required;
    synchronized (this) {
      required = blockDelta(size);
      if (required == 0) {
        commit(size);
        return;
      }
      borrowsInProgress++;
    }

    // The target must not synchronously allocate through this listener while borrowing.
    long acquired = 0;
    try {
      while (true) {
        // Borrowing can trigger spilling or GC, so releases must be able to proceed.
        long missing = required - acquired;
        OutOfMemoryException failure = null;
        try {
          long granted = target.borrow(missing);
          acquired += granted;
          sharedUsage.inc(granted);
          if (granted != missing) {
            throw new IllegalStateException("Expected a full reservation");
          }
        } catch (OutOfMemoryException e) {
          // Sharing a block cannot reduce the cost below floor(size / BLOCK_SIZE).
          if (required == (size / BLOCK_SIZE) * BLOCK_SIZE) {
            throw e;
          }
          failure = e;
        }

        synchronized (this) {
          long updated = blockDelta(size);
          if (updated <= acquired) {
            acquired -= updated;
            commit(size);
            return;
          }
          if (failure == null || updated < required) {
            required = updated;
            continue;
          }
        }

        // Return private grants before waiting. Cleanup must not retry a failed repayment.
        long toRepay = acquired;
        acquired = 0;
        repay(toRepay);
        required = awaitRetry(size, required, failure);
        if (required == 0) {
          return;
        }
      }
    } finally {
      try {
        repay(acquired);
      } finally {
        finishBorrow();
      }
    }
  }

  // Exclude waiters so failed borrowers never wait on each other.
  private synchronized long awaitRetry(long size, long required, OutOfMemoryException failure)
      throws InterruptedException {
    borrowsInProgress--;
    try {
      long updated;
      while ((updated = blockDelta(size)) >= required) {
        if (borrowsInProgress == 0) {
          throw failure;
        }
        wait();
      }
      if (updated == 0) {
        commit(size);
      }
      return updated;
    } finally {
      borrowsInProgress++;
    }
  }

  // Called with the monitor held.
  private void commit(long size) {
    bytesReserved += size;
    notifyAll();
  }

  // Change in block-rounded reservation if bytesReserved changes by size. Monitor must be held.
  private long blockDelta(long size) {
    return (blocksFor(bytesReserved + size) - blocksFor(bytesReserved)) * BLOCK_SIZE;
  }

  private static long blocksFor(long bytes) {
    return bytes == 0 ? 0 : (bytes - 1) / BLOCK_SIZE + 1;
  }

  private void repay(long bytes) {
    if (bytes > 0) {
      sharedUsage.inc(-target.repay(bytes));
    }
  }

  private synchronized void finishBorrow() {
    borrowsInProgress--;
    notifyAll();
  }

  @Override
  public void close() throws Exception {
    closed.set(true);
  }
}
