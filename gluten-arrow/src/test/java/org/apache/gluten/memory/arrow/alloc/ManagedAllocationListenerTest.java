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

import org.apache.gluten.memory.SimpleMemoryUsageRecorder;
import org.apache.gluten.memory.memtarget.NoopMemoryTarget;
import org.apache.gluten.memory.memtarget.ThrowOnOomMemoryTarget.OutOfMemoryException;

import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

public class ManagedAllocationListenerTest {
  private static NoopMemoryTarget limitedTarget(long maxBorrow) {
    return new NoopMemoryTarget() {
      @Override
      public long borrow(long size) {
        if (size > maxBorrow) {
          throw new OutOfMemoryException("storage full");
        }
        return super.borrow(size);
      }
    };
  }

  @Test
  public void testFailedReservationDoesNotCoverNextAllocation() {
    ManagedAllocationListener listener =
        new ManagedAllocationListener(limitedTarget(0), new SimpleMemoryUsageRecorder());

    Assert.assertThrows(OutOfMemoryException.class, () -> listener.onPreAllocation(1));
    Assert.assertThrows(OutOfMemoryException.class, () -> listener.onPreAllocation(1));
  }

  @Test
  public void testConcurrentAllocationWithOom() {
    long block = ManagedAllocationListener.BLOCK_SIZE;
    NoopMemoryTarget target = limitedTarget(block);
    SimpleMemoryUsageRecorder usage = new SimpleMemoryUsageRecorder();
    ManagedAllocationListener listener = new ManagedAllocationListener(target, usage);

    IntStream.range(0, 1000)
        .parallel()
        .forEach(
            i -> {
              if (i % 2 == 0) {
                listener.onPreAllocation(1);
                listener.onRelease(1);
              } else {
                // Even with a partially used block, this needs at least two new blocks.
                Assert.assertThrows(
                    OutOfMemoryException.class, () -> listener.onPreAllocation(2 * block + 1));
              }
            });
    Assert.assertEquals(0, target.usedBytes());
    Assert.assertEquals(0, usage.current());

    // Failed reservations must not cover the next allocation.
    listener.onPreAllocation(1);
    Assert.assertEquals(block, target.usedBytes());
    Assert.assertEquals(block, usage.current());
    listener.onRelease(1);
    Assert.assertEquals(0, target.usedBytes());
    Assert.assertEquals(0, usage.current());
  }

  @Test
  public void testConcurrentAllocationsShareOneReservationBlock() throws Exception {
    long block = ManagedAllocationListener.BLOCK_SIZE;
    NoopMemoryTarget target =
        new NoopMemoryTarget() {
          @Override
          public synchronized long borrow(long size) {
            if (size > block - usedBytes()) {
              throw new OutOfMemoryException("storage full");
            }
            return super.borrow(size);
          }
        };
    SimpleMemoryUsageRecorder usage = new SimpleMemoryUsageRecorder();
    ManagedAllocationListener listener = new ManagedAllocationListener(target, usage);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> first = executor.submit(() -> listener.onPreAllocation(1));
      Future<?> second = executor.submit(() -> listener.onPreAllocation(1));
      first.get(10, TimeUnit.SECONDS);
      second.get(10, TimeUnit.SECONDS);

      Assert.assertEquals(block, target.usedBytes());
      Assert.assertEquals(block, usage.current());
      listener.onRelease(1);
      Assert.assertEquals(block, target.usedBytes());
      Assert.assertEquals(block, usage.current());
      listener.onRelease(1);
      Assert.assertEquals(0, target.usedBytes());
      Assert.assertEquals(0, usage.current());
    } finally {
      executor.shutdownNow();
    }
  }
}
