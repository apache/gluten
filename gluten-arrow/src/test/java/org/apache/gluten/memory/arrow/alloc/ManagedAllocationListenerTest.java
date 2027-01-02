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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
  }

  @Test
  public void testOnlyShareableAllocationWaitsForAnotherBorrower() throws Exception {
    long block = ManagedAllocationListener.BLOCK_SIZE;
    CountDownLatch granted = new CountDownLatch(1);
    CountDownLatch allowCommit = new CountDownLatch(1);
    AtomicInteger borrows = new AtomicInteger();
    NoopMemoryTarget target =
        new NoopMemoryTarget() {
          @Override
          public long borrow(long size) {
            if (borrows.incrementAndGet() != 1) {
              throw new OutOfMemoryException("storage full");
            }
            super.borrow(size);
            granted.countDown();
            await(allowCommit);
            return size;
          }
        };
    SimpleMemoryUsageRecorder usage = new SimpleMemoryUsageRecorder();
    ManagedAllocationListener listener = new ManagedAllocationListener(target, usage);
    FutureTask<Void> shareBlock = new FutureTask<>(() -> listener.onPreAllocation(1), null);
    Thread sharingBorrower = new Thread(shareBlock, "sharing-borrower");
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> first = executor.submit(() -> listener.onPreAllocation(1));
      await(granted);
      // Sharing the first block cannot reduce the cost of a whole-block request.
      assertOutOfMemory(executor.submit(() -> listener.onPreAllocation(block)));

      sharingBorrower.start();
      awaitWaiting(sharingBorrower);
      allowCommit.countDown();
      first.get(10, TimeUnit.SECONDS);
      shareBlock.get(10, TimeUnit.SECONDS);

      Assert.assertEquals(3, borrows.get());
      Assert.assertEquals(block, target.usedBytes());
      Assert.assertEquals(block, usage.current());
      listener.onRelease(1);
      Assert.assertEquals(block, target.usedBytes());
      Assert.assertEquals(block, usage.current());
      listener.onRelease(1);
      Assert.assertEquals(0, target.usedBytes());
      Assert.assertEquals(0, usage.current());
    } finally {
      allowCommit.countDown();
      sharingBorrower.interrupt();
      executor.shutdownNow();
    }
  }

  @Test
  public void testConcurrentBorrowFailuresDoNotWaitOnEachOther() throws Exception {
    CountDownLatch borrowers = new CountDownLatch(2);
    AtomicInteger borrows = new AtomicInteger();
    NoopMemoryTarget target =
        new NoopMemoryTarget() {
          @Override
          public long borrow(long size) {
            borrows.incrementAndGet();
            borrowers.countDown();
            await(borrowers);
            throw new OutOfMemoryException("storage full");
          }
        };
    SimpleMemoryUsageRecorder usage = new SimpleMemoryUsageRecorder();
    ManagedAllocationListener listener = new ManagedAllocationListener(target, usage);
    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> first = executor.submit(() -> listener.onPreAllocation(1));
      Future<?> second = executor.submit(() -> listener.onPreAllocation(1));
      assertOutOfMemory(first);
      assertOutOfMemory(second);
      Assert.assertEquals(2, borrows.get());

      // Failed reservations must not cover the next allocation.
      assertOutOfMemory(executor.submit(() -> listener.onPreAllocation(1)));
      Assert.assertEquals(3, borrows.get());
      Assert.assertEquals(0, target.usedBytes());
      Assert.assertEquals(0, usage.current());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void testFailedBorrowRetriesWithSmallerRequirement() throws Exception {
    long block = ManagedAllocationListener.BLOCK_SIZE;
    CountDownLatch requestedTwoBlocks = new CountDownLatch(1);
    CountDownLatch failBorrow = new CountDownLatch(1);
    AtomicInteger borrows = new AtomicInteger();
    NoopMemoryTarget target =
        new NoopMemoryTarget() {
          @Override
          public long borrow(long size) {
            borrows.incrementAndGet();
            if (size > block) {
              requestedTwoBlocks.countDown();
              await(failBorrow);
              throw new OutOfMemoryException("storage full");
            }
            return super.borrow(size);
          }
        };
    SimpleMemoryUsageRecorder usage = new SimpleMemoryUsageRecorder();
    ManagedAllocationListener listener = new ManagedAllocationListener(target, usage);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> first = executor.submit(() -> listener.onPreAllocation(block + 1));
      await(requestedTwoBlocks);
      listener.onPreAllocation(1);
      failBorrow.countDown();
      first.get(10, TimeUnit.SECONDS);

      Assert.assertEquals(3, borrows.get());
      Assert.assertEquals(2 * block, target.usedBytes());
      Assert.assertEquals(2 * block, usage.current());
      listener.onRelease(1);
      listener.onRelease(block + 1);
      Assert.assertEquals(0, target.usedBytes());
      Assert.assertEquals(0, usage.current());
    } finally {
      failBorrow.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testFailedSecondBorrowRepaysPrivateGrant() {
    ReleaseDuringBorrowTarget target = new ReleaseDuringBorrowTarget();
    ManagedAllocationListener listener = target.listener;
    listener.onPreAllocation(1);
    Assert.assertThrows(
        OutOfMemoryException.class,
        () -> listener.onPreAllocation(ManagedAllocationListener.BLOCK_SIZE + 1));
    Assert.assertEquals(3, target.borrows);
    Assert.assertEquals(0, target.usedBytes());
    Assert.assertEquals(0, target.usage.current());

    listener.onPreAllocation(1);
    listener.onRelease(1);
    Assert.assertEquals(4, target.borrows);
    Assert.assertEquals(0, target.usedBytes());
    Assert.assertEquals(0, target.usage.current());
  }

  @Test
  public void testFailedRepaymentIsNotRepeatedDuringCleanup() {
    AtomicInteger repayments = new AtomicInteger();
    IllegalStateException repaymentFailure = new IllegalStateException("repayment failed");
    ReleaseDuringBorrowTarget target =
        new ReleaseDuringBorrowTarget() {
          @Override
          public long repay(long size) {
            long repaid = super.repay(size);
            if (repayments.incrementAndGet() == 2) {
              throw repaymentFailure;
            }
            return repaid;
          }
        };
    ManagedAllocationListener listener = target.listener;
    listener.onPreAllocation(1);

    Assert.assertSame(
        repaymentFailure,
        Assert.assertThrows(
            IllegalStateException.class,
            () -> listener.onPreAllocation(ManagedAllocationListener.BLOCK_SIZE + 1)));
    Assert.assertEquals(2, repayments.get());
    Assert.assertEquals(0, target.usedBytes());
  }

  private static void assertOutOfMemory(Future<?> allocation) {
    ExecutionException failure =
        Assert.assertThrows(ExecutionException.class, () -> allocation.get(10, TimeUnit.SECONDS));
    Assert.assertTrue(failure.getCause() instanceof OutOfMemoryException);
  }

  private static void awaitWaiting(Thread thread) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (thread.isAlive()
        && thread.getState() != Thread.State.WAITING
        && System.nanoTime() < deadline) {
      TimeUnit.MILLISECONDS.sleep(1);
    }
    Assert.assertEquals(Thread.State.WAITING, thread.getState());
  }

  private static void await(CountDownLatch latch) {
    try {
      Assert.assertTrue(latch.await(10, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }

  private static class ReleaseDuringBorrowTarget extends NoopMemoryTarget {
    private final SimpleMemoryUsageRecorder usage = new SimpleMemoryUsageRecorder();
    private final ManagedAllocationListener listener = new ManagedAllocationListener(this, usage);
    private int borrows;

    @Override
    public long borrow(long size) {
      borrows++;
      if (borrows == 3) {
        throw new OutOfMemoryException("storage full");
      }
      long granted = super.borrow(size);
      if (borrows == 2) {
        Assert.assertEquals(ManagedAllocationListener.BLOCK_SIZE, size);
        // Releasing the first byte changes the outstanding request from one new block to two.
        listener.onRelease(1);
      }
      return granted;
    }
  }
}
