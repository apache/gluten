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
package org.apache.gluten.memory;

import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Records how much memory the task's untracked Arrow allocator holds, or held at its peak, when
 * user code runs inside a Gluten operator: a UDF or UDTF evaluated row by row while the operator's
 * loaded input batch is alive, or a commit protocol called after a batch was loaded and closed.
 * Tests use it to check which allocator an operator loads a batch into. Local mode only: the
 * counters are static, so they're shared by the driver and the executor in one JVM.
 */
public final class ArrowAllocatorProbe {
  private static final AtomicLong MAX_UNTRACKED = new AtomicLong();
  private static final AtomicInteger CALLS = new AtomicInteger();

  private ArrowAllocatorProbe() {}

  public static void reset() {
    MAX_UNTRACKED.set(0L);
    CALLS.set(0);
  }

  public static void record() {
    CALLS.incrementAndGet();
    final long untracked = ArrowBufferAllocators.contextUntrackedInstance().getAllocatedMemory();
    MAX_UNTRACKED.accumulateAndGet(untracked, Math::max);
  }

  /** Like {@link #record()}, for code that runs after the loaded batch is closed. */
  public static void recordPeak() {
    CALLS.incrementAndGet();
    final long peak = ArrowBufferAllocators.contextUntrackedInstance().getPeakMemoryAllocation();
    MAX_UNTRACKED.accumulateAndGet(peak, Math::max);
  }

  /** The largest amount seen by the recorded calls. */
  public static long maxUntrackedBytes() {
    return MAX_UNTRACKED.get();
  }

  public static int calls() {
    return CALLS.get();
  }
}
