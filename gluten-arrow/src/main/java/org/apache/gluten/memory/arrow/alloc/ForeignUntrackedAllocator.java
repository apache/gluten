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

import org.apache.arrow.memory.AllocationListener;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.ForeignAllocation;
import org.apache.arrow.memory.RootAllocator;

/**
 * A root allocator that reports only the memory Java allocates to its listener, and not the foreign
 * buffers it wraps, whose memory is already reserved by their owner.
 *
 * <p>Importing a native batch does both: Arrow wraps the native buffers ({@link
 * #wrapForeignAllocation}), and allocates new ones itself, e.g. the validity buffer of a column
 * exported without one because it has no nulls, or the values of a decoded dictionary. Arrow
 * reports both kinds to the listener in the same way.
 */
public class ForeignUntrackedAllocator extends RootAllocator {
  private final JavaAllocationListener listener;
  // Owns the wrapped buffers, so that they can be released through Arrow's public API.
  private final RootAllocator foreignOwner = new RootAllocator();

  public ForeignUntrackedAllocator(AllocationListener delegate) {
    this(new JavaAllocationListener(delegate));
  }

  private ForeignUntrackedAllocator(JavaAllocationListener listener) {
    super(listener, Long.MAX_VALUE);
    this.listener = listener;
  }

  @Override
  public ArrowBuf wrapForeignAllocation(ForeignAllocation allocation) {
    final ArrowBuf foreign = foreignOwner.wrapForeignAllocation(allocation);
    listener.skipNext();
    try {
      return super.wrapForeignAllocation(
          new ForeignAllocation(allocation.getSize(), foreign.memoryAddress()) {
            @Override
            protected void release0() {
              // May release Java buffers too (e.g. the imported ArrowArray struct), which must be
              // reported, so only skip what follows: Arrow calls onRelease for this buffer right
              // after release0, in the same thread.
              foreign.close();
              listener.skipNext();
            }
          });
    } finally {
      // Already consumed, unless wrapping failed.
      listener.clearSkip();
    }
  }

  @Override
  public void close() {
    super.close();
    foreignOwner.close();
  }

  private static class JavaAllocationListener implements AllocationListener {
    private final AllocationListener delegate;
    // Per thread, as buffers may be released by another thread than the one allocating.
    private final ThreadLocal<Boolean> skip = new ThreadLocal<>();

    private JavaAllocationListener(AllocationListener delegate) {
      this.delegate = delegate;
    }

    private void skipNext() {
      skip.set(true);
    }

    private void clearSkip() {
      skip.remove();
    }

    private boolean consumeSkip() {
      final boolean skipped = skip.get() != null;
      skip.remove();
      return skipped;
    }

    @Override
    public void onPreAllocation(long size) {
      if (!consumeSkip()) {
        delegate.onPreAllocation(size);
      }
    }

    @Override
    public void onRelease(long size) {
      if (!consumeSkip()) {
        delegate.onRelease(size);
      }
    }
  }
}
