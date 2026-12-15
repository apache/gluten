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
import org.apache.gluten.memory.memtarget.MemoryTargets;
import org.apache.gluten.memory.memtarget.Spillers;

import org.apache.arrow.memory.AllocationListener;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.spark.memory.GlobalOffHeapMemory;
import org.apache.spark.task.TaskResource;
import org.apache.spark.task.TaskResources;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Vector;

public class ArrowBufferAllocators {
  private static final SimpleMemoryUsageRecorder GLOBAL_USAGE = new SimpleMemoryUsageRecorder();
  private static final BufferAllocator GLOBAL_INSTANCE;

  static {
    final AllocationListener listener =
        new ManagedAllocationListener(GlobalOffHeapMemory.target(), GLOBAL_USAGE);
    GLOBAL_INSTANCE = new RootAllocator(listener, Long.MAX_VALUE);
  }

  private ArrowBufferAllocators() {}

  // FIXME: Remove this then use contextInstance(name) instead
  public static BufferAllocator contextInstance() {
    return contextInstance("Default");
  }

  public static BufferAllocator contextInstance(String name) {
    return contextManager(name).managed;
  }

  private static ArrowBufferAllocatorManager contextManager(String name) {
    if (!TaskResources.inSparkTask()) {
      throw new IllegalStateException("This method must be called in a Spark task.");
    }
    String id = "ArrowBufferAllocatorManager:" + name;
    return TaskResources.addResourceIfNotRegistered(
        id, () -> new ArrowBufferAllocatorManager(name));
  }

  public static BufferAllocator contextUntrackedInstance() {
    return contextUntrackedInstance("Default");
  }

  /**
   * A task allocator that doesn't reserve Spark memory for the foreign buffers it imports. Use it
   * for buffers whose memory is already reserved by their owner, e.g. buffers exported from a
   * native batch, which stay allocated from the native memory pool until they are released. Buffers
   * that Java allocates from it, e.g. the validity buffers and decoded dictionaries that an import
   * may add, are still reserved, together with those of {@link #contextInstance(String)}.
   *
   * <p>It's a separate root, not a child of {@link #contextInstance(String)}: Arrow repays a buffer
   * through the listener of the allocator that owns it last, so a buffer shared within one tree
   * could be reserved by one listener and repaid by the other. Arrow can't move or share buffers
   * across roots, so only use it for batches that are read and closed within one operator, e.g. the
   * input of a UDF evaluated row by row. Batches that leave the operator may be mixed with vectors
   * of {@link #contextInstance(String)} downstream (e.g. loaded into one {@code VectorSchemaRoot}),
   * so keep them in {@link #contextInstance(String)}.
   */
  public static BufferAllocator contextUntrackedInstance(String name) {
    // Share the listener, so both allocators fill the same reservation blocks.
    final AllocationListener listener = contextManager(name).listener;
    // Not the prefix of contextInstance(name), so no name can make the two return each other.
    String id = "UntrackedArrowBufferAllocatorManager:" + name;
    return TaskResources.addResourceIfNotRegistered(
            id,
            () ->
                new ArrowBufferAllocatorManager(
                    "Untracked:" + name, listener, new ForeignUntrackedAllocator(listener)))
        .managed;
  }

  public static BufferAllocator globalInstance() {
    return GLOBAL_INSTANCE;
  }

  public static class ArrowBufferAllocatorManager implements TaskResource {
    private static Logger LOGGER = LoggerFactory.getLogger(ArrowBufferAllocatorManager.class);
    private static final List<BufferAllocator> LEAKED = new Vector<>();
    private final String name;
    private final AllocationListener listener;
    private final BufferAllocator managed;

    public ArrowBufferAllocatorManager(String name) {
      this(name, newListener());
    }

    private ArrowBufferAllocatorManager(String name, AllocationListener listener) {
      this(name, listener, new RootAllocator(listener, Long.MAX_VALUE));
    }

    private ArrowBufferAllocatorManager(
        String name, AllocationListener listener, BufferAllocator managed) {
      this.name = name;
      this.listener = listener;
      this.managed = managed;
    }

    private static AllocationListener newListener() {
      if (GlutenConfig.get().memoryUntracked()) {
        return AllocationListener.NOOP;
      }
      return new ManagedAllocationListener(
          MemoryTargets.throwOnOom(
              MemoryTargets.dynamicOffHeapSizingIfEnabled(
                  MemoryTargets.newConsumer(
                      "ArrowContextInstance", Spillers.NOOP, Collections.emptyMap()))),
          TaskResources.getSharedUsage());
    }

    private void close() {
      managed.close();
    }

    private void softClose() {
      // move to leaked list
      long leakBytes = managed.getAllocatedMemory();
      long accumulated = TaskResources.ACCUMULATED_LEAK_BYTES().addAndGet(leakBytes);
      LOGGER.warn(
          String.format(
              "Detected leaked Arrow allocator [%s], size: %d, "
                  + "process accumulated leaked size: %d...",
              resourceName(), leakBytes, accumulated));
      if (TaskResources.DEBUG()) {
        LOGGER.warn(String.format("Leaked allocator stack %s", managed.toVerboseString()));
        LEAKED.add(managed);
      }
    }

    @Override
    public void release() throws Exception {
      if (managed.getAllocatedMemory() != 0L) {
        softClose();
      } else {
        close();
      }
    }

    @Override
    public int priority() {
      return 10; // low priority: released after higher-priority task resources
    }

    @Override
    public String resourceName() {
      return name;
    }
  }
}
