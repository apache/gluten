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
package org.apache.spark.memory

import org.apache.gluten.config.GlutenCoreConfig
import org.apache.gluten.memory.memtarget.{MemoryTarget, MemoryTargets, MemoryTargetVisitor, NoopMemoryTarget}

/**
 * API #acuqire is for reserving some global off-heap memory from Spark memory manager. Once
 * reserved, Spark tasks will have less off-heap memory to use because of the reservation.
 *
 * Note the API #acuqire doesn't trigger spills on Spark tasks although OOM may be encountered.
 *
 * The utility internally relies on the Spark storage memory pool. As Spark doesn't expect trait
 * BlockId to be extended by user, TestBlockId is chosen for the storage memory reservations.
 */
object GlobalOffHeapMemory {
  private lazy val untrackedTarget: MemoryTarget = new NoopMemoryTarget()
  private lazy val trackedTarget: MemoryTarget = MemoryTargets.throwOnOom(MemoryTargets.global())

  // Callers cache the returned reference (e.g. in static initializers), so the reference must stay
  // stable while the untracked flag is resolved per call from the SparkConf: it is neither frozen
  // by a possibly premature initialization nor stale across SparkContexts in one JVM.
  val target: MemoryTarget = new MemoryTarget {
    private def current: MemoryTarget =
      if (GlutenCoreConfig.getStatic(GlutenCoreConfig.COLUMNAR_MEMORY_UNTRACKED)) {
        untrackedTarget
      } else {
        trackedTarget
      }

    override def borrow(size: Long): Long = current.borrow(size)
    override def repay(size: Long): Long = current.repay(size)
    override def usedBytes(): Long = current.usedBytes()
    override def accept[T](visitor: MemoryTargetVisitor[T]): T = current.accept(visitor)
  }

  def acquire(numBytes: Long): Unit = {
    // OOM will be handled in MemoryTargets.throwOnOom(...).
    assert(target.borrow(numBytes) == numBytes)
  }

  def release(numBytes: Long): Unit = {
    assert(target.repay(numBytes) == numBytes)
  }

  def currentBytes(): Long = {
    target.usedBytes()
  }
}
