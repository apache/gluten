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
package org.apache.gluten

import org.apache.gluten.component.WithDummyBackend
import org.apache.gluten.config.GlutenCoreConfig

import org.apache.spark.{SparkConf, SparkContext, SparkEnv}
import org.apache.spark.memory.{GlobalOffHeapMemory, MemoryMode, ReservationMemoryMode, SparkMemoryUtil}

import org.scalatest.funsuite.AnyFunSuite

class GlutenDynamicOffHeapSizingSuite extends AnyFunSuite with WithDummyBackend {

  private val MIB = 1024L * 1024L

  test("dynamic off-heap sizing derives the budget from a suffix-less executor memory") {
    // spark.executor.memory is MiB-unless-suffixed. Reading 8192 as bytes made the budget
    // negative, so drive the real driver-init path and assert the derived budget. spark.testing
    // zeroes Spark's reserved memory; without it UnifiedMemoryManager rejects 8192 bytes before
    // the plugin runs, which is the very read this test pins down.
    val conf = new SparkConf(false)
      .setAppName("GlutenDynamicOffHeapSizingSuite")
      .set("spark.master", "local[1]")
      .set("spark.plugins", classOf[GlutenPlugin].getName)
      .set("spark.testing", "true")
      .set("spark.ui.enabled", "false")
      .set(GlutenCoreConfig.DYNAMIC_OFFHEAP_SIZING_ENABLED.key, "true")
      .set("spark.executor.memory", "8192")
    val sc = new SparkContext(conf)
    try {
      val expected = ((8192L * MIB - 300L * MIB) * 0.6d).toLong
      assert(expected == 4965217075L)
      assert(
        sc.getConf.getLong(GlutenCoreConfig.COLUMNAR_OFFHEAP_SIZE_IN_BYTES.key, -1L) == expected)
      assert(
        sc.getConf.getLong(GlutenCoreConfig.COLUMNAR_TASK_OFFHEAP_SIZE_IN_BYTES.key, -1L) > 0L)
    } finally {
      sc.stop()
    }
  }

  // Pure reflection: the pool classes are private[spark] and not referable
  // from this package at compile time.
  private def poolFamilyFreeSum(onHeap: Boolean): Long = {
    val mm = SparkEnv.get.memoryManager
    def poolFree(fieldName: String): Long = {
      // scalastyle:off classforname
      val mmClazz = Class.forName("org.apache.spark.memory.MemoryManager")
      // scalastyle:on classforname
      val field = mmClazz.getDeclaredField(fieldName)
      field.setAccessible(true)
      val pool = field.get(mm)
      val memoryFree = pool.getClass.getMethod("memoryFree")
      memoryFree.setAccessible(true)
      memoryFree.invoke(pool).asInstanceOf[Long]
    }
    poolFree(if (onHeap) "onHeapStorageMemoryPool" else "offHeapStorageMemoryPool") +
      poolFree(if (onHeap) "onHeapExecutionMemoryPool" else "offHeapExecutionMemoryPool")
  }

  test("available off-heap metric follows the pool family the dynamic mode reserves from") {
    val conf = new SparkConf(false)
      .setAppName("GlutenDynamicOffHeapSizingSuite")
      .set("spark.master", "local[1]")
      .set("spark.plugins", classOf[GlutenPlugin].getName)
      .set("spark.testing", "true")
      .set("spark.ui.enabled", "false")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "512m")
    val sc = new SparkContext(conf)
    try {
      // Default mode: global reservations are charged to the off-heap pools, so
      // the metric must equal exactly those pools' free memory.
      assert(SparkMemoryUtil.getCurrentAvailableOffHeapMemory == poolFamilyFreeSum(false))
    } finally {
      sc.stop()
    }

    val dynamicConf = conf.clone().set(GlutenCoreConfig.DYNAMIC_OFFHEAP_SIZING_ENABLED.key, "true")
    val dynamicSc = new SparkContext(dynamicConf)
    try {
      // Dynamic mode: reservations land in the ON-heap pools
      // (GlobalOffHeapMemoryTarget), so the metric must equal the on-heap free
      // sum - reading the off-heap pools (the old behavior) diverges as soon
      // as any reservation is charged.
      assert(SparkMemoryUtil.getCurrentAvailableOffHeapMemory == poolFamilyFreeSum(true))
    } finally {
      dynamicSc.stop()
    }
  }

  // Runs `body` on a fresh thread (no SparkSession / task scope, like native callbacks) and
  // rethrows whatever it threw, so failures are not swallowed into a vague assertion.
  private def onBareThread[T](body: => T): T = {
    @volatile var result: Option[T] = None
    @volatile var error: Throwable = null
    val t = new Thread(
      () =>
        try result = Some(body)
        catch { case e: Throwable => error = e })
    t.start()
    t.join()
    if (error != null) throw error
    result.get
  }

  private def baseConf: SparkConf = new SparkConf(false)
    .setAppName("GlutenDynamicOffHeapSizingSuite")
    .set("spark.master", "local[1]")
    .set("spark.plugins", classOf[GlutenPlugin].getName)
    .set("spark.testing", "true")
    .set("spark.ui.enabled", "false")
    .set("spark.memory.offHeap.enabled", "true")
    .set("spark.memory.offHeap.size", "512m")

  private def withContext[T](conf: SparkConf)(f: => T): T = {
    val sc = new SparkContext(conf)
    try f
    finally sc.stop()
  }

  test("global reservations are charged to the on-heap pools on threads without a SQLConf scope") {
    // The real failure chain: borrow()/repay() from a bare thread must hit the on-heap pools when
    // dynamic sizing is on (the off-heap pool is zero-sized), not fail with "granted: 0".
    val size = 1L << 20
    val dynamicConf = baseConf
      .set(GlutenCoreConfig.DYNAMIC_OFFHEAP_SIZING_ENABLED.key, "true")
      .remove("spark.memory.offHeap.enabled")
      .remove("spark.memory.offHeap.size")
    withContext(dynamicConf) {
      assert(poolFamilyFreeSum(false) == 0L)
      val before = poolFamilyFreeSum(true)
      onBareThread(GlobalOffHeapMemory.acquire(size))
      assert(poolFamilyFreeSum(true) == before - size)
      onBareThread(GlobalOffHeapMemory.release(size))
      assert(poolFamilyFreeSum(true) == before)
    }
  }

  test("untracked global memory does not touch Spark pools and needs no off-heap") {
    val conf = baseConf
      .set(GlutenCoreConfig.COLUMNAR_MEMORY_UNTRACKED.key, "true")
      .remove("spark.memory.offHeap.enabled")
      .remove("spark.memory.offHeap.size")
    withContext(conf) {
      assert(poolFamilyFreeSum(false) == 0L)
      val beforeOnHeap = poolFamilyFreeSum(true)
      // Would fail with "granted: 0" if routed to the tracked target.
      onBareThread(GlobalOffHeapMemory.acquire(1L << 20))
      assert(poolFamilyFreeSum(false) == 0L)
      assert(poolFamilyFreeSum(true) == beforeOnHeap)
      onBareThread(GlobalOffHeapMemory.release(1L << 20))
    }
  }

  test("reservation memory mode is resolved from SparkConf on threads without a SQLConf scope") {
    // Native memory-pressure callbacks run on threads with no SparkSession or task scope, where
    // SQLConf.get only returns a bare default instance. The mode must still honor the
    // user-provided --conf there, otherwise reservations hit Spark's zero-sized off-heap pool.
    def modeOnBareThread(): MemoryMode = onBareThread(ReservationMemoryMode.current())
    withContext(baseConf) {
      assert(modeOnBareThread() == MemoryMode.OFF_HEAP)
    }
    val dynamicConf = baseConf.set(GlutenCoreConfig.DYNAMIC_OFFHEAP_SIZING_ENABLED.key, "true")
    withContext(dynamicConf) {
      assert(modeOnBareThread() == MemoryMode.ON_HEAP)
    }
  }

  test("static configs are read from SparkConf on threads without a SQLConf scope") {
    // Static memory flags (e.g. spark.gluten.memory.untracked) may be read from plugin start-up
    // or native callback threads that have no SparkSession, so they must come from SparkConf.
    val conf = baseConf.set(GlutenCoreConfig.COLUMNAR_MEMORY_UNTRACKED.key, "true")
    withContext(conf) {
      assert(onBareThread(GlutenCoreConfig.getStatic(GlutenCoreConfig.COLUMNAR_MEMORY_UNTRACKED)))
      // The instance getter must agree, since callers such as ReservationListeners use it.
      assert(onBareThread(GlutenCoreConfig.get.memoryUntracked))
      // Only static configs may be read from SparkConf.
      intercept[IllegalArgumentException] {
        GlutenCoreConfig.getStatic(GlutenCoreConfig.COLUMNAR_MEMORY_ISOLATION)
      }
    }
  }
}
