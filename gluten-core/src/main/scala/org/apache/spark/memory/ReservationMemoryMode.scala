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

import org.apache.spark.SparkConf
import org.apache.spark.sql.internal.SparkConfigUtil

/**
 * The single source of truth for which Spark memory pool family (ON_HEAP / OFF_HEAP) Gluten
 * reserves memory from. Callers must derive from it instead of re-reading the dynamic off-heap
 * sizing flag themselves.
 *
 * The flag is a static (JVM-lifetime) configuration, so it is read from the raw SparkConf, which is
 * visible on every thread. Reading it via the active SQLConf is wrong here: threads without a
 * SparkSession / task scope (e.g. native memory-pressure callbacks) only see a bare default
 * SQLConf, which misses user-provided `--conf` values.
 *
 * The lookup is cheap and deliberately not cached, so a long-lived singleton holding a reference to
 * it never goes stale (e.g. several SparkContexts with different confs in one test JVM).
 *
 * Kept separate from [[SparkMemoryUtil]], whose initializer reflects on private Spark fields, so
 * the hot allocation paths don't depend on that.
 */
object ReservationMemoryMode {
  def current(): MemoryMode = {
    fromEnabled(GlutenCoreConfig.getStatic(GlutenCoreConfig.DYNAMIC_OFFHEAP_SIZING_ENABLED))
  }

  /** Resolves from a given SparkConf, so that callers can pair it with a SparkEnv snapshot. */
  def fromConf(conf: SparkConf): MemoryMode = {
    fromEnabled(SparkConfigUtil.get(conf, GlutenCoreConfig.DYNAMIC_OFFHEAP_SIZING_ENABLED))
  }

  private def fromEnabled(dynamicSizingEnabled: Boolean): MemoryMode = {
    if (dynamicSizingEnabled) MemoryMode.ON_HEAP else MemoryMode.OFF_HEAP
  }
}
