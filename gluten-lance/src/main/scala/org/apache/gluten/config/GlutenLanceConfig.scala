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
package org.apache.gluten.config

import org.apache.spark.sql.internal.SQLConf

import java.util.concurrent.TimeUnit

class GlutenLanceConfig(conf: SQLConf) extends GlutenCoreConfig(conf) {
  import GlutenLanceConfig._

  def enableNativeRead: Boolean = getConf(ENABLE_NATIVE_READ)
  def enableNativeWrite: Boolean = getConf(ENABLE_NATIVE_WRITE)
  def writeQueueCapacity: Int = getConf(WRITE_QUEUE_CAPACITY)
  def writeStopTimeoutMs: Long = getConf(WRITE_STOP_TIMEOUT)
  def writePollIntervalMs: Long = getConf(WRITE_POLL_INTERVAL)
}

object GlutenLanceConfig extends ConfigRegistry {

  def get: GlutenLanceConfig = {
    new GlutenLanceConfig(SQLConf.get)
  }

  val ENABLE_NATIVE_READ: ConfigEntry[Boolean] =
    buildConf("spark.gluten.sql.columnar.lance.enableNativeRead")
      .doc("Enable offloading Lance scans to the native backend. When disabled, Lance scans" +
        " fall back to vanilla Spark while scans of other formats stay offloaded.")
      .booleanConf
      .createWithDefault(true)

  val ENABLE_NATIVE_WRITE: ConfigEntry[Boolean] =
    buildConf("spark.gluten.sql.columnar.lance.enableNativeWrite")
      .experimental()
      .doc("Enable offloading Lance writes to the native backend. When disabled, Lance writes" +
        " fall back to lance-spark's writer. Note the Velox backend additionally requires" +
        " spark.gluten.sql.enable.enhancedFeatures and spark.gluten.sql.columnar.appendData to be" +
        " enabled.")
      .booleanConf
      .createWithDefault(false)

  val WRITE_QUEUE_CAPACITY: ConfigEntry[Int] =
    buildConf("spark.gluten.sql.columnar.lance.writeQueueCapacity")
      .doc("How many exported batches each task can queue for Lance in a native write, so Lance" +
        " encodes while the task exports the next one. Queued batches are native memory and count" +
        " against the task.")
      .intConf
      .checkValue(_ > 0, "must be positive")
      .createWithDefault(4)

  val WRITE_STOP_TIMEOUT: ConfigEntry[Long] =
    buildConf("spark.gluten.sql.columnar.lance.writeStopTimeout")
      .doc("How long a native Lance write waits for Lance to stop when its task is stopped, and" +
        " for Lance to release the task's batches when the write fails. Each wait has this limit." +
        " If Lance still holds the batches after that, the task logs an error and ends without" +
        " freeing them, which can abort the executor. The default matches how long lance-spark's" +
        " writer waits in abort().")
      .timeConf(TimeUnit.MILLISECONDS)
      .checkValue(_ > 0, "must be positive")
      .createWithDefaultString("5m")

  val WRITE_POLL_INTERVAL: ConfigEntry[Long] =
    buildConf("spark.gluten.sql.columnar.lance.writePollInterval")
      .doc("How often a native Lance write checks on Lance while it waits for it: whether Lance" +
        " failed, while the task waits on a full queue, and whether Lance let go of the task's" +
        " batches, after a failed write.")
      .timeConf(TimeUnit.MILLISECONDS)
      .checkValue(_ > 0, "must be positive")
      .createWithDefaultString("100ms")
}
