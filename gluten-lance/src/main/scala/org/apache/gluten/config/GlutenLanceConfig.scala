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

class GlutenLanceConfig(conf: SQLConf) extends GlutenCoreConfig(conf) {
  import GlutenLanceConfig._

  def enableNativeRead: Boolean = getConf(ENABLE_NATIVE_READ)
  def enableNativeWrite: Boolean = getConf(ENABLE_NATIVE_WRITE)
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
}
