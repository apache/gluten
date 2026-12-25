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
package org.apache.spark.sql.expression

import org.apache.gluten.backendsapi.velox.VeloxBackendSettings

import org.apache.spark.SparkConf

/**
 * Resolves the RPC function libraries in `rpcLibraryPaths` (or `driver.rpcLibraryPaths` on the
 * driver) to local paths, the same way as UDF libraries, for the native loader.
 */
object RpcLibraryResolver {
  def resolveRpcConf(sparkConf: SparkConf, isDriver: Boolean): Unit = {
    NativeLibraryResolver.resolveConf(
      sparkConf,
      isDriver,
      VeloxBackendSettings.GLUTEN_VELOX_RPC_LIB_PATHS,
      VeloxBackendSettings.GLUTEN_VELOX_DRIVER_RPC_LIB_PATHS,
      VeloxBackendSettings.GLUTEN_VELOX_INTERNAL_RPC_LIB_PATHS
    )
  }
}
