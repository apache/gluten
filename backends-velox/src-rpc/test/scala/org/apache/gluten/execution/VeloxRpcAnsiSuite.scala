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
package org.apache.gluten.execution

import org.apache.gluten.config.{GlutenConfig, GlutenCoreConfig}
import org.apache.gluten.exception.GlutenException

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.internal.SQLConf

/**
 * RPC calls under ANSI mode. With `spark.gluten.sql.ansiFallback.enabled` true (the default), the
 * whole plan falls back to vanilla Spark, where an RPC call cannot run; with it false, the call
 * runs natively and the rest of the query keeps ANSI semantics.
 */
class VeloxRpcAnsiSuite extends VeloxRpcSuiteBase {
  // Overflows an INT for k >= 3.
  private val overflowingCast = "CAST(CAST(k AS BIGINT) * 1000000000 AS INT)"

  test("with ANSI fallback on, an RPC call fails and the error names both settings") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key -> "true") {
      val e = intercept[GlutenException](spark.sql("SELECT k, demo_rpc(a) FROM t").collect())
      val message = e.getMessage
      assert(message.contains("RPC function demo_rpc could not be offloaded"), message)
      assert(message.contains("does not support ansi mode"), message)
      assert(message.contains(s"${GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key}=false"), message)
      assert(message.contains(s"${SQLConf.ANSI_ENABLED.key}=false"), message)
    }
  }

  test("with ANSI fallback off, the call runs natively and an ANSI error is still raised") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
    ) {
      checkRpc(
        s"SELECT k, demo_rpc(a), $overflowingCast FROM t WHERE k < 3",
        (0 until 3).map(i => Row(i, demo(s"a$i"), i * 1000000000)),
        numCalls = 1)

      val df = spark.sql(s"SELECT k, demo_rpc(a), $overflowingCast FROM t")
      assert(rpcNodes(df).size == 1, df.queryExecution.executedPlan)
      assert(!plans(df).exists(_.isInstanceOf[RPCEvalExec]), df.queryExecution.executedPlan)
      // The cast runs natively too, so the error below is Velox's.
      assert(!plans(df).exists(_.isInstanceOf[ProjectExec]), df.queryExecution.executedPlan)
      val native = intercept[Exception](df.collect())

      var vanilla: Exception = null
      withSQLConf(GlutenCoreConfig.GLUTEN_ENABLED.key -> "false") {
        vanilla = intercept[Exception](spark.sql(s"SELECT k, $overflowingCast FROM t").collect())
      }
      // Velox words the error differently from Spark: both name the overflow.
      Seq(native, vanilla).foreach {
        e => assert(messages(e).exists(_.toLowerCase.contains("overflow")), messages(e))
      }
    }
  }
}
