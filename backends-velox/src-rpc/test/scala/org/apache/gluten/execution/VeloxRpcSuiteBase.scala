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

import org.apache.gluten.backendsapi.velox.VeloxBackendSettings

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, GlutenQueryTest, Row, SparkSession}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf

import java.io.File

/**
 * Shared set-up of the RPC function suites, with Velox's demo RPC functions (`demo_rpc`,
 * `demo_batch_rpc`: `varchar -> varchar`, returning `demo: <arg>` and `Batch response for: <arg>`).
 * The test plugin also registers `demo_rpc` as a native scalar function, for the scalar path.
 *
 * Needs `-Dvelox.rpc.lib.path=<cpp/build>/velox/tests/librpc_demo_plugin.so`, and a JVM of its own
 * (the native backend starts once per process).
 */
abstract class VeloxRpcSuiteBase extends GlutenQueryTest with SQLHelper {
  private var _spark: SparkSession = _

  override protected def spark: SparkSession = _spark

  protected lazy val pluginPath: String =
    sys.props.getOrElse(
      "velox.rpc.lib.path",
      throw new IllegalArgumentException(
        "Set -Dvelox.rpc.lib.path=/path/to/cpp/build/velox/tests/librpc_demo_plugin.so"))

  protected def sparkConf: SparkConf =
    new SparkConf()
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.default.parallelism", "2")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "1024MB")
      .set("spark.ui.enabled", "false")
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set(SQLConf.SHUFFLE_PARTITIONS.key, "2")
      // Under ANSI mode Gluten runs the whole plan in vanilla Spark, where an RPC call cannot run
      // (Spark 4 turns it on by default). VeloxRpcAnsiSuite covers ANSI mode.
      .set(SQLConf.ANSI_ENABLED.key, "false")
      .set(VeloxBackendSettings.GLUTEN_VELOX_RPC_LIB_PATHS, new File(pluginPath).toURI.toString)

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    _spark = SparkSession.builder().master("local[2]").config(sparkConf).getOrCreate()
    _spark.sparkContext.setLogLevel("warn")
    spark
      .range(0, 8)
      .selectExpr(
        "cast(id as int) as k",
        "concat('a', id) as a",
        "concat('b', id) as b",
        "if(id % 2 = 0, 'x', concat('c', id)) as c")
      .createOrReplaceTempView("t")
    spark
      .range(0, 8)
      .selectExpr("cast(id as int) as k", "concat('d', id) as d")
      .createOrReplaceTempView("u")
  }

  override def afterAll(): Unit = {
    try {
      super.afterAll()
    } finally {
      if (_spark != null) {
        _spark.stop()
        _spark = null
      }
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  protected def demo(s: String): String = s"demo: $s"

  /** Every executed plan node, through AQE query stages and inside whole stages. */
  protected def plans(df: DataFrame): Seq[SparkPlan] =
    getExecutedPlan(df)

  protected def rpcNodes(df: DataFrame): Seq[RPCEvalExecTransformer] =
    plans(df).collect { case r: RPCEvalExecTransformer => r }

  /** Runs `sql`, checks it against `expected` (any order), and returns the RPC nodes. */
  protected def checkRpc(sql: String, expected: Seq[Row], numCalls: Int): DataFrame = {
    val df = spark.sql(sql)
    checkAnswer(df, expected)
    assert(rpcNodes(df).size == numCalls, df.queryExecution.executedPlan)
    assert(!plans(df).exists(_.isInstanceOf[RPCEvalExec]))
    df
  }

  protected def requestCount(df: DataFrame): Long =
    rpcNodes(df).map(_.metrics("rpcRequestsDispatched").value).sum

  protected def messages(e: Throwable): Seq[String] =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).map(String.valueOf(_)).toSeq
}
