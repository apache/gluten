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

import org.apache.gluten.config.VeloxConfig

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.ExtendedMode
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.expression.RPCFunctionResolver
import org.apache.spark.sql.internal.SQLConf

/** End-to-end tests of RPC functions in Spark SQL, with Velox's demo RPC functions. */
class VeloxRpcFunctionSuite extends VeloxRpcSuiteBase {
  test("the demo plugin's functions are registered from the native registry") {
    val names = RPCFunctionResolver.names.toSet
    assert(Set("demo_rpc", "demo_batch_rpc", "demo_failing_batch_rpc").subsetOf(names))
    assert(spark.catalog.functionExists("demo_rpc"))
  }

  test("projection and filter: demo_rpc(concat(a, b)) ... WHERE demo_rpc(c) = 'demo: x'") {
    val df = checkRpc(
      "SELECT k, demo_rpc(concat(a, b)) FROM t WHERE demo_rpc(c) = 'demo: x'",
      Seq(0, 2, 4, 6).map(i => Row(i, demo(s"a${i}b$i"))),
      numCalls = 2)
    assert(requestCount(df) > 0)
    val explain = df.queryExecution.explainString(ExtendedMode)
    assert(explain.contains("RPCEvalExecTransformer"))
  }

  test("nested calls: upper(demo_rpc(...)) and demo_rpc(demo_rpc(a))") {
    checkRpc(
      "SELECT k, upper(demo_rpc(concat(a, b))), demo_rpc(demo_rpc(a)) FROM t",
      (0 until 8).map(i => Row(i, demo(s"a${i}b$i").toUpperCase, demo(demo(s"a$i")))),
      numCalls = 3
    )
  }

  test("two equal calls in one SELECT stay two calls") {
    checkRpc(
      "SELECT k, demo_rpc(a), demo_rpc(a) FROM t",
      (0 until 8).map(i => Row(i, demo(s"a$i"), demo(s"a$i"))),
      numCalls = 2)
  }

  test("a call in a Scala UDF's primitive argument is sent once") {
    // Spark reads a primitive UDF argument twice, for its null check and for the call.
    spark.udf.register("inc", (n: Int) => n + 1)
    val df = checkRpc(
      "SELECT k, inc(length(demo_rpc(a))) FROM t",
      (0 until 8).map(i => Row(i, demo(s"a$i").length + 1)),
      numCalls = 1)
    assert(requestCount(df) == 8, df.queryExecution.executedPlan)
  }

  test("a literal argument") {
    checkRpc("SELECT k, demo_rpc('lit') FROM t", (0 until 8).map(Row(_, demo("lit"))), 1)
  }

  test("null input follows the function's null behaviour") {
    checkRpc(
      "SELECT k, demo_rpc(if(k = 3, null, a)) FROM t",
      (0 until 8).map(i => Row(i, if (i == 3) null else demo(s"a$i"))),
      numCalls = 1)
  }

  test("AVG(length(demo_rpc(a)))") {
    val expected = (0 until 8).map(i => demo(s"a$i").length).sum.toDouble / 8
    checkRpc("SELECT AVG(length(demo_rpc(a))) FROM t", Seq(Row(expected)), numCalls = 1)
  }

  test("SUM(CASE WHEN demo_rpc(c) = 'demo: x' THEN 1 ELSE 0 END)") {
    checkRpc(
      "SELECT SUM(CASE WHEN demo_rpc(c) = 'demo: x' THEN 1 ELSE 0 END) FROM t",
      Seq(Row(4L)),
      numCalls = 1)
  }

  test("GROUP BY demo_rpc(c)") {
    checkRpc(
      "SELECT demo_rpc(c), count(*) FROM t GROUP BY demo_rpc(c)",
      Row(demo("x"), 4L) +: Seq(1, 3, 5, 7).map(i => Row(demo(s"c$i"), 1L)),
      numCalls = 1)
  }

  test("inner join ON t.k = u.k AND demo_rpc(d) = 'demo: d3'") {
    checkRpc(
      "SELECT t.k, u.d FROM t JOIN u ON t.k = u.k AND demo_rpc(u.d) = 'demo: d3'",
      Seq(Row(3, "d3")),
      numCalls = 1)
  }

  test("cross join with an RPC conjunct in WHERE") {
    checkRpc(
      "SELECT t.k, u.k FROM t CROSS JOIN u " +
        "WHERE demo_rpc(concat(t.a, u.d)) = 'demo: a1d2'",
      Seq(Row(1, 2)),
      numCalls = 1)
  }

  test("an RPC call in a window function's argument") {
    checkRpc(
      "SELECT k, first_value(demo_rpc(a)) OVER (PARTITION BY k % 2 ORDER BY k) FROM t",
      (0 until 8).map(i => Row(i, demo(s"a${i % 2}"))),
      numCalls = 1)
  }

  test("an RPC call in a lambda body takes the scalar path when allowed") {
    val sql = "SELECT k, transform(array(a, b), x -> demo_rpc(x)) FROM t"
    withSQLConf(VeloxConfig.RPC_ALLOW_SCALAR_FALLBACK.key -> "true") {
      val df = spark.sql(sql)
      checkAnswer(df, (0 until 8).map(i => Row(i, Seq(demo(s"a$i"), demo(s"b$i")))))
      assert(rpcNodes(df).isEmpty)
      assert(plans(df).exists(_.isInstanceOf[ProjectExecTransformer]))
    }
  }

  test("an RPC call in a lambda body fails planning when the scalar path is not allowed") {
    withSQLConf(VeloxConfig.RPC_ALLOW_SCALAR_FALLBACK.key -> "false") {
      val e = intercept[Exception](
        spark.sql("SELECT transform(array(a), x -> demo_rpc(x)) FROM t").collect())
      assert(messages(e).exists(_.contains("RPC function demo_rpc in Project")), messages(e))
    }
  }

  test("an RPC call in a left join condition fails clearly") {
    val e = intercept[Exception](
      spark.sql("SELECT * FROM t LEFT JOIN u ON t.k = u.k AND demo_rpc(u.d) = 'x'").collect())
    assert(messages(e).exists(_.contains("LEFT OUTER join")), messages(e))
  }

  test("a Parquet table: native scan, then the RPC operator") {
    withTempPath {
      dir =>
        spark.table("t").write.parquet(dir.getCanonicalPath)
        spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("p")
        // Scan columns reach the RPC operator as lazy vectors, which a function must decode
        // (velox's demo_rpc does not), so the argument here is computed.
        val df = checkRpc(
          "SELECT k, demo_rpc(lower(a)) FROM p WHERE demo_rpc(concat(c, '')) = 'demo: x'",
          Seq(0, 2, 4, 6).map(i => Row(i, demo(s"a$i"))),
          numCalls = 2)
        assert(plans(df).exists(_.isInstanceOf[FileSourceScanExecTransformer]))
    }
  }

  test("a top-level LIMIT over an RPC filter keeps a native limit in the RPC operator's stage") {
    val df = spark.sql("SELECT k FROM t WHERE demo_rpc(c) = 'demo: x' LIMIT 2")
    assert(df.collect().length == 2)
    val plan = getExecutedPlan(df)
    val limits = plan.collect { case l: LimitExecTransformer => l }
    assert(limits.map(_.count) == Seq(2L), df.queryExecution.executedPlan)
    // In the same whole stage as the RPC operator.
    val stages = df.queryExecution.executedPlan.collect { case w: WholeStageTransformer => w }
    assert(
      stages.exists(
        w =>
          w.child.find(_.isInstanceOf[LimitExecTransformer]).isDefined &&
            w.child.find(_.isInstanceOf[RPCEvalExecTransformer]).isDefined),
      df.queryExecution.executedPlan
    )
    // Without an RPC operator in the stage, the plan is Gluten's usual one.
    val plain = spark.sql("SELECT k FROM t WHERE c = 'x' LIMIT 2")
    assert(plain.collect().length == 2)
    assert(getExecutedPlan(plain).collect { case l: LimitExecTransformer => l }.isEmpty)
  }

  test("the operator's other runtime stats are kept by name") {
    val df = spark.sql("SELECT k, demo_rpc(a) FROM t")
    assert(df.collect().length == 8)
    val stats = rpcNodes(df).head.runtimeStats.value
    assert(stats.getOrElse("rpcRttCount", 0L) > 0, stats)
    // The mapped counters are SQL metrics, not repeated here.
    assert(!stats.contains("rpcRequestsDispatched"), stats)
  }

  test("a global ORDER BY over an RPC result sends each call once") {
    Seq("true", "false").foreach {
      aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          val df = spark.sql("SELECT k, demo_rpc(a) AS r FROM t ORDER BY r")
          checkAnswer(df, (0 until 8).map(i => Row(i, demo(s"a$i"))))
          // 8 rows, 8 requests: the range exchange's sampling job reads the shuffled results.
          assert(requestCount(df) == 8, s"aqe=$aqe ${df.queryExecution.executedPlan}")
        }
    }
  }

  test("WHERE rpc(...) AND k < 2: the call is sent only the rows the other conjunct keeps") {
    val df = checkRpc(
      "SELECT k FROM t WHERE demo_rpc(c) = 'demo: x' AND k < 2",
      Seq(Row(0)),
      numCalls = 1)
    assert(requestCount(df) == 2, df.queryExecution.executedPlan)
  }

  test("a filter with an RPC call and a Scala UDF: the UDF takes the partial project") {
    spark.udf.register("plus_one", (i: Int) => i + 1)
    spark.udf.register("exclaim", (s: String) => s + "!")
    def partialProjects(df: DataFrame) =
      plans(df).collect { case p: ColumnarPartialProjectExec => p }
    withTempPath {
      dir =>
        spark.table("t").write.parquet(dir.getCanonicalPath)
        spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("p")
        // The UDF conjunct is pushed below the call, so the call is sent only the rows it keeps.
        val below = checkRpc(
          "SELECT k FROM p WHERE demo_rpc(concat(c, '')) = 'demo: x' AND plus_one(k) < 3",
          Seq(Row(0)),
          numCalls = 1)
        assert(requestCount(below) == 2, below.queryExecution.executedPlan)
        assert(
          rpcNodes(below).exists(_.exists(_.isInstanceOf[ColumnarPartialProjectExec])),
          below.queryExecution.executedPlan)
    }
    // The UDF reads the call's result, so it runs above the RPC operator.
    val above = checkRpc(
      "SELECT k FROM t WHERE exclaim(demo_rpc(c)) = 'demo: x!'",
      Seq(0, 2, 4, 6).map(Row(_)),
      numCalls = 1)
    assert(requestCount(above) == 8, above.queryExecution.executedPlan)
    assert(
      partialProjects(above).exists(_.exists(_.isInstanceOf[RPCEvalExecTransformer])),
      above.queryExecution.executedPlan)
  }

  test("a LIMIT over a projection with RPC calls sends only the rows the limit keeps") {
    val df = spark.sql("SELECT k, demo_rpc(a) FROM t LIMIT 3")
    assert(df.collect().length == 3)
    assert(requestCount(df) == 3, df.queryExecution.executedPlan)
    // Twice, through a nested call.
    val nested = spark.sql("SELECT upper(demo_rpc(demo_rpc(a))) FROM t LIMIT 2")
    assert(nested.collect().length == 2)
    assert(requestCount(nested) == 4, nested.queryExecution.executedPlan)
  }

  test("an RPC call in a correlated EXISTS subquery fails clearly") {
    val e = intercept[Exception](
      spark
        .sql(
          "SELECT k FROM t WHERE EXISTS (SELECT 1 FROM u WHERE demo_rpc(concat(t.a, u.d)) = 'x')")
        .collect())
    assert(messages(e).exists(_.contains("correlated subquery")), messages(e))
  }

  test("PER_ROW and BATCH with batch sizes 0 and 16 return the same rows") {
    // demo_rpc serves only PER_ROW and demo_batch_rpc only BATCH; they differ in the reply prefix.
    def run(function: String, mode: String, size: Int): Seq[Row] = {
      var rows: Seq[Row] = Nil
      withSQLConf(
        VeloxConfig.RPC_STREAMING_MODE.key -> mode,
        VeloxConfig.RPC_DISPATCH_BATCH_SIZE.key -> size.toString) {
        val df = spark.sql(
          s"SELECT k, $function(concat(a, b)) AS r FROM t WHERE $function(c) LIKE '%: x'")
        rows = df.collect().toSeq
        assert(rpcNodes(df).size == 2)
        assert(requestCount(df) > 0, s"$mode/$size")
      }
      rows.map(r => Row(r.getInt(0), r.getString(1).replaceFirst("^.*: ", ""))).sortBy(_.getInt(0))
    }
    val perRow = run("demo_rpc", "PER_ROW", 0)
    assert(perRow == Seq(0, 2, 4, 6).map(i => Row(i, s"a${i}b$i")))
    assert(run("demo_batch_rpc", "BATCH", 0) == perRow)
    assert(run("demo_batch_rpc", "BATCH", 16) == perRow)
    assert(run("demo_batch_rpc", "BATCH", 1) == perRow)
  }

  test("a function without a batch implementation fails in BATCH mode with its error") {
    withSQLConf(VeloxConfig.RPC_STREAMING_MODE.key -> "BATCH") {
      val e = intercept[Exception](spark.sql("SELECT demo_rpc(a) FROM t").collect())
      assert(messages(e).exists(_.contains("accumulateBatch() not implemented")), messages(e))
    }
  }

  test("a wrong argument type fails native validation, and the guard names the function") {
    val e = intercept[Exception](spark.sql("SELECT demo_rpc(k) FROM t").collect())
    assert(messages(e).exists(_.contains("RPC function demo_rpc")), messages(e))
  }

  test("a wrong number of arguments fails analysis") {
    val e = intercept[Exception](spark.sql("SELECT demo_rpc(a, b) FROM t").collect())
    assert(messages(e).exists(_.contains("takes no 2 arguments")), messages(e))
  }

  test("AQE on: the plan keeps its RPC nodes after re-optimization") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true") {
      val df = spark.sql(
        "SELECT demo_rpc(c), count(*) FROM t JOIN u ON t.k = u.k " +
          "WHERE demo_rpc(u.d) <> 'demo: d0' GROUP BY demo_rpc(c)")
      checkAnswer(
        df,
        Seq(Row(demo("x"), 3L)) ++ Seq(1, 3, 5, 7).map(i => Row(demo(s"c$i"), 1L)))
      val nodes = rpcNodes(df)
      assert(nodes.size == 2, df.queryExecution.executedPlan)
      assert(!plans(df).exists(_.isInstanceOf[RPCEvalExec]))
      assert(df.queryExecution.executedPlan.isInstanceOf[AdaptiveSparkPlanExec])
      assert(df.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec].isFinalPlan)
    }
  }

  test("with spark.gluten.enabled=false, an RPC call fails clearly") {
    withSQLConf("spark.gluten.enabled" -> "false") {
      val e = intercept[Exception](spark.sql("SELECT demo_rpc(a) FROM t").collect())
      assert(messages(e).exists(_.contains("Gluten is disabled")), messages(e))
    }
  }

}
