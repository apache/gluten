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
package org.apache.gluten.execution.python

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.WholeStageTransformerSuite

import org.apache.spark.SparkConf
import org.apache.spark.sql.{IntegratedUDFTestUtils, Row}
import org.apache.spark.sql.execution.python.BatchEvalPythonExecTransformer
import org.apache.spark.sql.functions.concat

/**
 * Verifies that plain (non-vectorized) Spark Python UDFs are evaluated natively through the Velox
 * PythonCall operator (a [[BatchEvalPythonExecTransformer]]) rather than falling back to vanilla
 * Spark. Requires a Python interpreter with pyarrow, and a Velox build with
 * VELOX_ENABLE_PYTHON_CALL. Skipped when the test Python environment is unavailable.
 */
class NativeBatchEvalPythonExecSuite extends WholeStageTransformerSuite {

  import IntegratedUDFTestUtils._

  import scala.sys.process._

  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  // The Velox environment resolver needs an absolute interpreter path for a Python the worker
  // supports: 3.10+ (it uses PEP 604 "X | None" annotations) with pyarrow importable. Resolve
  // IntegratedUDFTestUtils.pythonExec (which may be a bare command) through PATH; None when the
  // interpreter is unavailable or unsuitable, in which case the native tests are skipped.
  private lazy val nativePythonInterpreter: Option[String] = {
    def run(cmd: Seq[String]): Option[String] =
      try {
        val out = new StringBuilder
        if ((cmd ! ProcessLogger(out ++= _, _ => ())) == 0) Some(out.toString.trim) else None
      } catch { case _: Throwable => None }
    val absolute =
      if (new java.io.File(pythonExec).isAbsolute) Some(pythonExec)
      else run(Seq("bash", "-c", s"command -v $pythonExec"))
    // The Velox worker needs Python 3.10+ (it uses PEP 604 "X | None" annotations) with pyarrow.
    val probe = "import sys, pyarrow; sys.exit(0 if sys.version_info[:2] >= (3, 10) else 1)"
    absolute.filter(p => run(Seq(p, "-c", probe)).isDefined)
  }

  override def sparkConf: SparkConf = {
    val conf = super.sparkConf
      .set("spark.sql.shuffle.partitions", "1")
      .set("spark.default.parallelism", "1")
      .set("spark.executor.cores", "1")
      .set(GlutenConfig.NATIVE_PYTHON_UDF_ENABLED.key, "true")
      // Gluten does not offload Python UDFs under ANSI mode, which Spark 4.x enables by default.
      .set("spark.sql.ansi.enabled", "false")
    // Set the environment session-wide, not per test via withSQLConf: the native node's
    // validation runs during AQE query-stage planning on a thread that does not see a
    // withSQLConf override, whereas a session conf is visible everywhere.
    nativePythonInterpreter match {
      case Some(interpreter) =>
        conf
          .set(GlutenConfig.NATIVE_PYTHON_UDF_ENVIRONMENT_URI.key, s"file://$interpreter")
          .set(GlutenConfig.NATIVE_PYTHON_UDF_PYTHON_VERSION.key, pythonVer)
      case None =>
        conf
    }
  }

  private def withPythonEnv(f: => Unit): Unit = {
    assume(
      nativePythonInterpreter.isDefined,
      "A Python interpreter with pyarrow is required for native Python UDF tests")
    f
  }

  testWithMaxSparkVersion("plain Python UDF offloads to the native PythonCall path", "3.5") {
    withPythonEnv {
      val pyUDF = TestPythonUDF(name = "dummyPythonUDF")
      val base = spark.range(0, 10, 1, 1).selectExpr("cast(id as string) as a")
      val df = base.select(pyUDF(base("a")).as("b"))

      // The UDF node is offloaded natively, not left as a vanilla BatchEvalPythonExec.
      val transformers = df.queryExecution.executedPlan.collect {
        case t: BatchEvalPythonExecTransformer => t
      }
      assert(transformers.nonEmpty, "Expected a native BatchEvalPythonExecTransformer in the plan")

      // The UDF (str identity) returns its input unchanged.
      checkAnswer(df, (0 until 10).map(i => Row(i.toString)))
    }
  }

  testWithMaxSparkVersion(
    "plain Python UDF with a non-column argument is pre-projected then offloaded",
    "3.5") {
    withPythonEnv {
      val pyUDF = TestPythonUDF(name = "dummyPythonUDF")
      val base = spark
        .range(0, 10, 1, 1)
        .selectExpr("cast(id as string) as a", "cast(id + 1 as string) as c")
      // Argument concat(a, c) is a non-trivial expression, pulled into a pre-project so the
      // native call reads a plain column.
      val df = base.select(pyUDF(concat(base("a"), base("c"))).as("b"))

      val transformers = df.queryExecution.executedPlan.collect {
        case t: BatchEvalPythonExecTransformer => t
      }
      assert(transformers.nonEmpty, "Expected a native BatchEvalPythonExecTransformer in the plan")
      checkAnswer(df, (0 until 10).map(i => Row(s"$i${i + 1}")))
    }
  }

  test("plain Python UDF falls back to vanilla Spark when the native path is disabled") {
    assume(shouldTestPythonUDFs, "A test Python environment is required")
    withSQLConf(GlutenConfig.NATIVE_PYTHON_UDF_ENABLED.key -> "false") {
      val pyUDF = TestPythonUDF(name = "dummyPythonUDF")
      val base = spark.range(0, 5, 1, 1).selectExpr("cast(id as string) as a")
      val df = base.select(pyUDF(base("a")).as("b"))
      val transformers = df.queryExecution.executedPlan.collect {
        case t: BatchEvalPythonExecTransformer => t
      }
      assert(transformers.isEmpty, "Expected fallback when the native path is disabled")
      checkAnswer(df, (0 until 5).map(i => Row(i.toString)))
    }
  }
}
