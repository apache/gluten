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
package org.apache.spark.sql.execution.benchmark.expression

import org.apache.gluten.columnarbatch.ColumnarBatches
import org.apache.gluten.execution.VeloxWholeStageTransformerSuite
import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators
import org.apache.gluten.utils.Arm

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DataType
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.task.TaskResources
import org.apache.spark.unsafe.types.UTF8String

import java.util.function.Consumer

import scala.collection.mutable.ArrayBuffer

/**
 * Qualifies every registered benchmark case outside timed execution.
 *
 * Each case must convert and pass native validation, and the Velox results must equal Spark's JVM
 * results over several batches, including a partial final batch. A case that stops being supported
 * natively fails here instead of being skipped.
 */
class ScalarExpressionCorrectnessSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "placeholder"
  override protected val fileFormat: String = "parquet"

  private val rows = 1000
  private val batchSize = 128

  Catalog.load().foreach {
    scenario =>
      test(s"JVM and native results match: ${scenario.id}") {
        val (expected, actual) = evaluate(scenario.sql, scenario.inputs)
        assert(actual.length == expected.length, s"${scenario.id}: row count")
        expected.indices.foreach {
          i =>
            assert(
              same(expected(i), actual(i)),
              s"${scenario.id}: row $i expected ${expected(i)} but native returned ${actual(i)}")
        }
      }
  }

  Seq(Seq.empty[String], Seq("--memoization")).foreach {
    flags =>
      test(s"repeated prepared evaluations match Spark (memoization=${flags.nonEmpty})") {
        val options = ExpressionBenchmark.parse(Seq("--cases", "rtrim/nulls") ++ flags)
        assert(options.memoization == flags.nonEmpty)
        withSQLConf(ExpressionBenchmark.sqlConf: _*) {
          TaskResources.runUnsafe {
            val plan = Data.compile(
              Catalog.parseInputs("s = string(length = 12, trailingSpaces = 3, nullPercent = 20)"))
            val prepared = ScalarExpression.prepare(spark, "rtrim(s)", plan.schema)
            val inputs = Data.materialize(plan, Data.Context(rows, 7L), batchSize)
            val expectedBatchSizes = Seq.fill(rows / batchSize)(batchSize) :+ (rows % batchSize)
            assert(inputs.batches.map(_.numRows()) == expectedBatchSizes)
            val expected = collectJvm(prepared, inputs.rows)
            Arm.withResource(
              NativeExpression.create(prepared.fresh(), prepared.attributes, options.memoization)) {
              native =>
                val dataType = prepared.expression.dataType
                val pairs = inputs.batches.map {
                  batch =>
                    Arm.withResource(native.prepare(batch)) {
                      handle =>
                        (
                          read(native.evaluate(handle), dataType),
                          read(native.evaluate(handle), dataType))
                    }
                }
                assert(pairs.flatMap(_._1) == expected)
                assert(pairs.flatMap(_._2) == expected)
            }
          }
        }
      }
  }

  test("generated JVM evaluator without a collector handles primitive and string results") {
    withSQLConf(ExpressionBenchmark.sqlConf: _*) {
      TaskResources.runUnsafe {
        val cases = Seq(
          "abs(n)" -> "n = int(nullPercent = 20)",
          "upper(s)" -> "s = string(length = 16, nullPercent = 20)")
        cases.foreach {
          case (sql, bindings) =>
            val plan = Data.compile(Catalog.parseInputs(bindings))
            val prepared = ScalarExpression.prepare(spark, sql, plan.schema)
            val evaluator = prepared.jvmEvaluator()
            Data.materializeRows(plan, Data.Context(rows = 32, seed = 1L)).foreach(evaluator.eval)
        }
      }
    }
  }

  test("non-scalar and nondeterministic expressions are rejected before evaluation") {
    val plan = Data.compile(Catalog.parseInputs("n = long()"))
    Seq(
      "sum(n)" -> "Not a scalar expression",
      "rand() + n" -> "Nondeterministic expressions are not supported",
      "explode(array(n))" -> "Expected one scalar projection",
      "row_number() over (order by n)" -> "Expected one scalar projection",
      "(select 1) + n" -> "Not a scalar expression"
    ).foreach {
      case (sql, message) =>
        val error =
          intercept[IllegalArgumentException](ScalarExpression.prepare(spark, sql, plan.schema))
        assert(error.getMessage.contains(message), s"$sql: ${error.getMessage}")
    }
  }

  test("inlines common expressions without changing the caller configuration") {
    val inlineKey = "spark.sql.alwaysInlineCommonExpr"
    withSQLConf((ExpressionBenchmark.sqlConf :+ (inlineKey -> "false")): _*) {
      val callerValue = SQLConf.get.getConfString(inlineKey, "false")
      val values = Seq[Any](-1L, 0L, 1L, null)
      val plan = Data
        .compile(Catalog.parseInputs("n = long(nullPercent = 25)"))
        .copy(row = (_, rowId) => InternalRow(values(rowId.toInt)))
      val cases = Seq(
        "nullif(n + 1, 0)" -> Seq[Any](null, 1L, 2L, null),
        "nullif(nullif(n + 1, 0), 2)" -> Seq[Any](null, 1L, null, null))

      TaskResources.runUnsafe {
        val inputs = Data.materialize(plan, Data.Context(values.size, 1L), values.size)
        cases.foreach {
          case (sql, expected) =>
            val prepared = ScalarExpression.prepare(spark, sql, plan.schema)
            assert(
              !prepared.expression.exists(
                e =>
                  e.nodeName == "With" || e.nodeName == "CommonExpressionRef"),
              s"Common expression remained in $sql")
            val collected = ArrayBuffer.empty[Any]
            val jvm = prepared.jvmEvaluator(Some(new Consumer[Any] {
              override def accept(value: Any): Unit = collected += value
            }))
            inputs.rows.foreach(jvm.eval)
            assert(collected.toSeq == expected, s"JVM result differs for $sql")
            val native = NativeExpression.create(prepared.fresh(), prepared.attributes)
            val actual =
              inputs.batches.flatMap {
                batch =>
                  Arm.withResource(native.prepare(batch)) {
                    preparedInput =>
                      read(native.evaluate(preparedInput), prepared.expression.dataType)
                  }
              }
            assert(actual == expected, s"Native result differs for $sql")
        }
      }

      assert(SQLConf.get.getConfString(inlineKey, "false") == callerValue)
    }
  }

  test("expressions without native support are rejected instead of being timed") {
    spark.udf.register("benchmark_plus_one", (value: Long) => value + 1)
    withSQLConf(ExpressionBenchmark.sqlConf: _*) {
      TaskResources.runUnsafe {
        val plan = Data.compile(Catalog.parseInputs("n = long()"))
        val prepared = ScalarExpression.prepare(spark, "benchmark_plus_one(n)", plan.schema)
        intercept[UnsupportedNativeExpression](
          NativeExpression.create(prepared.fresh(), prepared.attributes))
      }
    }
  }

  private def evaluate(sql: String, bindings: Seq[Catalog.Binding]): (Seq[Any], Seq[Any]) = {
    // withSQLConf returns Unit on some Spark versions, so capture the result.
    var result: (Seq[Any], Seq[Any]) = null
    withSQLConf(ExpressionBenchmark.sqlConf: _*) {
      TaskResources.runUnsafe {
        val plan = Data.compile(bindings)
        val prepared = ScalarExpression.prepare(spark, sql, plan.schema)
        val dataType = prepared.expression.dataType
        val inputs = Data.materialize(plan, Data.Context(rows, 1L), batchSize)
        assert(inputs.batches.size > 1 && rows % batchSize != 0, "Expected a partial final batch")
        val expected = collectJvm(prepared, inputs.rows)
        val native = NativeExpression.create(prepared.fresh(), prepared.attributes)
        val actual = inputs.batches.flatMap {
          batch =>
            Arm.withResource(native.prepare(batch)) {
              preparedInput => read(native.evaluate(preparedInput), dataType)
            }
        }
        result = (expected, actual)
      }
    }
    result
  }

  private def collectJvm(prepared: ScalarExpression, rows: Array[UnsafeRow]): Seq[Any] = {
    val expected = ArrayBuffer.empty[Any]
    val jvm = prepared.jvmEvaluator(Some(new Consumer[Any] {
      override def accept(value: Any): Unit = expected += copy(value)
    }))
    rows.foreach(jvm.eval)
    expected.toVector
  }

  /** Loads and releases one native result batch. */
  private def read(output: ColumnarBatch, dataType: DataType): Seq[Any] =
    Arm.withResource(output) {
      batch =>
        ColumnarBatches.load(ArrowBufferAllocators.contextInstance(), batch)
        assert(batch.numCols() == 1)
        (0 until batch.numRows()).map {
          i =>
            if (batch.column(0).isNullAt(i)) null
            else copy(batch.getRow(i).get(0, dataType))
        }
    }

  private def copy(value: Any): Any = value match {
    case s: UTF8String => s.clone()
    case b: Array[Byte] => b.clone()
    case other => other
  }

  private def same(expected: Any, actual: Any): Boolean = (expected, actual) match {
    case (e: Double, a: Double) => e.equals(a)
    case (e: Float, a: Float) => e.equals(a)
    case (e: Array[Byte], a: Array[Byte]) => java.util.Arrays.equals(e, a)
    case _ => expected == actual
  }
}
