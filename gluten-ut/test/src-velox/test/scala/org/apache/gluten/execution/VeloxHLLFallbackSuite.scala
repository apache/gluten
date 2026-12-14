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

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.expression.HLLNormalizeFloatingPoint
import org.apache.gluten.expression.aggregate.VeloxHLLAdapter
import org.apache.gluten.extension.columnar.validator.FallbackInjects

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Final, Partial}
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.internal.SQLConf

class VeloxHLLFallbackSuite extends WholeStageTransformerSuite {
  override protected val resourcePath: String = null
  override protected val fileFormat: String = null

  private def withInput(rows: Long)(f: => Unit): Unit = {
    val valueCount = if (rows <= 128) 16 else 2048
    withTempPath {
      path =>
        withTempView("hll_input") {
          spark.range(0, rows, 1, 4)
            .selectExpr(
              "id % 4 AS k",
              s"CASE WHEN id % 8 = 0 THEN NULL ELSE id % $valueCount - 1024 END AS a",
              "cast(id % 13 as int) AS z")
            .write.parquet(path.getCanonicalPath)
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("hll_input")
          f
        }
    }
  }

  private def hllAggregates(df: DataFrame): Seq[BaseAggregateExec] =
    getExecutedPlan(df).collect {
      case aggregate: BaseAggregateExec
          if aggregate.aggregateExpressions.exists(
            _.aggregateFunction.isInstanceOf[VeloxHLLAdapter]) =>
        aggregate
    }

  private def checkMixed(df: DataFrame): Unit = {
    val aggregates = hllAggregates(df)
    assert(aggregates.exists(_.isInstanceOf[HashAggregateExecTransformer]), df.queryExecution)
    assert(aggregates.exists(!_.isInstanceOf[HashAggregateExecTransformer]), df.queryExecution)
  }

  Seq(false, true).foreach {
    aqe =>
      test(s"Velox HLL buffers reach Spark with an unsupported DISTINCT aggregate, AQE=$aqe") {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          SQLConf.ANSI_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
          withInput(128) {
            // Histogram centroids depend on input order. Compare the sum of the bin counts.
            val query = """
                          |SELECT k, approx_count_distinct(a),
                          |  aggregate(histogram_numeric(DISTINCT z, 3), 0D, (acc, e) -> acc + e.y)
                          |FROM hll_input GROUP BY k
                          |""".stripMargin
            checkMixed(runAndCompare(query))
          }
        }
      }
  }

  test("Dense HLL buffers agree when either the partial or final aggregate falls back") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      withInput(8192) {
        val query = """
                      |SELECT k,
                      |  approx_count_distinct(cast(a % 128 AS tinyint)),
                      |  approx_count_distinct(cast(a AS smallint)),
                      |  approx_count_distinct(cast(a AS int)),
                      |  approx_count_distinct(a),
                      |  approx_count_distinct(cast(a AS float)),
                      |  approx_count_distinct(cast(a AS double)),
                      |  approx_count_distinct(cast(a AS string)),
                      |  approx_count_distinct(encode(cast(a AS string), 'UTF-8')),
                      |  approx_count_distinct(cast(a AS decimal(12, 2))),
                      |  approx_count_distinct(cast(a AS decimal(30, 2))),
                      |  approx_count_distinct(date_add(DATE '1969-01-01', cast(a AS int))),
                      |  approx_count_distinct(timestamp_micros(a))
                      |FROM hll_input GROUP BY k
                      |""".stripMargin
        val native = spark.sql(query)
        val expected = native.collect().toSeq
        val aggregates = hllAggregates(native)
        assert(aggregates.size == 2, native.queryExecution)
        assert(
          aggregates.forall(_.isInstanceOf[HashAggregateExecTransformer]),
          native.queryExecution)

        for (mode <- Seq(Partial, Final)) {
          FallbackInjects.fallbackOn {
            case aggregate: BaseAggregateExec =>
              aggregate.aggregateExpressions.exists(_.mode == mode)
          } {
            val mixed = spark.sql(query)
            checkAnswer(mixed, expected)
            checkMixed(mixed)
          }
        }
      }
    }
  }

  test("HLL buffers remain readable after whole-stage fallback") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.ANSI_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      GlutenConfig.COLUMNAR_WHOLESTAGE_FALLBACK_THRESHOLD.key -> "0"
    ) {
      withInput(128) {
        val query = "SELECT k, approx_count_distinct(a) FROM hll_input GROUP BY k"
        checkMixed(runAndCompare(query))
      }
    }
  }

  test("HLL keeps microseconds and normalizes floating-point values in both engines") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "false") {
      // The optimizer cannot fold these inputs. z is -0.0 or 0.0, and nan is NaN with or without
      // the sign bit set.
      val query =
        """
          |SELECT approx_count_distinct(timestamp_micros(id - 8)),
          |  approx_count_distinct(z),
          |  approx_count_distinct(CAST(z AS FLOAT)),
          |  approx_count_distinct(nan),
          |  approx_count_distinct(CAST(nan AS FLOAT))
          |FROM (
          |  SELECT id, CAST(id % 2 - 1 AS DOUBLE) * 0.0D AS z,
          |    IF(id % 2 = 0, n, -n) AS nan
          |  FROM (SELECT id, CAST(IF(id >= 0, 'NaN', '0') AS DOUBLE) AS n FROM range(16)))
          |""".stripMargin
      Seq(-1, 0).foreach {
        threshold =>
          withSQLConf(GlutenConfig.COLUMNAR_QUERY_FALLBACK_THRESHOLD.key -> threshold.toString) {
            val result = spark.sql(query)
            checkAnswer(result, Row(16L, 1L, 1L, 1L, 1L))
            val aggregates = hllAggregates(result)
            assert(aggregates.nonEmpty, result.queryExecution)
            assert(
              aggregates.forall(_.isInstanceOf[HashAggregateExecTransformer] == (threshold < 0)),
              result.queryExecution)
            val nativeNormalization = getExecutedPlan(result).exists {
              case p: ProjectExecTransformer =>
                p.projectList.exists(_.exists(_.isInstanceOf[HLLNormalizeFloatingPoint]))
              case _ => false
            }
            assert(nativeNormalization == (threshold < 0), result.queryExecution)
          }
      }
    }
  }
}
