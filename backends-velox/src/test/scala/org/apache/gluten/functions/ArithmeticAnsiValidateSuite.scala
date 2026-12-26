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
package org.apache.gluten.functions

import org.apache.gluten.config.{GlutenConfig, VeloxConfig}
import org.apache.gluten.exception.GlutenNativeException
import org.apache.gluten.execution.{ProjectExecTransformer, VeloxResizeBatchesExec}

import org.apache.spark.{SparkConf, SparkException, SparkThrowable}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.SparkVersionUtil

class ArithmeticAnsiValidateSuite extends FunctionsValidateSuite {

  disableFallbackCheck

  import testImplicits._

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key, "false")
      .set(SQLConf.ANSI_ENABLED.key, "true")
  }

  private val maxDecimal = "CAST(%s AS DECIMAL(38,0))".format("9" * 38)
  private val minDecimal = "CAST(-%s AS DECIMAL(38,0))".format("9" * 38)

  // Spark 4.0+ passes a user-facing Spark error from a task to the caller as it is, while earlier
  // versions wrap it in a SparkException, so look for the error in the cause chain.
  private def divideByZeroError(e: Throwable): ArithmeticException with SparkThrowable = {
    val sparkError = Iterator
      .iterate[Throwable](e)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case t: ArithmeticException with SparkThrowable => t }
    assert(sparkError.isDefined, e)
    assert(sparkError.get.getMessage.startsWith("[DIVIDE_BY_ZERO]"), e)
    assert(sparkError.get.getSqlState == "22012")
    sparkError.get
  }

  // Reads `columns` from a table and evaluates `expr` on them, so the arithmetic runs in Velox.
  // With ANSI mode on, the overflow throws Velox's `error`. With ANSI mode off, the result
  // matches Spark: NULL for decimals and a wrapped value for integers.
  private def checkOverflow(columns: String, expr: String, error: String): Unit = {
    withTempPath {
      path =>
        sql(s"SELECT $columns").write.parquet(path.getCanonicalPath)
        withTempView("overflow_tab") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("overflow_tab")
          val query = s"SELECT $expr FROM overflow_tab"
          withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
            val e = intercept[SparkException](sql(query).collect())
            assert(e.getMessage.contains(error), e.getMessage)
          }
          withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
            runQueryAndCompare(query) {
              checkGlutenPlan[ProjectExecTransformer]
            }
          }
        }
    }
  }

  test("add") {
    runQueryAndCompare("SELECT int_field1 + 100 FROM datatab WHERE int_field1 IS NOT NULL") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    checkOverflow("2147483647 AS a, 1 AS b", "a + b", "Arithmetic overflow")
  }

  test("subtract") {
    runQueryAndCompare("SELECT int_field1 - 50 FROM datatab WHERE int_field1 IS NOT NULL") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("multiply") {
    runQueryAndCompare("SELECT int_field1 * 2 FROM datatab WHERE int_field1 IS NOT NULL") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    checkOverflow("2147483647 AS a, 2 AS b", "a * b", "Arithmetic overflow")
  }

  test("divide") {
    runQueryAndCompare("SELECT int_field1 / 2 FROM datatab WHERE int_field1 IS NOT NULL") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Spark 3.4+ throws exception for division by zero in ANSI mode
    divideByZeroError(intercept[Exception](sql("SELECT 1 / 0").collect()))
  }

  test("divide by zero throws Spark DIVIDE_BY_ZERO error") {
    withTempPath {
      path =>
        sql("SELECT 1 AS a, 0 AS b").write.parquet(path.getCanonicalPath)
        withTempView("div_tab") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("div_tab")
          val df = sql("SELECT a / b FROM div_tab")
          checkGlutenPlan[ProjectExecTransformer](df)
          val sparkError = divideByZeroError(intercept[Exception](df.collect()))
          // The native error is kept as the cause.
          assert(sparkError.getCause.getMessage.contains("division by zero"))
        }
    }
  }

  test("divide by zero before a shuffle throws Spark DIVIDE_BY_ZERO error") {
    withTempPath {
      path =>
        sql("SELECT 1 AS a, 0 AS b").write.parquet(path.getCanonicalPath)
        withTempView("div_tab") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("div_tab")
          withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_INPUT.key -> "true") {
            val df = sql("SELECT a / b AS c FROM div_tab DISTRIBUTE BY c")
            // The batch resizer before the shuffle reads the divide's output through a nested
            // native iterator, which translates the error before it reaches the resizer.
            val resizers = df.queryExecution.executedPlan.collect {
              case r: VeloxResizeBatchesExec => r
            }
            assert(resizers.size == 1, df.queryExecution.executedPlan)
            assert(resizers.head.child.find(_.isInstanceOf[ProjectExecTransformer]).isDefined)
            val e = intercept[Exception](df.collect())
            if (SparkVersionUtil.gteSpark40) {
              assert(e.isInstanceOf[ArithmeticException with SparkThrowable], e)
            }
            val sparkError = divideByZeroError(e)
            assert(sparkError.getCause.isInstanceOf[GlutenNativeException], sparkError.getCause)
          }
        }
    }
  }

  test("div") {
    runQueryAndCompare("SELECT int_field1 div 2 FROM datatab WHERE int_field1 IS NOT NULL") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    intercept[SparkException] {
      sql("SELECT 1 div 0 ").collect()
    }
  }

  test("decimal add overflow") {
    // Normal decimal add should succeed and match Spark results
    runQueryAndCompare(
      "SELECT CAST(1.0 AS DECIMAL(10,2)) + CAST(2.0 AS DECIMAL(10,2))") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    // Overflow: max DECIMAL(38,0) + 1
    checkOverflow(
      s"$maxDecimal AS a, CAST(1 AS DECIMAL(38,0)) AS b",
      "a + b",
      "Decimal overflow in add")
  }

  test("decimal subtract overflow") {
    // Normal decimal subtract should succeed and match Spark results
    runQueryAndCompare(
      "SELECT CAST(5.0 AS DECIMAL(10,2)) - CAST(2.0 AS DECIMAL(10,2))") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    // Overflow: -max DECIMAL(38,0) - 1
    checkOverflow(
      s"$minDecimal AS a, CAST(1 AS DECIMAL(38,0)) AS b",
      "a - b",
      "Decimal overflow in subtract")
  }

  test("decimal try_add") {
    // Normal case should match Spark results
    runQueryAndCompare(
      "SELECT try_add(CAST(1.0 AS DECIMAL(10,2)), CAST(2.0 AS DECIMAL(10,2)))") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Overflow should return null
    runQueryAndCompare(
      "SELECT try_add(CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)), " +
        "CAST(1 AS DECIMAL(38,0)))") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("decimal try_subtract") {
    // Normal case should match Spark results
    runQueryAndCompare(
      "SELECT try_subtract(CAST(5.0 AS DECIMAL(10,2)), CAST(2.0 AS DECIMAL(10,2)))") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Overflow should return null
    runQueryAndCompare(
      "SELECT try_subtract(CAST(-99999999999999999999999999999999999999 AS DECIMAL(38,0)), " +
        "CAST(1 AS DECIMAL(38,0)))") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("decimal multiply overflow") {
    // Normal decimal multiply should succeed and match Spark results
    runQueryAndCompare(
      "SELECT CAST(2.0 AS DECIMAL(10,2)) * CAST(3.0 AS DECIMAL(10,2))") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    // Overflow: max DECIMAL(38,0) * 2
    checkOverflow(
      s"$maxDecimal AS a, CAST(2 AS DECIMAL(38,0)) AS b",
      "a * b",
      "Decimal overflow in multiply")
  }

  test("decimal try_multiply") {
    // Normal case should match Spark results
    runQueryAndCompare(
      "SELECT try_multiply(CAST(2.0 AS DECIMAL(10,2)), CAST(3.0 AS DECIMAL(10,2)))") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Overflow should return null
    runQueryAndCompare(
      "SELECT try_multiply(CAST(99999999999999999999999999999999999999 AS DECIMAL(38,0)), " +
        "CAST(2 AS DECIMAL(38,0)))") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("integral try_add, try_subtract and try_multiply") {
    // Only an overflow in the operation itself returns NULL. An error in an argument still throws,
    // as in Spark. Falling back to Spark would also throw, so check that the query runs on Velox.
    withTempPath {
      path =>
        sql("SELECT 2147483647 AS a, CAST(-2147483648 AS INT) AS b, 0 AS z").write
          .parquet(path.getCanonicalPath)
        withTempView("try_tab") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("try_tab")
          runQueryAndCompare(
            "SELECT try_add(a, 1), try_subtract(b, 1), try_multiply(a, 2) FROM try_tab") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          Seq("try_add", "try_subtract", "try_multiply").foreach {
            function =>
              val df = sql(s"SELECT $function(CAST(a / z AS INT), 1) FROM try_tab")
              checkGlutenPlan[ProjectExecTransformer](df)
              divideByZeroError(intercept[Exception](df.collect()))
          }
        }
    }
  }

  // failOnError=false must still return NULL, not throw, when the session is ANSI.
  testWithMinSparkVersion("try_make_timestamp_ltz", "4.0") {
    withTempPath {
      path =>
        Seq(
          (2024, 1, 15, 6, 30, Some(BigDecimal("45.678")), "America/Los_Angeles"),
          (2024, 13, 1, 0, 0, Some(BigDecimal("0")), "America/Los_Angeles"), // Invalid month.
          (2024, 1, 15, 6, 30, None, "America/Los_Angeles") // NULL argument.
        ).toDF("year", "month", "day", "hour", "min", "sec", "tz")
          // Forces scale 6; the BigDecimal encoder defaults to decimal(38,18).
          .selectExpr(
            "year",
            "month",
            "day",
            "hour",
            "min",
            "CAST(sec AS DECIMAL(18,6)) AS sec",
            "tz")
          .write
          .parquet(path.getCanonicalPath)
        withTempView("try_make_timestamp_ltz_tab") {
          spark.read
            .parquet(path.getCanonicalPath)
            .createOrReplaceTempView("try_make_timestamp_ltz_tab")

          // Avoids a false pass from one overload running in Spark under a native project.
          withSQLConf(GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "false") {
            // Explicit tz argument; session tz pinned to UTC for a deterministic result.
            for (ansiEnabled <- Seq("true", "false")) {
              withSQLConf(
                SQLConf.ANSI_ENABLED.key -> ansiEnabled,
                SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
                runQueryAndCompare(
                  "SELECT try_make_timestamp_ltz(year, month, day, hour, min, sec, tz)," +
                    " try_make_timestamp_ltz(year, month, day, hour, min, sec)" +
                    " FROM try_make_timestamp_ltz_tab") {
                  checkGlutenPlan[ProjectExecTransformer]
                }
              }
            }

            // No explicit timezone: the result follows the session timezone.
            for (sessionTz <- Seq("UTC", "America/Los_Angeles")) {
              withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> sessionTz) {
                runQueryAndCompare(
                  "SELECT try_make_timestamp_ltz(year, month, day, hour, min, sec)" +
                    " FROM try_make_timestamp_ltz_tab") {
                  checkGlutenPlan[ProjectExecTransformer]
                }
              }
            }
          }
        }
    }
  }

  // make_timestamp_ltz routes by failOnError, not by builder name, so ANSI on throws here too.
  test("make_timestamp_ltz follows failOnError, not the builder name") {
    withTempPath {
      path =>
        sql(
          "SELECT 2024 AS year, 13 AS month, 1 AS day, 0 AS hour, 0 AS min," +
            " CAST(0 AS DECIMAL(18,6)) AS sec").write.parquet(path.getCanonicalPath)
        withTempView("invalid_month_tab") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("invalid_month_tab")
          val query =
            "SELECT make_timestamp_ltz(year, month, day, hour, min, sec) FROM invalid_month_tab"
          // ANSI on (the suite default): throws Velox's own invalid-date error.
          val df = sql(query)
          checkGlutenPlan[ProjectExecTransformer](df)
          val e = intercept[SparkException](df.collect())
          assert(e.getMessage.contains("Date out of range"), e.getMessage)
          // ANSI off: returns NULL, matching vanilla Spark, and still runs natively.
          withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
            runQueryAndCompare(query) {
              checkGlutenPlan[ProjectExecTransformer]
            }
          }
        }
    }
  }

  test("decimal overflow with allowPrecisionLoss disabled") {
    // Uses checked_*_deny_precision_loss. A missing function would fail validation and fall back
    // to Spark, which also throws on overflow, so check that the query runs on Velox first.
    withSQLConf(SQLConf.DECIMAL_OPERATIONS_ALLOW_PREC_LOSS.key -> "false") {
      runQueryAndCompare(
        "SELECT CAST(1.5 AS DECIMAL(10,2)) + CAST(2.25 AS DECIMAL(10,2)), " +
          "CAST(1.5 AS DECIMAL(10,2)) - CAST(2.25 AS DECIMAL(10,2)), " +
          "CAST(1.5 AS DECIMAL(10,2)) * CAST(2.25 AS DECIMAL(10,2))") {
        checkGlutenPlan[ProjectExecTransformer]
      }

      val columns = s"$maxDecimal AS max, $minDecimal AS min, " +
        "CAST(1 AS DECIMAL(38,0)) AS one, CAST(2 AS DECIMAL(38,0)) AS two"
      checkOverflow(columns, "max + one", "Decimal overflow in add")
      checkOverflow(columns, "min - one", "Decimal overflow in subtract")
      checkOverflow(columns, "max * two", "Decimal overflow in multiply")
    }
  }
}
