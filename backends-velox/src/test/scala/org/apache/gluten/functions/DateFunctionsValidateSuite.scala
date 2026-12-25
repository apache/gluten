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

import org.apache.gluten.execution.{BatchScanExecTransformer, FilterExecTransformer, ProjectExecTransformer}

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.Decimal

import java.sql.Timestamp
import java.time.{Instant, LocalDateTime}

class DateFunctionsValidateSuite extends FunctionsValidateSuite {
  disableFallbackCheck

  import testImplicits._

  test("a time-zone-aware expression falls back when its time zone differs from the session's") {
    withTempPath {
      path =>
        spark
          .sql("SELECT TIMESTAMP '2024-01-01 08:30:00 UTC' AS ts")
          .write
          .parquet(path.getCanonicalPath)
        var df: DataFrame = null
        // Analyzing the query sets the session time zone on hour().
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          df = spark.read.parquet(path.getCanonicalPath).selectExpr("hour(ts)")
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo") {
          checkAnswer(df, Row(0))
          assert(collect(df.queryExecution.executedPlan) {
            case p: ProjectExecTransformer => p
          }.isEmpty)
        }
    }
  }

  test("unix_timestamp of a timestamp runs natively after a session time zone change") {
    withTempPath {
      path =>
        spark
          .sql("SELECT TIMESTAMP '2024-01-01 08:30:00 UTC' AS ts")
          .write
          .parquet(path.getCanonicalPath)
        // Converting a timestamp to seconds doesn't use the time zone.
        var df: DataFrame = null
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          df = spark.read.parquet(path.getCanonicalPath).selectExpr("unix_timestamp(ts)")
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo") {
          checkAnswer(df, Row(1704097800L))
          assert(collect(df.queryExecution.executedPlan) {
            case p: ProjectExecTransformer => p
          }.nonEmpty)
        }
        // A plan validated in one time zone also runs in another.
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          df = spark.read.parquet(path.getCanonicalPath).selectExpr("unix_timestamp(ts)")
          assert(collect(df.queryExecution.executedPlan) {
            case p: ProjectExecTransformer => p
          }.nonEmpty)
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo") {
          checkAnswer(df, Row(1704097800L))
        }
    }
  }

  test("hour of a timestamp_ntz runs natively after a session time zone change") {
    withTempPath {
      path =>
        spark
          .sql("SELECT TIMESTAMP_NTZ '2024-01-01 08:30:00' AS ts")
          .write
          .parquet(path.getCanonicalPath)
        // A timestamp_ntz is evaluated in UTC, whatever the time zone of the expression.
        var df: DataFrame = null
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          df = spark.read.parquet(path.getCanonicalPath).selectExpr("hour(ts)")
          assert(collect(df.queryExecution.executedPlan) {
            case p: ProjectExecTransformer => p
          }.nonEmpty)
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo") {
          checkAnswer(df, Row(8))
        }
    }
  }

  test("expressions that don't use their time zone run natively after a session time zone change") {
    withTempPath {
      path =>
        spark
          .sql("SELECT TIMESTAMP '2024-03-10 09:30:00.123456 UTC' AS ts, 2024 AS y, 8 AS h, " +
            "1 AS a, 3 AS b")
          .write
          .parquet(path.getCanonicalPath)
        var df: DataFrame = null
        var dfDay: DataFrame = null
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo") {
          df = spark.read
            .parquet(path.getCanonicalPath)
            .selectExpr(
              "sequence(a, b)",
              "make_timestamp(y, 1, 1, h, 30, 0, 'UTC')",
              "make_timestamp_ntz(y, 1, 1, h, 30, 0)",
              "timestampadd(HOUR, 1, ts)",
              "date_trunc('SECOND', ts)"
            )
          dfDay = spark.read.parquet(path.getCanonicalPath).selectExpr("date_trunc('DAY', ts)")
        }
        // Los Angeles moves its clocks forward at 10:00 UTC on 2024-03-10.
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          checkAnswer(
            df,
            Row(
              Seq(1, 2, 3),
              Timestamp.from(Instant.parse("2024-01-01T08:30:00Z")),
              LocalDateTime.of(2024, 1, 1, 8, 30),
              Timestamp.from(Instant.parse("2024-03-10T10:30:00.123456Z")),
              Timestamp.from(Instant.parse("2024-03-10T09:30:00Z"))
            )
          )
          assert(collect(df.queryExecution.executedPlan) {
            case p: ProjectExecTransformer => p
          }.nonEmpty)
          // Truncation to a day uses the time zone of the expression.
          checkAnswer(dfDay, Row(Timestamp.from(Instant.parse("2024-03-09T15:00:00Z"))))
          assert(collect(dfDay.queryExecution.executedPlan) {
            case p: ProjectExecTransformer => p
          }.isEmpty)
        }
    }
  }

  test("filter on a time-zone-aware expression after a session time zone change") {
    withTempPath {
      path =>
        spark
          .sql("SELECT TIMESTAMP '2024-01-01 08:30:00 UTC' AS ts")
          .write
          .parquet(path.getCanonicalPath)
        var df: DataFrame = null
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          df = spark.read.parquet(path.getCanonicalPath).where("hour(ts) = 0").selectExpr("1")
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo") {
          checkAnswer(df, Row(1))
        }
    }
  }

  test("a plan validated in another session time zone fails instead of returning wrong results") {
    withTempPath {
      path =>
        spark
          .sql("SELECT TIMESTAMP '2024-01-01 08:30:00 UTC' AS ts")
          .write
          .parquet(path.getCanonicalPath)
        var df: DataFrame = null
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          df = spark.read.parquet(path.getCanonicalPath).selectExpr("hour(ts)")
          assert(collect(df.queryExecution.executedPlan) {
            case p: ProjectExecTransformer => p
          }.nonEmpty)
        }
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo") {
          val e = intercept[Exception](df.collect())
          assert(
            Iterator
              .iterate[Throwable](e)(_.getCause)
              .takeWhile(_ != null)
              .exists(t => Option(t.getMessage).exists(_.contains("different from session"))))
        }
    }
  }

  test("date_add") {
    withTempPath {
      path =>
        Seq(
          (java.sql.Date.valueOf("2022-03-11"), 1: Integer),
          (java.sql.Date.valueOf("2022-03-12"), 2: Integer),
          (java.sql.Date.valueOf("2022-03-13"), 3: Integer),
          (java.sql.Date.valueOf("2022-03-14"), 4: Integer),
          (java.sql.Date.valueOf("2022-03-15"), 5: Integer),
          (java.sql.Date.valueOf("2022-03-16"), 6: Integer)
        )
          .toDF("a", "b")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")

        runQueryAndCompare("SELECT date_add(a, b) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("date_diff") {
    withTempPath {
      path =>
        Seq(
          (java.sql.Date.valueOf("2022-03-11"), java.sql.Date.valueOf("2022-02-11")),
          (java.sql.Date.valueOf("2022-03-12"), java.sql.Date.valueOf("2022-01-12")),
          (java.sql.Date.valueOf("2022-09-13"), java.sql.Date.valueOf("2022-05-12")),
          (java.sql.Date.valueOf("2022-07-14"), java.sql.Date.valueOf("2022-03-12")),
          (java.sql.Date.valueOf("2022-06-15"), java.sql.Date.valueOf("2022-01-12")),
          (java.sql.Date.valueOf("2022-05-16"), java.sql.Date.valueOf("2022-06-12"))
        )
          .toDF("a", "b")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")

        runQueryAndCompare("SELECT datediff(a, b) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("date_format") {
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("2024-08-22 10:10:10.010")
        val t2 = Timestamp.valueOf("2014-12-31 00:00:00.012")
        val t3 = Timestamp.valueOf("1968-12-31 23:59:59.001")
        Seq(t1, t2, t3).toDF("c0").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        runQueryAndCompare("SELECT date_format(c0, 'yyyy') FROM t") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("date_part, extract, weekofyear") {
    withTempPath {
      path =>
        Seq(
          java.sql.Date.valueOf("2008-02-20"),
          java.sql.Date.valueOf("2022-01-01")
        )
          .toDF("dt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        runQueryAndCompare("select weekofyear(dt) from t") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare(
          "SELECT date_part('yearofweek', dt), extract(yearofweek from dt)" +
            " from t") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("date_trunc") {
    withTempPath {
      path =>
        Seq(
          Timestamp.valueOf("2015-07-22 10:01:40.123456")
        )
          .toDF("dt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        runQueryAndCompare("""
                             |SELECT
                             |  date_trunc('yy',dt) as t1,
                             |  date_trunc('yyyy', dt) as t2,
                             |  date_trunc('year', dt) as t3,
                             |  date_trunc('quarter', dt) as t4,
                             |  date_trunc('mon', dt) as t5,
                             |  date_trunc('month', dt) as t6,
                             |  date_trunc('mm', dt) as t7,
                             |  date_trunc('week', dt) as t8,
                             |  date_trunc('dd', dt) as t9,
                             |  date_trunc('day', dt) as t10,
                             |  date_trunc('hour', dt) as t11,
                             |  date_trunc('minute', dt) as t12,
                             |  date_trunc('second', dt) as t13,
                             |  date_trunc('millisecond', dt) as t14,
                             |  date_trunc('microsecond', dt) as t15
                             |FROM t
                             |""".stripMargin) {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_utc_timestamp") {
    withTempPath {
      path =>
        Seq(
          (Timestamp.valueOf("2015-07-24 00:00:00"), "America/Los_Angeles"),
          (Timestamp.valueOf("2015-07-25 00:00:00"), "America/Los_Angeles")
        ).toDF("a", "b")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")

        runQueryAndCompare("SELECT from_utc_timestamp(a, \"America/Los_Angeles\") from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare("SELECT from_utc_timestamp(a, b) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("make_date") {
    runQueryAndCheck(
      "select make_date(2025, 2, 7), make_date(2024, 11, null), make_date(2024, 11, 50)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("make_timestamp") {
    withTempPath {
      path =>
        // w/o timezone.
        Seq(
          (2017, 7, 11, 6, 30, Decimal(45678000, 18, 6)),
          (1, 1, 1, 1, 1, Decimal(1, 18, 6)),
          (1, 1, 1, 1, 1, null)
        )
          .toDF("year", "month", "day", "hour", "min", "sec")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("make_timestamp_tbl1")

        runQueryAndCompare(
          "select make_timestamp(year, month, day, hour, min, sec) from make_timestamp_tbl1") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
    withTempPath {
      path =>
        // w/ timezone.
        Seq(
          (2017, 7, 11, 6, 30, Decimal(45678000, 18, 6), "CET"),
          (1, 1, 1, 1, 1, Decimal(1, 18, 6), null),
          (1, 1, 1, 1, 1, null, "CST")
        )
          .toDF("year", "month", "day", "hour", "min", "sec", "timezone")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("make_timestamp_tbl2")

        runQueryAndCompare("""
                             |select make_timestamp(year, month, day, hour, min, sec, timezone)
                             |from make_timestamp_tbl2
                             |""".stripMargin) {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("make_ym_interval") {
    runQueryAndCompare("select make_ym_interval(1, 1)") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    runQueryAndCompare("select make_ym_interval(1)") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    runQueryAndCompare("select make_ym_interval()") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    withTempPath {
      path =>
        Seq[(Integer, Integer)]((1, 0), (-1, 1), (null, 1), (1, null))
          .toDF("year", "month")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("make_ym_interval_tbl")

        runQueryAndCompare("select make_ym_interval(year, month) from make_ym_interval_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        runQueryAndCompare("select make_ym_interval(year) from make_ym_interval_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("timestamp_micros") {
    runQueryAndCompare("select timestamp_micros(l_orderkey) from lineitem") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("timestamp_millis") {
    runQueryAndCompare("select timestamp_millis(l_orderkey) from lineitem") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("timestamp_seconds") {
    runQueryAndCompare("select timestamp_seconds(l_orderkey) from lineitem") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("timestampadd") {
    withTempPath {
      path =>
        val ts = Timestamp.valueOf("2020-02-29 00:00:00.500")
        val quantity = 1
        Seq((ts, quantity)).toDF("ts", "quantity").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("time")
        runQueryAndCompare("select timestampadd(day, quantity, ts) from time") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("timestampdiff") {
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("2020-03-01 00:00:00.500")
        val t2 = Timestamp.valueOf("2020-02-29 00:00:00.500")
        Seq((t1, t2)).toDF("t1", "t2").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("time")
        runQueryAndCompare("select timestampdiff(SECOND, t1, t2) from time") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("to_date") {
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("2015-07-22 10:00:00.012")
        val t2 = Timestamp.valueOf("2014-12-31 23:59:59.012")
        val t3 = Timestamp.valueOf("2014-12-31 23:59:59.001")
        Seq(t1, t2, t3).toDF("t").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("time")
        runQueryAndCompare("select to_date(t, 'yyyy-MM') from time") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("to_timestamp") {
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("2015-07-22 10:00:00.012")
        val t2 = Timestamp.valueOf("2014-12-31 23:59:59.012")
        val t3 = Timestamp.valueOf("2014-12-31 23:59:59.001")
        Seq(t1, t2, t3).toDF("t").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("time")
        runQueryAndCompare("select to_timestamp(t, 'yyyy-MM') from time") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("to_timestamp with timestamp input in a non-root filter") {
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("2015-07-22 10:00:00.012")
        val t2 = Timestamp.valueOf("2014-12-31 23:59:59.012")
        val t3 = Timestamp.valueOf("2014-12-31 23:59:59.001")
        Seq(t1, t2, t3).toDF("t").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("time")
        // The project above keeps the filter from being the plan root.
        runQueryAndCompare(
          "select year(t) from time where to_timestamp(t, 'yyyy-MM') < '2015-01-01'") {
          checkGlutenPlan[FilterExecTransformer]
        }
    }
  }

  test("to_utc_timestamp") {
    withTempPath {
      path =>
        Seq(
          (Timestamp.valueOf("2015-07-24 00:00:00"), "America/Los_Angeles"),
          (Timestamp.valueOf("2015-07-25 00:00:00"), "America/Los_Angeles")
        ).toDF("a", "b")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")

        runQueryAndCompare("SELECT to_utc_timestamp(a, \"America/Los_Angeles\") from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare("SELECT to_utc_timestamp(a, b) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("last_day") {
    withTempPath {
      path =>
        Seq(
          java.sql.Date.valueOf("2022-02-15"),
          java.sql.Date.valueOf("2022-03-20"),
          java.sql.Date.valueOf("2020-02-10")
        )
          .toDF("dt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")

        runQueryAndCompare("SELECT last_day(dt) FROM view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("next_day") {
    withTempPath {
      path =>
        Seq(
          java.sql.Date.valueOf("2022-02-15"),
          java.sql.Date.valueOf("2022-03-20")
        )
          .toDF("dt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")

        runQueryAndCompare("SELECT next_day(dt, 'Monday') FROM view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("trunc") {
    withTempPath {
      path =>
        Seq(
          java.sql.Date.valueOf("2008-02-20"),
          java.sql.Date.valueOf("2022-01-01")
        )
          .toDF("dt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")
        runQueryAndCompare("select trunc(dt, 'week') from t") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("unix_date") {
    withTempPath {
      path =>
        Seq(
          java.sql.Date.valueOf("1970-01-01"),
          java.sql.Date.valueOf("1969-12-31"),
          java.sql.Date.valueOf("2022-09-13")
        )
          .toDF("a")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")

        runQueryAndCompare("SELECT unix_date(a) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("unix_micros") {
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("2015-07-22 10:00:00.012")
        val t2 = Timestamp.valueOf("2014-12-31 23:59:59.012")
        val t3 = Timestamp.valueOf("2014-12-31 23:59:59.001")
        Seq(t1, t2, t3).toDF("t").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("time")
        runQueryAndCompare("select unix_micros(t) from time") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("unix_millis") {
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("2015-07-22 10:00:00.012")
        val t2 = Timestamp.valueOf("2014-12-31 23:59:59.012")
        val t3 = Timestamp.valueOf("2014-12-31 23:59:59.001")
        Seq(t1, t2, t3).toDF("t").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("time")
        runQueryAndCompare("select unix_millis(t) from time") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("unix_seconds") {
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("2024-08-22 10:10:10.010")
        val t2 = Timestamp.valueOf("2014-12-31 00:00:00.012")
        val t3 = Timestamp.valueOf("1968-12-31 23:59:59.001")
        Seq(t1, t2, t3).toDF("t").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare("select unix_seconds(t) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("PreciseTimestampConversion") {
    withTempPath {
      path =>
        spark
          .sql(
            "select * from VALUES ('A1', TIMESTAMP'2021-01-01 00:00:00'), " +
              "('A1', TIMESTAMP'2021-01-01 00:04:30'), ('A1', TIMESTAMP'2021-01-01 00:06:00'), " +
              "('A2', TIMESTAMP'2021-01-01 00:01:00') AS tab(a, b)")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("string_timestamp")

        runQueryAndCompare(
          "SELECT a, window.start, window.end, count(*) as cnt FROM" +
            " string_timestamp GROUP by a, window(b, '5 minutes') ORDER BY a, start;") {
          df =>
            val executedPlan = getExecutedPlan(df)
            assert(
              executedPlan.exists(plan => plan.isInstanceOf[ProjectExecTransformer]),
              s"Expect ProjectExecTransformer exists " +
                s"in executedPlan:\n ${executedPlan.last}"
            )
            assert(
              !executedPlan.exists(plan => plan.isInstanceOf[ProjectExec]),
              s"Expect ProjectExec doesn't exist " +
                s"in executedPlan:\n ${executedPlan.last}"
            )
        }
    }
  }

  test("unix_timestamp with timestamp and format - no fallback") {
    withTempPath {
      path =>
        Seq(
          (Timestamp.valueOf("2016-04-08 13:10:15"), "yyyy-MM-dd"),
          (Timestamp.valueOf("2017-05-19 18:25:30"), "MM/dd/yyyy")
        ).toDF("ts", "fmt").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("unix_timestamp_test")

        // Test unix_timestamp(timestamp, format) - should use native execution without fallback
        runQueryAndCompare("SELECT unix_timestamp(ts, fmt) FROM unix_timestamp_test") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("to_unix_timestamp") {
    withTempPath {
      path =>
        Seq(
          (Timestamp.valueOf("2016-04-08 13:10:15"), "yyyy-MM-dd HH:mm:ss"),
          (Timestamp.valueOf("2017-05-19 18:25:30"), "yyyy-MM-dd HH:mm:ss")
        ).toDF("ts", "fmt").write.parquet(path.getCanonicalPath)

        spark.read
          .parquet(path.getCanonicalPath)
          .createOrReplaceTempView("to_unix_timestamp_test")

        runQueryAndCompare("SELECT to_unix_timestamp(ts, fmt) FROM to_unix_timestamp_test") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_unixtime") {
    withTempPath {
      path =>
        Seq(
          (1460118615L, "yyyy-MM-dd HH:mm:ss"),
          (1495211130L, "MM/dd/yyyy HH:mm:ss")
        ).toDF("unix_time", "fmt").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("from_unixtime_test")

        runQueryAndCompare("SELECT from_unixtime(unix_time, fmt) FROM from_unixtime_test") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("months_between") {
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("1997-02-28 10:30:00")
        val t2 = Timestamp.valueOf("1996-10-30 00:00:00")
        Seq((t1, t2)).toDF("t1", "t2").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("time")
        runQueryAndCompare("select months_between(t1, t2) from time") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare("select months_between(t1, t2, false) from time") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("read as timestamp_ntz") {
    val inputs: Seq[String] = Seq(
      "1970-01-01",
      "1970-01-01 00:00:00-02:00",
      "1970-01-01 00:00:00 +02:00",
      "2000-01-01",
      "1970-01-01 00:00:00",
      "2000-01-01 12:21:56",
      "2015-03-18T12:03:17Z",
      "2015-03-18 12:03:17",
      "2015-03-18T12:03:17",
      "2015-03-18 12:03:17.123",
      "2015-03-18T12:03:17.123",
      "2015-03-18T12:03:17.456",
      "2015-03-18 12:03:17.456"
    )

    withTempPath {
      dir =>
        val path = dir.getAbsolutePath
        val inputDF = spark.createDataset(inputs).toDF("input")
        val df = inputDF.selectExpr("cast(input as timestamp_ntz) as ts")
        df.coalesce(1).write.mode("overwrite").parquet(path)
        val readDf = spark.read.parquet(path)
        readDf.createOrReplaceTempView("view")

        runQueryAndCompare("select * from view") {
          checkGlutenPlan[BatchScanExecTransformer]
        }

        // hour(timestamp_ntz) runs natively; output is int (no NTZ propagation).
        runQueryAndCompare("select hour(ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // minute(timestamp_ntz) runs natively; output is int (no NTZ propagation).
        runQueryAndCompare("select minute(ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // second(timestamp_ntz) runs natively; output is int (no NTZ propagation).
        runQueryAndCompare("select second(ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // timestampadd(timestamp_ntz) runs natively; output stays timestamp_ntz.
        runQueryAndCompare("select timestampadd(hour, 1, ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // convert_timezone(timestamp_ntz) runs natively; output stays timestamp_ntz.
        runQueryAndCompare("select convert_timezone('America/Los_Angeles', ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare(
          "select convert_timezone('America/Los_Angeles', 'Asia/Shanghai', ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // unix_timestamp/to_unix_timestamp(timestamp_ntz) run natively; output is long
        // (no NTZ propagation).
        runQueryAndCompare("select unix_timestamp(ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare("select to_unix_timestamp(ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // make_timestamp_ntz runs natively; output stays timestamp_ntz.
        runQueryAndCompare(
          "select make_timestamp_ntz(2021, 7, 11, 6, 30, 45.678) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // date_trunc(timestamp_ntz) runs natively; output is timestamp (no NTZ propagation).
        runQueryAndCompare("select date_trunc('year', ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // date_add/date_sub(timestamp_ntz) run natively; output is date (no NTZ propagation).
        runQueryAndCompare("select date_add(ts, 1) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare("select date_sub(ts, 1) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // datediff(timestamp_ntz) runs natively; output is int (no NTZ propagation).
        runQueryAndCompare("select datediff(ts, ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // date_format(timestamp_ntz) runs natively; output is string (no NTZ propagation).
        runQueryAndCompare("select date_format(ts, 'yyyy') from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // to_utc_timestamp(timestamp_ntz) runs natively; output is timestamp (no NTZ propagation).
        runQueryAndCompare("select to_utc_timestamp(ts, 'America/Los_Angeles') from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // from_utc_timestamp(timestamp_ntz) runs natively; output is timestamp (no NTZ).
        runQueryAndCompare("select from_utc_timestamp(ts, 'America/Los_Angeles') from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // year/month/day(timestamp_ntz) run natively; output is int (no NTZ propagation).
        runQueryAndCompare("select year(ts), month(ts), day(ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        // extract(timestamp_ntz) runs natively; output is int (no NTZ propagation).
        runQueryAndCompare("select extract(year from ts) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        // cast(timestamp_ntz as timestamp)
        runQueryAndCompare("select cast(ts as timestamp) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        // cast(timestamp_ntz as date)
        runQueryAndCompare("select cast(ts as date) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        // cast(timestamp_ntz as string)
        runQueryAndCompare("select cast(ts as string) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        withSQLConf("spark.sql.session.timeZone" -> "Asia/Hong_Kong") {
          val dstPath = dir.getAbsolutePath + "/dst_gap"
          spark
            .createDataset(Seq("1941-12-25 00:00:00"))
            .toDF("input")
            .selectExpr("cast(input as timestamp_ntz) as ts")
            .coalesce(1)
            .write
            .mode("overwrite")
            .parquet(dstPath)
          spark.read.parquet(dstPath).createOrReplaceTempView("dst_gap_view")
          runQueryAndCompare("select cast(ts as timestamp) from dst_gap_view") {
            checkGlutenPlan[ProjectExecTransformer]
          }
        }
    }

    withTempPath {
      dir =>
        val path = dir.getAbsolutePath
        spark
          .createDataset(inputs)
          .toDF("input")
          .selectExpr("cast(input as timestamp) as ts")
          .coalesce(1)
          .write
          .mode("overwrite")
          .parquet(path)
        spark.read.parquet(path).createOrReplaceTempView("ts_view")

        // cast(timestamp as timestamp_ntz)
        runQueryAndCompare("select cast(ts as timestamp_ntz) from ts_view") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        withSQLConf("spark.sql.session.timeZone" -> "UTC") {
          runQueryAndCompare("select cast(ts as timestamp_ntz) from ts_view") {
            checkGlutenPlan[ProjectExecTransformer]
          }
        }

        val strPath = dir.getAbsolutePath + "/str_view"
        spark
          .createDataset(inputs)
          .toDF("str")
          .coalesce(1)
          .write
          .mode("overwrite")
          .parquet(strPath)
        spark.read.parquet(strPath).createOrReplaceTempView("str_view")

        // cast(varchar as timestamp_ntz)
        runQueryAndCompare("select cast(str as timestamp_ntz) from str_view") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        val datePath = dir.getAbsolutePath + "/date_view"
        Seq(
          java.sql.Date.valueOf("1969-12-31"),
          java.sql.Date.valueOf("1970-01-01"),
          java.sql.Date.valueOf("2000-01-01")
        ).toDF("d").coalesce(1).write.mode("overwrite").parquet(datePath)
        spark.read.parquet(datePath).createOrReplaceTempView("date_view")

        // cast(date as timestamp_ntz)
        runQueryAndCompare("select cast(d as timestamp_ntz) from date_view") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        // Ensure native execution works under a non-UTC session timezone.
        withSQLConf("spark.sql.session.timeZone" -> "America/Los_Angeles") {
          runQueryAndCompare("select cast(d as timestamp_ntz) from date_view") {
            checkGlutenPlan[ProjectExecTransformer]
          }
        }
    }

    withTempPath {
      dir =>
        val path = dir.getAbsolutePath
        // A negative epoch second with a fractional part truncates toward zero:
        // 1969-12-31 23:59:59.5 is 0, not -1, and 23:59:58.5 is -1. Plus a NULL row.
        // Values come from a table, since literals would be constant-folded before
        // reaching native execution.
        Seq(
          Some("1969-12-31 23:59:59.5"),
          Some("1969-12-31 23:59:58.5"),
          None
        ).toDF("input")
          .selectExpr("cast(input as timestamp_ntz) as ts")
          .coalesce(1)
          .write
          .mode("overwrite")
          .parquet(path)
        spark.read.parquet(path).createOrReplaceTempView("unix_timestamp_ntz_view")

        runQueryAndCompare("select unix_timestamp(ts) from unix_timestamp_ntz_view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare("select to_unix_timestamp(ts) from unix_timestamp_ntz_view") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        // Ensure native execution works under a non-UTC session timezone.
        withSQLConf("spark.sql.session.timeZone" -> "America/Los_Angeles") {
          runQueryAndCompare("select unix_timestamp(ts) from unix_timestamp_ntz_view") {
            checkGlutenPlan[ProjectExecTransformer]
          }
        }
    }
  }

  testWithMinSparkVersion("try_make_timestamp_ntz", "4.0") {
    // try_make_timestamp_ntz runs natively; invalid input returns NULL, not an error.
    runQueryAndCompare(
      "select try_make_timestamp_ntz(2021, 7, 11, 6, 30, 45.678)," +
        " try_make_timestamp_ntz(2021, 13, 11, 6, 30, 45.678)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }
}
