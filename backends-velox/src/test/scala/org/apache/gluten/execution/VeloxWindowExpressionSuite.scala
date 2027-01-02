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

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class VeloxWindowExpressionSuite extends WholeStageTransformerSuite with TPCHTableSupport {

  protected val rootPath: String = getClass.getResource("/").getPath
  import testImplicits._

  override def beforeAll(): Unit = {
    super.beforeAll()
    createTPCHNotNullTables()
  }

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.files.maxPartitionBytes", "1g")
      .set("spark.sql.shuffle.partitions", "1")
      .set("spark.memory.offHeap.size", "2g")
      .set("spark.unsafe.exceptionOnMemoryLeak", "true")
      .set("spark.sql.autoBroadcastJoinThreshold", "-1")
      .set("spark.sql.sources.useV1SourceList", "avro")
  }

  test("window row frame with mix preceding and following") {
    runQueryAndCompare(
      "select max(l_suppkey) over" +
        " (partition by l_suppkey order by l_orderkey " +
        "rows between 2 preceding and 1 preceding) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select max(l_suppkey) over" +
        " (partition by l_suppkey order by l_orderkey " +
        "rows between 2 following and 3 following) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select max(l_suppkey) over" +
        " (partition by l_suppkey order by l_orderkey " +
        "rows between -3 following and -2 following) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select max(l_suppkey) over" +
        " (partition by l_suppkey order by l_orderkey " +
        "rows between unbounded preceding and 3 following) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }
  }

  test("test overlapping partition and sorting keys") {
    runAndCompare(
      """
        |WITH t AS (
        |SELECT
        | l_linenumber,
        | row_number() over (partition by l_linenumber order by l_linenumber) as rn
        |FROM lineitem
        |)
        |SELECT * FROM t WHERE rn = 1
        |""".stripMargin
    )
  }

  testWithMinSparkVersion("rank-like limit when every sort key is a partition key", "3.5") {
    withTable("t") {
      // Every row of a (p, o) partition ties, so rank and dense_rank are 1 for all of them and the
      // limit keeps them all; row_number keeps `limit` rows of each partition.
      (0 until 400)
        .map(i => (if (i % 9 == 0) None else Some(i % 5), i % 7, i))
        .toDF("p", "o", "id")
        .write
        .saveAsTable("t")
      Seq(
        ("rank", "partition by p, o order by o", "rn <= 1", Some(400L)),
        ("dense_rank", "partition by p, o order by o desc nulls last", "rn <= 2", Some(400L)),
        ("rank", "partition by p order by p", "rn = 1", Some(400L)),
        ("row_number", "partition by p, o order by o", "rn <= 2", None)
      ).foreach {
        case (function, spec, filter, expectedRows) =>
          // row_number picks any rows of a tied partition, so `id` is only compared for ranks.
          val columns = if (function == "row_number") "p, o, rn" else "*"
          val query =
            s"select $columns from (select *, $function() over ($spec) as rn from t) where $filter"
          runQueryAndCompare(query)(checkGlutenPlan[WindowGroupLimitExecTransformer])
          expectedRows.foreach {
            rows =>
              // Run once more to read metrics from a single execution: both the partial and the
              // final limit must report every row as their own output.
              val df = spark.sql(query)
              assert(df.collect().length == rows, s"$function over ($spec)")
              val limits = getExecutedPlan(df).collect {
                case limit: WindowGroupLimitExecTransformer => limit
              }
              assert(limits.size == 2)
              limits.foreach(limit => assert(limit.metrics("numOutputRows").value == rows))
          }
      }
    }
  }

  test("collect_list / collect_set") {
    withTable("t") {
      val data = Seq(
        Row(0, 1),
        Row(0, 2),
        Row(1, 1),
        Row(1, 2),
        Row(1, 2),
        Row(2, 2),
        Row(2, 3),
        Row(3, null),
        Row(3, null),
        Row(4, 1),
        Row(4, null)
      )
      val schema = new StructType()
        .add("c1", IntegerType)
        .add("c2", IntegerType, nullable = true)
      spark
        .createDataFrame(spark.sparkContext.parallelize(data), schema)
        .write
        .format("parquet")
        .saveAsTable("t")

      runQueryAndCompare("""
                           |SELECT
                           | c1,
                           | collect_list(c2) OVER (
                           |   PARTITION BY c1
                           | )
                           |FROM
                           | t
                           |ORDER BY 1, 2;
                           |""".stripMargin) {
        checkGlutenPlan[WindowExecTransformer]
      }

      runQueryAndCompare(
        """
          |SELECT
          | c1,
          | collect_set(c2) OVER (
          |   PARTITION BY c1
          | )
          |FROM
          | t
          |ORDER BY 1, 2;
          |""".stripMargin
      ) {
        checkGlutenPlan[WindowExecTransformer]
      }
    }
  }

  test("rewrite unbounded window") {
    withSQLConf(VeloxConfig.ENABLE_REWRITE_UNBOUNDED_WINDOW.key -> "true") {
      withTable("t") {
        Seq((1, "a", 1), (2, "a", 1), (3, null, 2), (4, "b", 3))
          .toDF("c1", "c2", "c3")
          .write
          .saveAsTable("t")
        runQueryAndCompare("SELECT c1, c2, SUM(c1) OVER (PARTITION BY c2) as sum FROM t") {
          checkGlutenPlan[HashAggregateExecTransformer]
        }
        runQueryAndCompare("SELECT c1, c2, SUM(c1) OVER (PARTITION BY c2, c3) as sum FROM t") {
          checkGlutenPlan[HashAggregateExecTransformer]
        }
        runQueryAndCompare("SELECT c1, c2, SUM(c1) OVER () as sum FROM t") {
          checkGlutenPlan[HashAggregateExecTransformer]
        }
        runQueryAndCompare("SELECT c1, c2, SUM(c1) OVER (PARTITION BY c3/2) as sum FROM t") {
          checkGlutenPlan[HashAggregateExecTransformer]
        }
        runQueryAndCompare("""
                             |SELECT c1, c2, SUM(c1) OVER (PARTITION BY c2) as sum1,
                             | SUM(c1) OVER (PARTITION BY c2) as sum2 FROM t
                             |""".stripMargin) {
          checkGlutenPlan[HashAggregateExecTransformer]
        }
      }
    }
  }

  testWithMinSparkVersion("range frame with a day interval bound on a date key falls back", "4.0") {
    // Spark 4.0 also accepts a day-time interval bound on a date key.
    runQueryAndCompare(
      "select l_commitdate, count(*) over (order by l_commitdate " +
        "RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) from lineitem",
      noFallBack = false
    ) {
      checkSparkPlan[WindowExec]
    }
  }

  test("range frame with an interval bound on a date key falls back") {
    Seq(
      "RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND CURRENT ROW",
      "RANGE BETWEEN CURRENT ROW AND INTERVAL '1' YEAR FOLLOWING"
    ).foreach {
      frame =>
        runQueryAndCompare(
          s"select l_commitdate, count(*) over (order by l_commitdate $frame) from lineitem",
          noFallBack = false) {
          checkSparkPlan[WindowExec]
        }
    }
    // The integral bound triggers the pre-compute rewrite for the whole operator; the interval
    // bound in the same operator must still make it fall back.
    runQueryAndCompare(
      "select l_commitdate, " +
        "count(*) over (order by l_commitdate RANGE BETWEEN 1 PRECEDING AND CURRENT ROW), " +
        "count(*) over (order by l_commitdate " +
        "RANGE BETWEEN INTERVAL '1' MONTH PRECEDING AND CURRENT ROW) from lineitem",
      noFallBack = false
    ) {
      checkSparkPlan[WindowExec]
    }
  }

  testWithMinSparkVersion("window aggregate with a FILTER falls back", "4.2") {
    // Spark 4.2 is the first release that allows FILTER on window aggregates.
    withTable("t") {
      Seq(
        (1, 1, 10, "1.50"),
        (1, 2, 20, "2.25"),
        (1, 3, 30, "3.00"),
        (2, 1, 40, "4.75"),
        (2, 2, 50, "5.10"),
        (3, 1, 60, "6.00"))
        .toDF("g", "k", "i", "s")
        .selectExpr("g", "k", "i", "cast(s as decimal(5, 2)) as d")
        .write
        .saveAsTable("t")
      // The INT input stays a column, while the DECIMAL(5, 2) input becomes UnscaledValue(d).
      // Both must be filtered, including partition 3, where no row passes the FILTER.
      Seq("sum(i)", "sum(d)", "avg(d)", "count(i)").foreach {
        agg =>
          runQueryAndCompare(
            s"SELECT g, k, $agg FILTER (WHERE k > 1) OVER (PARTITION BY g) FROM t",
            noFallBack = false) {
            checkSparkPlan[WindowExec]
          }
      }
      runQueryAndCompare("SELECT g, k, sum(i) OVER (PARTITION BY g) FROM t") {
        checkGlutenPlan[WindowExecTransformer]
      }
    }
  }

  test("range frame with literal partitionSpec does not collide with pre-computed bounds") {
    withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.EliminateWindowPartitions") {
      withTable("t_range_lit_part") {
        Seq((1, 10), (2, 20), (3, 30), (4, 40), (5, 50))
          .toDF("k", "v")
          .write
          .saveAsTable("t_range_lit_part")
        runQueryAndCompare(
          "SELECT k, sum(v) OVER (PARTITION BY 1 ORDER BY k " +
            "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING), " +
            "count(v) OVER (PARTITION BY 1 ORDER BY k " +
            "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t_range_lit_part") {
          checkGlutenPlan[WindowExecTransformer]
        }
        runQueryAndCompare(
          "SELECT k, sum(v) OVER (PARTITION BY -1 ORDER BY k " +
            "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t_range_lit_part") {
          checkGlutenPlan[WindowExecTransformer]
        }
        runQueryAndCompare(
          "SELECT k, sum(v) OVER (PARTITION BY 1L ORDER BY CAST(k AS BIGINT) " +
            "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t_range_lit_part") {
          checkGlutenPlan[WindowExecTransformer]
        }
      }
    }
  }

  test("range frame with literal partitionSpec and date order key") {
    withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.EliminateWindowPartitions") {
      withTable("t_range_lit_part_date") {
        Seq(
          (java.sql.Date.valueOf("2020-01-01"), 10),
          (java.sql.Date.valueOf("2020-01-02"), 20),
          (java.sql.Date.valueOf("2020-01-03"), 30),
          (java.sql.Date.valueOf("2020-01-05"), 50)
        )
          .toDF("d", "v")
          .write
          .saveAsTable("t_range_lit_part_date")
        runQueryAndCompare(
          "SELECT d, sum(v) OVER (PARTITION BY 1 ORDER BY d " +
            "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t_range_lit_part_date") {
          checkGlutenPlan[WindowExecTransformer]
        }
      }
    }
  }

  test("range frame with foldable orderSpec resolves pre-projected order expression") {
    withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key ->
        "org.apache.spark.sql.catalyst.optimizer.EliminateWindowPartitions") {
      withTable("t_range_lit_ord") {
        Seq((1, 10), (2, 20), (3, 30), (4, 40), (5, 50))
          .toDF("k", "v")
          .write
          .saveAsTable("t_range_lit_ord")
        runQueryAndCompare(
          "SELECT k, sum(v) OVER (ORDER BY 1 " +
            "RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) FROM t_range_lit_ord") {
          checkGlutenPlan[WindowExecTransformer]
        }
        runQueryAndCompare(
          "SELECT k, sum(v) OVER (ORDER BY DATE '2020-01-01' " +
            "RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t_range_lit_ord") {
          checkGlutenPlan[WindowExecTransformer]
        }
        runQueryAndCompare(
          "SELECT k, sum(v) OVER (PARTITION BY 1 ORDER BY 1 " +
            "RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t_range_lit_ord") {
          checkGlutenPlan[WindowExecTransformer]
        }
        runQueryAndCompare(
          "SELECT k, sum(v) OVER (PARTITION BY k ORDER BY k " +
            "RANGE BETWEEN 1 PRECEDING AND 2 FOLLOWING) FROM t_range_lit_ord") {
          checkGlutenPlan[WindowExecTransformer]
        }
      }
    }
  }
}
