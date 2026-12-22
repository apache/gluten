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
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.window.{GlutenFinal, WindowExec}
import org.apache.spark.sql.types._

class VeloxWindowExpressionSuite extends WholeStageTransformerSuite {

  protected val rootPath: String = getClass.getResource("/").getPath
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"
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

  testWithMinSparkVersion("window group limit passes partial and final modes to Velox", "3.5") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false", "spark.sql.shuffle.partitions" -> "2") {
      runQueryAndCompare("""
                           |SELECT * FROM (
                           |  SELECT l_partkey, l_orderkey,
                           |    row_number() OVER (PARTITION BY l_partkey ORDER BY l_orderkey) AS rn
                           |  FROM lineitem
                           |) WHERE rn <= 2
                           |""".stripMargin) {
        df =>
          assert(!getExecutedPlan(df).exists(_.isInstanceOf[WindowExecTransformer]))
          val topNs = df.queryExecution.executedPlan.collect {
            case stage: WholeStageTransformer => stage.nativePlanString()
          }.flatMap(_.split("\n")).filter(_.contains("TopNRowNumber["))
          // Spark visits the final stage first, then the partial stage below the exchange.
          assert(topNs.size == 2, topNs.mkString("\n"))
          assert(topNs.head.contains("limit 2]"), topNs.head)
          assert(topNs.last.contains("limit 2 partial]"), topNs.last)
      }
    }
  }

  private def withRankInput(body: => Unit): Unit = {
    withTable("rank_input") {
      Seq(
        (1, Some(10), 1),
        (1, Some(10), 2),
        (1, Some(5), 3),
        (1, None, 4),
        (2, None, 5),
        (2, Some(8), 6),
        (2, Some(4), 7))
        .toDF("k", "score", "id")
        .repartition(3)
        .write
        .saveAsTable("rank_input")
      body
    }
  }

  private def checkFused(df: DataFrame, limit: Int, rankOutput: Boolean): Unit = {
    val plan = getExecutedPlan(df)
    assert(!plan.exists(_.isInstanceOf[WindowExecTransformer]))
    val finals =
      plan.collect { case n: WindowGroupLimitExecTransformer if n.mode == GlutenFinal => n }
    assert(finals.size == 1)
    assert(finals.head.limit == limit)
    assert(finals.head.rankOutput.isDefined == rankOutput)
  }

  private def ranked(function: String, order: String): String =
    s"(SELECT *, $function() OVER (PARTITION BY k ORDER BY $order) AS rn FROM rank_input)"

  test("fuse grouped ranking bounds without materializing unused ranks") {
    withRankInput {
      val rows = ranked("row_number", "score DESC NULLS LAST, id")
      runQueryAndCompare(s"SELECT id FROM $rows WHERE 3 > rn AND id <> 2") {
        df => checkFused(df, 2, rankOutput = false)
      }
      runQueryAndCompare(s"SELECT id FROM $rows WHERE rn BETWEEN 1 AND 2") {
        df => checkFused(df, 2, rankOutput = false)
      }
      runQueryAndCompare(
        s"SELECT id FROM $rows WHERE rn <= 2 ORDER BY k, score DESC NULLS LAST, id") {
        df => assert(df.collect().map(_.getInt(0)).toSeq == Seq(1, 2, 6, 7))
      }
      runQueryAndCompare(s"SELECT id FROM $rows WHERE rn >= 2") {
        checkGlutenPlan[WindowExecTransformer]
      }
      runQueryAndCompare("""
                           |SELECT * FROM (
                           |  SELECT row_number() OVER w AS rn, sum(id) OVER w AS total
                           |  FROM rank_input WINDOW w AS (PARTITION BY k ORDER BY id)
                           |) WHERE rn <= 2
                           |""".stripMargin) {
        checkGlutenPlan[WindowExecTransformer]
      }
    }
  }

  test("fuse grouped ranking predicates with ties and residual rank filters") {
    withRankInput {
      Seq("rank", "dense_rank").foreach {
        function =>
          val peers = ranked(function, "score DESC NULLS FIRST")
          runQueryAndCompare(s"SELECT id FROM $peers WHERE rn = 3") {
            df => checkFused(df, 3, rankOutput = true)
          }
          runQueryAndCompare(
            s"SELECT id, rn FROM $peers WHERE rn BETWEEN 2 AND 3 ORDER BY id DESC") {
            df =>
              checkFused(df, 3, rankOutput = true)
              assert(df.schema("rn").dataType == IntegerType)
              val ids = df.collect().map(_.getInt(0)).toSeq
              assert(ids == ids.sorted.reverse)
          }
          // When the order key is also the group key, the whole group ties at rank one.
          runQueryAndCompare(s"SELECT id, rn FROM ${ranked(function, "k")} WHERE rn = 1") {
            df => checkFused(df, 1, rankOutput = false)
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
}
