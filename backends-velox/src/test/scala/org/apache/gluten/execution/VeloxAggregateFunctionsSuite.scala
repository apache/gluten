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

import org.apache.gluten.config.{GlutenConfig, VeloxConfig}
import org.apache.gluten.extension.columnar.validator.FallbackInjects

import org.apache.spark.SparkConf
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, If}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Complete, Final, Partial, PartialMerge, RegrR2}
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.SparkVersionUtil

import java.sql.Timestamp

abstract class VeloxAggregateFunctionsSuite extends VeloxWholeStageTransformerSuite {

  protected val rootPath: String = getClass.getResource("/").getPath
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  import testImplicits._

  /**
   * Spark 4.3 (SPARK-43317, `spark.sql.execution.combineAdjacentAggregation`) combines a Partial
   * aggregate and the Final aggregate directly on top of it, with no exchange in between, into a
   * single Complete mode aggregate. This happens, for example, when `spark.sql.shuffle.partitions`
   * is 1 and the partial aggregate's output already satisfies the final aggregate's distribution.
   */
  protected val combinesAdjacentAggregates: Boolean = SparkVersionUtil.gteSpark43

  /** Number of aggregates in the plan of a single, global distinct aggregate function. */
  private val oneDistinctGlobalAggregateCount = if (combinesAdjacentAggregates) 3 else 4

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
      .set(GlutenConfig.MERGE_TWO_PHASES_ENABLED.key, "false")
  }

  test("count") {
    runQueryAndCompare("select count(*) from lineitem where l_partkey in (1552, 674, 1062)") {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("select count(l_quantity), count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("avg") {
    runQueryAndCompare("select avg(l_partkey) from lineitem where l_partkey < 1000") {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("select avg(l_quantity), count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "select avg(cast (l_quantity as DECIMAL(12, 2))), " +
        "count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "select avg(cast (l_quantity as DECIMAL(22, 2))), " +
        "count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    // Test the situation that precision + 4 of input decimal value exceeds 38.
    runQueryAndCompare(
      "select avg(cast (l_quantity as DECIMAL(36, 2))), " +
        "count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("sum") {
    runQueryAndCompare("select sum(l_partkey) from lineitem where l_partkey < 2000") {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("select sum(l_quantity), count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("select sum(cast (l_quantity as DECIMAL(22, 2))) from lineitem") {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select sum(cast (l_quantity as DECIMAL(12, 2))), " +
        "count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "select sum(cast (l_quantity as DECIMAL(22, 2))), " +
        "count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }

    // Test the situation that precision + 4 of input decimal value exceeds 38.
    runQueryAndCompare(
      "select sum(cast (l_quantity as DECIMAL(36, 2))), " +
        "count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }

    // Test duplicate field project.
    runQueryAndCompare("""
                         |select l_orderkey, sum(l_partkey), sum(l_partkey1) from
                         | (select l_orderkey, l_partkey, l_partkey as l_partkey1 from lineitem)
                         | group by l_orderkey
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
  }

  test("min and max") {
    runQueryAndCompare(
      "select min(l_partkey), max(l_partkey) from lineitem where l_partkey < 2000") {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select min(l_partkey), max(l_partkey), count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("min_by/max_by") {
    withSQLConf(("spark.sql.leafNodeDefaultParallelism", "2")) {
      runQueryAndCompare(
        "select min_by(a, b), max_by(a, b) from " +
          "values (5, 6), (null, 11), (null, 5) test(a, b)") {
        checkGlutenPlan[HashAggregateExecTransformer]
      }
    }
  }

  test("groupby") {
    val df = runQueryAndCompare(
      "select l_orderkey, sum(l_partkey) as sum from lineitem " +
        "where l_orderkey < 3 group by l_orderkey") { _ => }
    checkLengthAndPlan(df, 2)
  }

  test("group sets") {
    runQueryAndCompare(
      "select l_orderkey, l_partkey, sum(l_suppkey) from lineitem " +
        "where l_orderkey < 3 group by ROLLUP(l_orderkey, l_partkey) " +
        "order by l_orderkey, l_partkey ") { _ => }
  }

  test("stddev_samp") {
    runQueryAndCompare("""
                         |select stddev_samp(l_quantity) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("""
                         |select l_orderkey, stddev_samp(l_quantity) from lineitem
                         |group by l_orderkey;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("select stddev_samp(l_quantity), count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("stddev_pop") {
    runQueryAndCompare("""
                         |select stddev_pop(l_quantity) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("""
                         |select l_orderkey, stddev_pop(l_quantity) from lineitem
                         |group by l_orderkey;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("select stddev_pop(l_quantity), count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("var_samp") {
    runQueryAndCompare("""
                         |select var_samp(l_quantity) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("""
                         |select l_orderkey, var_samp(l_quantity) from lineitem
                         |group by l_orderkey;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("select var_samp(l_quantity), count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("var_pop") {
    runQueryAndCompare("""
                         |select var_pop(l_quantity) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("""
                         |select l_orderkey, var_pop(l_quantity) from lineitem
                         |group by l_orderkey;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("select var_pop(l_quantity), count(distinct l_partkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("bit_and bit_or bit_xor") {
    val bitAggs = Seq("bit_and", "bit_or", "bit_xor")
    for (func <- bitAggs) {
      runQueryAndCompare(s"""
                            |select $func(l_linenumber) from lineitem
                            |group by l_orderkey;
                            |""".stripMargin) {
        checkGlutenPlan[HashAggregateExecTransformer]
      }
      runQueryAndCompare(s"select $func(l_linenumber), count(distinct l_partkey) from lineitem") {
        df =>
          {
            assert(
              getExecutedPlan(df).count(
                plan => {
                  plan.isInstanceOf[HashAggregateExecTransformer]
                }) == 4)
          }
      }
    }

    // All integral input types, negative values, nulls and an all-null group. Spark
    // returns the input type for bit_and, bit_or and bit_xor.
    withTempPath {
      path =>
        Seq[(Int, Option[Byte], Option[Short], Option[Int], Option[Long])](
          (1, Some(-1), Some(-1), Some(-1), Some(-1L)),
          (1, Some(6), Some(300), Some(70000), Some(5000000000L)),
          (1, None, None, None, None),
          (2, Some(Byte.MinValue), Some(Short.MinValue), Some(Int.MinValue), Some(Long.MinValue)),
          (2, Some(Byte.MaxValue), Some(Short.MaxValue), Some(Int.MaxValue), Some(Long.MaxValue)),
          (3, None, None, None, None)
        ).toDF("k", "b", "s", "i", "l")
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("bit_agg_tbl")

        for (func <- bitAggs) {
          val aggs = Seq("b", "s", "i", "l").map(c => s"$func($c)").mkString(", ")
          runQueryAndCompare(s"select k, $aggs from bit_agg_tbl group by k") {
            df =>
              checkGlutenPlan[HashAggregateExecTransformer](df)
              assert(
                df.schema.fields.drop(1).map(_.dataType).toSeq ==
                  Seq(ByteType, ShortType, IntegerType, LongType))
          }
          runQueryAndCompare(s"select $aggs from bit_agg_tbl") {
            checkGlutenPlan[HashAggregateExecTransformer]
          }
        }
    }
  }

  test("corr covar_pop covar_samp") {
    runQueryAndCompare("""
                         |select corr(l_partkey, l_suppkey) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select corr(l_partkey, l_suppkey), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("""
                         |select covar_pop(l_partkey, l_suppkey) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select covar_pop(l_partkey, l_suppkey), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("""
                         |select covar_samp(l_partkey, l_suppkey) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select covar_samp(l_partkey, l_suppkey), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("regr_r2") {
    runQueryAndCompare("""
                         |select regr_r2(l_partkey, l_suppkey) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select regr_r2(l_partkey, l_suppkey), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  private def withRegrR2Table(f: => Unit): Unit = {
    // k = 3 has a constant x and k = 4 a constant y.
    withTable("regr_r2_src") {
      Seq(
        (1, 1.0, 2.0, 1),
        (1, 2.0, 4.5, 2),
        (1, 3.5, 3.5, 1),
        (1, 4.0, 8.0, 3),
        (2, 1.5, 1.0, 2),
        (2, 2.5, 3.0, 2),
        (2, 3.0, 6.5, 4),
        (2, 5.0, 5.0, 1),
        (3, 2.0, 1.0, 1),
        (3, 2.0, 3.0, 2),
        (3, 2.0, 7.0, 3),
        (4, 1.0, 5.0, 1),
        (4, 3.0, 5.0, 2),
        (4, 6.0, 5.0, 3)
      ).toDF("k", "x", "y", "z").write.format("parquet").saveAsTable("regr_r2_src")
      f
    }
  }

  private def checkRegrR2RunsInBothEngines(df: DataFrame): Unit = {
    val regrR2Aggs = getExecutedPlan(df).collect {
      case agg: BaseAggregateExec
          if agg.aggregateExpressions.exists(_.aggregateFunction.isInstanceOf[RegrR2]) =>
        agg
    }
    assert(
      regrR2Aggs.exists(_.isInstanceOf[HashAggregateExecTransformer]),
      "Expected a Velox aggregation that computes regr_r2")
    assert(
      regrR2Aggs.exists(!_.isInstanceOf[HashAggregateExecTransformer]),
      "Expected a vanilla Spark aggregation that computes regr_r2")
  }

  test("regr_r2 with a Velox partial and a vanilla Spark final aggregation") {
    withRegrR2Table {
      // Spark plans a single DISTINCT as four aggregations that all carry regr_r2.
      // histogram_numeric is not offloaded, so the last two run in vanilla Spark and merge the
      // buffer Velox produced.
      runQueryAndCompare(
        "select k, regr_r2(y, x), histogram_numeric(distinct z, 3) from regr_r2_src group by k") {
        checkRegrR2RunsInBothEngines
      }
    }
  }

  test("regr_r2 with a vanilla Spark partial and a Velox final aggregation") {
    withRegrR2Table {
      // For a constant x or y, Velox's final regr_r2 result matches Spark only after SPARK-55969,
      // so only k = 1 and k = 2 are compared here.
      FallbackInjects.fallbackOn {
        case agg: BaseAggregateExec => agg.aggregateExpressions.exists(_.mode == Partial)
      } {
        runQueryAndCompare("select k, regr_r2(y, x) from regr_r2_src where k <= 2 group by k") {
          checkRegrR2RunsInBothEngines
        }
      }
    }
  }

  test("regr_slope") {
    runQueryAndCompare("""
                         |select regr_slope(l_partkey, l_suppkey) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select regr_slope(l_partkey, l_suppkey), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("regr_intercept") {
    runQueryAndCompare("""
                         |select regr_intercept(l_partkey, l_suppkey) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select regr_intercept(l_partkey, l_suppkey), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("regr_sxy regr_sxx regr_syy") {
    runQueryAndCompare("""
                         |select regr_sxy(l_quantity, l_tax) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select regr_sxy(l_quantity, l_tax), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("""
                         |select regr_sxx(l_quantity, l_tax) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select regr_sxx(l_quantity, l_tax), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("""
                         |select regr_syy(l_quantity, l_tax) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select regr_syy(l_quantity, l_tax), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("aggregate over a map column") {
    // checkType gates the aggregate's result and buffer attributes. Spark has no aggregate that
    // builds a map out of non-map input, so the type only reaches checkType when a map column is
    // carried through a type-preserving aggregate -- first / last / any_value / max_by. Velox
    // holds a map accumulator for these.
    withTempView("map_agg_tbl") {
      Seq((1, Map("a" -> 1.0d)), (1, Map("a" -> 1.0d)), (2, Map("b" -> 2.0d)))
        .toDF("k", "m")
        .createOrReplaceTempView("map_agg_tbl")

      // One distinct value per group, so which row first keeps does not change the answer.
      runQueryAndCompare("select k, first(m) from map_agg_tbl group by k") {
        checkGlutenPlan[HashAggregateExecTransformer]
      }
      runQueryAndCompare("select k, last(m) from map_agg_tbl group by k") {
        checkGlutenPlan[HashAggregateExecTransformer]
      }
    }
  }

  test("first") {
    runQueryAndCompare(s"""
                          |select first(l_linenumber), first(l_linenumber, true) from lineitem;
                          |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      s"""
         |select first_value(l_linenumber), first_value(l_linenumber, true) from lineitem
         |group by l_orderkey;
         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      s"""
         |select first(l_linenumber), first(l_linenumber, true), count(distinct l_partkey)
         |from lineitem
         |""".stripMargin) {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("last") {
    runQueryAndCompare(s"""
                          |select last(l_linenumber), last(l_linenumber, true) from lineitem;
                          |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(s"""
                          |select last_value(l_linenumber), last_value(l_linenumber, true)
                          |from lineitem
                          |group by l_orderkey;
                          |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      s"""
         |select last(l_linenumber), last(l_linenumber, true), count(distinct l_partkey)
         |from lineitem
         |""".stripMargin) {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("approx_count_distinct") {
    runQueryAndCompare(
      """
        |select approx_count_distinct(l_shipmode), approx_count_distinct(l_discount) from lineitem;
        |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(
      "select approx_count_distinct(l_discount), count(distinct l_orderkey) from lineitem") {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    withTempPath {
      path =>
        val t1 = Timestamp.valueOf("2024-08-22 10:10:10.010")
        val t2 = Timestamp.valueOf("2014-12-31 00:00:00.012")
        val t3 = Timestamp.valueOf("1968-12-31 23:59:59.001")
        Seq(t1, t2, t3).toDF("t").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare("select approx_count_distinct(t) from view") {
          checkGlutenPlan[HashAggregateExecTransformer]
        }
    }
  }

  test("max_by") {
    runQueryAndCompare(s"""
                          |select max_by(l_linenumber, l_comment) from lineitem;
                          |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(s"""
                          |select max_by(distinct l_linenumber, l_comment)
                          |from lineitem
                          |""".stripMargin) {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == oneDistinctGlobalAggregateCount)
        }
    }
  }

  test("min_by") {
    runQueryAndCompare(s"""
                          |select min_by(l_linenumber, l_comment) from lineitem;
                          |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare(s"""
                          |select min_by(distinct l_linenumber, l_comment)
                          |from lineitem
                          |""".stripMargin) {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == oneDistinctGlobalAggregateCount)
        }
    }
  }

  test("distinct functions") {
    runQueryAndCompare("SELECT sum(DISTINCT l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("SELECT sum(DISTINCT l_partkey), count(*), sum(l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("SELECT avg(DISTINCT l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("SELECT avg(DISTINCT l_partkey), count(*), avg(l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("SELECT count(DISTINCT l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT count(DISTINCT l_partkey), count(*), count(l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("SELECT stddev_samp(DISTINCT l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT stddev_samp(DISTINCT l_partkey), count(*), " +
        "stddev_samp(l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("SELECT stddev_pop(DISTINCT l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT stddev_pop(DISTINCT l_partkey), count(*), " +
        "stddev_pop(l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("SELECT var_samp(DISTINCT l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT var_samp(DISTINCT l_partkey), count(*), " +
        "var_samp(l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare("SELECT var_pop(DISTINCT l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT var_pop(DISTINCT l_partkey), count(*), " +
        "var_pop(l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT corr(DISTINCT l_partkey, l_suppkey)," +
        "corr(DISTINCT l_suppkey, l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT corr(DISTINCT l_partkey, l_suppkey)," +
        "count(*), corr(l_suppkey, l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT covar_pop(DISTINCT l_partkey, l_suppkey)," +
        "covar_pop(DISTINCT l_suppkey, l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT covar_pop(DISTINCT l_partkey, l_suppkey)," +
        "count(*), covar_pop(l_suppkey, l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT covar_samp(DISTINCT l_partkey, l_suppkey)," +
        "covar_samp(DISTINCT l_suppkey, l_partkey), count(*) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT covar_samp(DISTINCT l_partkey, l_suppkey)," +
        "count(*), covar_samp(l_suppkey, l_partkey) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
    runQueryAndCompare(
      "SELECT collect_list(DISTINCT n_name), count(*), collect_list(n_name) FROM nation") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("test collect_set") {
    runQueryAndCompare("SELECT array_sort(collect_set(l_partkey)) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 2)
        }
    }

    runQueryAndCompare(
      """
        |SELECT array_sort(collect_set(l_suppkey)), array_sort(collect_set(l_partkey))
        |FROM lineitem
        |""".stripMargin) {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 2)
        }
    }

    runQueryAndCompare(
      "SELECT count(distinct l_suppkey), array_sort(collect_set(l_partkey)) FROM lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("test collect_set/collect_list with null") {
    import testImplicits._

    withTempView("collect_tmp") {
      Seq((1, null), (1, "a"), (2, null), (3, null), (3, null), (4, "b"))
        .toDF("c1", "c2")
        .createOrReplaceTempView("collect_tmp")

      // basic test
      runQueryAndCompare("SELECT collect_set(c2), collect_list(c2) FROM collect_tmp GROUP BY c1") {
        df =>
          {
            assert(
              getExecutedPlan(df).count(
                plan => {
                  plan.isInstanceOf[HashAggregateExecTransformer]
                }) == 2)
          }
      }

      // test pre project and post project
      runQueryAndCompare("""
                           |SELECT
                           |size(collect_set(if(c2 = 'a', 'x', 'y'))) as x,
                           |size(collect_list(if(c2 = 'a', 'x', 'y'))) as y
                           |FROM collect_tmp GROUP BY c1
                           |""".stripMargin) {
        df =>
          {
            assert(
              getExecutedPlan(df).count(
                plan => {
                  plan.isInstanceOf[HashAggregateExecTransformer]
                }) == 2)
          }
      }

      // test distinct
      runQueryAndCompare(
        "SELECT collect_set(c2), collect_list(distinct c2) FROM collect_tmp GROUP BY c1") {
        df =>
          {
            assert(
              getExecutedPlan(df).count(
                plan => {
                  plan.isInstanceOf[HashAggregateExecTransformer]
                }) == 4)
          }
      }

      // test distinct + pre project and post project
      runQueryAndCompare("""
                           |SELECT
                           |size(collect_set(if(c2 = 'a', 'x', 'y'))),
                           |size(collect_list(distinct if(c2 = 'a', 'x', 'y')))
                           |FROM collect_tmp GROUP BY c1
                           |""".stripMargin) {
        df =>
          {
            assert(
              getExecutedPlan(df).count(
                plan => {
                  plan.isInstanceOf[HashAggregateExecTransformer]
                }) == 4)
          }
      }

      // test cast array to string
      runQueryAndCompare("""
                           |SELECT
                           |cast(collect_set(c2) as string),
                           |cast(collect_list(c2) as string)
                           |FROM collect_tmp GROUP BY c1
                           |""".stripMargin) {
        df =>
          {
            assert(
              getExecutedPlan(df).count(
                plan => {
                  plan.isInstanceOf[HashAggregateExecTransformer]
                }) == 2)
          }
      }
    }
  }

  // Used for testing aggregate fallback
  sealed trait FallbackMode
  case object Offload extends FallbackMode
  case object FallbackPartial extends FallbackMode
  case object FallbackFinal extends FallbackMode
  case object FallbackAll extends FallbackMode

  List(Offload, FallbackPartial, FallbackFinal, FallbackAll).foreach {
    mode =>
      test(s"test fallback collect_set/collect_list with null, $mode") {
        mode match {
          case Offload => doTest()
          case FallbackPartial =>
            FallbackInjects.fallbackOn {
              case agg: BaseAggregateExec =>
                agg.aggregateExpressions.exists(_.mode == Partial)
            } {
              doTest()
            }
          case FallbackFinal =>
            FallbackInjects.fallbackOn {
              case agg: BaseAggregateExec =>
                agg.aggregateExpressions.exists(_.mode == Final)
            } {
              doTest()
            }
          case FallbackAll =>
            FallbackInjects.fallbackOn { case _: BaseAggregateExec => true } {
              doTest()
            }
        }

        def doTest(): Unit = {
          withTempView("collect_tmp") {
            Seq((1, null), (1, "a"), (2, null), (3, null), (3, null), (4, "b"))
              .toDF("c1", "c2")
              .createOrReplaceTempView("collect_tmp")

            // basic test
            runQueryAndCompare(
              "SELECT collect_set(c2), collect_list(c2) FROM collect_tmp GROUP BY c1") { _ => }

            // test pre project and post project
            runQueryAndCompare("""
                                 |SELECT
                                 |size(collect_set(if(c2 = 'a', 'x', 'y'))) as x,
                                 |size(collect_list(if(c2 = 'a', 'x', 'y'))) as y
                                 |FROM collect_tmp GROUP BY c1
                                 |""".stripMargin) { _ => }

            // test distinct
            runQueryAndCompare(
              "SELECT collect_set(c2), collect_list(distinct c2) FROM collect_tmp GROUP BY c1") {
              _ =>
            }

            // test distinct + pre project and post project
            runQueryAndCompare("""
                                 |SELECT
                                 |size(collect_set(if(c2 = 'a', 'x', 'y'))),
                                 |size(collect_list(distinct if(c2 = 'a', 'x', 'y')))
                                 |FROM collect_tmp GROUP BY c1
                                 |""".stripMargin) { _ => }

            // test cast array to string
            runQueryAndCompare("""
                                 |SELECT
                                 |cast(collect_set(c2) as string),
                                 |cast(collect_list(c2) as string)
                                 |FROM collect_tmp GROUP BY c1
                                 |""".stripMargin) { _ => }
          }
        }
      }
  }

  test("count(1)") {
    runQueryAndCompare(
      """
        |select count(1) from (select * from values(1,2) as data(a,b) group by a,b union all
        |select * from values(2,3),(3,4) as data(c,d) group by c,d);
        |""".stripMargin) {
      df =>
        assert(
          getExecutedPlan(df).count(plan => plan.isInstanceOf[HashAggregateExecTransformer]) >= 2)
    }
  }

  test("bind reference failed when subquery in agg expressions") {
    runQueryAndCompare("""
                         |select sum(if(c > (select sum(a) from values (1), (-1) AS tab(a)), 1, -1))
                         |from values (5), (-10), (15) AS tab(c);
                         |""".stripMargin)(
      df => assert(getExecutedPlan(df).count(_.isInstanceOf[HashAggregateExecTransformer]) == 2))

    runQueryAndCompare("""
                         |select sum(if(c > (select sum(a) from values (1), (-1) AS tab(a)), 1, -1))
                         |from values (1L, 5), (1L, -10), (2L, 15) AS tab(sum, c) group by sum;
                         |""".stripMargin)(
      df => assert(getExecutedPlan(df).count(_.isInstanceOf[HashAggregateExecTransformer]) == 2))
  }

  test("aggregate with a FILTER clause evaluates its input only on the rows the filter keeps") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key -> "false") {
      // Group 3 has only rows both filters reject: it must stay, with the full count(*).
      runQueryAndCompare(
        """
          |select b, sum(1 / a) filter (where a > 0), count(10 div a) filter (where a <> 0),
          |  count(*)
          |from values (0, 1), (2, 1), (-4, 2), (0, 2), (5, 2), (0, 3), (null, 3) as tab(a, b)
          |group by b
          |""".stripMargin) {
        assertAggregatesNative
      }
    }
  }

  test("aggregate FILTER guard computes an input shared by several aggregates once") {
    // Vanilla whole-stage codegen computes the shared `10 div a` before it checks the filters,
    // so it fails with DIVIDE_BY_ZERO on a = 0 while its interpreted path returns rows. Compare
    // with whole-stage codegen and subexpression elimination off.
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "true",
      GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key -> "false",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> "false"
    ) {
      // Only aggregates with a FILTER read `10 div a`: one column guarded by (a > 0 OR a < 0),
      // which also keeps the a = 0 rows from dividing by zero.
      runQueryAndCompare(
        """
          |select b, min(10 div a) filter (where a > 0),
          |  max(10 div a) filter (where a < 0)
          |from values (0, 1), (2, 1), (-4, 2), (0, 2), (5, 2) as tab(a, b)
          |group by b
          |""".stripMargin) {
        df =>
          assertAggregatesNative(df)
          assert(guardConditions(df).size == 1)
      }
      // An aggregate without a FILTER needs `a + b` on every row, so it is not guarded.
      runQueryAndCompare(
        """
          |select b, min(a + b), max(a + b) filter (where a > 0)
          |from values (0, 1), (2, 1), (-4, 2), (0, 2), (5, 2) as tab(a, b)
          |group by b
          |""".stripMargin) {
        df =>
          assertAggregatesNative(df)
          assert(guardConditions(df).isEmpty)
      }
    }
  }

  /** The conditions of the `If(filter, input, NULL)` guards the native pre-project computes. */
  private def guardConditions(df: DataFrame): Seq[Expression] =
    getExecutedPlan(df)
      .collect { case p: ProjectExecTransformer => p.projectList }
      .flatten
      .collect { case Alias(If(condition, _, _), _) => condition }

  private def assertAggregatesNative(df: DataFrame): Unit = {
    val nodes = getExecutedPlan(df)
    // The pre-project that computes the guarded inputs and the aggregates must all be native.
    assert(
      !nodes.exists(
        node =>
          node.isInstanceOf[ProjectExec] || (node.isInstanceOf[BaseAggregateExec] &&
            !node.isInstanceOf[HashAggregateExecBaseTransformer])))
    // The Partial aggregate is the one that reads the guarded inputs.
    assert(nodes.exists {
      case agg: HashAggregateExecTransformer =>
        agg.aggregateExpressions.exists(ae => ae.mode == Partial && ae.filter.isDefined)
      case _ => false
    })
  }

  test("collect_list null inputs") {
    runQueryAndCompare("""
                         |select collect_list(a) from values (1), (-1), (null) AS tab(a)
                         |""".stripMargin)(
      df => assert(getExecutedPlan(df).count(_.isInstanceOf[HashAggregateExecTransformer]) == 2))
  }

  test("skewness") {
    runQueryAndCompare("""
                         |select skewness(l_partkey) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("select skewness(l_partkey), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("kurtosis") {
    runQueryAndCompare("""
                         |select kurtosis(l_partkey) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
    runQueryAndCompare("select kurtosis(l_partkey), count(distinct l_orderkey) from lineitem") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[HashAggregateExecTransformer]
              }) == 4)
        }
    }
  }

  test("complex type with null") {
    val jsonStr = """{"txn":{"appId":"txnId","version":0,"lastUpdated":null}}"""
    val jsonSchema = StructType(
      Seq(
        StructField(
          "txn",
          StructType(
            Seq(
              StructField("appId", StringType, true),
              StructField("lastUpdated", LongType, true),
              StructField("version", LongType, true))),
          true)))
    spark.read.schema(jsonSchema).json(Seq(jsonStr).toDS).createOrReplaceTempView("t1")
    runQueryAndCompare("select collect_set(txn), min(txn), max(txn) from t1") {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
  }

  test("drop redundant partial sort which has pre-project when offload sortAgg") {
    withSQLConf("spark.sql.test.forceApplySortAggregate" -> "true") {
      withTempView("t1") {
        Seq((-1, 2), (-1, 3), (2, 3), (3, 4), (-3, 5), (4, 5))
          .toDF("c1", "c2")
          .createOrReplaceTempView("t1")
        runQueryAndCompare("select c2, sum(if(c1<0,0,c1)) from t1 group by c2") {
          df =>
            {
              assert(
                getExecutedPlan(df).count(
                  plan => {
                    plan.isInstanceOf[HashAggregateExecTransformer]
                  }) == 2)
              assert(
                getExecutedPlan(df).count(
                  plan => {
                    plan.isInstanceOf[SortExecTransformer]
                  }) == 0)
            }
        }
      }
    }
  }

  test("test collect_list with ordering") {
    withTempView("t1") {
      Seq((2, "d"), (2, "e"), (2, "f"), (1, "b"), (1, "a"), (1, "c"), (3, "i"), (3, "h"), (3, "g"))
        .toDF("id", "value")
        .createOrReplaceTempView("t1")
      runQueryAndCompare(
        """
          | SELECT 1 - id, collect_list(value) AS values_list
          |        FROM (
          |        select * from
          |        (SELECT id, value
          |          FROM t1
          |          DISTRIBUTE BY rand())
          |          DISTRIBUTE BY id sort by id,value
          |        ) t
          |        GROUP BY 1
          |""".stripMargin,
        false
      ) {
        df =>
          {
            val executedPlan = getExecutedPlan(df)
            val sortHashCount =
              executedPlan.count(_.isInstanceOf[SortHashAggregateExecTransformer])
            val flushableCount =
              executedPlan.count(_.isInstanceOf[FlushableHashAggregateExecTransformer])
            if (combinesAdjacentAggregates) {
              // The partial and final aggregates are combined into one Complete aggregate, which
              // is never flushable.
              assert(sortHashCount == 1)
              assert(flushableCount == 0)
            } else {
              assert(sortHashCount + flushableCount == 2)
              if (VeloxConfig.get.enableVeloxFlushablePartialAggregation) {
                assert(sortHashCount == 1)
                assert(flushableCount == 1)
              } else {
                assert(sortHashCount == 2)
                assert(flushableCount == 0)
              }
            }
          }
      }
    }
  }

  test("GLUTEN-8184: keep local sort which orders rows within groups below sort aggregate") {
    withTempView("t1") {
      Seq((2, "d"), (2, "e"), (2, "f"), (1, "b"), (1, "a"), (1, "c"), (3, "i"), (3, "h"), (3, "g"))
        .toDF("id", "value")
        .createOrReplaceTempView("t1")
      val queries = Seq(
        """SELECT id, collect_list(value) FROM (
          |  SELECT id, value FROM t1 DISTRIBUTE BY id SORT BY id, value
          |) GROUP BY id""".stripMargin,
        // A global aggregate has no grouping keys, so a local sort below it orders all rows.
        """SELECT collect_list(value) FROM (
          |  SELECT value FROM t1 DISTRIBUTE BY 1 SORT BY value
          |)""".stripMargin
      )
      Seq("false", "true").foreach {
        mergeTwoPhases =>
          withSQLConf(GlutenConfig.MERGE_TWO_PHASES_ENABLED.key -> mergeTwoPhases) {
            queries.foreach {
              query =>
                runQueryAndCompare(query) {
                  df =>
                    val executedPlan = getExecutedPlan(df)
                    assert(executedPlan.exists(_.isInstanceOf[SortHashAggregateExecTransformer]))
                    assert(executedPlan.exists(_.isInstanceOf[SortExecTransformer]))
                }
            }
          }
      }
    }
  }

  test("GLUTEN-8184: eliminate local sort by duplicate grouping keys below sort aggregate") {
    // A native sort is not stable, so keeping this sort would reorder the collected values.
    runQueryAndCompare(
      """SELECT k, collect_list(v) FROM (
        |  SELECT id % 10 AS k, cast(id AS string) AS v FROM range(0, 10000, 1, 1) SORT BY k, k
        |) GROUP BY k""".stripMargin) {
      df =>
        val executedPlan = getExecutedPlan(df)
        assert(executedPlan.exists(_.isInstanceOf[SortHashAggregateExecTransformer]))
        assert(!executedPlan.exists(_.isInstanceOf[SortExecTransformer]))
    }
  }

  test("GLUTEN-8184: keep local sort below nondeterministic project") {
    withTempView("t1") {
      Seq((2, "d"), (2, "e"), (2, "f"), (1, "b"), (1, "a"), (1, "c"), (3, "i"), (3, "h"), (3, "g"))
        .toDF("id", "value")
        .createOrReplaceTempView("t1")
      // monotonically_increasing_id() numbers the rows in the order of the inner sort.
      val sorted =
        """SELECT id, value, monotonically_increasing_id() AS pos FROM (
          |  SELECT id, value FROM t1 DISTRIBUTE BY id SORT BY id, value
          |) SORT BY id, pos""".stripMargin
      Seq(s"SELECT id, collect_list(value) FROM ($sorted) GROUP BY id", sorted).foreach {
        runQueryAndCompare(_)(checkGlutenPlan[SortExecTransformer])
      }
    }
  }
}

class VeloxAggregateFunctionsDefaultSuite extends VeloxAggregateFunctionsSuite {
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      // Disable flush. This may cause spilling to happen on partial aggregations.
      .set(VeloxConfig.VELOX_FLUSHABLE_PARTIAL_AGGREGATION_ENABLED.key, "false")
  }

  test("flushable aggregate rule") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      runQueryAndCompare(VeloxAggregateFunctionsSuite.GROUP_SETS_TEST_SQL) {
        df =>
          val executedPlan = getExecutedPlan(df)
          assert(
            executedPlan.exists(plan => plan.isInstanceOf[RegularHashAggregateExecTransformer]))
          assert(
            !executedPlan.exists(plan => plan.isInstanceOf[FlushableHashAggregateExecTransformer]))
      }
    }
  }
}

class VeloxAggregateFunctionsFlushSuite extends VeloxAggregateFunctionsSuite {
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      // To test flush behaviors, set low flush threshold to ensure flush happens.
      .set(VeloxConfig.VELOX_FLUSHABLE_PARTIAL_AGGREGATION_ENABLED.key, "true")
      .set(VeloxConfig.ABANDON_PARTIAL_AGGREGATION_MIN_PCT.key, "1")
      .set(VeloxConfig.ABANDON_PARTIAL_AGGREGATION_MIN_ROWS.key, "10")
  }

  test("flushable aggregate rule") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1k") {
      runQueryAndCompare("select distinct l_partkey from lineitem") {
        df =>
          val executedPlan = getExecutedPlan(df)
          assert(
            executedPlan.exists(plan => plan.isInstanceOf[RegularHashAggregateExecTransformer]))
          assert(
            executedPlan.exists(plan => plan.isInstanceOf[FlushableHashAggregateExecTransformer]))
      }
    }
  }

  test("flushable aggregate rule - single-partition partial aggregate") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withTempView("single_partition") {
        spark
          .range(0, 10, 1, 1)
          .selectExpr("id % 2 as k")
          .createOrReplaceTempView("single_partition")
        val query = "select k, count(*) from single_partition group by k"
        def checkFlushablePartialAggregate(): Unit = {
          runQueryAndCompare(query) {
            df =>
              val executedPlan = getExecutedPlan(df)
              assert(!executedPlan.exists(_.isInstanceOf[ShuffleExchangeLike]))
              assert(executedPlan.exists(_.isInstanceOf[FlushableHashAggregateExecTransformer]))
          }
        }
        if (combinesAdjacentAggregates) {
          // Spark combines the partial and final aggregates into one Complete aggregate, so there
          // is no partial aggregate left to make flushable.
          runQueryAndCompare(query) {
            df =>
              val executedPlan = getExecutedPlan(df)
              assert(!executedPlan.exists(_.isInstanceOf[ShuffleExchangeLike]))
              assert(!executedPlan.exists(_.isInstanceOf[FlushableHashAggregateExecTransformer]))
              assert(executedPlan.exists {
                case agg: RegularHashAggregateExecTransformer =>
                  agg.aggregateExpressions.nonEmpty &&
                  agg.aggregateExpressions.forall(_.mode == Complete)
                case _ => false
              })
          }
          // The partial aggregate is still made flushable when Spark doesn't combine it.
          withSQLConf("spark.sql.execution.combineAdjacentAggregation" -> "false") {
            checkFlushablePartialAggregate()
          }
        } else {
          checkFlushablePartialAggregate()
        }
      }
    }
  }

  test("flushable aggregate rule - count distinct keeps partial merge regular") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1k") {
      runQueryAndCompare(
        "select count(distinct l_partkey), count(*) from lineitem group by l_orderkey") {
        df =>
          val executedPlan = getExecutedPlan(df)
          val regularAggCount = executedPlan.count {
            plan => plan.isInstanceOf[RegularHashAggregateExecTransformer]
          }
          val flushableAggCount = executedPlan.count {
            plan => plan.isInstanceOf[FlushableHashAggregateExecTransformer]
          }
          assert(
            regularAggCount == 2,
            s"expected 2 regular hash aggregates in one-distinct pipeline, got $regularAggCount")
          assert(
            flushableAggCount == 2,
            s"expected 2 flushable hash aggregates in one-distinct pipeline, got" +
              s" $flushableAggCount")
      }
    }
  }

  test("flushable aggregate rule - vanilla distinct-partial keeps partial merge regular") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withTable("flush_distinct_src") {
        spark
          .range(0, 30000, 1, 10)
          .selectExpr("id % 28000 as z")
          .selectExpr("z % 3 as k", "z")
          .write
          .format("parquet")
          .saveAsTable("flush_distinct_src")
        // histogram_numeric is not offloaded, so the distinct-partial aggregate runs in vanilla
        // Spark on top of the offloaded PartialMerge aggregate. The raw histogram depends on input
        // order, so only the sum of its counts is compared.
        val sql =
          """
            |select k, count(distinct z), count(*),
            |  aggregate(histogram_numeric(distinct z, 5), 0D, (acc, e) -> acc + e.y)
            |from flush_distinct_src group by k
            |""".stripMargin
        // With useObjectHashAggregateExec=false the vanilla aggregates are SortAggregateExec, which
        // reads its child through a local sort; with columnar sort off that sort is a SortExec.
        Seq(
          Seq(SQLConf.USE_OBJECT_HASH_AGG.key -> "true"),
          Seq(SQLConf.USE_OBJECT_HASH_AGG.key -> "false"),
          Seq(
            SQLConf.USE_OBJECT_HASH_AGG.key -> "false",
            GlutenConfig.COLUMNAR_SORT_ENABLED.key -> "false")
        ).foreach {
          confs =>
            withSQLConf(confs: _*) {
              runQueryAndCompare(sql) {
                df =>
                  val distinctPartialAggs = getExecutedPlan(df).collect {
                    case agg: BaseAggregateExec
                        if agg.aggregateExpressions.exists(
                          e => e.isDistinct && e.mode == Partial) =>
                      agg
                  }
                  assert(
                    distinctPartialAggs.nonEmpty &&
                      distinctPartialAggs.forall(!_.isInstanceOf[HashAggregateExecTransformer]),
                    "expected the distinct-partial aggregate to run in vanilla Spark"
                  )
                  val partialMergeAggs = distinctPartialAggs.flatMap(_.collectFirst {
                    case agg: HashAggregateExecTransformer
                        if agg.aggregateExpressions.forall(_.mode == PartialMerge) =>
                      agg
                  })
                  assert(
                    partialMergeAggs.nonEmpty,
                    "expected an offloaded PartialMerge aggregate below the distinct-partial one")
                  assert(
                    partialMergeAggs.forall(!_.isInstanceOf[FlushableHashAggregateExecTransformer]),
                    "the PartialMerge aggregate below the distinct-partial aggregate must not be " +
                      "flushable"
                  )
              }
            }
        }
      }
    }
  }

  test("flushable aggregate rule - distinct feeding a join keeps final agg regular") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1k") {
      // The join key is a strict subset of the distinct keys, so the distinct's final aggregate
      // is repartitioned by a following exchange and thus visited by FlushableHashAggregateRule.
      // Flushing it would emit duplicate distinct keys and inflate the join output.
      runQueryAndCompare("""
                           |select count(*) from orders
                           |left join (select distinct l_orderkey, l_partkey from lineitem) d
                           |  on o_orderkey = d.l_orderkey
                           |""".stripMargin) {
        df =>
          val executedPlan = getExecutedPlan(df)
          val groupingOnlyFinalAggs = executedPlan.collect {
            case agg: HashAggregateExecTransformer
                if agg.aggregateExpressions.isEmpty &&
                  agg.requiredChildDistributionExpressions.isDefined =>
              agg
          }
          assert(
            groupingOnlyFinalAggs.nonEmpty,
            "expected the distinct's final aggregate in the plan")
          assert(
            groupingOnlyFinalAggs.forall(
              agg => !agg.isInstanceOf[FlushableHashAggregateExecTransformer]),
            "the final aggregate of a grouping-only aggregation must not be flushable"
          )
      }
    }
  }

  test("flushable aggregate decimal sum") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1k") {
      runQueryAndCompare("select sum(l_quantity) from lineitem") {
        df =>
          val executedPlan = getExecutedPlan(df)
          assert(
            executedPlan.exists(plan => plan.isInstanceOf[RegularHashAggregateExecTransformer]))
          assert(
            executedPlan.exists(plan => plan.isInstanceOf[FlushableHashAggregateExecTransformer]))
      }
    }
  }

  test("flushable aggregate rule - double sum when floatingPointMode is strict") {
    withSQLConf(
      VeloxConfig.MAX_PARTIAL_AGGREGATION_MEMORY.key -> "100",
      VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_INPUT.key -> "false",
      GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "2",
      VeloxConfig.FLOATING_POINT_MODE.key -> "strict"
    ) {
      withTempView("t1") {
        import testImplicits._
        Seq((24.621d, 1), (12.14d, 1), (0.169d, 1), (6.865d, 1), (1.879d, 1), (16.326d, 1))
          .toDF("c1", "c2")
          .createOrReplaceTempView("t1")
        runQueryAndCompare("select c2, cast(sum(c1) as bigint) from t1 group by c2") {
          df =>
            {
              assert(
                getExecutedPlan(df).count(
                  plan => {
                    plan.isInstanceOf[RegularHashAggregateExecTransformer]
                  }) == 2)
            }
        }
      }
    }
  }

  test("flushable aggregate rule - double sum when floatingPointMode is loose") {
    withSQLConf(
      VeloxConfig.FLOATING_POINT_MODE.key -> "loose"
    ) {
      withTempView("t1") {
        import testImplicits._
        Seq((24.6d, 1), (12.1d, 1), (0.1d, 1), (6.8d, 1), (1.8d, 1), (16.3d, 1))
          .toDF("c1", "c2")
          .createOrReplaceTempView("t1")
        runQueryAndCompare("select c2, cast(sum(c1) as bigint) from t1 group by c2") {
          df =>
            {
              assert(
                getExecutedPlan(df).count(
                  plan => {
                    plan.isInstanceOf[RegularHashAggregateExecTransformer]
                  }) == 1)
              assert(
                getExecutedPlan(df).count(
                  plan => {
                    plan.isInstanceOf[FlushableHashAggregateExecTransformer]
                  }) == 1)
            }
        }
      }
    }
  }
}

object VeloxAggregateFunctionsSuite {
  val GROUP_SETS_TEST_SQL: String =
    "select l_orderkey, l_partkey, sum(l_suppkey) from lineitem " +
      "where l_orderkey < 3 group by ROLLUP(l_orderkey, l_partkey) " +
      "order by l_orderkey, l_partkey "
}
