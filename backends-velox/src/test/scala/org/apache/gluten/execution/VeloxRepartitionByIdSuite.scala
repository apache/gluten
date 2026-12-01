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
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.SparkConf
import org.apache.spark.shuffle.{ColumnarShuffleDependency, GlutenShuffleUtils}
import org.apache.spark.sql.{Column, DataFrame, Row}
import org.apache.spark.sql.execution.ColumnarShuffleExchangeExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf

class VeloxRepartitionByIdSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set(SQLConf.ANSI_ENABLED.key, "false")
  }

  // Dataset.repartitionById is only available since Spark 4.1, hence reflection.
  private def repartitionById(df: DataFrame, numPartitions: Int, partitionId: Column): DataFrame =
    df.getClass
      .getMethod("repartitionById", classOf[Int], classOf[Column])
      .invoke(df, Int.box(numPartitions), partitionId)
      .asInstanceOf[DataFrame]

  private def withPartitionIds(df: DataFrame): DataFrame =
    df.select(spark_partition_id().as("pid"), col("*"))

  // withSQLConf returns Unit before Spark 4.0.
  private def vanilla(f: => DataFrame): Seq[Row] = {
    var rows: Seq[Row] = Nil
    withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
      val df = f
      rows = df.collect().toSeq
      val plan = getExecutedPlan(df)
      assert(plan.exists(_.isInstanceOf[ShuffleExchangeExec]), s"expected vanilla plan:\n$plan")
    }
    rows
  }

  private def assertNativePassThrough(df: DataFrame, numPartitions: Int): Unit = {
    val plan = getExecutedPlan(df)
    val shims = SparkShimLoader.getSparkShims
    assert(
      plan.exists {
        case e: ColumnarShuffleExchangeExec =>
          val nativeName = e.columnarShuffleDependency match {
            case d: ColumnarShuffleDependency[_, _, _] => d.nativePartitioning.getShortName
            case _ => ""
          }
          shims.getShufflePartitionIdPassThrough(e.outputPartitioning).isDefined &&
          e.outputPartitioning.numPartitions == numPartitions &&
          nativeName == GlutenShuffleUtils.PartitionIdPassThroughShortName
        case _ => false
      },
      s"no native pass-through exchange in plan:\n$plan"
    )
    assert(!plan.exists(_.isInstanceOf[ShuffleExchangeExec]), s"vanilla shuffle in plan:\n$plan")
  }

  private def checkAgainstVanilla(numPartitions: Int)(f: => DataFrame): Seq[Row] = {
    var expected: Seq[Row] = Nil
    Seq("true", "false").foreach {
      aqe =>
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
          expected = vanilla(withPartitionIds(f))
          val df = withPartitionIds(f)
          checkAnswer(df, expected)
          assertNativePassThrough(df, numPartitions)
        }
    }
    expected
  }

  testWithMinSparkVersion("in-range partition ids", "4.1") {
    val n = 7
    val rows = checkAgainstVanilla(n) {
      repartitionById(
        spark
          .range(0, 1000, 1, 5)
          .select(col("id"), (col("id") % n).cast("int").as("p"), col("id").cast("string").as("s")),
        n,
        col("p"))
    }
    assert(rows.forall(r => r.getInt(0) == r.getInt(2)))
    assert(rows.map(_.getInt(0)).toSet == (0 until n).toSet)
  }

  testWithMinSparkVersion("negative and out-of-range ids use pmod", "4.1") {
    val n = 10
    val rows = checkAgainstVanilla(n) {
      repartitionById(
        spark.range(0, 100, 1, 3).select(col("id"), (col("id") * 3 - 50).cast("int").as("p")),
        n,
        col("p"))
    }
    assert(rows.forall(r => r.getInt(0) == Math.floorMod(r.getInt(2), n)))
  }

  testWithMinSparkVersion("null partition id goes to partition 0", "4.1") {
    val n = 5
    val rows = checkAgainstVanilla(n) {
      repartitionById(
        spark
          .range(0, 200, 1, 4)
          .select(
            col("id"),
            when(col("id") % 3 === 0, lit(null)).otherwise((col("id") % n).cast("int")).as("p")),
        n,
        col("p"))
    }
    assert(rows.filter(_.isNullAt(2)).forall(_.getInt(0) == 0))
    assert(rows.exists(_.isNullAt(2)))
  }

  testWithMinSparkVersion("nested and string payload columns pass through", "4.1") {
    val n = 4
    checkAgainstVanilla(n) {
      repartitionById(
        spark
          .range(0, 300, 1, 3)
          .select(
            (col("id") % n).cast("int").as("p"),
            struct(col("id").as("a"), concat(lit("v"), col("id").cast("string")).as("b")).as("st"),
            array(col("id"), col("id") + 1).as("arr")
          ),
        n,
        col("p")
      )
    }
  }

  testWithMinSparkVersion("AQE coalescing keeps the requested partition count", "4.1") {
    val n = 50
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
      SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "1MB"
    ) {
      def q: DataFrame =
        repartitionById(
          spark.range(0, 2000, 1, 4).select(col("id"), (col("id") % n).cast("int").as("p")),
          n,
          col("p"))
      val expected = vanilla(withPartitionIds(q))
      val df = withPartitionIds(q)
      checkAnswer(df, expected)
      assertNativePassThrough(df, n)
      assert(q.rdd.getNumPartitions == n)
    }
  }

  testWithMinSparkVersion("groupBy on the id column reuses the pass-through shuffle", "4.1") {
    val n = 10
    def q: DataFrame =
      repartitionById(
        spark.range(0, 500, 1, 3).select((col("id") % n).cast("int").as("p"), col("id")),
        n,
        col("p"))
        .groupBy(col("p"))
        .agg(sum(col("id")).as("s"))
    val expected = vanilla(q)
    val df = q
    checkAnswer(df, expected)
    val plan = getExecutedPlan(df)
    assert(plan.count(_.isInstanceOf[ColumnarShuffleExchangeExec]) == 1, plan)
  }
}
