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

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions.col

/**
 * Native union tests that don't need the functions MiscOperatorSuite registers, so they also run on
 * Spark 4.2+, where MiscOperatorSuite is ignored (GLUTEN-13179).
 */
class VeloxUnionSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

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
      .set(
        "spark.sql.catalog.testcat",
        "org.apache.spark.sql.connector.catalog.InMemoryTableCatalog")
  }

  test("union_all two tables with known partitioning") {
    withSQLConf(GlutenConfig.NATIVE_UNION_ENABLED.key -> "true") {
      compareDfResultsAgainstVanillaSpark(
        () => {
          val df1 = spark.sql("select l_orderkey as orderkey from lineitem")
          val df2 = spark.sql("select o_orderkey as orderkey from orders")
          df1.repartition(5).union(df2.repartition(5))
        },
        compareResult = true,
        checkGlutenPlan[UnionExecTransformer]
      )

      compareDfResultsAgainstVanillaSpark(
        () => {
          val df1 = spark.sql("select l_orderkey as orderkey from lineitem")
          val df2 = spark.sql("select o_orderkey as orderkey from orders")
          df1.repartition(5).union(df2.repartition(6))
        },
        compareResult = true,
        checkGlutenPlan[ColumnarUnionExec]
      )
    }
  }

  test("union_all with range-repartitioned children") {
    // A range shuffle creates fewer partitions than requested when there are fewer distinct keys.
    def rangeRepartition(end: Long): DataFrame =
      spark.range(0, end, 1, 2).toDF().repartitionByRange(50, col("id"))
    withSQLConf(GlutenConfig.NATIVE_UNION_ENABLED.key -> "true") {
      compareDfResultsAgainstVanillaSpark(
        () => rangeRepartition(6).union(rangeRepartition(7)),
        compareResult = true,
        checkGlutenPlan[ColumnarUnionExec]
      )
      // Aliases turn the output partitioning into a collection of range partitionings.
      val aliases = Seq(col("id").as("a"), col("id").as("b"))
      compareDfResultsAgainstVanillaSpark(
        () =>
          rangeRepartition(6).select(aliases: _*).union(rangeRepartition(7).select(aliases: _*)),
        compareResult = true,
        checkGlutenPlan[ColumnarUnionExec]
      )
      // Only one child is range partitioned, second or first.
      compareDfResultsAgainstVanillaSpark(
        () =>
          spark.range(0, 100, 1, 2).toDF().repartition(50, col("id")).union(rangeRepartition(6)),
        compareResult = true,
        checkGlutenPlan[ColumnarUnionExec]
      )
      compareDfResultsAgainstVanillaSpark(
        () =>
          rangeRepartition(6).union(spark.range(0, 100, 1, 2).toDF().repartition(50, col("id"))),
        compareResult = true,
        checkGlutenPlan[ColumnarUnionExec]
      )
    }
  }

  testWithMinSparkVersion("native union keeps the keyed partitioning of a union", "4.3") {
    withTable("testcat.ns.nu1", "testcat.ns.nu2", "nu_t1") {
      Seq("nu1", "nu2").foreach {
        t => sql(s"CREATE TABLE testcat.ns.$t (id BIGINT, data STRING) PARTITIONED BY (id)")
      }
      sql("INSERT INTO testcat.ns.nu1 VALUES (3, 'c'), (4, 'd')")
      sql("INSERT INTO testcat.ns.nu2 VALUES (1, 'a'), (2, 'b')")
      sql("CREATE TABLE nu_t1 (id BIGINT, x STRING) USING parquet")
      sql("INSERT INTO nu_t1 VALUES (1, 'x'), (2, 'x'), (3, 'x'), (4, 'x')")

      withSQLConf(
        GlutenConfig.NATIVE_UNION_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.sources.v2.bucketing.enabled" -> "true",
        "spark.sql.sources.v2.bucketing.shuffle.enabled" -> "true"
      ) {
        val df = sql("""
                       |SELECT u.id, u.data, t.x
                       |FROM (SELECT * FROM testcat.ns.nu1 UNION ALL SELECT * FROM testcat.ns.nu2) u
                       |JOIN nu_t1 t ON u.id = t.id
                       |""".stripMargin)
        checkAnswer(
          df,
          Seq(Row(1L, "a", "x"), Row(2L, "b", "x"), Row(3L, "c", "x"), Row(4L, "d", "x")))
        // Since SPARK-57881 the union concatenates its children's partitions, one per partition
        // key, and the shuffle of the other side follows that layout, so the union is not replaced
        // with UnionExecTransformer, which merges the same-index partitions of its children.
        val plan = df.queryExecution.executedPlan
        assert(plan.collect { case u: UnionExecTransformer => u }.isEmpty, plan)
        val unions = plan.collect { case u: ColumnarUnionExec => u }
        assert(unions.size == 1, plan)
        assert(unions.head.outputPartitioning.numPartitions == 4, plan)
      }
    }
  }
}
