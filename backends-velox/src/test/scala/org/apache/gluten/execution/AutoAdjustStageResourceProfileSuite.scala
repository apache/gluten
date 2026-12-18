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
import org.apache.spark.annotation.Experimental
import org.apache.spark.sql.execution.{ApplyResourceProfileExec, ColumnarShuffleExchangeExec, CommandResultExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike
import org.apache.spark.sql.internal.SQLConf

@Experimental
class AutoAdjustStageResourceProfileSuite
  extends VeloxWholeStageTransformerSuite
  with AdaptiveSparkPlanHelper {
  protected val rootPath: String = getClass.getResource("/").getPath
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.shuffle.partitions", "5")
      .set("spark.memory.offHeap.size", "2g")
      .set("spark.unsafe.exceptionOnMemoryLeak", "true")
      .set("spark.sql.adaptive.enabled", "true")
      .set(GlutenConfig.AUTO_ADJUST_STAGE_RESOURCE_PROFILE_ENABLED.key, "true")
  }

  override def beforeAll(): Unit = {
    super.beforeAll()

    spark
      .range(100)
      .selectExpr("cast(id % 3 as int) as c1", "id as c2")
      .write
      .format("parquet")
      .saveAsTable("tmp1")
    spark
      .range(100)
      .selectExpr("cast(id % 9 as int) as c1")
      .write
      .format("parquet")
      .saveAsTable("tmp2")
    spark
      .range(100)
      .selectExpr("cast(id % 3 as int) as c1", "cast(id % 9 as int) as c2")
      .write
      .format("parquet")
      .saveAsTable("tmp3")
  }

  override protected def afterAll(): Unit = {
    spark.sql("drop table tmp1")
    spark.sql("drop table tmp2")
    spark.sql("drop table tmp3")

    super.afterAll()
  }

  private def collectColumnarToRow(plan: SparkPlan): Int = {
    collect(plan) { case v: VeloxColumnarToRowExec => v }.size
  }

  private def collectColumnarShuffleExchange(plan: SparkPlan): Int = {
    collect(plan) { case c: ColumnarShuffleExchangeExec => c }.size
  }

  private def collectShuffleExchange(plan: SparkPlan): Seq[ShuffleExchangeLike] = {
    collect(plan) { case c: ShuffleExchangeLike => c }
  }

  private def collectApplyResourceProfileExec(plan: SparkPlan): Int = {
    plan match {
      case command: CommandResultExec =>
        collectApplyResourceProfileExec(command.commandPhysicalPlan)
      case _ =>
        collect(plan) { case c: ApplyResourceProfileExec => c }.size
    }
  }

  test("stage contains fallback nodes and apply new resource profile") {
    withSQLConf(
      GlutenConfig.COLUMNAR_SHUFFLE_ENABLED.key -> "false",
      GlutenConfig.AUTO_ADJUST_STAGE_RESOURCES_OFFHEAP_RATIO.key -> "0.6",
      GlutenConfig.AUTO_ADJUST_STAGE_RESOURCES_FALLEN_NODE_RATIO_THRESHOLD.key -> "0.1"
    ) {
      runQueryAndCompare("select c1, count(*) from tmp1 group by c1") {
        df =>
          val plan = df.queryExecution.executedPlan
          // scalastyle:off
          // format: off
          /*
            VeloxColumnarToRow
            +- ^(7) HashAggregateTransformer(keys=[c1#22], functions=[count(1)], isStreamingAgg=false, output=[c1#22, count(1)#33L])
               +- ^(7) InputIteratorTransformer[c1#22, count#37L]
                  +- RowToVeloxColumnar
                     +- AQEShuffleRead coalesced
                        +- ShuffleQueryStage 0
                           +- Exchange hashpartitioning(c1#22, 5), ENSURE_REQUIREMENTS, [plan_id=615]
                              +- ApplyResourceProfile Profile: id = 0, executor resources: cores -> name: cores, amount: 1, script: , vendor: ,memory -> name: memory, amount: 1024, script: , vendor: ,offHeap -> name: offHeap, amount: 2048, script: , vendor: , task resources: cpus -> name: cpus, amount: 1.0
                                 +- VeloxColumnarToRow
                                    +- ^(6) FlushableHashAggregateTransformer(keys=[c1#22], functions=[partial_count(1)], isStreamingAgg=false, output=[c1#22, count#37L])
                                       +- ^(6) FileFileSourceScanExecTransformer parquet default.tmp1[c1#22] Batched: true, DataFilters: [],
           */
          // format: on
          // scalastyle:on
          assert(collectColumnarShuffleExchange(plan) == 0)
          assert(collectShuffleExchange(plan).size == 1)

          val wholeQueryColumnarToRow = collectColumnarToRow(plan)
          assert(wholeQueryColumnarToRow == 2)

          val applyResourceProfileExec = collectApplyResourceProfileExec(plan)
          // here we can't check the applied resource profile since
          // ResourceProfiles are only supported on YARN and Kubernetes
          // with dynamic allocation enabled. In testing mode, we apply
          // default resource profile to make sure ut works.
          assert(applyResourceProfileExec == 1)
      }
    }
  }

  test("Structural Spark nodes should not be counted as fallback nodes") {
    withSQLConf(
      GlutenConfig.AUTO_ADJUST_STAGE_RESOURCES_FALLEN_NODE_RATIO_THRESHOLD.key -> "0.5",
      SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true"
    ) {
      runQueryAndCompare(
        """
          |SELECT /*+ BROADCAST(t2) */ t1.c1, t2.c1
          |FROM tmp1 t1
          |JOIN (
          |  SELECT /*+ REBALANCE(c1) */ c1
          |  FROM tmp2
          |) t2
          |ON t1.c1 = t2.c1
          |""".stripMargin) {
        // scalastyle:off
        // format: off
        /*
        ColumnarBroadcastExchange HashedRelationBroadcastMode(List(cast(input[0, int, false] as bigint)),false), [plan_id=1267]
          +- AQEShuffleRead coalesced
            +- ShuffleQueryStage 0
                +- ColumnarExchange hashpartitioning(c1#10, 5), REBALANCE_PARTITIONS_BY_COL, [c1#10], [plan_id=1194], [shuffle_writer_type=hash], [output=[c1#10: int]]
                    +- VeloxResizeBatches
                      +- ^(1) ProjectExecTransformer [hash(c1#10, 42) AS hash_partition_key#31, c1#10]
                        +- ^(1) FilterExecTransformer isnotnull(c1#10)
                          +- ^(1) FileFileSourceScanExecTransformer parquet spark_catalog.default.tmp2[c1#10] Batched: true, DataFilters: [isnotnull(c1#10)]
        */
        // format: on
        // scalastyle:on
        df => assert(collectApplyResourceProfileExec(df.queryExecution.executedPlan) == 0)
      }
    }
  }

  test("Apply new resource profile when whole stage fallback") {
    withSQLConf(
      GlutenConfig.COLUMNAR_FALLBACK_PREFER_COLUMNAR.key -> "false",
      GlutenConfig.COLUMNAR_FALLBACK_IGNORE_ROW_TO_COLUMNAR.key -> "false",
      GlutenConfig.COLUMNAR_WHOLESTAGE_FALLBACK_THRESHOLD.key -> "1"
    ) {
      runQueryAndCompare(
        "select " +
          "java_method('java.lang.Integer', 'signum', tmp1.c1), count(*) " +
          "from tmp1 group by java_method('java.lang.Integer', 'signum', tmp1.c1)") {
        // scalastyle:off
        // format: off
        /*
        ResultQueryStage 1
        +- ApplyResourceProfile Profile: id = 0,
            +- *(3) HashAggregate(keys=[_nondeterministic#25], functions=[count(1)], output=[java_method(java.lang.Integer, signum, c1)#23, count(1)#24L])
              +- AQEShuffleRead coalesced
                  +- ShuffleQueryStage 0
                    +- Exchange hashpartitioning(_nondeterministic#25, 5), ENSURE_REQUIREMENTS, [plan_id=1275]
                        +- ApplyResourceProfile Profile: id = 0,
                          +- *(2) HashAggregate(keys=[_nondeterministic#25], functions=[partial_count(1)], output=[_nondeterministic#25, count#27L])
                              +- Project [java_method(java.lang.Integer, signum, c1#9, true) AS _nondeterministic#25]
                                +- *(1) ColumnarToRow
                                    +- FileScan parquet spark_catalog.default.tmp1[c1#9] Batched: true, DataFilters: [],
         */
        // format: on
        // scalastyle:on
        df => assert(collectApplyResourceProfileExec(df.queryExecution.executedPlan) == 2)
      }
    }
  }

  test("Apply new resource profile to a direct data-writing stage") {
    withSQLConf(
      GlutenConfig.NATIVE_WRITER_ENABLED.key -> "false",
      GlutenConfig.COLUMNAR_FALLBACK_PREFER_COLUMNAR.key -> "false",
      GlutenConfig.COLUMNAR_FALLBACK_IGNORE_ROW_TO_COLUMNAR.key -> "false",
      GlutenConfig.AUTO_ADJUST_STAGE_RESOURCES_FALLEN_NODE_RATIO_THRESHOLD.key -> "0.1"
    ) {
      withTable("t") {
        spark.sql("CREATE TABLE t (c1 STRING) USING parquet")
        runQueryAndCompare(s"""
                              |INSERT OVERWRITE TABLE t
                              |SELECT java_method('java.lang.Integer', 'signum', c1)
                              |FROM tmp1
                              |""".stripMargin) {
          df =>
            val plan = df.queryExecution.executedPlan
            // scalastyle:off
            // format: off
            /*
            CommandResult <empty>
              +- Execute InsertIntoHadoopFsRelationCommand
                  +- ApplyResourceProfile Profile: id = 0,
                    +- WriteFiles
                        +- VeloxColumnarToRow
                          +- ^(2) ProjectExecTransformer [java_method(java.lang.Integer, signum, c1)#17 AS c1#18]
                              +- ^(2) InputIteratorTransformer[java_method(java.lang.Integer, signum, c1)#17]
                                +- RowToVeloxColumnar
                                    +- Project [java_method(java.lang.Integer, signum, c1#10, true) AS java_method(java.lang.Integer, signum, c1)#17]
                                      +- VeloxColumnarToRow
                                          +- ^(1) FileFileSourceScanExecTransformer parquet spark_catalog.default.tmp1[c1#10] Batched: true, DataFilters: [],
             */
            // scalastyle:on
            // format: on
            assert(collectShuffleExchange(plan).isEmpty)
            assert(collectApplyResourceProfileExec(plan) == 1)
        }
      }
    }
  }

  test("Adjust all fallen stages when AQE is disabled") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      GlutenConfig.AUTO_ADJUST_STAGE_RESOURCES_FALLEN_NODE_RATIO_THRESHOLD.key -> "0.1") {
      runQueryAndCompare("""
                           |SELECT /*+ SHUFFLE_HASH(r) */ l.k
                           |FROM (
                           |  SELECT java_method('java.lang.Integer', 'signum', c1) AS k FROM tmp1
                           |) l
                           |JOIN (
                           |  SELECT java_method('java.lang.Integer', 'signum', c1) AS k FROM tmp2
                           |) r ON l.k = r.k
                           |""".stripMargin) {
        df =>
          val plan = df.queryExecution.executedPlan
          // scalastyle:off
          // format: off
          /*
          VeloxColumnarToRow
          +- ^(5) ProjectExecTransformer [k#18]
            +- ^(5) ShuffledHashJoinExecTransformer [k#18], [k#19], Inner, BuildRight
                :- ^(5) InputIteratorTransformer[k#18]
                :  +- ColumnarExchange hashpartitioning(k#18, 5), ENSURE_REQUIREMENTS, [k#18], [plan_id=1121], [shuffle_writer_type=hash], [output=[k#18: string]]
                :     +- ApplyResourceProfile Profile: id = 0,
                :        +- VeloxResizeBatches
                :           +- ^(2) ProjectExecTransformer [hash(k#18, 42) AS hash_partition_key#22, k#18]
                :              +- ^(2) FilterExecTransformer isnotnull(k#18)
                :                 +- ^(2) InputIteratorTransformer[k#18]
                :                    +- RowToVeloxColumnar
                :                       +- Project [java_method(java.lang.Integer, signum, c1#10, true) AS k#18]
                :                          +- VeloxColumnarToRow
                :                             +- ^(1) FileFileSourceScanExecTransformer parquet spark_catalog.default.tmp1[c1#10] Batched: true,
                +- ^(5) InputIteratorTransformer[k#19]
                  +- ColumnarExchange hashpartitioning(k#19, 5), ENSURE_REQUIREMENTS, [k#19], [plan_id=1125], [shuffle_writer_type=hash], [output=[k#19: string]]
                      +- ApplyResourceProfile Profile: id = 0,
                        +- VeloxResizeBatches
                            +- ^(4) ProjectExecTransformer [hash(k#19, 42) AS hash_partition_key#23, k#19]
                              +- ^(4) FilterExecTransformer isnotnull(k#19)
                                  +- ^(4) InputIteratorTransformer[k#19]
                                    +- RowToVeloxColumnar
                                        +- Project [java_method(java.lang.Integer, signum, c1#12, true) AS k#19]
                                          +- VeloxColumnarToRow
                                              +- ^(3) FileFileSourceScanExecTransformer parquet spark_catalog.default.tmp2[c1#12] Batched: true,
          */
          // format: on
          // scalastyle:on
          val shuffles = collectShuffleExchange(plan)
          assert(shuffles.size == 2)
          assert(collectApplyResourceProfileExec(plan) == 2)
      }
    }
  }

  test("Keep cache population columnar when AQE is disabled") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "false",
      GlutenConfig.AUTO_ADJUST_STAGE_RESOURCES_FALLEN_NODE_RATIO_THRESHOLD.key -> "0.1"
    ) {
      runQueryAndCompare(
        """
          |SELECT c2 + 1 AS v
          |FROM tmp1
          |WHERE java_method('java.lang.Long', 'toString', c2) <> '0'""".stripMargin,
        cache = true
      ) {
        df =>
          val plan = df.queryExecution.executedPlan
          // scalastyle:off
          // format: off
          /*
          ApplyResourceProfile Profile: id = 0,
          +- InMemoryTableScan [v#15L]
                +- InMemoryRelation [v#15L], StorageLevel(disk, memory, deserialized, 1 replicas)
                      +- ApplyResourceProfile Profile: id = 0,
                        +- ^(2) ProjectExecTransformer [(c2#10L + 1) AS v#15L]
                            +- ^(2) InputIteratorTransformer[c2#10L]
                              +- RowToVeloxColumnar
                                  +- Filter NOT (java_method(java.lang.Long, toString, c2#10L, true) = 0)
                                    +- VeloxColumnarToRow
                                        +- ^(1) FileFileSourceScanExecTransformer parquet spark_catalog.default.tmp1[c2#10L] Batched: true,
          */
          // format: on
          // scalastyle:on
          val cachedPlan = plan
            .collectFirst { case scan: InMemoryTableScanExec => scan.relation.cachedPlan }
            .get
          assert(collectApplyResourceProfileExec(cachedPlan) == 1)
          assert(cachedPlan.supportsColumnar)
      }
    }
  }

  test("Adjust the nested shuffle stage when AQE is disabled") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      GlutenConfig.AUTO_ADJUST_STAGE_RESOURCES_FALLEN_NODE_RATIO_THRESHOLD.key -> "0.1") {
      runQueryAndCompare("""
                           |SELECT c1, COUNT(*) AS cnt
                           |FROM tmp1
                           |WHERE java_method('java.lang.Long', 'toString', c2) <> '0'
                           |GROUP BY c1
                           |ORDER BY cnt, c1
                           |""".stripMargin) {
        df =>
          val plan = df.queryExecution.executedPlan
          // scalastyle:off
          // format: off
          /*
          VeloxColumnarToRow
          +- ^(4) SortExecTransformer [cnt#20L ASC NULLS FIRST, c1#10 ASC NULLS FIRST], true, 0
            +- ^(4) InputIteratorTransformer[c1#10, cnt#20L]
                +- ColumnarExchange rangepartitioning(cnt#20L ASC NULLS FIRST, c1#10 ASC NULLS FIRST, 5), ENSURE_REQUIREMENTS, [plan_id=1052], [shuffle_writer_type=hash], [output=[c1#10: int, cnt#20: bigint]]
                  +- VeloxResizeBatches
                      +- ^(3) HashAggregateTransformer(keys=[c1#10], functions=[count(1)], isStreamingAgg=false, output=[c1#10, cnt#20L])
                        +- ^(3) InputIteratorTransformer[c1#10, count#23L]
                            +- ColumnarExchange hashpartitioning(c1#10, 5), ENSURE_REQUIREMENTS, [c1#10, count#23L], [plan_id=1046], [shuffle_writer_type=hash], [output=[c1#10: int, count#23: bigint]]
                              +- ApplyResourceProfile Profile: id = 0,
                                  +- VeloxResizeBatches
                                    +- ^(2) ProjectExecTransformer [hash(c1#10, 42) AS hash_partition_key#25, c1#10, count#23L]
                                        +- ^(2) FlushableHashAggregateTransformer(keys=[c1#10], functions=[partial_count(1)], isStreamingAgg=false, output=[c1#10, count#23L])
                                          +- ^(2) ProjectExecTransformer [c1#10]
                                              +- ^(2) InputIteratorTransformer[c1#10, c2#11L]
                                                +- RowToVeloxColumnar
                                                    +- Filter NOT (java_method(java.lang.Long, toString, c2#11L, true) = 0)
                                                      +- VeloxColumnarToRow
                                                          +- ^(1) FileFileSourceScanExecTransformer parquet spark_catalog.default.tmp1[c1#10,c2#11L] Batched: true,
          */
          // format: on
          // scalastyle:on
          val shuffles = collectShuffleExchange(plan)
          assert(shuffles.size == 2)
          val innerShuffles = collectShuffleExchange(shuffles.head.child)
          assert(innerShuffles.size == 1)
          assert(innerShuffles.head.child.isInstanceOf[ApplyResourceProfileExec])
          assert(collectApplyResourceProfileExec(plan) == 1)
      }
    }
  }
}
