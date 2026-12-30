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

import org.apache.gluten.backendsapi.velox.VeloxListenerApi
import org.apache.gluten.config.{GlutenConfig, GlutenCoreConfig, VeloxConfig}
import org.apache.gluten.exception.GlutenException
import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators
import org.apache.gluten.memory.memtarget.ThrowOnOomMemoryTarget.OutOfMemoryException
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.utils.Arm
import org.apache.gluten.vectorized.HashJoinBuilder

import org.apache.spark.{SparkConf, SparkEnv, SparkException}
import org.apache.spark.memory.GlobalOffHeapMemory
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, AttributeSet, Coalesce, Expression, GreaterThan, IsNull, Literal, Or}
import org.apache.spark.sql.execution.{ColumnarBroadcastExchangeExec, ColumnarBuildSideRelation, ColumnarSubqueryBroadcastExec, InputIteratorTransformer, SerializedHashTableBroadcastRelation, SQLExecution}
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.joins.BuildSideRelation
import org.apache.spark.sql.execution.joins.HashedRelationBroadcastMode
import org.apache.spark.sql.execution.unsafe.UnsafeColumnarBuildSideRelation
import org.apache.spark.sql.functions.broadcast
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.task.TaskResources

import scala.concurrent.duration.DurationInt

class VeloxHashJoinSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  import testImplicits._

  override def beforeAll(): Unit = {
    super.beforeAll()
  }

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.unsafe.exceptionOnMemoryLeak", "true")

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    VeloxBroadcastBuildSideCache.cleanAll()
  }

  override protected def afterEach(): Unit = {
    try {
      VeloxBroadcastBuildSideCache.cleanAll()
    } finally {
      super.afterEach()
    }
  }

  private def collectBroadcastRelations(df: org.apache.spark.sql.DataFrame)
      : Seq[BuildSideRelation] = {
    collectWithSubqueries(df.queryExecution.executedPlan) {
      case exchange: ColumnarBroadcastExchangeExec =>
        exchange.executeBroadcast[BuildSideRelation]().value
    }
  }

  test("generate hash join plan - v1") {
    withSQLConf(
      ("spark.sql.autoBroadcastJoinThreshold", "-1"),
      ("spark.sql.adaptive.enabled", "false"),
      (GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key, "true")
    ) {
      createTPCHNotNullTables()
      val df = spark.sql("""select l_partkey from
                           | lineitem join part join partsupp
                           | on l_partkey = p_partkey
                           | and l_suppkey = ps_suppkey""".stripMargin)
      val plan = df.queryExecution.executedPlan
      val joins = plan.collect { case shj: ShuffledHashJoinExecTransformer => shj }
      // scalastyle:off println
      System.out.println(plan)
      // scalastyle:on println line=68 column=19
      assert(joins.length == 2)

      // Children of Join should be seperated into different `TransformContext`s.
      assert(joins.forall(_.children.forall(_.isInstanceOf[InputIteratorTransformer])))

      // WholeStageTransformer should be inserted for joins and its children separately.
      val wholeStages = plan.collect { case wst: WholeStageTransformer => wst }
      assert(wholeStages.length == 5)

      // Join should be in `TransformContext`
      val countSHJ = wholeStages.map {
        _.collectFirst {
          case _: InputIteratorTransformer => 0
          case _: ShuffledHashJoinExecTransformer => 1
        }.getOrElse(0)
      }.sum
      assert(countSHJ == 2)
    }
  }

  test("generate hash join plan - v2") {
    withSQLConf(
      ("spark.sql.autoBroadcastJoinThreshold", "-1"),
      ("spark.sql.adaptive.enabled", "false"),
      (GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key, "true"),
      ("spark.sql.sources.useV1SourceList", "avro")
    ) {
      createTPCHNotNullTables()
      val df = spark.sql("""select l_partkey from
                           | lineitem join part join partsupp
                           | on l_partkey = p_partkey
                           | and l_suppkey = ps_suppkey""".stripMargin)
      val plan = df.queryExecution.executedPlan
      val joins = plan.collect { case shj: ShuffledHashJoinExecTransformer => shj }
      assert(joins.length == 2)

      // The computing is combined into one single whole stage transformer.
      val wholeStages = plan.collect { case wst: WholeStageTransformer => wst }

      if (SparkShimLoader.getSparkVersion.startsWith("3.4.")) {
        assert(wholeStages.length == 3)
      } else {
        assert(wholeStages.length == 5)
      }

      // Join should be in `TransformContext`
      val countSHJ = wholeStages.map {
        _.collectFirst {
          case _: InputIteratorTransformer => 0
          case _: ShuffledHashJoinExecTransformer => 1
        }.getOrElse(0)
      }.sum

      assert(countSHJ == 2)
    }
  }

  test("ColumnarBuildSideRelation transform support multiple key columns") {
    Seq("true", "false").foreach(
      enabledOffheapBroadcast =>
        withSQLConf(
          VeloxConfig.VELOX_BROADCAST_BUILD_RELATION_USE_OFFHEAP.key ->
            enabledOffheapBroadcast) {
          withTable("t1", "t2") {
            val df1 =
              (0 until 50)
                .map(i => (i % 2, i % 3, s"${i % 25}"))
                .toDF("t1_c1", "t1_c2", "date")
                .as("df1")
            val df2 = (0 until 50)
              .map(i => (i % 11, i % 13, s"${i % 10}"))
              .toDF("t2_c1", "t2_c2", "date")
              .as("df2")
            df1.write.partitionBy("date").saveAsTable("t1")
            df2.write.partitionBy("date").saveAsTable("t2")

            val df = sql("""
                           |SELECT t1.date, t1.t1_c1, t2.t2_c2
                           |FROM t1
                           |JOIN t2 ON t1.date = t2.date
                           |WHERE t1.date=if(3 <= t2.t2_c2, if(3 < t2.t2_c1, 3, t2.t2_c1), t2.t2_c2)
                           |ORDER BY t1.date DESC, t1.t1_c1 DESC, t2.t2_c2 DESC
                           |LIMIT 1
                           |""".stripMargin)

            checkAnswer(df, Row("3", 1, 4) :: Nil)
            // collect the DPP plan.
            val subqueryBroadcastExecs = collectWithSubqueries(df.queryExecution.executedPlan) {
              case subqueryBroadcast: ColumnarSubqueryBroadcastExec => subqueryBroadcast
            }
            assert(subqueryBroadcastExecs.size == 2)
            val buildKeysAttrs = subqueryBroadcastExecs
              .flatMap(_.buildKeys)
              .map(e => e.collect { case a: AttributeReference => a })
            // the buildKeys function can accept expressions with multiple columns.
            assert(buildKeysAttrs.exists(_.size > 1))
          }
        })
  }

  test("duplicate projections") {
    withTable("t1", "t2", "t3") {
      Seq((1, 1), (2, 2)).toDF("c1", "c2").write.saveAsTable("t1")
      Seq(1, 2, 3).toDF("c1").write.saveAsTable("t2")
      Seq(1, 2, 3).toDF("c1").write.saveAsTable("t3")
      // Test HashProbe.
      val q1 =
        """
          |select tt1.* from
          |(select c1,c2, c2 as a,c2 as b from t1) tt1
          |left join t2
          |on tt1.c1 = t2.c1
          |""".stripMargin
      val q2 =
        """
          |select tt1.* from
          |(select c1, c2 as a,c2 as b from t1) tt1
          |left join t2
          |on tt1.c1 = t2.c1
          |limit 1
          |""".stripMargin
      val q3 =
        """
          |select tt1.* from
          |(select c1, c2 as a,c2 as b from t1) tt1
          |left join t2
          |on tt1.c1 = t2.c1
          |left join t3
          |on tt1.c1 = t3.c1
          |""".stripMargin
      val q4 =
        """
          |select tt1.* from
          |(select c1, c2, c2 from t1) tt1
          |left join t2
          |on tt1.c1 = t2.c1
          |""".stripMargin

      // Test FilterProject.
      val q5 =
        """
          |select c1, c2, a, b from
          |(select c1, c2, c2 as a, c2 as b, rand() as c from t1) tt1
          |where c > -1 and b > 1
          |""".stripMargin

      Seq(q1, q2, q3, q4, q5).foreach {
        runQueryAndCompare(_) { _ => }
      }
    }
  }

  test("Hash probe dynamic filter pushdown") {
    withSQLConf(
      VeloxConfig.HASH_PROBE_DYNAMIC_FILTER_PUSHDOWN_ENABLED.key -> "true",
      VeloxConfig.HASH_PROBE_BLOOM_FILTER_PUSHDOWN_MAX_SIZE.key -> "1048576"
    ) {
      withTable("probe_table", "build_table") {
        spark.sql("""
        CREATE TABLE probe_table USING PARQUET
        AS SELECT id as a FROM range(110001)
      """)

        spark.sql("""
        CREATE TABLE build_table USING PARQUET
        AS SELECT id * 1000 as b FROM range(220002)
      """)

        runQueryAndCompare(
          "SELECT a FROM probe_table JOIN build_table ON a = b"
        ) {
          df =>
            val join = find(df.queryExecution.executedPlan) {
              case _: BroadcastHashJoinExecTransformer => true
              case _ => false
            }
            assert(join.isDefined)
            val metrics = join.get.metrics
            assert(metrics.contains("bloomFilterBlocksByteSize"))
            assert(metrics("bloomFilterBlocksByteSize").value > 0)

            assert(metrics.contains("hashProbeDynamicFiltersProduced"))
            assert(metrics("hashProbeDynamicFiltersProduced").value == 1)
        }
      }
    }
  }

  test("Hash probe uses build-side bloom filter for left outer join misses") {
    withSQLConf(
      "spark.sql.autoBroadcastJoinThreshold" -> "-1",
      "spark.sql.adaptive.enabled" -> "false",
      GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "true",
      VeloxConfig.HASH_PROBE_DYNAMIC_FILTER_PUSHDOWN_ENABLED.key -> "true",
      VeloxConfig.HASH_PROBE_BLOOM_FILTER_PUSHDOWN_MAX_SIZE.key -> "1TB",
      VeloxConfig.HASH_PROBE_BLOOM_FILTER_BYPASS_MIN_ROWS.key -> "100",
      VeloxConfig.HASH_PROBE_BLOOM_FILTER_BYPASS_MIN_PCT.key -> "85"
    ) {
      val probe = spark.range(200000).selectExpr("id * 1000 + 1 AS probe_key")
      val build = spark.range(200000).selectExpr("id * 1000 AS build_key")

      withTempView("probe_table", "build_table") {
        probe.createOrReplaceTempView("probe_table")
        build.createOrReplaceTempView("build_table")

        runQueryAndCompare(
          "SELECT probe_key, build_key FROM probe_table " +
            "LEFT OUTER JOIN build_table ON probe_key = build_key"
        ) {
          df =>
            val join = df.queryExecution.executedPlan.collectFirst {
              case shj: ShuffledHashJoinExecTransformer => shj
            }
            assert(join.isDefined)
            val metrics = join.get.metrics
            assert(metrics("hashProbeBloomFilterTestedRows").value == 200000)
            assert(metrics("hashProbeBloomFilterAcceptedRows").value < 20000)
            assert(metrics("hashProbeBloomFilterBypassed").value == 0)
        }
      }
    }
  }

  test("anti join keeps build rows its filter can match through a null-tolerant expression") {
    withTempView("probe", "build") {
      withTempPath {
        dir =>
          Seq((1, 5), (2, 1)).toDF("k", "x").write.parquet(s"$dir/probe")
          Seq[(Int, Option[Int])]((1, None), (2, Some(3)))
            .toDF("k", "y")
            .write
            .parquet(s"$dir/build")
          spark.read.parquet(s"$dir/probe").createOrReplaceTempView("probe")
          spark.read.parquet(s"$dir/build").createOrReplaceTempView("build")
          // (1, 5) matches (1, null): coalesce(null, 0) = 0 < 5.
          for {
            driverSideBuild <- Seq(false, true)
            query <- Seq(
              "SELECT * FROM probe WHERE NOT EXISTS (SELECT 1 FROM build " +
                "WHERE probe.k = build.k AND probe.x > coalesce(build.y, 0))",
              "SELECT * FROM probe LEFT ANTI JOIN build " +
                "ON probe.k = build.k AND probe.x > nvl(build.y, 0)"
            )
          } {
            // The driver-side build computes the filter flags on its own, so check both builds.
            withSQLConf(
              "spark.sql.adaptive.enabled" -> (!driverSideBuild).toString,
              VeloxConfig.VELOX_DRIVER_SIDE_BROADCAST_HASH_TABLE_BUILD.key ->
                driverSideBuild.toString) {
              val df = spark.sql(query)
              checkAnswer(df, Seq(Row(2, 1)))
              assert(
                collect(df.queryExecution.executedPlan) {
                  case j: BroadcastHashJoinExecTransformer => j
                }.nonEmpty,
                query)
              assert(
                collectBroadcastRelations(df).exists(
                  _.isInstanceOf[SerializedHashTableBroadcastRelation]) == driverSideBuild,
                query)
            }
          }
      }
    }
  }

  test("anti join filter null propagation is decided per build column") {
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val z = AttributeReference("z", IntegerType)()
    val build = AttributeSet(Seq(y, z))
    def check(condition: Expression): Boolean =
      BroadcastHashJoinFilter.isNullOnNullBuildColumn(condition, build)
    assert(check(GreaterThan(x, y)))
    assert(check(GreaterThan(Add(x, y), z)))
    assert(check(GreaterThan(y, Literal(0))))
    assert(!check(GreaterThan(x, Coalesce(Seq(y, Literal(0))))))
    assert(!check(GreaterThan(Add(x, y), Coalesce(Seq(z, Literal(0))))))
    assert(!check(Or(GreaterThan(x, y), IsNull(y))))
    assert(!check(GreaterThan(x, Literal(0))))
  }

  test("Broadcast join preserves original cast expression in join keys") {
    withSQLConf(
      ("spark.sql.autoBroadcastJoinThreshold", "10MB"),
      ("spark.sql.adaptive.enabled", "false")
    ) {
      withTable("t1_int", "t2_long") {
        // Create table with INT column
        spark
          .range(100)
          .selectExpr("cast(id as int) as key", "id as value")
          .write
          .saveAsTable("t1_int")

        // Create table with LONG column
        spark.range(50).selectExpr("id as key", "id * 2 as value").write.saveAsTable("t2_long")

        // Join INT with LONG - Spark will insert cast(int to long) in join keys
        val query = """
          SELECT t1.key, t1.value, t2.value as value2
          FROM t1_int t1
          JOIN t2_long t2 ON t1.key = t2.key
          ORDER BY t1.key
        """

        runQueryAndCompare(query) {
          df =>
            // Check that broadcast join is used in Gluten execution
            val plan = df.queryExecution.executedPlan
            val broadcastJoins = plan.collect { case bhj: BroadcastHashJoinExecTransformer => bhj }
            assert(broadcastJoins.nonEmpty, "Should use broadcast hash join")
        }
      }
    }
  }

  test("Broadcast build mergeBatches: merged vs per-batch produce equivalent results") {
    Seq("true", "false").foreach {
      mergeBatches =>
        withSQLConf(
          VeloxConfig.VELOX_BROADCAST_BUILD_MERGE_BATCHES.key -> mergeBatches,
          "spark.sql.autoBroadcastJoinThreshold" -> "10MB",
          "spark.sql.adaptive.enabled" -> "false",
          // Force small batches so the build side has multiple batches to merge.
          GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "16"
        ) {
          withTable("t_probe", "t_build") {
            spark.range(200).selectExpr("id as key", "id * 2 as v").write.saveAsTable("t_probe")
            spark.range(50).selectExpr("id as key", "id + 1 as v").write.saveAsTable("t_build")

            val query =
              """
                |SELECT p.key, p.v, b.v AS bv
                |FROM t_probe p JOIN t_build b ON p.key = b.key
                |ORDER BY p.key
                |""".stripMargin

            runQueryAndCompare(query) {
              df =>
                val plan = df.queryExecution.executedPlan
                val bhj = plan.collect { case j: BroadcastHashJoinExecTransformer => j }
                assert(bhj.nonEmpty, s"Should use BHJ when mergeBatches=$mergeBatches")
            }
          }
        }
    }
  }

  test(
    "driver-side broadcast hash table build uses serialized relation and preserves join results") {
    withSQLConf(
      ("spark.sql.autoBroadcastJoinThreshold", "10MB"),
      ("spark.sql.adaptive.enabled", "false"),
      (VeloxConfig.VELOX_DRIVER_SIDE_BROADCAST_HASH_TABLE_BUILD.key, "true"),
      (VeloxConfig.VELOX_BROADCAST_BUILD_RELATION_USE_OFFHEAP.key, "true")
    ) {
      withTable("driver_build_fact", "driver_build_dim") {
        spark.range(
          0,
          200).selectExpr("id as k", "id % 11 as v").write.saveAsTable("driver_build_fact")
        spark.range(0, 50).selectExpr("id as k", "concat('dim_', cast(id as string)) as name").write
          .saveAsTable("driver_build_dim")

        val query =
          """
            |SELECT /*+ BROADCAST(driver_build_dim) */
            |  f.k, f.v, d.name
            |FROM driver_build_fact f
            |JOIN driver_build_dim d
            |ON f.k = d.k
            |ORDER BY f.k
            |""".stripMargin

        runQueryAndCompare(query) {
          df =>
            val plan = df.queryExecution.executedPlan
            val broadcastJoins = plan.collect { case bhj: BroadcastHashJoinExecTransformer => bhj }
            assert(broadcastJoins.nonEmpty, "Should use broadcast hash join")

            val relations = collectBroadcastRelations(df)
            assert(
              relations.size == 1,
              s"Expected a single broadcast relation, got ${relations.size}")
            assert(
              relations.head.isInstanceOf[SerializedHashTableBroadcastRelation],
              s"Expected SerializedHashTableBroadcastRelation," +
                s" got ${relations.head.getClass.getName}"
            )

            val serializedRelation =
              relations.head.asInstanceOf[SerializedHashTableBroadcastRelation]
            assert(serializedRelation.getSerializedHashTable.sizeInBytes > 0)
        }
      }
    }
  }

  test("executor-side joins sharing a broadcast reserve storage only once") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false") {
      val qe = spark.sql(
        """SELECT /*+ BROADCAST(b) */ a.id
          |FROM range(8) a JOIN range(4) b ON a.id = b.id""".stripMargin).queryExecution
      val rdd = SQLExecution.withNewExecutionId(qe) {
        val join = qe.executedPlan.collect { case j: BroadcastHashJoinExecTransformer => j }.head
        join.columnarInputRDDs.collectFirst {
          case r: VeloxBroadcastBuildSideRDD => r
        }.getOrElse(fail("Expected an executor-side broadcast build"))
      }
      val cache = VeloxBroadcastBuildSideCache
      val mm = SparkEnv.get.memoryManager
      def build(id: String): (String, BroadcastHashTable) = TaskResources.runUnsafe {
        val context = rdd.broadcastContext.copy(buildHashTableId = id)
        (cache.taskCacheKey(id), cache.getOrBuildBroadcastHashTable(rdd.broadcasted, context))
      }

      val baseline = mm.offHeapStorageMemoryUsed
      val (originalKey, original) = build("original")
      val reserved = mm.offHeapStorageMemoryUsed
      val tableBytes = HashJoinBuilder.getHashTableMemoryUsage(original.pointer)
      assert(tableBytes > 0 && reserved > baseline)

      val (cloneKey, cloned) = build("clone")
      assert(cloned.relation == null && cloned.pointer != original.pointer)
      assert(mm.offHeapStorageMemoryUsed == reserved)

      // Wait for asynchronous eviction before checking that the clone still holds the reservation.
      cache.invalidateBroadcastHashtable(originalKey)
      eventually(timeout(5.seconds), interval(10.millis)) {
        intercept[GlutenException](HashJoinBuilder.getHashTableMemoryUsage(original.pointer))
      }
      assert(HashJoinBuilder.getHashTableMemoryUsage(cloned.pointer) == tableBytes)
      assert(mm.offHeapStorageMemoryUsed == reserved)

      cache.invalidateBroadcastHashtable(cloneKey)
      eventually(timeout(5.seconds), interval(10.millis)) {
        assert(mm.offHeapStorageMemoryUsed == baseline)
      }
    }
  }

  test("broadcast hash table build and restore fall back to overhead when Spark storage is full") {
    val mm = SparkEnv.get.memoryManager
    Seq("true", "false").foreach {
      driverSideBuild =>
        withSQLConf(
          "spark.sql.adaptive.enabled" -> "false",
          VeloxConfig.VELOX_DRIVER_SIDE_BROADCAST_HASH_TABLE_BUILD.key -> driverSideBuild
        ) {
          val qe = spark.sql(
            """SELECT /*+ BROADCAST(b) */ a.id
              |FROM range(8) a JOIN range(4) b ON a.id = b.id""".stripMargin).queryExecution
          val join = qe.executedPlan.collect { case j: BroadcastHashJoinExecTransformer => j }.head
          // The input tasks need execution memory to materialize the broadcast.
          val side = SQLExecution.withNewExecutionId(qe) {
            join.columnarInputRDDs.collect { case r: BroadcastBuildSideRDD => r }.head
          }
          assert(side.isInstanceOf[VeloxSerializedBroadcastRDD] == driverSideBuild.toBoolean)
          val reservation = mm.maxOffHeapStorageMemory - mm.offHeapStorageMemoryUsed
          GlobalOffHeapMemory.acquire(reservation)
          try {
            val baseline = GlobalOffHeapMemory.currentBytes()
            if (driverSideBuild.toBoolean) {
              val nativeConf = VeloxListenerApi.parseConf(SparkEnv.get.conf, isDriver = true)
              val overhead = nativeConf(GlutenCoreConfig.COLUMNAR_OVERHEAD_SIZE_IN_BYTES.key).toLong
              val ratioConf = GlutenConfig.MEMORY_MANAGER_CAPACITY_RATIO
              val ratio = nativeConf.getOrElse(ratioConf.key, ratioConf.defaultValueString).toDouble
              val allocator = ArrowBufferAllocators.broadcastInstance()
              Arm.withResource(allocator.buffer((overhead * ratio).toLong)) {
                _ =>
                  val error = intercept[GlutenException] {
                    TaskResources.runUnsafe(side.genBroadcastBuildSideIterator())
                  }
                  assert(error.getStackTrace.head.getMethodName == "deserializeHashTableDirect")
                  assert(error.getSuppressed.exists(_.isInstanceOf[OutOfMemoryException]))
              }
            }
            TaskResources.runUnsafe {
              val cache = VeloxBroadcastBuildSideCache
              val key = cache.taskCacheKey(join.buildBroadcastTableId)
              assert(!side.genBroadcastBuildSideIterator().hasNext)
              val handle = cache.get(key)
              assert(handle != 0L)
              val size = HashJoinBuilder.serializedHashTableSizeDirect(handle)
              side match {
                case rdd: VeloxSerializedBroadcastRDD =>
                  val relation =
                    rdd.broadcasted.value.asInstanceOf[SerializedHashTableBroadcastRelation]
                  assert(size == relation.estimatedSize)
                case _ => assert(size > 0)
              }
              cache.invalidateBroadcastHashtable(key)
            }
            assert(GlobalOffHeapMemory.currentBytes() == baseline)
          } finally {
            GlobalOffHeapMemory.release(reservation)
          }
        }
    }
  }

  test("driver-side broadcast hash table build reuses and destroys the shared broadcast") {
    withSQLConf(
      ("spark.sql.autoBroadcastJoinThreshold", "10MB"),
      ("spark.sql.adaptive.enabled", "false"),
      ("spark.sql.exchange.reuse", "true"),
      (VeloxConfig.VELOX_DRIVER_SIDE_BROADCAST_HASH_TABLE_BUILD.key, "true"),
      (VeloxConfig.VELOX_BROADCAST_BUILD_RELATION_USE_OFFHEAP.key, "true")
    ) {
      withTable("reuse_fact", "reuse_dim") {
        spark.range(0, 400).selectExpr("id as id", "id % 40 as k").write.saveAsTable("reuse_fact")
        spark.range(0, 40).selectExpr("id as k", "id * 3 as v").write.saveAsTable("reuse_dim")

        val query =
          """
            |WITH shared_dim AS (
            |  SELECT * FROM reuse_dim WHERE k < 20
            |)
            |SELECT /*+ BROADCAST(d1), BROADCAST(d2) */ count(*)
            |FROM reuse_fact f
            |JOIN shared_dim d1
            |  ON f.k = d1.k
            |JOIN shared_dim d2
            |  ON f.k = d2.k
            |""".stripMargin

        runQueryAndCompare(query) {
          df =>
            val plan = df.queryExecution.executedPlan
            val broadcastJoins = plan.collect { case bhj: BroadcastHashJoinExecTransformer => bhj }
            assert(
              broadcastJoins.size == 2,
              s"Expected two broadcast hash joins, got ${broadcastJoins.size}")

            val reusedExchanges = collectWithSubqueries(plan) {
              case reused: ReusedExchangeExec => reused
            }
            assert(
              reusedExchanges.nonEmpty,
              "Expected reused broadcast exchange for shared build side")

            val broadcasts = broadcastJoins.map(_.columnarInputRDDs.last).collect {
              case rdd: VeloxSerializedBroadcastRDD => rdd.broadcasted
            }
            assert(broadcasts.size == 2)
            assert(broadcasts.map(_.id).distinct.size == 1)
            broadcastJoins.head.buildPlan.executeBroadcast[BuildSideRelation]().destroy()
            intercept[SparkException](broadcasts.head.value)
        }
      }
    }
  }

  test("GLUTEN-12504: whole stage dumping streams the broadcast build side") {
    // The micro benchmark can only replay a broadcast hash join whose build side reaches the native
    // join through its input iterator. A task id that matches no task requests dumping without
    // dumping anything.
    withSQLConf(
      ("spark.sql.autoBroadcastJoinThreshold", "10MB"),
      ("spark.sql.adaptive.enabled", "false"),
      (VeloxConfig.VELOX_BROADCAST_BUILD_HASHTABLE_ONCE_PER_EXECUTOR.key, "true"),
      (VeloxConfig.VELOX_DRIVER_SIDE_BROADCAST_HASH_TABLE_BUILD.key, "true"),
      (GlutenConfig.BENCHMARK_TASK_TASK_ID.key, "-1")
    ) {
      withTable("dump_fact", "dump_dim") {
        spark.range(0, 400).selectExpr("id as id", "id % 40 as k").write.saveAsTable("dump_fact")
        spark.range(0, 40).selectExpr("id as k", "id * 3 as v").write.saveAsTable("dump_dim")

        val query =
          """
            |SELECT /*+ BROADCAST(d) */ f.id, d.v
            |FROM dump_fact f
            |JOIN dump_dim d
            |  ON f.k = d.k
            |""".stripMargin

        runQueryAndCompare(query) {
          df =>
            val plan = df.queryExecution.executedPlan
            assert(plan.collect { case bhj: BroadcastHashJoinExecTransformer => bhj }.size == 1)

            val relations = collectBroadcastRelations(df)
            assert(relations.size == 1)
            relations.head match {
              case columnar: ColumnarBuildSideRelation => assert(!columnar.offload)
              case unsafe: UnsafeColumnarBuildSideRelation => assert(!unsafe.isOffload)
              case other => fail(s"Expected the build side to be streamed, got ${other.getClass}")
            }
        }
      }
    }
  }

  test("Broadcast join with multiple cast expressions in join keys") {
    withSQLConf(
      ("spark.sql.autoBroadcastJoinThreshold", "10MB"),
      ("spark.sql.adaptive.enabled", "false")
    ) {
      withTable("t1_mixed", "t2_mixed") {
        // Create table with mixed types
        spark
          .range(100)
          .selectExpr("cast(id as int) as key1", "cast(id as short) as key2", "id as value")
          .write
          .saveAsTable("t1_mixed")

        // Create table with different types requiring casts
        spark
          .range(50)
          .selectExpr("id as key1", "cast(id as int) as key2", "id * 2 as value")
          .write
          .saveAsTable("t2_mixed")

        // Join with multiple keys requiring casts
        // key1: cast(int to long), key2: cast(short to int)
        val query = """
          SELECT t1.key1, t1.key2, t1.value, t2.value as value2
          FROM t1_mixed t1
          JOIN t2_mixed t2 ON t1.key1 = t2.key1 AND t1.key2 = t2.key2
          ORDER BY t1.key1, t1.key2
        """

        runQueryAndCompare(query) {
          df =>
            // Check that broadcast join is used in Gluten execution
            val plan = df.queryExecution.executedPlan
            val broadcastJoins = plan.collect { case bhj: BroadcastHashJoinExecTransformer => bhj }
            assert(broadcastJoins.nonEmpty, "Should use broadcast hash join")

            // Verify multiple join keys are handled correctly
            assert(broadcastJoins.head.leftKeys.length == 2)
            assert(broadcastJoins.head.rightKeys.length == 2)
        }
      }
    }
  }

  // The LATERAL VIEW output `key` reaches the build side under a generated alias.
  private val generatedBuildKeyAliasQuery =
    """
      |SELECT /*+ BROADCAST(r) */ l.l_orderkey, l.l_partkey, r.key
      |FROM lineitem l
      |LEFT JOIN (
      |  SELECT p_partkey, key
      |  FROM (
      |    SELECT p_partkey, concat('{"Key":"', CAST(p_partkey AS STRING), '"}') AS json_field
      |    FROM part
      |  ) p
      |  LATERAL VIEW json_tuple(json_field, 'Key') b AS key
      |) r
      |ON l.l_partkey = r.p_partkey
      | AND CAST(l.l_partkey AS STRING) = r.key
      |""".stripMargin

  test("Broadcast build once with generated build key alias") {
    withSQLConf(
      ("spark.sql.autoBroadcastJoinThreshold", "10MB"),
      ("spark.sql.adaptive.enabled", "false"),
      (VeloxConfig.VELOX_BROADCAST_BUILD_HASHTABLE_ONCE_PER_EXECUTOR.key, "true")
    ) {
      createTPCHNotNullTables()
      runQueryAndCompare(generatedBuildKeyAliasQuery) {
        df =>
          val plan = df.queryExecution.executedPlan
          val broadcastJoins = plan.collect { case bhj: BroadcastHashJoinExecTransformer => bhj }
          assert(broadcastJoins.nonEmpty, "Should use broadcast hash join")
      }
    }
  }

  Seq(false, true).foreach {
    offHeap =>
      test(s"Driver-side build with generated build key alias, off-heap relation: $offHeap") {
        withSQLConf(
          ("spark.sql.autoBroadcastJoinThreshold", "10MB"),
          ("spark.sql.adaptive.enabled", "false"),
          (VeloxConfig.VELOX_DRIVER_SIDE_BROADCAST_HASH_TABLE_BUILD.key, "true"),
          (VeloxConfig.VELOX_BROADCAST_BUILD_RELATION_USE_OFFHEAP.key, offHeap.toString)
        ) {
          createTPCHNotNullTables()
          runQueryAndCompare(generatedBuildKeyAliasQuery) {
            df =>
              val relations = collectBroadcastRelations(df)
              assert(relations.nonEmpty, "Should use a columnar broadcast")
              // A failed driver-side build falls back to the executor-side relation.
              relations.foreach {
                relation =>
                  assert(
                    relation.isInstanceOf[SerializedHashTableBroadcastRelation],
                    s"Driver-side build fell back, got ${relation.getClass.getName}")
              }
          }
        }
      }
  }

  test("Reuse broadcast exchange with different hash table") {
    Seq(false, true).foreach {
      driverSideBuild =>
        withSQLConf(
          ("spark.sql.adaptive.enabled", "false"),
          (VeloxConfig.VELOX_DRIVER_SIDE_BROADCAST_HASH_TABLE_BUILD.key, driverSideBuild.toString)
        ) {
          withTable("t1", "t2") {
            spark
              .range(100)
              .selectExpr("id as key", "id as value")
              .write
              .saveAsTable("t1")

            spark
              .range(100)
              .selectExpr("id % 7 as key", "id as value")
              .write
              .saveAsTable("t2")

            val query = """
              SELECT /*+ BROADCAST(t2) */ t1.key, t1.value
              FROM t1
              LEFT SEMI JOIN t2 ON t1.key = t2.key
              UNION ALL
              SELECT /*+ BROADCAST(t2) */ t1.key, t1.value
              from t1
              JOIN t2 on t1.key = t2.key
            """

            runQueryAndCompare(query) {
              df =>
                // Check that columnar broadcast exchange is reused.
                val plan = df.queryExecution.executedPlan
                val exchanges = collect(plan) { case b: ColumnarBroadcastExchangeExec => b }
                assert(exchanges.size == 1, plan)
                assert(collect(plan) {
                  case r @ ReusedExchangeExec(_, _: ColumnarBroadcastExchangeExec) => r
                }.size == 1)
                if (driverSideBuild) {
                  val joins = collect(plan) { case j: BroadcastHashJoinExecTransformer => j }
                  assert(joins.size == 2, plan)
                  val broadcasts = joins.map(_.columnarInputRDDs.last).collect {
                    case rdd: VeloxSerializedBroadcastRDD => rdd.broadcasted
                  }
                  val broadcastIds = broadcasts.map(_.id)
                  assert(
                    broadcastIds.distinct.size == 2,
                    s"Expected two distinct broadcast IDs, got $broadcastIds")
                  val exchangeBroadcast = exchanges.head.executeBroadcast[BuildSideRelation]()
                  assert(broadcastIds.contains(exchangeBroadcast.id))
                  val buffers = broadcasts.map {
                    broadcast =>
                      broadcast.value match {
                        case relation: SerializedHashTableBroadcastRelation =>
                          relation.serializedHashTable.serializedData
                        case other => fail(s"Expected a serialized relation, got ${other.getClass}")
                      }
                  }
                  assert(buffers.forall(_.size() > 0))
                  exchangeBroadcast.destroy()
                  broadcasts.foreach(broadcast => intercept[SparkException](broadcast.value))
                  assert(buffers.forall(_.size() == 0))
                }
            }
          }
        }
    }
  }

  test("Do not reuse broadcast exchange for different null aware flag") {
    Seq((false, false), (true, false), (true, true)).foreach {
      case (buildOncePerExecutor, driverSideBuild) =>
        withSQLConf(
          ("spark.sql.adaptive.enabled", "false"),
          (
            VeloxConfig.VELOX_BROADCAST_BUILD_HASHTABLE_ONCE_PER_EXECUTOR.key,
            buildOncePerExecutor.toString),
          (
            VeloxConfig.VELOX_DRIVER_SIDE_BROADCAST_HASH_TABLE_BUILD.key,
            driverSideBuild.toString)
        ) {
          withTable("t1", "t2") {
            spark
              .range(100)
              .selectExpr("id as key", "id as value")
              .write
              .saveAsTable("t1")

            spark
              .range(100)
              .selectExpr("id % 7 as key", "id as value")
              .write
              .saveAsTable("t2")

            val query = """
              SELECT /*+ BROADCAST(t2) */ t1.key, t1.value
              FROM t1
              WHERE key not in (SELECT key FROM t2)
              UNION ALL
              SELECT /*+ BROADCAST(t2) */ t1.key, t1.value
              from t1
              JOIN t2 on t1.key = t2.key
            """

            runQueryAndCompare(query) {
              df =>
                val plan = df.queryExecution.executedPlan
                // Columnar broadcast exchange is not reused because the
                // HashedRelationBroadcastMode's isNullAware flag is different.
                assert(collect(plan) { case b: ColumnarBroadcastExchangeExec => b }.size == 2)
                val modes = collect(plan) {
                  case ColumnarBroadcastExchangeExec(mode: HashedRelationBroadcastMode, _) => mode
                }
                assert(modes.size == 2)
                assert(modes.exists(_.isNullAware) && modes.exists(!_.isNullAware))
                if (driverSideBuild) {
                  val nullAwareJoins = collect(plan) {
                    case join: BroadcastHashJoinExecTransformer if join.isNullAwareAntiJoin => join
                  }
                  assert(nullAwareJoins.size == 1, plan)
                  val join = nullAwareJoins.head
                  val exchangeBroadcast = join.buildPlan.executeBroadcast[BuildSideRelation]()
                  val joinBroadcastId = join.columnarInputRDDs.last match {
                    case rdd: VeloxSerializedBroadcastRDD => rdd.broadcasted.id
                    case other =>
                      fail(s"Expected a serialized broadcast RDD, got ${other.getClass.getName}")
                  }
                  assert(joinBroadcastId == exchangeBroadcast.id)
                }
            }
          }
        }
    }
  }

  test("test columnarBatchSerializerCompression") {
    Seq("none", "zstd", "zlib", "snappy", "lz4", "gzip").foreach(
      compression =>
        withSQLConf(
          GlutenConfig.GLUTEN_COLUMNAR_TO_ROW_MEM_THRESHOLD.key -> "16",
          VeloxConfig.VELOX_BROADCAST_BUILD_RELATION_USE_OFFHEAP.key -> "true",
          VeloxConfig.COLUMNAR_VELOX_BATCH_SERIALIZER_COMPRESSION.key -> compression
        ) {
          withTable("t1", "t2") {
            spark.sql("""
                        |CREATE TABLE t1 USING PARQUET
                        |AS SELECT id as c1, id as c2 FROM range(10)
                        |""".stripMargin)

            spark.sql("""
                        |CREATE TABLE t2 USING PARQUET PARTITIONED BY (c1)
                        |AS SELECT id as c1, id as c2 FROM range(30)
                        |""".stripMargin)

            val df = spark.sql("""
                                 |SELECT t1.c2
                                 |FROM t1, t2
                                 |WHERE t1.c1 = t2.c1
                                 |AND t1.c2 < 4
                                 |""".stripMargin)

            checkAnswer(df, Row(0) :: Row(1) :: Row(2) :: Row(3) :: Nil)

            val subqueryBroadcastExecs = collectWithSubqueries(df.queryExecution.executedPlan) {
              case subqueryBroadcast: ColumnarSubqueryBroadcastExec => subqueryBroadcast
            }
            assert(subqueryBroadcastExecs.size == 1)
          }
        })
  }

  test("broadcast join keeps its filter above non-deterministic expressions") {
    // A filter on the join keys pushed into the scan would run rand() and
    // monotonically_increasing_id() on fewer rows than Spark does, changing their values, and
    // `rand(42) < 0.5` would keep different rows.
    withTempPath {
      dir =>
        val big = new java.io.File(dir, "big").getCanonicalPath
        val small = new java.io.File(dir, "small").getCanonicalPath
        // One file, so both engines number its rows in the same partition.
        spark.range(0, 100000, 1, 1).write.parquet(big)
        spark.range(0, 10, 1, 1).selectExpr("id * 9973 + 17 AS id").write.parquet(small)
        withTempView("big", "small") {
          spark.read.parquet(big).createOrReplaceTempView("big")
          spark.read.parquet(small).createOrReplaceTempView("small")
          withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "10MB") {
            // The last two are deterministic controls: there the scan takes the join's filter.
            Seq(
              "SELECT id, monotonically_increasing_id() AS m FROM big" -> false,
              "SELECT id, rand(42) AS r FROM big" -> false,
              "SELECT id FROM big WHERE rand(42) < 0.5" -> false,
              "SELECT id, id * 2 AS r FROM big" -> true,
              "SELECT id FROM big WHERE id % 3 < 2" -> true
            ).foreach {
              case (subquery, deterministic) =>
                runQueryAndCompare(s"SELECT b.* FROM ($subquery) b JOIN small s ON b.id = s.id") {
                  df =>
                    val joins = getExecutedPlan(df).collect {
                      case j: BroadcastHashJoinExecTransformer => j
                    }
                    assert(joins.size == 1, df.queryExecution.executedPlan)
                    // The probe side down to the scan must stay native and in the join's stage,
                    // else the expression runs before the join and no filter can reach the scan.
                    val (path, rest) = Iterator
                      .iterate(joins.head.streamedPlan)(_.children.headOption.orNull)
                      .takeWhile(_ != null)
                      .toList
                      .span(!_.isInstanceOf[BasicScanExecTransformer])
                    assert(
                      rest.nonEmpty && path.forall(
                        p =>
                          p.isInstanceOf[TransformSupport] && p.children.size == 1 &&
                            !p.isInstanceOf[InputIteratorTransformer] &&
                            !p.isInstanceOf[WholeStageTransformer]),
                      df.queryExecution.executedPlan
                    )
                    val scan = rest.head.asInstanceOf[BasicScanExecTransformer]
                    // A filter evaluated inside the scan counts as part of the probe pipeline.
                    val exprs = path.flatMap(_.expressions) ++ scan.filterExprs()
                    assert(exprs.forall(_.deterministic) == deterministic, exprs)
                    val accepted = scan.metrics("numDynamicFiltersAccepted").value
                    assert((accepted > 0) == deterministic, s"filters accepted: $accepted")
                }
            }
          }
        }
    }
  }

  test("Broadcast over maxBroadcastTableSize fails with Spark's error condition") {
    withSQLConf("spark.sql.maxBroadcastTableSize" -> "100") {
      val df = spark.range(1000).toDF()
      val ex = intercept[SparkException] {
        df.join(broadcast(df), "id").collect()
      }
      assert(ex.getErrorClass == "_LEGACY_ERROR_TEMP_2249")
    }
  }

  test("joins that reuse a broadcast but filter nulls differently get their own hash table") {
    // With a bigint probe key, the build key is cast(build.k as bigint), which the broadcast
    // exchange adds to the build side as a column. The hash table is then built with the columns
    // named as in the broadcast relation, not as in the join that reuses the exchange.
    Seq(false, true).foreach {
      driverSideBuild =>
        Seq("int", "bigint").foreach {
          probeKeyType =>
            withSQLConf(
              ("spark.sql.ansi.enabled", "false"),
              (
                VeloxConfig.VELOX_DRIVER_SIDE_BROADCAST_HASH_TABLE_BUILD.key,
                driverSideBuild.toString)
            ) {
              val probeKey: Int => Any = k => if (probeKeyType == "int") k else k.toLong
              withTempView("probe", "build") {
                withTempPath {
                  dir =>
                    Seq((1, 5), (2, 1), (3, 7), (4, 2), (5, 9), (6, 0), (7, 4))
                      .toDF("k", "x")
                      .selectExpr(s"cast(k as $probeKeyType) k", "x")
                      .write
                      .parquet(s"$dir/probe")
                    Seq[(Int, Option[Int])](
                      (1, Some(3)),
                      (1, None),
                      (2, None),
                      (3, Some(8)),
                      (4, Some(1)),
                      (5, None),
                      (8, Some(2)))
                      .toDF("k", "y")
                      .write
                      .parquet(s"$dir/build")
                    spark.read.parquet(s"$dir/probe").createOrReplaceTempView("probe")
                    spark.read.parquet(s"$dir/build").createOrReplaceTempView("build")
                    // This anti join's null-intolerant filter drops build rows whose y is null.
                    // The other join's filter is true for those rows, so it needs them.
                    val nullDropping =
                      "SELECT 'a' t, k, x FROM probe WHERE NOT EXISTS " +
                        "(SELECT 1 FROM build WHERE probe.k = build.k AND probe.x > build.y)"
                    val nullDroppingRows = Seq((2, 1), (3, 7), (5, 9), (6, 0), (7, 4))
                    Seq(
                      "NOT EXISTS" -> Seq((3, 7), (6, 0), (7, 4)),
                      "EXISTS" -> Seq((1, 5), (2, 1), (4, 2), (5, 9))
                    ).foreach {
                      case (predicate, rows) =>
                        val nullKeeping =
                          s"SELECT 'b' t, k, x FROM probe WHERE $predicate (SELECT 1 FROM build " +
                            "WHERE probe.k = build.k AND (probe.x > build.y OR build.y IS NULL))"
                        val expected =
                          nullDroppingRows.map { case (k, x) => Row("a", probeKey(k), x) } ++
                            rows.map { case (k, x) => Row("b", probeKey(k), x) }
                        // Join order determines which join builds the shared hash table first.
                        Seq(
                          s"$nullDropping UNION ALL $nullKeeping",
                          s"$nullKeeping UNION ALL $nullDropping")
                          .foreach {
                            query =>
                              val df = spark.sql(query)
                              checkAnswer(df, expected)
                              val plan = df.queryExecution.executedPlan
                              val joins = collect(plan) {
                                case j: BroadcastHashJoinExecTransformer => j
                              }
                              assert(joins.size == 2, plan)
                              assert(
                                collectWithSubqueries(plan) {
                                  case r: ReusedExchangeExec => r
                                }.nonEmpty,
                                s"Expected the joins to share one broadcast: $query")
                              if (driverSideBuild) {
                                val broadcastIds = joins.map(_.columnarInputRDDs.last).collect {
                                  case rdd: VeloxSerializedBroadcastRDD => rdd.broadcasted.id
                                }
                                assert(
                                  broadcastIds.distinct.size == 2,
                                  s"Expected two distinct broadcast IDs, got $broadcastIds")
                              }
                          }
                    }
                }
              }
            }
        }
    }
  }

  test("semi and anti joins keep duplicate build rows only when their filter reads them") {
    withTempView("probe", "build") {
      withTempPath {
        dir =>
          Seq((1, 5), (2, 1), (3, 7), (4, 2)).toDF("k", "x").write.parquet(s"$dir/probe")
          Seq[(Int, Option[Int])](
            (1, Some(3)),
            (1, Some(10)),
            (2, None),
            (2, Some(0)),
            (3, Some(6)),
            (3, None),
            (5, Some(1)))
            .toDF("k", "y")
            .write
            .parquet(s"$dir/build")
          spark.read.parquet(s"$dir/probe").createOrReplaceTempView("probe")
          spark.read.parquet(s"$dir/build").createOrReplaceTempView("build")
          Seq(
            // Reads a build column and is not null-intolerant: needs every build row of a key.
            "EXISTS" -> "coalesce(build.y, 0) > probe.x" -> Seq((1, 5)),
            "NOT EXISTS" -> "coalesce(build.y, 0) > probe.x" -> Seq((2, 1), (3, 7), (4, 2)),
            // Reads a build column and is null-intolerant.
            "NOT EXISTS" -> "build.y > probe.x" -> Seq((2, 1), (3, 7), (4, 2)),
            // Reads no build column: one build row per key is enough.
            "NOT EXISTS" -> "probe.x > 3" -> Seq((2, 1), (4, 2))
          ).foreach {
            case ((predicate, filter), rows) =>
              val df = spark.sql(
                s"SELECT k, x FROM probe WHERE $predicate " +
                  s"(SELECT 1 FROM build WHERE probe.k = build.k AND $filter)")
              checkAnswer(df, rows.map { case (k, x) => Row(k, x) })
              val plan = df.queryExecution.executedPlan
              assert(
                collect(plan) { case j: BroadcastHashJoinExecTransformer => j }.size == 1,
                plan)
          }
      }
    }
  }
}
