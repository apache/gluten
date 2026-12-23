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
package org.apache.spark.sql

import org.apache.gluten.execution.ColumnarUnionExec

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, KeyedPartitioning, PartitioningCollection, UnknownPartitioning}
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.execution.ColumnarShuffleExchangeExec
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.internal.SQLConf

class GlutenDataFrameSetOperationsSuite
  extends DataFrameSetOperationsSuite
  with GlutenSQLTestsTrait {

  override def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.gluten.sql.columnar.backend.ch.enable.coalesce.project.union", "false")
      .set("spark.gluten.sql.columnar.backend.ch.enable.coalesce.aggregation.union", "false")
      .set(SQLConf.SHUFFLE_PARTITIONS.key, "5")

  import testImplicits._

  testGluten("SPARK-52921: union partitioning - reused shuffle") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df1 = Seq((1, 2, 4), (1, 3, 5), (2, 2, 3), (2, 4, 5)).toDF("a", "b", "c")
      val df2 = Seq((1, 2, 4), (1, 3, 5), (2, 2, 3), (2, 4, 5)).toDF("a", "b", "c")

      val union = df1.repartition($"a").union(df2.repartition($"a"))
      val unionExec = union.queryExecution.executedPlan.collect { case u: ColumnarUnionExec => u }
      assert(unionExec.size == 1)

      val shuffle = df1.repartition($"a").queryExecution.executedPlan.collect {
        case s: ColumnarShuffleExchangeExec => s
      }
      assert(shuffle.size == 1)

      val reuseShuffle = union.queryExecution.executedPlan.collect {
        case r: ReusedExchangeExec => r
      }
      assert(reuseShuffle.size == 1)

      val childPartitioning = shuffle.head.outputPartitioning
      val partitioning = unionExec.head.outputPartitioning
      assert(partitioning == childPartitioning)
    }
  }

  testGluten("SPARK-52921: union partitioning - semantic equality") {
    val df1 = Seq((1, 2, 4), (1, 3, 5), (2, 2, 3), (2, 4, 5)).toDF("a", "b", "c")
    val df2 = Seq((4, 1, 5), (2, 4, 6), (1, 4, 2), (3, 5, 1)).toDF("d", "e", "f")

    val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
      df1.repartition($"a").union(df2.repartition($"d")).collect()
    }

    Seq(true, false).foreach {
      enabled =>
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {

          val union = df1.repartition($"a").union(df2.repartition($"d"))
          val unionExec = union.queryExecution.executedPlan.collect {
            case u: ColumnarUnionExec => u
          }
          assert(unionExec.size == 1)

          val shuffle = df1.repartition($"a").queryExecution.executedPlan.collect {
            case s: ColumnarShuffleExchangeExec => s
          }
          assert(shuffle.size == 1)

          val childPartitioning = shuffle.head.outputPartitioning
          val partitioning = unionExec.head.outputPartitioning
          if (enabled) {
            assert(partitioning == childPartitioning)
          }

          checkAnswer(union, correctResult)

          // Avoid unnecessary shuffle if union output partitioning is enabled
          val shuffledUnion = union.repartition($"a")
          val shuffleNumBefore = union.queryExecution.executedPlan.collect {
            case s: ColumnarShuffleExchangeExec => s
          }
          val shuffleNumAfter = shuffledUnion.queryExecution.executedPlan.collect {
            case s: ColumnarShuffleExchangeExec => s
          }

          if (enabled) {
            assert(shuffleNumBefore.size == shuffleNumAfter.size)
          } else {
            assert(shuffleNumBefore.size + 1 == shuffleNumAfter.size)
          }
          checkAnswer(union, shuffledUnion)
        }
    }
  }

  testGluten("SPARK-52921: union partitioning - range partitioning") {
    val df1 = Seq((1, 2, 4), (1, 3, 5), (2, 2, 3), (2, 4, 5)).toDF("a", "b", "c")
    val df2 = Seq((4, 1, 5), (2, 4, 6), (1, 4, 2), (3, 5, 1)).toDF("d", "e", "f")

    val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
      df1.repartitionByRange($"a").union(df2.repartitionByRange($"d")).collect()
    }

    Seq(true, false).foreach {
      enabled =>
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {

          val union = df1.repartitionByRange($"a").union(df2.repartitionByRange($"d"))
          val unionExec = union.queryExecution.executedPlan.collect {
            case u: ColumnarUnionExec => u
          }
          assert(unionExec.size == 1)

          // For range partitioning, even children have the same partitioning,
          // the union output partitioning is still UnknownPartitioning.
          val partitioning = unionExec.head.outputPartitioning
          assert(partitioning.isInstanceOf[UnknownPartitioning])

          checkAnswer(union, correctResult)
        }
    }
  }

  testGluten("SPARK-59141: columnar union interleaves the partitions it reports as co-located") {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BUCKETED_SCAN_ENABLED.key -> "false") {
      withTable("t1", "t2") {
        spark.range(0, 20, 1, 1).selectExpr("id % 5 AS k")
          .write.bucketBy(4, "k").saveAsTable("t1")
        spark.range(20, 40, 1, 1).selectExpr("id % 5 AS k")
          .write.bucketBy(4, "k").saveAsTable("t2")

        val df = sql(
          "SELECT k, count(*) c FROM (SELECT k FROM t1 UNION ALL SELECT k FROM t2) GROUP BY k")
        val plan = df.queryExecution.executedPlan
        // The union runs `doExecuteColumnar` while reporting the bucketed `HashPartitioning`
        // that lets the aggregate drop its exchange.
        val unionExec = plan.collect { case u: ColumnarUnionExec => u }
        assert(unionExec.size == 1)
        assert(
          unionExec.head.supportsColumnar && !unionExec.head.supportsRowBased,
          "this shape must take the columnar path, or the test exercises nothing")
        assert(
          unionExec.head.outputPartitioning.isInstanceOf[HashPartitioning],
          "this shape must report a co-locatable partitioning, or the test exercises nothing"
        )
        assert(
          plan.collect { case s: ColumnarShuffleExchangeExec => s }.isEmpty,
          "the aggregate's exchange must have been dropped, or the test exercises nothing")

        // Interleaving puts a key's bucket from each table in one partition, so its eight rows
        // land together; concatenating would split them and the exchange-free aggregate would
        // report the key twice with four.
        checkAnswer(df, (0L until 5L).map(k => Row(k, 8L)))
      }
    }
  }

  testGluten("SPARK-57881: union partitioning - keyed partitioning") {
    withSQLConf("spark.sql.catalog.testcat" -> classOf[InMemoryCatalog].getName) {
      sql("CREATE TABLE testcat.ns.t1 (id bigint, data string) PARTITIONED BY (id)")
      sql("INSERT INTO testcat.ns.t1 VALUES (1, 'a1'), (2, 'a2')")
      sql("CREATE TABLE testcat.ns.t2 (id bigint, data string) PARTITIONED BY (id)")
      sql("INSERT INTO testcat.ns.t2 VALUES (2, 'b2'), (3, 'b3')")

      def unionDF: DataFrame = sql(
        """SELECT id, data FROM testcat.ns.t1
          |UNION ALL
          |SELECT id, data FROM testcat.ns.t2
          |""".stripMargin)

      val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
        unionDF.collect()
      }

      Seq(true, false).foreach {
        enabled =>
          withSQLConf(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
            SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {
            val union = unionDF
            val unionExec =
              union.queryExecution.executedPlan.collect { case u: ColumnarUnionExec => u }
            assert(unionExec.size == 1)

            val partitioning = unionExec.head.outputPartitioning
            if (enabled) {
              // The two children report compatible KeyedPartitionings (both identity(id)); the
              // union merges their partition keys into a single KeyedPartitioning.
              assert(
                partitioning.isInstanceOf[KeyedPartitioning],
                "union of compatible KeyedPartitionings should report a merged KeyedPartitioning")
            } else {
              assert(partitioning.isInstanceOf[UnknownPartitioning])
            }

            checkAnswer(union, correctResult)
          }
      }
    }
  }

  testGluten(
    "SPARK-58317: union partitioning - PartitioningCollection child intersects to single") {
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
      withTempView("t1", "t2", "t3", "t4") {
        Seq((1, 2, 4), (1, 3, 5), (2, 2, 3)).toDF("c1", "c2", "c3").createOrReplaceTempView("t1")
        Seq((1, 9), (2, 9)).toDF("c1", "x").createOrReplaceTempView("t2")
        Seq((1, 2, 4), (2, 4, 5), (3, 6, 7)).toDF("c1", "c2", "c3").createOrReplaceTempView("t3")
        Seq((1, 9), (3, 9)).toDF("c1", "y").createOrReplaceTempView("t4")

        // The first branch is an inner shuffled-hash join and selects both join keys (t1.c1 and
        // t2.c1), so its output partitioning is a PartitioningCollection(Hash(c1), Hash(c1#..))
        // that a downstream ProjectExec cannot narrow to a single member. The second branch is a
        // left join, whose output partitioning is a single HashPartitioning(c1). Referencing `k`
        // in the group-by keeps the first branch's collection alive (otherwise ColumnPruning drops
        // it and the join narrows to a single Hash(c1)); aliasing t4.c1 (the build side of the
        // left join) keeps the second branch a single Hash(c1). The union intersects the two to a
        // single HashPartitioning(c1) and lets the group-by skip a shuffle.
        def unionDF: DataFrame = sql(
          """SELECT c1, c2, c3, k, count(*) FROM (
            |  SELECT /*+ SHUFFLE_HASH(t2) */ t1.c1, t1.c2, t1.c3, t2.c1 AS k
            |  FROM t1 JOIN t2 ON t1.c1 = t2.c1
            |  UNION ALL
            |  SELECT /*+ SHUFFLE_HASH(t4) */ t3.c1, t3.c2, t3.c3, t4.c1 AS k
            |  FROM t3 LEFT JOIN t4 ON t3.c1 = t4.c1
            |) GROUP BY c1, c2, c3, k
            |""".stripMargin)

        val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
          unionDF.collect()
        }

        val shuffleNums = Seq(true, false).map {
          enabled =>
            withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {
              val union = unionDF
              val unionExec =
                union.queryExecution.executedPlan.collect { case u: ColumnarUnionExec => u }
              assert(unionExec.size == 1)

              val partitioning = unionExec.head.outputPartitioning
              if (enabled) {
                assert(
                  partitioning.isInstanceOf[HashPartitioning],
                  s"expected a HashPartitioning pass-through but got $partitioning")
              } else {
                assert(partitioning.isInstanceOf[UnknownPartitioning])
              }

              checkAnswer(union, correctResult)
              union.queryExecution.executedPlan.collect {
                case s: ColumnarShuffleExchangeExec => s
              }.size
            }
        }
        // Enabling the pass-through removes the shuffle before the aggregate.
        assert(shuffleNums.head + 1 == shuffleNums.last)
      }
    }
  }

  testGluten("SPARK-58317: union partitioning - all PartitioningCollection children pass through") {
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
      withTempView("t1", "t2", "t3", "t4") {
        Seq((1, 2), (2, 3)).toDF("c1", "c2").createOrReplaceTempView("t1")
        Seq((1, 9), (2, 9)).toDF("c1", "x").createOrReplaceTempView("t2")
        Seq((1, 2), (3, 4)).toDF("c1", "c2").createOrReplaceTempView("t3")
        Seq((1, 9), (3, 9)).toDF("c1", "y").createOrReplaceTempView("t4")

        // Both branches are inner shuffled-hash joins on a single key and select both sides' join
        // key (t1.c1 and t2.c1 AS k), so a downstream ProjectExec cannot narrow either child's
        // PartitioningCollection(Hash(c1), Hash(k)) to a single member. The union should intersect
        // to a PartitioningCollection carrying both members.
        def unionDF: DataFrame = sql(
          """SELECT /*+ SHUFFLE_HASH(t2) */ t1.c1, t2.c1 AS k
            |FROM t1 JOIN t2 ON t1.c1 = t2.c1
            |UNION ALL
            |SELECT /*+ SHUFFLE_HASH(t4) */ t3.c1, t4.c1 AS k
            |FROM t3 JOIN t4 ON t3.c1 = t4.c1
            |""".stripMargin)

        val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
          unionDF.collect()
        }

        Seq(true, false).foreach {
          enabled =>
            withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {
              val union = unionDF
              val unionExec =
                union.queryExecution.executedPlan.collect { case u: ColumnarUnionExec => u }
              assert(unionExec.size == 1)

              val partitioning = unionExec.head.outputPartitioning
              if (enabled) {
                assert(
                  partitioning.isInstanceOf[PartitioningCollection],
                  s"expected a PartitioningCollection pass-through but got $partitioning")
                val members = partitioning.asInstanceOf[PartitioningCollection].partitionings
                assert(members.forall(_.isInstanceOf[HashPartitioning]))
                assert(members.size == 2)
              } else {
                assert(partitioning.isInstanceOf[UnknownPartitioning])
              }

              checkAnswer(union, correctResult)
            }
        }
      }
    }
  }

  testGluten("SPARK-58317: union partitioning - empty intersection falls back") {
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
      withTempView("t1", "t2") {
        Seq((1, 2, 4), (2, 3, 5)).toDF("c1", "c2", "c3").createOrReplaceTempView("t1")
        Seq((1, 9), (2, 9)).toDF("c1", "x").createOrReplaceTempView("t2")

        // First branch reports PartitioningCollection(Hash(c1), Hash(c1#..)); the second branch
        // is repartitioned on a disjoint column, so the intersection is empty.
        def unionDF: DataFrame = sql(
          """SELECT /*+ SHUFFLE_HASH(t2) */ t1.c1, t1.c2, t1.c3, t2.c1 AS k
            |FROM t1 JOIN t2 ON t1.c1 = t2.c1
            |UNION ALL
            |SELECT c1, c2, c3, c2 AS k FROM t1 DISTRIBUTE BY c2
            |""".stripMargin)

        val correctResult = withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "false") {
          unionDF.collect()
        }

        Seq(true, false).foreach {
          enabled =>
            withSQLConf(
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
              SQLConf.UNION_OUTPUT_PARTITIONING.key -> enabled.toString) {
              val union = unionDF
              val unionExec =
                union.queryExecution.executedPlan.collect { case u: ColumnarUnionExec => u }
              assert(unionExec.size == 1)
              assert(unionExec.head.outputPartitioning.isInstanceOf[UnknownPartitioning])
              checkAnswer(union, correctResult)
            }
        }
      }
    }
  }
}
