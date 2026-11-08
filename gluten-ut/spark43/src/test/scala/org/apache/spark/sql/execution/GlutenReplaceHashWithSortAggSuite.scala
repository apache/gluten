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
package org.apache.spark.sql.execution

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{HashAggregateExecBaseTransformer, SortAggregateExecTransformer}

import org.apache.spark.sql.{DataFrame, GlutenSQLTestsBaseTrait}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.internal.SQLConf

class GlutenReplaceHashWithSortAggSuite
  extends ReplaceHashWithSortAggSuite
  with GlutenSQLTestsBaseTrait {

  private def checkNumAggs(df: DataFrame, hashAggCount: Int, sortAggCount: Int): Unit = {
    val plan = df.queryExecution.executedPlan
    assert(collectWithSubqueries(plan) {
      case s @ (_: HashAggregateExecBaseTransformer | _: ObjectHashAggregateExec) => s
    }.length == hashAggCount)
    assert(collectWithSubqueries(plan) { case s: SortAggregateExec => s }.length == sortAggCount)
  }

  private def checkAggs(
      query: String,
      enabledHashAggCount: Int,
      enabledSortAggCount: Int,
      disabledHashAggCount: Int,
      disabledSortAggCount: Int): Unit = {
    withSQLConf(SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "true") {
      val df = sql(query)
      checkNumAggs(df, enabledHashAggCount, enabledSortAggCount)
      val result = df.collect()
      withSQLConf(SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "false") {
        val df = sql(query)
        checkNumAggs(df, disabledHashAggCount, disabledSortAggCount)
        checkAnswer(df, result)
      }
    }
  }

  // === Following cases override super class's cases ===

  testGluten("replace partial hash aggregate with sort aggregate") {
    withTempView("t") {
      spark.range(100).selectExpr("id as key").repartition(10).createOrReplaceTempView("t")

      Seq("FIRST", "COLLECT_LIST").foreach {
        aggExpr =>
          // Because repartition modification causing the result sort order not same and the
          // result not same, so we add order by key before comparing the result.
          val query =
            s"""
               |SELECT key, $aggExpr(key)
               |FROM
               |(
               |   SELECT key
               |   FROM t
               |   WHERE key > 10
               |   SORT BY key
               |)
               |GROUP BY key
               |ORDER BY key
             """.stripMargin
          checkAggs(query, 2, 0, 2, 0)
      }
    }
  }

  testGluten("replace partial and final hash aggregate together with sort aggregate") {
    withTempView("t1", "t2") {
      spark.range(100).selectExpr("id as key").createOrReplaceTempView("t1")
      spark.range(50).selectExpr("id as key").createOrReplaceTempView("t2")
      Seq(("COUNT", 1, 0, 1, 0), ("COLLECT_LIST", 1, 0, 1, 0)).foreach {
        aggExprInfo =>
          val query =
            s"""
               |SELECT key, ${aggExprInfo._1}(key)
               |FROM
               |(
               |   SELECT /*+ SHUFFLE_MERGE(t1) */ t1.key AS key
               |   FROM t1
               |   JOIN t2
               |   ON t1.key = t2.key
               |)
               |GROUP BY key
           """.stripMargin
          checkAggs(query, aggExprInfo._2, aggExprInfo._3, aggExprInfo._4, aggExprInfo._5)
      }
    }
  }

  testGluten("do not replace hash aggregate if child does not have sort order") {
    withTempView("t1", "t2") {
      spark.range(100).selectExpr("id as key").createOrReplaceTempView("t1")
      spark.range(50).selectExpr("id as key").createOrReplaceTempView("t2")
      Seq("COUNT", "COLLECT_LIST").foreach {
        aggExpr =>
          val query =
            s"""
               |SELECT key, $aggExpr(key)
               |FROM
               |(
               |   SELECT /*+ BROADCAST(t1) */ t1.key AS key
               |   FROM t1
               |   JOIN t2
               |   ON t1.key = t2.key
               |)
               |GROUP BY key
           """.stripMargin
          // Since SPARK-55551 the broadcast hash join also expands the streamed side's range
          // partitioning to the build keys, so no shuffle is needed between the partial and final
          // aggregates and Gluten merges them into one complete mode aggregate.
          checkAggs(query, 1, 0, 1, 0)
      }
    }
  }

  testGluten("do not replace hash aggregate if there is no group-by column") {
    withTempView("t1") {
      spark.range(100).selectExpr("id as key").createOrReplaceTempView("t1")
      Seq("COUNT", "COLLECT_LIST").foreach {
        aggExpr =>
          val query =
            s"""
               |SELECT $aggExpr(key)
               |FROM t1
           """.stripMargin
          checkAggs(query, 2, 0, 2, 0)
      }
    }
  }

  // Gluten offloads a SortAggregateExec to a SortAggregateExecTransformer and any other
  // aggregate to a regular native hash aggregate, so count them separately. All aggregates must
  // be offloaded.
  private def checkNativeAggs(df: DataFrame, hashAggCount: Int, sortAggCount: Int): Unit = {
    val plan = df.queryExecution.executedPlan
    val aggs = collectWithSubqueries(plan) { case a: BaseAggregateExec => a }
    assert(aggs.forall(_.isInstanceOf[HashAggregateExecBaseTransformer]), plan)
    val sortAggs = aggs.count(_.isInstanceOf[SortAggregateExecTransformer])
    assert(aggs.size - sortAggs == hashAggCount, plan)
    assert(sortAggs == sortAggCount, plan)
  }

  testGluten("SPARK-58210: bottom-up traversal replaces both partial and final hash aggregate") {
    withTempView("t1", "t2") {
      spark.range(100).selectExpr("id as key").createOrReplaceTempView("t1")
      spark.range(50).selectExpr("id as key").createOrReplaceTempView("t2")
      Seq("COUNT", "COLLECT_LIST").foreach {
        aggExpr =>
          val query =
            s"""
               |SELECT key, $aggExpr(key)
               |FROM
               |(
               |   SELECT /*+ SHUFFLE_MERGE(t1) */ t1.key AS key
               |   FROM t1
               |   JOIN t2
               |   ON t1.key = t2.key
               |)
               |GROUP BY key
           """.stripMargin
          val expected = withSQLConf(
            SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "false",
            SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
            sql(query).collect()
          }
          withSQLConf(
            SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "true",
            SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
            val df = sql(query)
            // Both aggregates are replaced with sort aggregates, which Gluten then merges into a
            // single complete mode aggregate. A partially replaced pair would not be merged.
            checkNativeAggs(df, hashAggCount = 0, sortAggCount = 1)
            checkAnswer(df, expected)
          }
      }
    }
  }

  testGluten("combine adjacent aggregate then replace it with sort aggregate") {
    // Disable Gluten's two-phase aggregate merge so the counts reflect Spark's
    // CombineAdjacentAggregation alone.
    withSQLConf(GlutenConfig.MERGE_TWO_PHASES_ENABLED.key -> "false") {
      withTempView("t1", "t2") {
        spark.range(100).selectExpr("id as key").createOrReplaceTempView("t1")
        spark.range(50).selectExpr("id as key").createOrReplaceTempView("t2")
        val query =
          """SELECT key, count(key) FROM (
            |  SELECT /*+ SHUFFLE_MERGE(t1) */ t1.key AS key FROM t1 JOIN t2 ON t1.key = t2.key
            |) GROUP BY key""".stripMargin

        val expected = withSQLConf(
          SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false",
          SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "false") {
          sql(query).collect()
        }

        withSQLConf(
          SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true",
          SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "false") {
          val df = sql(query)
          checkNativeAggs(df, hashAggCount = 1, sortAggCount = 0)
          checkAnswer(df, expected)
        }

        withSQLConf(
          SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true",
          SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "true") {
          val df = sql(query)
          checkNativeAggs(df, hashAggCount = 0, sortAggCount = 1)
          checkAnswer(df, expected)
        }
      }
    }
  }

  testGluten("SPARK-43317: Combined sort aggregate keeps the FILTER clause") {
    // Disable Gluten's two-phase aggregate merge so the counts reflect Spark's
    // CombineAdjacentAggregation alone.
    withSQLConf(GlutenConfig.MERGE_TWO_PHASES_ENABLED.key -> "false") {
      withTempView("t1", "t2") {
        spark.range(100).selectExpr("id as key").createOrReplaceTempView("t1")
        spark.range(50).selectExpr("id as key").createOrReplaceTempView("t2")
        val query =
          """SELECT key, count(*) FILTER (WHERE key > 10) FROM (
            |  SELECT /*+ SHUFFLE_MERGE(t1) */ t1.key AS key FROM t1 JOIN t2 ON t1.key = t2.key
            |) GROUP BY key""".stripMargin

        val expected = withSQLConf(
          SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false",
          SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "false") {
          sql(query).collect()
        }

        withSQLConf(
          SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true",
          SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "true") {
          val df = sql(query)
          checkNativeAggs(df, hashAggCount = 0, sortAggCount = 1)
          checkAnswer(df, expected)
        }
      }
    }
  }
}
