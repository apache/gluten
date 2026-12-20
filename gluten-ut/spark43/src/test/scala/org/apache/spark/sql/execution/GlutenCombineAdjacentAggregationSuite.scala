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

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, GlutenSQLTestsTrait, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate.Complete
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.internal.SQLConf

class GlutenCombineAdjacentAggregationSuite
  extends CombineAdjacentAggregationSuite
  with GlutenSQLTestsTrait {

  // Gluten's MergeTwoPhasesHashBaseAggregate also merges adjacent partial and final aggregates,
  // and Velox's flushable partial aggregation turns a partial sort aggregate into a regular hash
  // aggregate. Disable both so the aggregates reflect Spark's CombineAdjacentAggregation alone.
  override def sparkConf: SparkConf =
    super.sparkConf
      .set(GlutenConfig.MERGE_TWO_PHASES_ENABLED.key, "false")
      .set("spark.gluten.sql.columnar.backend.velox.flushablePartialAggregation", "false")

  testGluten("Combine adjacent sort aggregate") {
    withTempView("t") {
      spark
        .range(20)
        .selectExpr("id % 3 as k", "cast(id % 7 as string) as v")
        .createOrReplaceTempView("t")
      val query = "SELECT k, max(v) FROM (SELECT /*+ repartition(k) */ * FROM t) GROUP BY k"

      val expected = withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
        val df = sql(query)
        val result = df.collect()
        val aggs = collect(df.queryExecution.executedPlan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 2)
        assert(aggs.forall(_.isInstanceOf[SortAggregateExecTransformer]))
        result
      }

      withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
        val df = sql(query)
        checkAnswer(df, expected)
        val aggs = collect(df.queryExecution.executedPlan) { case agg: BaseAggregateExec => agg }
        // The combined complete mode sort aggregate is offloaded as a native aggregate.
        assert(aggs.size == 1)
        assert(aggs.head.isInstanceOf[SortAggregateExecTransformer])
        assert(aggs.head.aggregateExpressions.forall(_.mode == Complete))
      }
    }
  }

  testGluten("Do not combine when a shuffle sits between the partial and final aggregate") {
    // With one shuffle partition, repartition(k) already satisfies GROUP BY k + 1 and no exchange
    // separates the two aggregates, so use more partitions as Spark's test does.
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> "5") {
      withTempView("t") {
        spark.range(20).selectExpr("id % 3 as k", "id % 7 as v").createOrReplaceTempView("t")
        Seq("count(*)", "collect_set(v)").foreach {
          aggExpr =>
            val query =
              s"SELECT k + 1, $aggExpr FROM (SELECT /*+ repartition(k) */ * FROM t) GROUP BY k + 1"
            val expected =
              withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "false") {
                sql(query).collect()
              }
            withSQLConf(SQLConf.COMBINE_ADJACENT_AGGREGATION_ENABLED.key -> "true") {
              val df = sql(query)
              checkAnswer(df, expected)
              val plan = df.queryExecution.executedPlan
              val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
              assert(aggs.size == 2, plan)
              assert(aggs.forall(_.isInstanceOf[HashAggregateExecBaseTransformer]), plan)
            }
        }
      }
    }
  }

  testGluten("Combined aggregate retains its distribution requirement under AQE") {
    import testImplicits._

    withTempView("t") {
      spark.sparkContext
        .parallelize((1 to 10).map(i => (if (i > 4) 5 else i, i.toString)), 3)
        .toDF("k", "v")
        .createOrReplaceTempView("t")

      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "150"
      ) {
        def partitionSpecs(df: DataFrame): Seq[ShufflePartitionSpec] =
          collect(df.queryExecution.executedPlan) { case r: AQEShuffleReadExec => r }
            .flatMap(_.partitionSpecs)

        // Without an aggregate above it, AQE splits the skewed partition, so the check below
        // shows that the combined aggregate prevents the split.
        val rebalanced = sql("SELECT * FROM (SELECT /*+ REBALANCE(k) */ * FROM t)")
        rebalanced.collect()
        assert(
          partitionSpecs(rebalanced).exists(_.isInstanceOf[PartialReducerPartitionSpec]),
          rebalanced.queryExecution.executedPlan)

        val df = sql("SELECT k, count(*) FROM (SELECT /*+ REBALANCE(k) */ * FROM t) GROUP BY k")
        checkAnswer(df, Seq(Row(1, 1), Row(2, 1), Row(3, 1), Row(4, 1), Row(5, 6)))
        val plan = df.queryExecution.executedPlan
        val aggs = collect(plan) { case agg: BaseAggregateExec => agg }
        assert(aggs.size == 1, plan)
        assert(aggs.head.isInstanceOf[HashAggregateExecBaseTransformer], plan)
        val specs = partitionSpecs(df)
        assert(specs.nonEmpty, plan)
        assert(specs.forall(!_.isInstanceOf[PartialReducerPartitionSpec]), plan)
      }
    }
  }
}
