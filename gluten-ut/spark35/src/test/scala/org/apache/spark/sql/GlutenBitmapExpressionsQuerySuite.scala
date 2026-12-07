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

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.HashAggregateExecBaseTransformer

import org.apache.spark.sql.catalyst.expressions.BitmapOrAgg
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.internal.SQLConf

class GlutenBitmapExpressionsQuerySuite
  extends BitmapExpressionsQuerySuite
  with GlutenSQLTestsTrait
  with AdaptiveSparkPlanHelper {

  test("bitmap_construct_agg routes to native") {
    val df = spark.sql(
      "SELECT bitmap_construct_agg(bitmap_bit_position(col)) " +
        "FROM values (1L), (2L), (3L) AS t(col)")
    df.collect()
    assert(
      collectWithSubqueries(df.queryExecution.executedPlan) {
        case h: HashAggregateExecBaseTransformer => h
      }.nonEmpty,
      "Expected native HashAggregateExecBaseTransformer in plan"
    )
  }

  test("bitmap_or_agg routes to native") {
    import testImplicits._

    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      withTempPath {
        path =>
          withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
            Seq[(Int, Array[Byte])](
              (0, Array.emptyByteArray),
              (0, Array(0x10.toByte)),
              (0, Array(0x20.toByte, 0x80.toByte)),
              (0, null),
              (1, Array.fill[Byte](4095)(1)),
              (1, Array.fill[Byte](4096)(2)),
              (1, Array.fill[Byte](4097)(4)),
              (2, null),
              (3, Array.emptyByteArray),
              (4, Array.fill[Byte](8192)(8))
            )
              .toDF("grp", "bm").repartition(2).write.parquet(path.toString)
          }
          withTempView("bitmap_or_input") {
            spark.read.parquet(path.toString).createOrReplaceTempView("bitmap_or_input")
            val queries = Seq(
              "SELECT hex(bitmap_or_agg(bm)) FROM bitmap_or_input",
              "SELECT grp, hex(bitmap_or_agg(bm)) FROM bitmap_or_input GROUP BY grp",
              "SELECT hex(bitmap_or_agg(bm)) FROM bitmap_or_input WHERE grp = 2",
              "SELECT hex(bitmap_or_agg(bm)) FROM bitmap_or_input WHERE grp = 3",
              "SELECT hex(bitmap_or_agg(bm)) FROM bitmap_or_input WHERE grp < 0",
              "SELECT hex(bitmap_or_agg(bm)) FROM (" +
                "SELECT bitmap_construct_agg(CAST(grp AS BIGINT)) AS bm " +
                "FROM bitmap_or_input GROUP BY grp) sub"
            )
            queries.foreach {
              query =>
                val expected = withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
                  sql(query).collect().toSeq
                }
                val df = sql(query)
                checkAnswer(df, expected)
                val bitmapOrAggs = collectWithSubqueries(df.queryExecution.executedPlan) {
                  case agg: BaseAggregateExec
                      if agg.aggregateExpressions.exists(
                        _.aggregateFunction.isInstanceOf[BitmapOrAgg]) =>
                    agg
                }
                assert(
                  bitmapOrAggs.nonEmpty &&
                    bitmapOrAggs.forall(_.isInstanceOf[HashAggregateExecBaseTransformer]),
                  s"Expected every bitmap_or_agg to execute natively:\n${df.queryExecution}"
                )
            }
          }
      }
    }
  }
}
