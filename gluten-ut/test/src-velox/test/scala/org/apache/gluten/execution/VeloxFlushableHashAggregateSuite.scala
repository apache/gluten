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

import org.apache.spark.sql.catalyst.expressions.aggregate.PartialMerge
import org.apache.spark.sql.internal.SQLConf

class VeloxFlushableHashAggregateSuite extends WholeStageTransformerSuite {
  override protected val resourcePath: String = null
  override protected val fileFormat: String = null

  Seq("" -> "native projection", "if" -> "partially offloaded projection").foreach {
    case (blacklist, projection) =>
      test(s"Multi-column count distinct with $projection") {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.ANSI_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "1",
          VeloxConfig.ABANDON_PARTIAL_AGGREGATION_MIN_PCT.key -> "1",
          VeloxConfig.ABANDON_PARTIAL_AGGREGATION_MIN_ROWS.key -> "10"
        ) {
          withTempPath {
            dir =>
              val inputPath = dir.getCanonicalPath
              // Repeat each key across input partitions so PartialMerge must de-duplicate it.
              spark
                .range(0, 120000, 1, 8)
                .selectExpr("id % 24000 as z")
                .selectExpr("z % 3 as k", "if(z % 17 = 0, null, z % 128) as a", "z div 128 as b")
                .write
                .parquet(inputPath)

              val query =
                s"""SELECT k, COUNT(DISTINCT a, b), COUNT(*)
                   |FROM parquet.`$inputPath` GROUP BY k""".stripMargin
              Seq(false, true).foreach {
                enabled =>
                  withSQLConf(
                    GlutenConfig.EXPRESSION_BLACK_LIST.key -> blacklist,
                    VeloxConfig.VELOX_FLUSHABLE_PARTIAL_AGGREGATION_ENABLED.key -> enabled.toString
                  ) {
                    val df = runAndCompare(query)
                    val plan = getExecutedPlan(df)
                    assert(plan.exists(_.isInstanceOf[ColumnarPartialProjectExec]) ==
                      blacklist.nonEmpty)
                    assert(
                      plan.exists {
                        case agg: RegularHashAggregateExecTransformer =>
                          agg.aggregateExpressions.map(_.mode) == Seq(PartialMerge)
                        case _ => false
                      },
                      s"Expected a regular native PartialMerge aggregate in ${df.queryExecution}"
                    )
                    assert(plan.exists(_.isInstanceOf[FlushableHashAggregateExecTransformer]) ==
                      enabled)
                  }
              }
          }
        }
      }
  }
}
