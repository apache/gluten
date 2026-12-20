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

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.ColumnarShuffleExchangeExec
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf

class VeloxRangeShuffleSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "placeholder"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
  }

  Seq(1, 4).foreach {
    numRows =>
      test(s"columnar range shuffle honors the sampled partition count ($numRows keys)") {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.ANSI_ENABLED.key -> "false") {
          val df = spark.range(0, numRows, 1, 2).toDF().repartitionByRange(32, col("id"))
          val queryExecution = df.queryExecution
          val plan = queryExecution.executedPlan
          val exchange = plan.collectFirst { case e: ColumnarShuffleExchangeExec => e }
            .getOrElse(fail(s"Expected a columnar shuffle in:\n$plan"))

          checkAnswer(df, (0 until numRows).map(i => Row(i.toLong)))
          assert(queryExecution.toRdd.getNumPartitions == numRows)
          assert(exchange.metrics("numPartitions").value == numRows)
        }
      }
  }
}
