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

import org.apache.gluten.delta.DeltaRowTrackingScanInfoSuite

import org.apache.spark.SparkException
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.delta.RowId
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.functions.col

class VeloxDeltaRowTrackingSuite
  extends QueryTest
  with DeltaSQLCommandTest
  with AdaptiveSparkPlanHelper {

  test("reading row tracking metadata that a file lacks fails as in Delta") {
    withTable("t") {
      DeltaRowTrackingScanInfoSuite.createTableWithMissingRowTrackingMetadata(spark, "t")
      val table = spark.read.table("t")
      DeltaRowTrackingScanInfoSuite.requiredFields.foreach {
        case (column, field) =>
          val df = table.select(col("id"), col(column))
          val e = intercept[SparkException](df.collect())
          assert(DeltaRowTrackingScanInfoSuite.isMissingValueError(e, field), e)
          assert(nativeScans(df).isEmpty, df.queryExecution.executedPlan)
      }

      // Data skipping leaves only the file written with row tracking on, which reads natively.
      val skipped = table.where(col("id") >= 10).select(col("id"), col(RowId.QUALIFIED_COLUMN_NAME))
      checkAnswer(skipped, (0 until 10).map(i => Row(10L + i, i.toLong)))
      assert(nativeScans(skipped).nonEmpty, skipped.queryExecution.executedPlan)
    }
  }

  private def nativeScans(df: DataFrame): Seq[DeltaScanTransformer] =
    collect(df.queryExecution.executedPlan) { case scan: DeltaScanTransformer => scan }
}
