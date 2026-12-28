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

import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.delta.{DeltaConfigs, RowId}
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.execution.FilterExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.functions.col

class VeloxDeltaMetadataFilterSuite
  extends QueryTest
  with DeltaSQLCommandTest
  with AdaptiveSparkPlanHelper {

  test("filters on constant metadata fields run above the native scan") {
    withSQLConf(DeltaConfigs.ROW_TRACKING_ENABLED.defaultTablePropertyKey -> "true") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          writeThreeFiles(path)
          val table = spark.read.format("delta").load(path)

          val byBaseRowId = table.where(col("_metadata.base_row_id") === 10)
          checkAnswer(byBaseRowId, (10 until 20).map(Row(_)))
          assertMetadataFilterAboveNativeScan(byBaseRowId, RowId.BASE_ROW_ID)

          val firstFileName =
            table.where(col("id") === 0).select("_metadata.file_name").head().getString(0)
          val byFileName = table.where(col("_metadata.file_name") === firstFileName)
          checkAnswer(byFileName, (0 until 10).map(Row(_)))
          assertMetadataFilterAboveNativeScan(byFileName, "file_name")

          val inSubquery = sql(s"""
                                  |SELECT * FROM delta.`$path`
                                  |WHERE id IN (
                                  |  SELECT id FROM delta.`$path` WHERE _metadata.base_row_id = 20)
                                  |""".stripMargin)
          checkAnswer(inSubquery, (20 until 30).map(Row(_)))
          assertMetadataFilterAboveNativeScan(inSubquery, RowId.BASE_ROW_ID)
      }
    }
  }

  test("filters on constant metadata fields run above the native scan, column mapping name") {
    withSQLConf(
      DeltaConfigs.ROW_TRACKING_ENABLED.defaultTablePropertyKey -> "true",
      DeltaConfigs.COLUMN_MAPPING_MODE.defaultTablePropertyKey -> "name") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          writeThreeFiles(path)
          val byBaseRowId =
            spark.read.format("delta").load(path).where(col("_metadata.base_row_id") === 10)
          checkAnswer(byBaseRowId, (10 until 20).map(Row(_)))
          assertMetadataFilterAboveNativeScan(byBaseRowId, RowId.BASE_ROW_ID)
      }
    }
  }

  /** Writes three files with base row IDs 0, 10 and 20. */
  private def writeThreeFiles(path: String): Unit = {
    Seq(0, 10, 20).foreach {
      start =>
        spark
          .range(start, start + 10)
          .toDF("id")
          .repartition(1)
          .write
          .format("delta")
          .mode("append")
          .save(path)
    }
  }

  /**
   * Checks that the filter on the metadata `field` stays out of the native scan and runs in a
   * native Filter above it.
   */
  private def assertMetadataFilterAboveNativeScan(df: DataFrame, field: String): Unit = {
    val plan = df.queryExecution.executedPlan
    val scans = collect(plan) { case scan: DeltaScanTransformer => scan }
    assert(scans.nonEmpty, plan)
    scans.foreach {
      scan => assert(!scan.filterExprs().exists(_.references.exists(_.name == field)), plan)
    }
    val nativeConditions = collect(plan) { case filter: FilterExecTransformerBase => filter.cond }
    assert(nativeConditions.exists(_.toString.contains(field)), plan)
    assert(collect(plan) { case filter: FilterExec => filter }.isEmpty, plan)
  }
}
