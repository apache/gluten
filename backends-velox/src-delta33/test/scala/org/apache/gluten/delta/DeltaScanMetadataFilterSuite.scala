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
package org.apache.gluten.delta

import org.apache.gluten.execution.DeltaScanTransformer

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.delta.{DeltaConfigs, RowId}
import org.apache.spark.sql.delta.catalog.DeltaCatalog
import org.apache.spark.sql.delta.test.DeltaSQLTestUtils
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

import io.delta.sql.DeltaSparkSessionExtension

/**
 * Plans Delta scans with filters on constant metadata fields on vanilla Spark and checks which
 * filters the native Delta scan takes. Native execution is covered by
 * `VeloxDeltaMetadataFilterSuite`.
 */
class DeltaScanMetadataFilterSuite extends QueryTest with SharedSparkSession
  with DeltaSQLTestUtils {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(StaticSQLConf.SPARK_SESSION_EXTENSIONS.key, classOf[DeltaSparkSessionExtension].getName)
      .set(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
  }

  Seq("none", "name").foreach {
    mode =>
      test(
        s"filters on constant metadata fields are not pushed into the native scan, column mapping $mode") {
        withSQLConf(
          DeltaConfigs.ROW_TRACKING_ENABLED.defaultTablePropertyKey -> "true",
          DeltaConfigs.COLUMN_MAPPING_MODE.defaultTablePropertyKey -> mode) {
          withTempDir {
            dir =>
              val path = dir.getCanonicalPath
              // Three files with base row IDs 0, 10 and 20.
              Seq(0, 10, 20).foreach {
                start =>
                  spark
                    .range(start, start + 10)
                    .toDF("id")
                    .coalesce(1)
                    .write
                    .format("delta")
                    .mode("append")
                    .save(path)
              }
              val df = spark.read
                .format("delta")
                .load(path)
                .where(col("_metadata.base_row_id") === 10 && col("_metadata.file_name")
                  .endsWith(".parquet"))
                .where(col("id") > 12)
              checkAnswer(df, (13 until 20).map(Row(_)))

              val scan = fileSourceScan(df)
              val (metadataFilters, otherFilters) = scan.dataFilters.partition(readsMetadataField)
              assert(metadataFilters.size == 2, scan.dataFilters)
              assert(otherFilters.nonEmpty, scan.dataFilters)

              // Column mapping translates the scan filters to the physical columns of `output`.
              val transformer = DeltaScanTransformer(scan)
              assert(
                transformer.scanFilters.map(_.canonicalized) == otherFilters.map(_.canonicalized))
              assert(
                transformer.withNewPushdownFilters(scan.dataFilters).pushDownFilters ==
                  Some(otherFilters))
          }
        }
      }
  }

  private def readsMetadataField(filter: Expression): Boolean =
    filter.references.exists(a => a.name == RowId.BASE_ROW_ID || a.name == "file_name")

  private def fileSourceScan(df: DataFrame): FileSourceScanExec = {
    val scans = df.queryExecution.sparkPlan.collect { case scan: FileSourceScanExec => scan }
    assert(scans.size == 1, df.queryExecution.sparkPlan)
    scans.head
  }
}
