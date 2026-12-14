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

import org.apache.spark.SparkConf
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.delta.DeltaParquetFileFormat
import org.apache.spark.sql.delta.catalog.DeltaCatalog
import org.apache.spark.sql.delta.test.DeltaSQLTestUtils
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.HadoopFsRelation
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SharedSparkSession

import io.delta.sql.DeltaSparkSessionExtension

/**
 * Delta 4 can read row tracking constant fields as nullable, so a file without them reads NULL
 * instead of failing. Such a read needs no fallback.
 */
class DeltaRowTrackingNullableFieldsSuite
  extends QueryTest
  with SharedSparkSession
  with DeltaSQLTestUtils {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(StaticSQLConf.SPARK_SESSION_EXTENSIONS.key, classOf[DeltaSparkSessionExtension].getName)
      .set(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaCatalog].getName)
  }

  test("reads of nullable row tracking fields that a scanned file lacks are not flagged") {
    withTable("t") {
      DeltaRowTrackingScanInfoSuite.createTableWithMissingRowTrackingMetadata(spark, "t")
      DeltaRowTrackingScanInfoSuite.requiredFields.foreach {
        case (column, _) =>
          val df = spark.read.table("t").select(col("id"), col(column))
          val scans = df.queryExecution.sparkPlan.collect { case scan: FileSourceScanExec => scan }
          assert(scans.size == 1, df.queryExecution.sparkPlan)
          val scan = scans.head
          def flagged(relation: HadoopFsRelation): Boolean =
            DeltaRowTrackingScanInfo.missingRequiredRowTrackingMetadata(
              relation,
              scan.output,
              scan.partitionFilters,
              scan.dataFilters)

          assert(flagged(scan.relation), column)
          val format = scan.relation.fileFormat.asInstanceOf[DeltaParquetFileFormat]
          val nullableFormat = format.copy(
            nullableRowTrackingConstantFields = true,
            nullableRowTrackingGeneratedFields = true)
          assert(!flagged(scan.relation.copy(fileFormat = nullableFormat)(spark)), column)
      }
    }
  }
}
