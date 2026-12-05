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
package org.apache.spark.sql.delta

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.sql.Row
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.GlutenDeltaJobStatsTracker
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.SparkPlan

import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit

import java.util.concurrent.ConcurrentLinkedQueue

class GlutenDeltaStatsSuite extends DeltaSQLCommandTest {

  import testImplicits._

  test("preserve TIMESTAMP_NTZ data and statistics with the vanilla writer") {
    withSQLConf(DeltaSQLConf.DELTA_COLLECT_STATS.key -> "true") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          val data = Seq(
            "1969-12-31 23:59:59.999999",
            "2024-01-01 00:00:00.123456"
          ).toDF("input")
            .selectExpr(
              "cast(input as timestamp_ntz) as ts",
              "struct(cast(input as timestamp_ntz) as ts) as nested")

          val statsPlans = new ConcurrentLinkedQueue[SparkPlan]()
          GlutenDeltaJobStatsTracker.withStatsPlanObserver {
            (statsPath, plan) =>
              if (statsPath.toUri.getPath == path) {
                statsPlans.add(plan)
              }
          } {
            data.coalesce(1).write.format("delta").save(path)
          }
          assert(statsPlans.isEmpty, "TIMESTAMP_NTZ writes must use vanilla Delta")

          val addFiles = DeltaLog.forTable(spark, path).update().allFiles.collect()
          assert(addFiles.length == 1)
          val reader = ParquetFileReader.open(HadoopInputFile.fromPath(
            DeltaFileOperations.absolutePath(path, addFiles.head.path),
            spark.sessionState.newHadoopConf()))
          try {
            val metadata = reader.getFooter.getFileMetaData
            assert(metadata.getCreatedBy.startsWith("parquet-mr"))
            Seq(Seq("ts"), Seq("nested", "ts")).foreach {
              field =>
                assert(metadata.getSchema.getType(field: _*).getLogicalTypeAnnotation ==
                  LogicalTypeAnnotation.timestampType(false, TimeUnit.MICROS))
            }
          } finally {
            reader.close()
          }
          withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
            val actual = spark.read.format("delta").load(path)
            assert(actual.collect().toSet == data.collect().toSet)
          }

          val stats = addFiles.head.stats
          assert(stats != null)
          val statsValues = Seq(stats)
            .toDF("stats")
            .selectExpr(
              "get_json_object(stats, '$.minValues.ts')",
              "get_json_object(stats, '$.minValues.nested.ts')",
              "get_json_object(stats, '$.maxValues.ts')",
              "get_json_object(stats, '$.maxValues.nested.ts')"
            )
            .head()
          assert(
            statsValues == Row(
              "1969-12-31T23:59:59.999",
              "1969-12-31T23:59:59.999",
              "2024-01-01T00:00:00.123",
              "2024-01-01T00:00:00.123"),
            stats)
      }
    }
  }
}
