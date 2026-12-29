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
package org.apache.gluten.functions

import org.apache.gluten.execution.{FileSourceScanExecTransformer, GenerateExecTransformer}

import org.apache.spark.sql.execution.GenerateExec
import org.apache.spark.sql.types.TimestampNTZType

class JsonTupleNtzPassthroughSuite extends FunctionsValidateSuite {
  test("json_tuple preserves a passthrough TIMESTAMP_NTZ column") {
    if (!isSparkVersionGE("3.4")) {
      cancel("TIMESTAMP_NTZ SQL literals require Spark 3.4 or later")
    }
    withTempPath {
      dir =>
        val path = dir.toURI.toString
        withSQLConf("spark.gluten.enabled" -> "false") {
          spark
            .sql("""
                   |SELECT * FROM VALUES
                   |  (1, TIMESTAMP_NTZ '2024-01-01 00:00:00.123456', '{"sourceInfo":"ok"}'),
                   |  (2, TIMESTAMP_NTZ '1969-12-31 23:59:59.999999', '{}'),
                   |  (3, CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS STRING)),
                   |  (4, TIMESTAMP_NTZ '1970-01-01 00:00:00.000001', '{invalid json')
                   |AS t(id, ts, payload)
                   |""".stripMargin)
            .write
            .parquet(path)
        }
        withSQLConf(
          "spark.gluten.sql.columnar.backend.velox.enableTimestampNtzValidation" -> "false",
          "spark.sql.adaptive.enabled" -> "false") {
          val source = s"FROM parquet.`$path` " +
            "LATERAL VIEW json_tuple(payload, 'sourceInfo') j AS source_info"
          runQueryAndCompare(s"SELECT id, source_info $source") {
            df =>
              checkGlutenPlan[FileSourceScanExecTransformer](df)
              checkGlutenPlan[GenerateExecTransformer](df)
          }
          val query = s"SELECT id, ts, source_info $source"
          Seq("UTC", "Asia/Shanghai").foreach {
            zone =>
              withSQLConf("spark.sql.session.timeZone" -> zone) {
                runQueryAndCompare(query) {
                  df =>
                    assert(df.schema("ts").dataType == TimestampNTZType)
                    checkGlutenPlan[FileSourceScanExecTransformer](df)
                    checkGlutenPlan[GenerateExecTransformer](df)
                }
              }
          }
          withSQLConf(
            "spark.gluten.sql.columnar.backend.velox.enableTimestampNtzValidation" -> "true") {
            val df = spark.sql(query)
            df.collect()
            checkSparkPlan[GenerateExec](df)
            checkGlutenPlanCount[GenerateExecTransformer](df, 0)
          }
        }
    }
  }
}
