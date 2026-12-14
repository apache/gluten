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

import org.apache.spark.sql.execution.FileSourceScanExec

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.hive.ql.exec.vector.{BytesColumnVector, LongColumnVector}
import org.apache.orc.{CompressionKind, OrcFile, TypeDescription}

import java.io.File
import java.nio.charset.StandardCharsets

class OrcCharVarcharScanSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = ""
  override protected val fileFormat: String = "orc"

  private def writeOrc(file: File, kind: String): Unit = {
    val schema = TypeDescription.fromString(s"struct<id:int,value:$kind>")
    val batch = schema.createRowBatch()
    val ids = batch.cols(0).asInstanceOf[LongColumnVector]
    val values = batch.cols(1).asInstanceOf[BytesColumnVector]
    val rows = Seq(
      null,
      "",
      "a",
      "a ",
      " leading",
      Seq(0x4e2d, 0x6587).map(_.toChar).mkString,
      new String(Character.toChars(0x1f600)),
      "1234567890123456")
    rows.zipWithIndex.foreach {
      case (value, i) =>
        ids.vector(i) = i
        if (value == null) {
          values.noNulls = false
          values.isNull(i) = true
        } else {
          values.setVal(i, value.getBytes(StandardCharsets.UTF_8))
        }
    }
    batch.size = rows.size
    val writer = OrcFile.createWriter(
      new Path(file.toURI),
      OrcFile.writerOptions(new Configuration()).setSchema(schema)
        .compress(CompressionKind.SNAPPY))
    try writer.addRowBatch(batch)
    finally writer.close()
    val reader = OrcFile.createReader(
      new Path(file.toURI),
      OrcFile.readerOptions(new Configuration()))
    try assert(reader.getSchema == schema)
    finally reader.close()
  }

  for (physicalType <- Seq("string", "varchar(16)")) {
    test(s"ORC VARCHAR table reads physical $physicalType natively") {
      withSQLConf(
        GlutenConfig.VELOX_FORCE_ORC_CHAR_TYPE_SCAN_FALLBACK.key -> "true",
        VeloxConfig.VELOX_ORC_SCAN_ENABLED.key -> "true",
        "spark.sql.legacy.charVarcharAsString" -> "false"
      ) {
        withTempDir {
          dir =>
            writeOrc(new File(dir, "data.orc"), physicalType)
            withTable("orc_varchar_guard") {
              sql(s"CREATE TABLE orc_varchar_guard (id INT, value VARCHAR(16)) " +
                s"USING ORC LOCATION '${dir.toURI}'")
              val queries = Seq(
                "SELECT id FROM orc_varchar_guard",
                "SELECT id, value, length(value), hex(value) FROM orc_varchar_guard",
                "SELECT id, value FROM orc_varchar_guard WHERE value IS NULL OR value = 'a '",
                "SELECT value, count(*) FROM orc_varchar_guard GROUP BY value",
                "SELECT a.id, b.value FROM orc_varchar_guard a JOIN orc_varchar_guard b " +
                  "ON a.value = b.value"
              )
              queries.foreach {
                query =>
                  runQueryAndCompare(query, noFallBack = false) {
                    df =>
                      val plan = getExecutedPlan(df)
                      assert(plan.exists(_.isInstanceOf[FileSourceScanExecTransformer]))
                      assert(!plan.exists(_.isInstanceOf[FileSourceScanExec]))
                  }
              }
            }
        }
      }
    }
  }

  test("unprojected physical ORC CHAR remains protected") {
    withSQLConf(
      GlutenConfig.VELOX_FORCE_ORC_CHAR_TYPE_SCAN_FALLBACK.key -> "true",
      VeloxConfig.VELOX_ORC_SCAN_ENABLED.key -> "true",
      "spark.sql.legacy.charVarcharAsString" -> "false"
    ) {
      withTempDir {
        dir =>
          writeOrc(new File(dir, "data.orc"), "char(16)")
          withTable("orc_char_guard") {
            sql(s"CREATE TABLE orc_char_guard (id INT, value CHAR(16)) " +
              s"USING ORC LOCATION '${dir.toURI}'")
            Seq("SELECT id FROM orc_char_guard", "SELECT id, value FROM orc_char_guard")
              .foreach {
                query =>
                  runQueryAndCompare(query, noFallBack = false) {
                    df =>
                      assert(!getExecutedPlan(df).exists(
                        _.isInstanceOf[FileSourceScanExecTransformer]))
                  }
              }
          }
      }
    }
  }
}
