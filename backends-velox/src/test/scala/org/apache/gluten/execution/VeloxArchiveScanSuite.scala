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

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.FileSourceScanExec

import java.io.{File, FileOutputStream}
import java.nio.file.Files
import java.util.zip.{ZipEntry, ZipOutputStream}

class VeloxArchiveScanSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  // Number of vanilla and native file scans in the plan.
  private def scans(df: DataFrame): (Int, Int) = {
    val plans = getExecutedPlan(df)
    (
      plans.count(_.isInstanceOf[FileSourceScanExec]),
      plans.count(_.isInstanceOf[FileSourceScanExecTransformer]))
  }

  private def zip(file: File, archive: File): Unit = {
    val out = new ZipOutputStream(new FileOutputStream(archive))
    try {
      out.putNextEntry(new ZipEntry(file.getName))
      Files.copy(file.toPath, out)
      out.closeEntry()
    } finally {
      out.close()
    }
  }

  testWithMinSparkVersion("archive file scans fall back to Spark's archive reader", "4.3") {
    withSQLConf(
      "spark.sql.files.archive.reader.enabled" -> "true",
      // Keep the global ANSI fallback from masking which scan the plan uses.
      GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key -> "false"
    ) {
      withTempDir {
        root =>
          val df = spark.range(0, 3, 1, 1).toDF("id")
          val looseDir = new File(root, "loose")
          df.write.parquet(looseDir.getCanonicalPath)

          // Read a root directory, so the archive is only found among the listed files.
          val archiveRoot = new File(root, "archive")
          val nestedDir = new File(archiveRoot, "nested")
          assert(nestedDir.mkdirs())
          val parquetFile = looseDir.listFiles().filter(_.getName.endsWith(".parquet")).head
          zip(parquetFile, new File(nestedDir, "data.zip"))
          val archiveRead = spark.read
            .option("recursiveFileLookup", "true")
            .parquet(archiveRoot.getCanonicalPath)
          checkAnswer(archiveRead, df)
          assert(scans(archiveRead) == ((1, 0)), archiveRead.queryExecution.executedPlan)

          // A directory of loose Parquet files is still scanned natively.
          val looseRead = spark.read.parquet(looseDir.getCanonicalPath)
          checkAnswer(looseRead, df)
          assert(scans(looseRead) == ((0, 1)), looseRead.queryExecution.executedPlan)

          // With the archive reader off, a file named data.zip is a plain Parquet file to Spark.
          withSQLConf("spark.sql.files.archive.reader.enabled" -> "false") {
            val zipNamed = new File(root, "zip-named")
            assert(zipNamed.mkdirs())
            Files.copy(parquetFile.toPath, new File(zipNamed, "data.zip").toPath)
            val plainRead = spark.read.schema(df.schema).parquet(zipNamed.getCanonicalPath)
            checkAnswer(plainRead, df)
            assert(scans(plainRead) == ((0, 1)), plainRead.queryExecution.executedPlan)
          }
      }
    }
  }
}
