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

import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.delta.files.GlutenDeltaFileFormatWriter
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{LongType, StructType}

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.GroupType

import java.io.File

import scala.collection.JavaConverters._

class VeloxDeltaEmptyWriteSuite extends QueryTest with DeltaSQLCommandTest {

  /** Writes `df` and checks that the Velox writer, not Delta's, ran the write. */
  private def nativeWrite(df: DataFrame, path: String): Unit = {
    GlutenDeltaFileFormatWriter.clearExecutedPlanForTesting()
    df.write.format("delta").mode("append").save(path)
    assert(
      GlutenDeltaFileFormatWriter.getExecutedPlanForTesting.isDefined,
      "Expected a native write")
  }

  private def createdBy(file: File): String = {
    val reader = ParquetFileReader.open(
      HadoopInputFile.fromPath(new Path(file.getCanonicalPath), spark.sessionState.newHadoopConf()))
    try reader.getFooter.getFileMetaData.getCreatedBy
    finally reader.close()
  }

  Seq(true, false).foreach {
    collectStats =>
      test(s"an empty native write writes a readable file, collectStats=$collectStats") {
        withSQLConf(DeltaSQLConf.DELTA_COLLECT_STATS.key -> collectStats.toString) {
          withTempDir {
            dir =>
              val path = dir.getCanonicalPath
              // An input without partitions, for which Spark still runs one write task.
              nativeWrite(spark.range(10).toDF("id").limit(0), path)
              // An input whose partitions are all empty.
              nativeWrite(spark.range(0, 10, 1, 2).toDF("id").where(col("id") < 0), path)
              val emptyWriteFiles = parquetFiles(dir)
              nativeWrite(spark.range(0, 10, 1, 2).toDF("id"), path)
              // Velox still writes the files that hold rows.
              val dataFiles = parquetFiles(dir).diff(emptyWriteFiles)
              assert(
                dataFiles.size == 2 && dataFiles.forall(!createdBy(_).startsWith("parquet-mr")),
                dataFiles.map(f => f.getName -> createdBy(f)))

              // As in Spark, the first task of each empty write writes a file that carries the
              // schema: two such files and two data files.
              val files = parquetFiles(dir)
              assert(
                files.size == 4 && files.forall(_.length > 0),
                files.map(f => f.getName -> f.length))
              // As in Delta, the log keeps the empty files only without statistics to tell that
              // they hold no rows.
              val tableFiles = DeltaLog.forTable(spark, path).update().allFiles.collect()
              assert(tableFiles.length == (if (collectStats) 2 else 4), tableFiles.toSeq)
              checkAnswer(spark.read.format("delta").load(path), (0 until 10).map(Row(_)))
              // Every Parquet file in the table directory can be read, not only those in the log.
              checkAnswer(spark.read.parquet(path), (0 until 10).map(Row(_)))
          }
        }
      }
  }

  test("the empty file gets the nested field names of the native files") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          val schema = new StructType()
            .add("id", LongType)
            .add("payload", new StructType().add("Upper", LongType))
          val rows = Seq(Row(1L, Row(2L)))
          // The first task writes the empty file, the second a native data file.
          nativeWrite(spark.createDataFrame(spark.sparkContext.parallelize(rows, 2), schema), path)
          // An input whose partitions are all empty.
          nativeWrite(
            spark
              .createDataFrame(spark.sparkContext.parallelize(rows, 2), schema)
              .where(col("id") < 0),
            path)

          checkAnswer(spark.read.option("mergeSchema", "true").parquet(path), rows)
          val files = parquetFiles(dir)
          assert(files.size == 3, files.map(_.getName))
          val nestedNames = files.map(f => f.getName -> nestedFieldNames(f, "payload"))
          assert(nestedNames.map(_._2).distinct.size == 1, nestedNames)
      }
    }
  }

  private def nestedFieldNames(file: File, column: String): Seq[String] = {
    val reader = ParquetFileReader.open(
      HadoopInputFile.fromPath(new Path(file.getCanonicalPath), spark.sessionState.newHadoopConf()))
    try {
      val schema = reader.getFooter.getFileMetaData.getSchema
      val group = schema.getType(schema.getFieldIndex(column)).asInstanceOf[GroupType]
      group.getFields.asScala.map(_.getName).toSeq
    } finally reader.close()
  }

  private def parquetFiles(dir: File): Seq[File] =
    dir.listFiles().filter(_.getName.endsWith(".parquet")).toSeq
}
