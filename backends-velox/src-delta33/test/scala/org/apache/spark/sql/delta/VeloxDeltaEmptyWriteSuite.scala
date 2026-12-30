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
import org.apache.spark.sql.execution.datasources.parquet.{ParquetReadSupport, ParquetUtils}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, LongType, MetadataBuilder, StringType, StructType, TimestampType}
import org.apache.spark.util.SparkVersionUtil

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.{GroupType, LogicalTypeAnnotation}
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.sql.Timestamp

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

  /** An input whose first task gets no rows and whose second task gets all of them. */
  private def emptyFirstTask(rows: Seq[Row], schema: StructType): DataFrame = {
    val rdd = spark.sparkContext.parallelize(Seq(0, 1), 2).flatMap {
      task => if (task == 0) Seq.empty[Row] else rows
    }
    spark.createDataFrame(rdd, schema)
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

  test("field IDs: an empty first task then a task with rows") {
    withSQLConf(SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key -> "true") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          val fieldId = new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 5).build()
          val schema = new StructType().add("id", LongType, nullable = true, fieldId)
          val rows = (0L until 10L).map(Row(_))
          GlutenDeltaFileFormatWriter.clearExecutedPlanForTesting()
          emptyFirstTask(rows, schema).write.format("delta").mode("append").save(path)
          // The Velox writer writes no field IDs, so Delta's writer runs the write.
          assert(
            GlutenDeltaFileFormatWriter.getExecutedPlanForTesting.isEmpty,
            "Expected Delta's writer")

          val files = parquetFiles(dir)
          val ids = files.map(f => f.getName -> fieldIds(f))
          assert(files.nonEmpty && ids.forall(_._2 == Seq(5)), ids)
          Seq(true, false).foreach {
            ignoreCorruptFiles =>
              withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorruptFiles.toString) {
                checkAnswer(spark.read.parquet(path), rows)
              }
          }
          checkAnswer(spark.read.format("delta").load(path), rows)
      }
    }
  }

  test("BINARY and TIMESTAMP: a mixed empty and data write") {
    withTempDir {
      dir =>
        val path = dir.getCanonicalPath
        val schema =
          new StructType().add("id", LongType).add("b", BinaryType).add("ts", TimestampType)
        val rows = (0L until 4L).map {
          i => Row(i, s"v$i".getBytes(UTF_8), Timestamp.valueOf(s"2024-01-0${i + 1} 01:02:03"))
        }
        // Spark 4.x writes timestamps natively only as TIMESTAMP_MICROS; 3.5 keeps INT96.
        val timestampConf = if (SparkVersionUtil.gteSpark40) {
          Seq(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS")
        } else Nil
        withSQLConf(timestampConf: _*)(nativeWrite(emptyFirstTask(rows, schema), path))

        // Spark's writer writes the empty file of the first task, Velox the data file.
        val files = parquetFiles(dir)
        assert(
          files.size == 2 && files.count(createdBy(_).startsWith("parquet-mr")) == 1,
          files.map(f => f.getName -> createdBy(f)))
        // Readers infer the schema of each file from its Parquet types, so the files merge.
        Seq(true, false).foreach {
          ignoreCorruptFiles =>
            withSQLConf(
              SQLConf.PARQUET_BINARY_AS_STRING.key -> "true",
              SQLConf.PARQUET_INT96_AS_TIMESTAMP.key -> "false",
              SQLConf.IGNORE_CORRUPT_FILES.key -> ignoreCorruptFiles.toString
            ) {
              val df = spark.read.option("mergeSchema", "true").parquet(path)
              assert(df.schema("b").dataType == StringType, df.schema)
              checkAnswer(
                df,
                rows.map(r => Row(r(0), new String(r.getAs[Array[Byte]](1), UTF_8), r(2))))
            }
        }
        // No file stores a Spark schema, and every file writes INT64 microsecond timestamps.
        val metadataKeys = files.map(f => f.getName -> keyValueMetadata(f).keySet)
        assert(
          metadataKeys.forall(!_._2.contains(ParquetReadSupport.SPARK_METADATA_KEY)),
          metadataKeys)
        val timestampTypes = files.map(f => f.getName -> parquetType(f, "ts"))
        assert(
          timestampTypes.forall(
            _._2 == (INT64, LogicalTypeAnnotation.timestampType(true, TimeUnit.MICROS))),
          timestampTypes)
        val df = spark.read.parquet(path)
        assert(df.schema("b").dataType == BinaryType, df.schema)
        checkAnswer(df, rows)
    }
  }

  private def fieldIds(file: File): Seq[Int] = {
    val reader = ParquetFileReader.open(
      HadoopInputFile.fromPath(new Path(file.getCanonicalPath), spark.sessionState.newHadoopConf()))
    try {
      val fields = reader.getFooter.getFileMetaData.getSchema.getFields.asScala
      fields.flatMap(f => Option(f.getId)).map(_.intValue).toSeq
    } finally reader.close()
  }

  private def parquetType(
      file: File,
      column: String): (PrimitiveTypeName, LogicalTypeAnnotation) = {
    val reader = ParquetFileReader.open(
      HadoopInputFile.fromPath(new Path(file.getCanonicalPath), spark.sessionState.newHadoopConf()))
    try {
      val schema = reader.getFooter.getFileMetaData.getSchema
      val t = schema.getType(schema.getFieldIndex(column)).asPrimitiveType
      (t.getPrimitiveTypeName, t.getLogicalTypeAnnotation)
    } finally reader.close()
  }

  private def keyValueMetadata(file: File): Map[String, String] = {
    val reader = ParquetFileReader.open(
      HadoopInputFile.fromPath(new Path(file.getCanonicalPath), spark.sessionState.newHadoopConf()))
    try reader.getFooter.getFileMetaData.getKeyValueMetaData.asScala.toMap
    finally reader.close()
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
