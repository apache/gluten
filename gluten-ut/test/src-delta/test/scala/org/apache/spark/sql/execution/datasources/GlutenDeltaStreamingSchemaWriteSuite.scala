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
package org.apache.spark.sql.execution.datasources

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.utils.BackendTestUtils

import org.apache.spark.SparkConf
import org.apache.spark.sql.{GlutenQueryTest, Row}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{LongType, MetadataBuilder, StructType, TimestampNTZType}

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.FileMetaData
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.LogicalTypeAnnotation
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardCopyOption}

import scala.collection.JavaConverters._

class GlutenDeltaStreamingSchemaWriteSuite extends GlutenQueryTest with SharedSparkSession {
  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
    .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
    .set("spark.sql.shuffle.partitions", "1")
    .set("spark.memory.offHeap.enabled", "true")
    .set("spark.memory.offHeap.size", "1024MB")
    .set("spark.ui.enabled", "false")
    .set(GlutenConfig.GLUTEN_UI_ENABLED.key, "false")
    .set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .set("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .set("spark.gluten.sql.columnar.backend.velox.delta.enableNativeWrite", "true")
    .set("spark.databricks.delta.snapshotPartitions", "1")
    .set("spark.databricks.delta.optimizeWrite.enabled", "false")
    .set("spark.databricks.delta.properties.defaults.columnMapping.mode", "none")
    .set("spark.sql.ansi.enabled", "false")
    .set(GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key, "false")
    .set("spark.sql.adaptive.enabled", "false")
    .set("spark.sql.maxConcurrentOutputFileWriters", "0")
    .set("spark.sql.session.timeZone", "UTC")

  for {
    nested <- Seq(false, true)
    mode <- Seq("EXCEPTION", "LEGACY", "CORRECTED")
    nativeStreaming <- Seq(false, true)
  } {
    testWithSpecifiedSparkVersion(
      s"Delta streaming NTZ: nested=$nested, rebase=$mode, native=$nativeStreaming",
      "3.5") {
      val timestamp = "2024-01-02 03:04:05.123456"
      val valueType = if (nested) new StructType().add("nested", TimestampNTZType)
      else TimestampNTZType
      val schema = new StructType().add("id", LongType).add("value", valueType)
      val jsonTimestamp = timestamp.replace(' ', 'T')
      val value = if (nested) s"""{"nested":"$jsonTimestamp"}""" else s""""$jsonTimestamp""""
      withSQLConf(
        "spark.sql.parquet.datetimeRebaseModeInWrite" -> mode,
        "spark.sql.parquet.int96RebaseModeInWrite" -> mode
      ) {
        withStreamingFile(schema, s"""{"id":0,"value":$value}""", nativeStreaming) {
          (path, _, metadata) =>
            // Read after the successful Delta and checkpoint commits, with Gluten disabled.
            val field = if (nested) "value.nested" else "value"
            checkAnswer(
              spark.read.format("delta").load(path).selectExpr("id", s"CAST($field AS STRING)"),
              Seq(Row(0L, timestamp)))
            val parquetField = if (nested) metadata.getSchema.getType("value", "nested")
            else metadata.getSchema.asGroupType().getType("value")
            assert(
              parquetField.getLogicalTypeAnnotation ==
                LogicalTypeAnnotation.timestampType(false, TimeUnit.MICROS))
            assert(metadata.getCreatedBy.startsWith("parquet-mr"))
        }
      }
    }
  }

  for {
    nested <- Seq(false, true)
    nativeStreaming <- Seq(false, true)
    collectStats <- Seq(false, true)
  } {
    testWithSpecifiedSparkVersion(
      s"Delta streaming field IDs: nested=$nested, native=$nativeStreaming, stats=$collectStats",
      "3.5") {
      val fieldId = new MetadataBuilder().putLong("parquet.field.id", 41).build()
      val valueSchema = new StructType().add("value", LongType, nullable = true, fieldId)
      val readSchema = new StructType().add("renamed", LongType, nullable = true, fieldId)
      val schema = if (nested) new StructType().add("outer", valueSchema) else valueSchema
      val requestedSchema = if (nested) new StructType().add("outer", readSchema) else readSchema
      val input = if (nested) """{"outer":{"value":0}}""" else """{"value":0}"""
      withSQLConf(
        "spark.sql.parquet.fieldId.write.enabled" -> "true",
        "spark.sql.parquet.fieldId.read.enabled" -> "true",
        "spark.sql.parquet.fieldId.read.ignoreMissing" -> "false"
      ) {
        withStreamingFile(schema, input, nativeStreaming, collectStats) {
          (path, file, metadata) =>
            val original = if (nested) "outer.value" else "value"
            val renamed = if (nested) "outer.renamed" else "renamed"
            checkAnswer(spark.read.format("delta").load(path).select(original), Seq(Row(0L)))
            // Name-based reads can pass even when the writer loses the field ID.
            checkAnswer(
              spark.read.schema(requestedSchema).parquet(file.toString).select(renamed),
              Seq(Row(0L)))
            val field = if (nested) metadata.getSchema.getType("outer", "value")
            else metadata.getSchema.asGroupType().getType("value")
            assert(field.getId != null && field.getId.intValue() == 41)
            assert(metadata.getCreatedBy.startsWith("parquet-mr"))
        }
      }
    }
  }

  for (collectStats <- Seq(false, true)) {
    testWithSpecifiedSparkVersion(
      s"Delta streaming plain BIGINT keeps native writes: stats=$collectStats",
      "3.5") {
      withStreamingFile(
        new StructType().add("id", LongType),
        """{"id":0}""",
        nativeStreaming = true,
        collectStats = collectStats) {
        (path, _, metadata) =>
          checkAnswer(spark.read.format("delta").load(path), Seq(Row(0L)))
          assert(!metadata.getCreatedBy.startsWith("parquet-mr"))
      }
    }
  }

  testWithSpecifiedSparkVersion(
    "Delta streaming partition-only field IDs keep native writes",
    "3.5") {
    val fieldId = new MetadataBuilder().putLong("parquet.field.id", 41).build()
    val schema = new StructType().add("id", LongType)
      .add("part", LongType, nullable = true, fieldId)
    withStreamingFile(schema, """{"id":0,"part":1}""", nativeStreaming = true, partitioned = true) {
      (path, _, metadata) =>
        checkAnswer(spark.read.format("delta").load(path).select("id", "part"), Seq(Row(0L, 1L)))
        assert(!metadata.getSchema.containsField("part"))
        assert(!metadata.getCreatedBy.startsWith("parquet-mr"))
    }
  }

  for {
    (shape, caseSensitive, fieldName) <- Seq(
      ("struct", false, "CamelCase"),
      ("array", false, "CamelCase"),
      ("map-value", false, "CamelCase"),
      ("map-key", false, "CamelCase"),
      ("struct", true, "CamelCase"),
      ("struct", false, "camelcase")
    )
    collectStats <- Seq(false, true)
  } {
    testWithSpecifiedSparkVersion(
      s"Delta streaming preserves nested spelling across empty batches: " +
        s"shape=$shape, caseSensitive=$caseSensitive, field=$fieldName, stats=$collectStats",
      "3.5"
    ) {
      assume(BackendTestUtils.isVeloxBackendLoaded())
      import testImplicits._
      val nested = s"named_struct('$fieldName', value)"
      val (payload, selected) = shape match {
        case "struct" => (nested, s"payload.$fieldName")
        case "array" => (s"array($nested)", s"payload[0].$fieldName")
        case "map-value" => (s"map('key', $nested)", s"payload['key'].$fieldName")
        case "map-key" => (s"map($nested, value)", s"map_keys(payload)[0].$fieldName")
      }
      withSQLConf(
        "spark.gluten.sql.columnar.backend.velox.delta.enableNativeStreamingWrite" -> "true",
        "spark.databricks.delta.stats.collect" -> collectStats.toString,
        "spark.sql.caseSensitive" -> caseSensitive.toString
      ) {
        withTempDir {
          dir =>
            val path = dir.getCanonicalPath + "/data"
            val input = MemoryStream[Long](numPartitions = 1)(implicitly, spark.sqlContext)
            val query = input.toDF().filter($"value" >= 0L)
              .selectExpr("value AS id", s"$payload AS payload")
              .writeStream.format("delta").outputMode("append")
              .option("checkpointLocation", dir.getCanonicalPath + "/checkpoint").start(path)
            val deltaLog = DeltaLog.forTable(spark, path)
            try {
              input.addData(17L)
              query.processAllAvailable()
              val version = deltaLog.update().version
              // Advance the source offset, but give the writer no rows in the second batch.
              input.addData(-1L)
              query.processAllAvailable()
              assert(deltaLog.update().version > version)
            } finally {
              query.stop()
            }
            withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
              checkAnswer(spark.read.format("delta").load(path).selectExpr(selected), Seq(Row(17L)))
              // Read physical files too: stats may exclude the empty file from the Delta log.
              checkAnswer(
                spark.read.option("mergeSchema", "true").parquet(path).selectExpr(selected),
                Seq(Row(17L)))
              val hadoopConf = spark.sessionState.newHadoopConf()
              val dataPath = new Path(path)
              val files = dataPath.getFileSystem(hadoopConf).listFiles(dataPath, false)
              var emptyFiles = 0
              var populatedFiles = 0
              while (files.hasNext) {
                val file = files.next()
                if (file.getPath.getName.endsWith(".parquet")) {
                  val reader = ParquetFileReader.open(
                    HadoopInputFile.fromPath(file.getPath, hadoopConf))
                  try {
                    val footer = reader.getFooter
                    assert(
                      footer.getFileMetaData.getSchema.getPaths.asScala
                        .exists(_.last == fieldName),
                      footer.getFileMetaData.getSchema.toString)
                    val rows = footer.getBlocks.asScala.map(_.getRowCount).sum
                    if (rows == 0) emptyFiles += 1 else populatedFiles += 1
                    val expectSparkWriter =
                      rows == 0 || (!caseSensitive && fieldName == "CamelCase")
                    assert(footer.getFileMetaData.getCreatedBy.startsWith("parquet-mr") ==
                      expectSparkWriter)
                  } finally {
                    reader.close()
                  }
                }
              }
              assert(emptyFiles > 0, "Missing schema-only empty-batch file")
              assert(populatedFiles == 1)
            }
        }
      }
    }
  }

  private def withStreamingFile(
      schema: StructType,
      input: String,
      nativeStreaming: Boolean,
      collectStats: Boolean = true,
      partitioned: Boolean = false)(check: (String, Path, FileMetaData) => Unit): Unit = {
    assume(BackendTestUtils.isVeloxBackendLoaded())
    withSQLConf(
      "spark.gluten.sql.columnar.backend.velox.delta.enableNativeStreamingWrite" ->
        nativeStreaming.toString,
      "spark.databricks.delta.stats.collect" -> collectStats.toString
    ) {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath + "/data"
          val checkpoint = dir.getCanonicalPath + "/checkpoint"
          val source = Files.createDirectory(dir.toPath.resolve("source"))
          val data = spark.readStream.schema(schema).json(source.toString)
          val writer = data.writeStream.format("delta").outputMode("append")
            .option("checkpointLocation", checkpoint)
          val query = (if (partitioned) writer.partitionBy("part") else writer).start(path)
          try {
            val staged = dir.toPath.resolve("input.json")
            Files.write(staged, (input + "\n").getBytes(StandardCharsets.UTF_8))
            Files.move(staged, source.resolve("input.json"), StandardCopyOption.ATOMIC_MOVE)
            query.processAllAvailable()
            assert(Files.exists(dir.toPath.resolve("checkpoint/commits/0")))
          } finally {
            query.stop()
          }
          withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
            val snapshot = DeltaLog.forTable(spark, path).update()
            assert(snapshot.version == 0)
            assert(snapshot.metadata.configuration.getOrElse("delta.columnMapping.mode", "none") ==
              "none")
            val files = snapshot.allFiles.collect()
            assert(files.length == 1)
            val file = DeltaFileOperations.absolutePath(path, files.head.path)
            val reader = ParquetFileReader.open(
              HadoopInputFile.fromPath(file, spark.sessionState.newHadoopConf()))
            try {
              check(path, file, reader.getFooter.getFileMetaData)
            } finally {
              reader.close()
            }
          }
      }
    }
  }
}
