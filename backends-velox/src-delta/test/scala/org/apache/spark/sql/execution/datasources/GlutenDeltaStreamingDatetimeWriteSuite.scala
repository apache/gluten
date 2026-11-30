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
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.withDefaultTimeZone
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.streaming.StreamingQueryException
import org.apache.spark.sql.test.SharedSparkSession

import io.delta.tables.DeltaTable
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.io.ColumnIOFactory
import org.apache.parquet.schema.LogicalTypeAnnotation.{TimestampLogicalTypeAnnotation, TimeUnit}

import java.nio.{ByteBuffer, ByteOrder}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardCopyOption}
import java.time.{LocalDate, LocalDateTime, ZoneOffset}

class GlutenDeltaStreamingDatetimeWriteSuite extends GlutenQueryTest with SharedSparkSession {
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
    .set("spark.sql.ansi.enabled", "false")
    .set(GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key, "false")
    .set("spark.sql.adaptive.enabled", "false")
    .set("spark.sql.maxConcurrentOutputFileWriters", "0")
    .set("spark.sql.session.timeZone", "UTC")

  for {
    mode <- Seq("EXCEPTION", "LEGACY", "CORRECTED")
    collectStats <- Seq(false, true)
    nativeStreaming <- Seq(false, true)
  } {
    datetimeWriteTest("generated", "TIMESTAMP_MICROS", mode, collectStats, nativeStreaming)
  }

  for {
    encoding <- Seq("INT96", "TIMESTAMP_MICROS", "TIMESTAMP_MILLIS")
    mode <- Seq("EXCEPTION", "LEGACY", "CORRECTED")
    collectStats <- Seq(false, true)
  } {
    datetimeWriteTest("timestamp", encoding, mode, collectStats, nativeStreaming = true)
  }

  for {
    encoding <- Seq("INT96", "TIMESTAMP_MICROS")
    collectStats <- Seq(false, true)
  } {
    datetimeWriteTest("timestamp", encoding, "EXCEPTION", collectStats, nativeStreaming = false)
  }

  for (collectStats <- Seq(false, true)) {
    datetimeWriteTest(
      "generated-partition",
      "INT96",
      "EXCEPTION",
      collectStats,
      nativeStreaming = true)
    datetimeWriteTest(
      "timestamp-partition",
      "INT96",
      "EXCEPTION",
      collectStats,
      nativeStreaming = true)
  }
  for (mode <- Seq("EXCEPTION", "CORRECTED")) {
    datetimeWriteTest(
      "timestamp-struct",
      "TIMESTAMP_MICROS",
      mode,
      collectStats = true,
      nativeStreaming = true)
  }

  private def datetimeWriteTest(
      shape: String,
      encoding: String,
      mode: String,
      collectStats: Boolean,
      nativeStreaming: Boolean): Unit = {
    testWithSpecifiedSparkVersion(
      s"Delta streaming datetime: $shape, encoding=$encoding, mode=$mode, " +
        s"stats=$collectStats, nativeStreaming=$nativeStreaming",
      "3.5") {
      assume(BackendTestUtils.isVeloxBackendLoaded())
      val generated = shape.startsWith("generated")
      val partitioned = shape.endsWith("partition")
      val nested = shape.endsWith("struct")
      // Use conflicting policies to prove that each timestamp encoding reads its own setting.
      val otherMode = if (mode == "CORRECTED") "EXCEPTION" else "CORRECTED"
      val datetimeMode = if (!generated && encoding == "INT96") otherMode else mode
      val int96Mode = if (!generated && encoding == "INT96") mode else otherMode
      // Timestamp partition paths use the JVM zone; keep it aligned with the session.
      withDefaultTimeZone(ZoneOffset.UTC) {
        withSQLConf(
          "spark.gluten.sql.columnar.backend.velox.delta.enableNativeStreamingWrite" ->
            nativeStreaming.toString,
          "spark.databricks.delta.stats.collect" -> collectStats.toString,
          "spark.sql.parquet.datetimeRebaseModeInWrite" -> datetimeMode,
          "spark.sql.parquet.int96RebaseModeInWrite" -> int96Mode,
          "spark.sql.parquet.outputTimestampType" -> encoding
        ) {
          withTempDir {
            dir =>
              val path = dir.getCanonicalPath + "/data"
              val checkpoint = dir.getCanonicalPath + "/checkpoint"
              val source = Files.createDirectory(dir.toPath.resolve("source"))
              if (generated) {
                val builder = DeltaTable.create(spark).location(path).addColumn("id", "BIGINT")
                  .addColumn(DeltaTable.columnBuilder(spark, "value").dataType("DATE")
                    .generatedAlwaysAs("date_add(DATE '1500-01-01', CAST(id AS INT))").build())
                (if (partitioned) builder.partitionedBy("value") else builder).execute()
              }
              val initialVersion = DeltaLog.forTable(spark, path).update().version
              val input = spark.readStream.schema("id LONG").json(source.toString)
              // Whole seconds avoid the separate native timestamp-partition precision limitation.
              val timestamp = if (partitioned) "1500-01-01 00:00:00"
              else "1500-01-01 00:00:00.123456"
              val expression = if (nested) s"named_struct('nested', TIMESTAMP '$timestamp')"
              else s"TIMESTAMP '$timestamp'"
              val data = if (generated) input else input.selectExpr("id", s"$expression AS value")
              val writer = data.writeStream.format("delta").outputMode("append")
                .option("checkpointLocation", checkpoint)
              val query = (if (partitioned && !generated) writer.partitionBy("value") else writer)
                .start(path)
              val commitPath = new Path(checkpoint + "/commits/0")
              val hadoopConf = spark.sessionState.newHadoopConf()
              val fs = commitPath.getFileSystem(hadoopConf)
              try {
                val staged = dir.toPath.resolve("input.json")
                Files.write(staged, "{\"id\":0}\n".getBytes(StandardCharsets.UTF_8))
                Files.move(staged, source.resolve("input.json"), StandardCopyOption.ATOMIC_MOVE)
                if (mode == "EXCEPTION" && !partitioned) {
                  val error = intercept[StreamingQueryException](query.processAllAvailable())
                  val causes = Iterator.iterate(error: Throwable)(_.getCause).takeWhile(_ != null)
                  assert(
                    causes.exists(
                      t =>
                        Option(t.getMessage)
                          .exists(_.contains("WRITE_ANCIENT_DATETIME"))),
                    error.toString)
                  val snapshot = DeltaLog.forTable(spark, path).update()
                  assert(
                    snapshot.version == initialVersion,
                    "The rejected batch committed to Delta")
                  assert(snapshot.allFiles.count() == 0)
                  assert(fs.exists(new Path(checkpoint + "/offsets/0")))
                  assert(!fs.exists(commitPath), "The rejected batch advanced Spark's checkpoint")
                } else {
                  query.processAllAvailable()
                  assert(DeltaLog.forTable(spark, path).update().version == initialVersion + 1)
                  assert(fs.exists(commitPath))
                }
              } finally {
                query.stop()
              }
              if (mode != "EXCEPTION" || partitioned) {
                val expectNative = nativeStreaming && (partitioned ||
                  (mode == "CORRECTED" && (generated || encoding == "TIMESTAMP_MICROS")))
                withSQLConf(
                  GlutenConfig.GLUTEN_ENABLED.key -> "false",
                  "spark.sql.parquet.datetimeRebaseModeInRead" -> "CORRECTED",
                  "spark.sql.parquet.int96RebaseModeInRead" -> "CORRECTED"
                ) {
                  val files = DeltaLog.forTable(spark, path).update().allFiles.collect()
                  assert(files.length == 1)
                  val reader = ParquetFileReader.open(HadoopInputFile.fromPath(
                    DeltaFileOperations.absolutePath(path, files.head.path),
                    hadoopConf))
                  try {
                    val metadata = reader.getFooter.getFileMetaData
                    assert(metadata.getCreatedBy.startsWith("parquet-mr") == !expectNative)
                    if (partitioned) {
                      assert(!metadata.getSchema.containsField("value"))
                    } else {
                      val row = new ColumnIOFactory().getColumnIO(metadata.getSchema)
                        .getRecordReader(
                          reader.readNextRowGroup(),
                          new GroupRecordConverter(metadata.getSchema)).read()
                      val value = if (nested) row.getGroup("value", 0) else row
                      val field = if (nested) "nested" else "value"
                      val primitive = value.getType.getType(field).asPrimitiveType()
                      val legacy = mode == "LEGACY"
                      val keys = metadata.getKeyValueMetaData
                      val day = LocalDate.of(1500, 1, 1).toEpochDay + (if (legacy) 9 else 0)
                      if (generated) {
                        assert(value.getInteger(field, 0) == day)
                        assert(keys.containsKey("org.apache.spark.legacyDateTime") == legacy)
                      } else if (encoding == "INT96") {
                        assert(primitive.getPrimitiveTypeName.name() == "INT96")
                        assert(keys.containsKey("org.apache.spark.legacyINT96") == legacy)
                        val bytes = ByteBuffer.wrap(value.getInt96(field, 0).getBytes)
                          .order(ByteOrder.LITTLE_ENDIAN)
                        assert(bytes.getLong() == 123456000L)
                        assert(bytes.getInt() == day + 2440588L)
                      } else {
                        assert(primitive.getPrimitiveTypeName.name() == "INT64")
                        val unit = if (encoding == "TIMESTAMP_MILLIS") TimeUnit.MILLIS
                        else TimeUnit.MICROS
                        assert(primitive.getLogicalTypeAnnotation
                          .asInstanceOf[TimestampLogicalTypeAnnotation].getUnit == unit)
                        val micros = LocalDateTime.of(1500, 1, 1, 0, 0, 0, 123456000)
                          .toEpochSecond(ZoneOffset.UTC) * 1000000L + 123456L +
                          (if (legacy) 9L * 86400L * 1000000L else 0L)
                        val expected = if (encoding == "TIMESTAMP_MILLIS")
                          Math.floorDiv(micros, 1000L)
                        else micros
                        assert(value.getLong(field, 0) == expected)
                        assert(keys.containsKey("org.apache.spark.legacyDateTime") == legacy)
                      }
                    }
                  } finally {
                    reader.close()
                  }
                  val field = if (nested) "value.nested" else "value"
                  val expected = if (generated) "1500-01-01"
                  else if (encoding == "TIMESTAMP_MILLIS") "1500-01-01 00:00:00.123"
                  else timestamp
                  checkAnswer(
                    spark.read.format("delta").load(path)
                      .selectExpr("id", s"CAST($field AS STRING)"),
                    Seq(Row(0L, expected)))
                }
              }
          }
        }
      }
    }
  }
}
