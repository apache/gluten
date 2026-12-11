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

import org.apache.gluten.config.{GlutenConfig, VeloxDeltaConfig}

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.DateAdd
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan, SparkStrategy}
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.BinaryType
import org.apache.spark.util.SparkVersionUtil

import io.delta.tables.DeltaTable
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.OriginalType
import org.apache.parquet.schema.Type.Repetition

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.JavaConverters._

class VeloxDeltaSuite extends DeltaSuite {
  import testImplicits._

  testWithMinSparkVersion("delta: converted existence defaults fall back only when read", "4.0") {
    withSQLConf(
      SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true",
      "spark.databricks.delta.properties.defaults.columnMapping.mode" -> "none",
      GlutenConfig.NATIVE_WRITER_ENABLED.key -> "false"
    ) {
      withTable("converted_defaults") {
        spark.sql("CREATE TABLE converted_defaults (id INT) USING parquet")
        spark.sql("INSERT INTO converted_defaults VALUES (0)")
        spark.sql("ALTER TABLE converted_defaults ADD COLUMN value INT DEFAULT 1")
        spark.sql("INSERT INTO converted_defaults VALUES (1, NULL), (2, 5)")
        spark.sql("CONVERT TO DELTA converted_defaults")

        val allColumns = spark.table("converted_defaults")
        checkAnswer(allColumns, Seq(Row(0, 1), Row(1, null), Row(2, 5)))
        val fallbackPlan = getExecutedPlan(allColumns)
        assert(fallbackPlan.exists(_.isInstanceOf[FileSourceScanExec]))
        assert(!fallbackPlan.exists(_.isInstanceOf[DeltaScanTransformer]))

        val pruned = spark.sql("SELECT id FROM converted_defaults")
        checkAnswer(pruned, Seq(Row(0), Row(1), Row(2)))
        assert(getExecutedPlan(pruned).exists(_.isInstanceOf[DeltaScanTransformer]))
      }
    }
  }

  test("delta: change data feed scan offload can be disabled") {
    withTable("delta_cdf_disabled") {
      spark.sql("""
                  |create table delta_cdf_disabled (id int, name string) using delta
                  |tblproperties ("delta.enableChangeDataFeed" = "true")
                  |""".stripMargin)
      spark.sql("""
                  |insert into delta_cdf_disabled values (1, "v1"), (2, "v2")
                  |""".stripMargin)

      withSQLConf(VeloxDeltaConfig.ENABLE_CHANGE_DATA_FEED_SCAN.key -> "false") {
        val df = spark.sql("""
                             |select id, name, _change_type, _commit_version
                             |from table_changes('delta_cdf_disabled', 1)
                             |""".stripMargin)
        checkAnswer(
          df,
          Seq(
            Row(1, "v1", "insert", 1L),
            Row(2, "v2", "insert", 1L)))
        assert(
          df.queryExecution.executedPlan.collect {
            case scan: DeltaScanTransformer => scan
          }.isEmpty,
          df.queryExecution.executedPlan)
      }
    }
  }

  Seq("name", "id").foreach {
    mode =>
      test(s"map-key pruning is disabled under column mapping mode = $mode") {
        withTable("delta_cm_map") {
          spark.sql(s"""
                       |create table delta_cm_map
                       |  (id bigint, m map<string, struct<s string, t bigint>>)
                       |using delta
                       |tblproperties ("delta.columnMapping.mode" = "$mode")
                       |""".stripMargin)
          withSQLConf(vanillaSparkConfs(): _*) {
            spark.sql(
              "insert into delta_cm_map select id, " +
                "map('a', named_struct('s', concat('v', cast(id % 7 as string)), 't', id), " +
                "'b', named_struct('s', 'x', 't', id * 2)) from range(0, 500)")
          }
          val pruningFlag = "spark.gluten.sql.columnar.backend.velox.scanMapKeyPruningEnabled"
          withSQLConf(pruningFlag -> "true", "spark.sql.adaptive.enabled" -> "false") {
            runQueryAndCompare(
              "select sum(m['a'].t), max(m['a'].s) from delta_cm_map where m['a'].s = 'v3'",
              noFallBack = mode != "id") {
              df =>
                val subfields = getExecutedPlan(df)
                  .collect { case scan: DeltaScanTransformer => scan.requiredMapSubfields }
                  .flatten
                assert(subfields.isEmpty, s"physical column names cannot be pruned: $subfields")
            }
          }
        }
      }
  }

  testWithMinSparkVersion("map-key pruning on delta scan with and without deletion vector", "3.4") {
    withTempPath {
      p =>
        val path = p.getCanonicalPath
        spark
          .range(0, 2000)
          .selectExpr(
            "id",
            "map('a', named_struct('s', concat('v', cast(id % 7 as string)), 't', id), " +
              "'b', named_struct('s', 'x', 't', id * 2), " +
              "'c', named_struct('s', 'y', 't', id + 1)) as m"
          )
          .coalesce(1)
          .write
          .format("delta")
          .save(path)
        val sql = s"SELECT count(*), sum(m['a'].t), max(m['a'].s) " +
          s"FROM delta.`$path` WHERE m['a'].s = 'v3'"
        val pruningFlag = "spark.gluten.sql.columnar.backend.velox.scanMapKeyPruningEnabled"

        def scanSubfields(df: DataFrame): Map[String, Seq[String]] =
          getExecutedPlan(df)
            .collect { case scan: DeltaScanTransformer => scan.requiredMapSubfields }
            .flatten
            .toMap
            .map { case (col, paths) => col -> paths.map(_.toString) }

        withSQLConf(pruningFlag -> "true", "spark.sql.adaptive.enabled" -> "false") {
          runQueryAndCompare(sql) {
            df =>
              val subfields = scanSubfields(df)
              assert(subfields.contains("m"), s"expected pruning on m, got $subfields")
              assert(subfields("m").exists(_.contains("m[\"a\"]")), subfields("m").toString)
              assert(!subfields("m").exists(_.contains("[\"b\"]")), subfields("m").toString)
          }
        }

        spark.sql(
          s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)")
        spark.sql(s"DELETE FROM delta.`$path` WHERE id % 10 = 0")
        if (SparkVersionUtil.gteSpark35) {
          withSQLConf(pruningFlag -> "true", "spark.sql.adaptive.enabled" -> "false") {
            runQueryAndCompare(sql) {
              df =>
                assert(
                  df.queryExecution.executedPlan
                    .collect { case _: DeltaScanTransformer => true }
                    .nonEmpty)
                assert(scanSubfields(df).contains("m"))
            }
          }
        }
    }
  }

  for {
    shape <- Seq("scalar", "struct", "array", "map-value", "map-key", "generated")
    collectStats <- Seq(false, true)
  } {
    testWithSpecifiedSparkVersion(
      s"Delta streaming binary schema merges after an empty batch: $shape, stats=$collectStats",
      "3.5") {
      val binary = "unhex('4142')"
      val (payload, selected) = shape match {
        case "scalar" | "generated" => (binary, "payload")
        case "struct" => (s"named_struct('nested', $binary)", "payload.nested")
        case "array" => (s"array($binary)", "payload[0]")
        case "map-value" => (s"map('key', $binary)", "payload['key']")
        case "map-key" => (s"map($binary, value)", "map_keys(payload)[0]")
      }
      withStreamingWriteConf {
        withSQLConf(
          "spark.databricks.delta.stats.collect" -> collectStats.toString,
          "spark.sql.parquet.binaryAsString" -> "false"
        ) {
          withTempDir {
            dir =>
              val path = dir.getCanonicalPath + "/data"
              val checkpoint = dir.getCanonicalPath + "/checkpoint"
              if (shape == "generated") {
                DeltaTable.create(spark).location(path).addColumn("id", "BIGINT")
                  .addColumn(DeltaTable.columnBuilder(spark, "payload").dataType("BINARY")
                    .generatedAlwaysAs(binary).build()).execute()
              }
              val input = MemoryStream[Long](numPartitions = 1)(implicitly, spark.sqlContext)
              val rows = input.toDF().filter($"value" >= 0L)
              val data = if (shape == "generated") rows.selectExpr("value AS id")
              else rows.selectExpr("value AS id", s"$payload AS payload")
              val query = data.writeStream.format("delta").outputMode("append")
                .option("checkpointLocation", checkpoint).start(path)
              val deltaLog = DeltaLog.forTable(spark, path)
              try {
                input.addData(17L)
                query.processAllAvailable()
                val version = deltaLog.update().version
                input.addData(-1L)
                query.processAllAvailable()
                assert(deltaLog.update().version == version + 1)
              } finally {
                query.stop()
              }
              val hadoopConf = spark.sessionState.newHadoopConf()
              val dataPath = new Path(path)
              val fs = dataPath.getFileSystem(hadoopConf)
              assert(fs.exists(new Path(checkpoint + "/commits/1")))
              assert(deltaLog.update().allFiles.count() == (if (collectStats) 1 else 2))
              withSQLConf(
                GlutenConfig.GLUTEN_ENABLED.key -> "false",
                "spark.sql.parquet.binaryAsString" -> "true") {
                checkAnswer(
                  spark.read.format("delta").load(path).selectExpr(s"hex($selected)"),
                  Seq(Row("4142")))
                // Stats can exclude empty files from the Delta log.
                val merged = spark.read.option("mergeSchema", "true").parquet(path)
                  .selectExpr(selected)
                assert(merged.schema.head.dataType == BinaryType)
                checkAnswer(merged.selectExpr(s"hex(`${merged.columns.head}`)"), Seq(Row("4142")))
              }
              val files = fs.listStatus(dataPath).filter(_.getPath.getName.endsWith(".parquet"))
              val rowCounts = files.map {
                file =>
                  val reader = ParquetFileReader.open(
                    HadoopInputFile.fromPath(file.getPath, hadoopConf))
                  try {
                    val footer = reader.getFooter
                    assert(footer.getFileMetaData.getKeyValueMetaData
                      .containsKey("org.apache.spark.sql.parquet.row.metadata"))
                    footer.getBlocks.asScala.map(_.getRowCount).sum
                  } finally {
                    reader.close()
                  }
              }
              assert(rowCounts.count(_ == 0) >= 1, "Missing empty-batch Parquet file")
              assert(rowCounts.count(_ == 1) == 1)
          }
        }
      }
    }
  }

  for (optimizeWrite <- Seq(false, true)) {
    testWithSpecifiedSparkVersion(
      s"Delta streaming fallback avoids duplicate generated-column planning: optimize=$optimizeWrite",
      "3.5") {
      withStreamingWriteConf {
        def countGeneratedPlans(nativeStreaming: Boolean): Int = {
          val generatedPlans = new AtomicInteger()
          withSQLConf(
            VeloxDeltaConfig.ENABLE_NATIVE_STREAMING_WRITE.key -> nativeStreaming.toString,
            "spark.databricks.delta.optimizeWrite.enabled" -> optimizeWrite.toString,
            "spark.sql.parquet.datetimeRebaseModeInWrite" -> "LEGACY"
          ) {
            withTempDir {
              dir =>
                val path = dir.getCanonicalPath + "/data"
                DeltaTable.create(spark).location(path).addColumn("id", "BIGINT")
                  .addColumn(DeltaTable.columnBuilder(spark, "d").dataType("DATE")
                    .generatedAlwaysAs("date_add(DATE '1500-01-01', CAST(id AS INT))").build())
                  .execute()
                val deltaLog = DeltaLog.forTable(spark, path)
                val version = deltaLog.update().version
                val counter = new SparkStrategy {
                  override def apply(plan: LogicalPlan): Seq[SparkPlan] = {
                    plan match {
                      case Project(expressions, _)
                          if expressions.exists(
                            _.exists(_.isInstanceOf[DateAdd])) =>
                        generatedPlans.incrementAndGet()
                      case _ =>
                    }
                    Nil
                  }
                }
                val originalStrategies = spark.experimental.extraStrategies
                spark.experimental.extraStrategies = counter +: originalStrategies
                try {
                  val input = MemoryStream[Long](numPartitions = 1)(implicitly, spark.sqlContext)
                  val query = input.toDF().selectExpr("value AS id")
                    .writeStream.format("delta").outputMode("append")
                    .option("checkpointLocation", dir.getCanonicalPath + "/checkpoint").start(path)
                  try {
                    input.addData(0L)
                    query.processAllAvailable()
                  } finally {
                    query.stop()
                  }
                } finally {
                  spark.experimental.extraStrategies = originalStrategies
                }
                assert(deltaLog.update().version == version + 1)
                withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
                  checkAnswer(
                    spark.read.format("delta").load(path).selectExpr("id", "CAST(d AS STRING)"),
                    Seq(Row(0L, "1500-01-01")))
                }
            }
          }
          generatedPlans.get()
        }
        val vanillaPlans = countGeneratedPlans(nativeStreaming = false)
        val fallbackPlans = countGeneratedPlans(nativeStreaming = true)
        assert(vanillaPlans > 0, "No generated-column projection was observed")
        assert(
          fallbackPlans == vanillaPlans,
          s"Fallback planned $fallbackPlans generated-column projections; vanilla planned $vanillaPlans")
      }
    }
  }

  testWithSpecifiedSparkVersion("Delta streaming falls back for a viewfs table path", "3.5") {
    withStreamingWriteConf {
      withTempDir {
        dir =>
          val authority = s"delta-stream-${UUID.randomUUID()}"
          val path = s"viewfs://$authority/data/table"
          val mountKey = s"fs.viewfs.mounttable.$authority.link./data"
          val hadoopConf = spark.sparkContext.hadoopConfiguration
          val previousMount = Option(hadoopConf.get(mountKey))
          hadoopConf.set(mountKey, dir.toURI.toString)
          try {
            val fs = new Path(path).getFileSystem(hadoopConf)
            try {
              appendTwoStreamingRows(path, dir.getCanonicalPath + "/checkpoint")(
                _.selectExpr("value AS id"))
              withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
                checkAnswer(spark.read.format("delta").load(path), Seq(Row(1L), Row(2L)))
              }
              streamingFooters(path).foreach {
                footer =>
                  assert(footer.getFileMetaData.getCreatedBy.startsWith("parquet-mr"))
                  assert(footer.getBlocks.asScala.map(_.getRowCount).sum == 2)
              }
            } finally {
              // Invalidate only this test's Delta log and uniquely named viewfs instance.
              DeltaLog.invalidateCache(spark, new Path(path))
              fs.close()
            }
          } finally {
            previousMount match {
              case Some(value) => hadoopConf.set(mountKey, value)
              case None => hadoopConf.unset(mountKey)
            }
          }
      }
    }
  }

  for {
    shape <- Seq("array", "map", "generated")
    legacy <- Seq(true, false)
  } {
    testWithSpecifiedSparkVersion(
      s"Delta streaming preserves collection layouts: $shape, legacy=$legacy",
      "3.5") {
      withStreamingWriteConf {
        withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacy.toString) {
          withTempDir {
            dir =>
              val path = dir.getCanonicalPath + "/data"
              val array = "array(id, CAST(NULL AS BIGINT))"
              val map = "map('key', id)"
              if (shape == "generated") {
                // The input has no collections: the gate must inspect normalized output.
                DeltaTable.create(spark).location(path).addColumn("id", "BIGINT")
                  .addColumn(DeltaTable.columnBuilder(spark, "a").dataType("ARRAY<BIGINT>")
                    .generatedAlwaysAs(array).build())
                  .addColumn(DeltaTable.columnBuilder(spark, "m").dataType("MAP<STRING, BIGINT>")
                    .generatedAlwaysAs(map).build()).execute()
              }
              appendTwoStreamingRows(path, dir.getCanonicalPath + "/checkpoint") {
                input =>
                  val rows = input.selectExpr("value AS id")
                  shape match {
                    case "array" => rows.selectExpr("id", s"named_struct('a', $array) AS payload")
                    case "map" => rows.selectExpr("id", s"named_struct('m', $map) AS payload")
                    case "generated" => rows
                  }
              }
              withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
                val result = spark.read.format("delta").load(path)
                val selected = if (shape == "generated") result
                else result.selectExpr("id", "payload.*")
                val expected = Seq(1L, 2L).map {
                  id =>
                    shape match {
                      case "array" => Row(id, Seq(id, null))
                      case "map" => Row(id, Map("key" -> id))
                      case "generated" => Row(id, Seq(id, null), Map("key" -> id))
                    }
                }
                checkAnswer(selected, expected)
              }
              streamingFooters(path).foreach {
                footer =>
                  val metadata = footer.getFileMetaData
                  assert(metadata.getCreatedBy.startsWith("parquet-mr") == legacy)
                  val fields = if (shape == "generated") metadata.getSchema.asGroupType()
                  else metadata.getSchema.asGroupType().getType("payload").asGroupType()
                  if (shape != "map") {
                    val list = fields.getType("a").asGroupType()
                    assert(list.getOriginalType == OriginalType.LIST)
                    val elements = list.getType(0).asGroupType()
                    assert(elements.getRepetition == Repetition.REPEATED)
                    assert(elements.getName == (if (legacy) "bag" else "list"))
                    assert(elements.getType(0).getName == (if (legacy) "array" else "element"))
                  }
                  if (shape != "array") {
                    val mapField = fields.getType("m").asGroupType()
                    assert(mapField.getOriginalType == OriginalType.MAP)
                    val entries = mapField.getType(0).asGroupType()
                    assert(entries.getRepetition == Repetition.REPEATED)
                    if (legacy) {
                      assert(entries.getOriginalType == OriginalType.MAP_KEY_VALUE)
                    }
                  }
              }
          }
        }
      }
    }
  }

  private def appendTwoStreamingRows(path: String, checkpoint: String)(
      project: DataFrame => DataFrame): Unit = {
    val deltaLog = DeltaLog.forTable(spark, path)
    val version = deltaLog.update().version
    val input = MemoryStream[Long](numPartitions = 1)(implicitly, spark.sqlContext)
    val query = project(input.toDF()).writeStream.format("delta").outputMode("append")
      .option("checkpointLocation", checkpoint).start(path)
    try {
      input.addData(1L, 2L)
      query.processAllAvailable()
    } finally {
      query.stop()
    }
    assert(deltaLog.update().version == version + 1)
    val commit = new Path(checkpoint + "/commits/0")
    assert(commit.getFileSystem(spark.sessionState.newHadoopConf()).exists(commit))
  }

  private def streamingFooters(path: String): Seq[ParquetMetadata] = {
    val deltaLog = DeltaLog.forTable(spark, path)
    val files = deltaLog.update().allFiles.collect()
    assert(files.length == 1)
    files.toSeq.map {
      file =>
        val reader = ParquetFileReader.open(HadoopInputFile.fromPath(
          DeltaFileOperations.absolutePath(path, file.path),
          deltaLog.newDeltaHadoopConf()))
        try {
          reader.getFooter
        } finally {
          reader.close()
        }
    }
  }

  private def withStreamingWriteConf(f: => Unit): Unit = {
    withSQLConf(
      VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> "true",
      VeloxDeltaConfig.ENABLE_NATIVE_STREAMING_WRITE.key -> "true",
      "spark.databricks.delta.snapshotPartitions" -> "1",
      "spark.databricks.delta.optimizeWrite.enabled" -> "false",
      "spark.gluten.sql.fallbackUnexpectedMetadataParquet" -> "true",
      GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key -> "false",
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.session.timeZone" -> "UTC"
    )(f)
  }
}
