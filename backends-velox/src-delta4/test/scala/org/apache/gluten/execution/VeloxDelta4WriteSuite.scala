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

import org.apache.spark.SparkConf
import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.delta.{DeltaLog, DeltaTestUtils, FakeFileSystem, GlutenDeltaNativeWriteGate, MaterializePartitionColumnsTableFeature}
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, FileAction}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.storage.LocalLogStore
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.command.ExecutedCommandExec
import org.apache.spark.sql.execution.datasources.v2.{GlutenDeltaLeafRunnableCommand, GlutenDeltaLeafV2CommandExec, GlutenDeltaRunnableCommand}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructType}

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.{GroupType, LogicalTypeAnnotation}
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.json4s.{JInt, JNothing}
import org.json4s.jackson.JsonMethods.parse

import scala.jdk.CollectionConverters._

/**
 * The native Delta write either produces the files vanilla Delta writes or falls back to it. Each
 * test checks the written files: which writer produced them, their schema and their statistics.
 */
class VeloxDelta4WriteSuite extends QueryTest with DeltaSQLCommandTest {

  // Delta commits to fake:// paths with LocalLogStore, as in Delta's own FakeFileSystem tests.
  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set(s"spark.delta.logStore.${FakeFileSystem.scheme}.impl", classOf[LocalLogStore].getName)

  private def footer(path: String, file: String): ParquetMetadata = {
    val reader = ParquetFileReader.open(
      HadoopInputFile.fromPath(
        DeltaFileOperations.absolutePath(path, file),
        DeltaLog.forTable(spark, path).newDeltaHadoopConf()))
    try {
      reader.getFooter
    } finally {
      reader.close()
    }
  }

  private def footers(path: String): Seq[(AddFile, ParquetMetadata)] = {
    val deltaLog = DeltaLog.forTable(spark, path)
    deltaLog.update().allFiles.collect().toSeq.map {
      file => file -> footer(path, file.path)
    }
  }

  private def physicalRows(path: String, file: FileAction, columns: String*): Seq[Row] =
    withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
      spark.read.option("recursiveFileLookup", "true")
        .parquet(DeltaFileOperations.absolutePath(path, file.path).toString)
        .selectExpr(columns.map(column => s"`$column`"): _*).collect().toSeq
    }

  private def assertPartitionValues(path: String, file: FileAction): Unit = {
    val rows = physicalRows(path, file, "part")
    assert(rows.nonEmpty, file.path)
    assert(
      rows.forall {
        row =>
          val value = if (row.isNullAt(0)) null else row.getInt(0).toString
          value == file.partitionValues("part")
      },
      file.path)
  }

  private def lastCommitFiles(path: String): Seq[FileAction] = {
    val log = DeltaLog.forTable(spark, path)
    val actions = log.getChanges(log.update().version).next()._2
    actions.collect {
      case file: AddFile => file
      case file: AddCDCFile => file
    }
  }

  private def fieldNames(footer: ParquetMetadata): Seq[String] =
    footer.getFileMetaData.getSchema.getFields.asScala.map(_.getName).toSeq

  // Vanilla Spark writes with parquet-mr; the Velox writer does not.
  private def writtenByVelox(footer: ParquetMetadata): Boolean =
    !footer.getFileMetaData.getCreatedBy.startsWith("parquet-mr")

  private def createTable(
      path: String,
      partitioned: Boolean,
      properties: (String, String)*): Unit = {
    val partitionedBy = if (partitioned) " PARTITIONED BY (part)" else ""
    val tblProperties = if (properties.isEmpty) {
      ""
    } else {
      properties.map { case (k, v) => s"'$k' = '$v'" }.mkString(" TBLPROPERTIES (", ", ", ")")
    }
    sql(
      s"CREATE TABLE delta.`$path` (id BIGINT, value STRING, part INT) USING delta" +
        partitionedBy + tblProperties)
  }

  private def writeRows(path: String): Unit = {
    spark
      .range(10)
      .selectExpr("id", "CAST(id AS STRING) AS value", "CAST(id % 2 AS INT) AS part")
      .coalesce(1)
      .write
      .format("delta")
      .mode("append")
      .save(path)
  }

  private def assertRows(path: String): Unit = {
    assert(
      spark.read.format("delta").load(path).collect().toSet ==
        (0 until 10).map(i => Row(i.toLong, i.toString, i % 2)).toSet)
  }

  private def assertWrittenBy(path: String, velox: Boolean, columns: Seq[String]): Unit = {
    val files = footers(path)
    assert(files.nonEmpty)
    files.foreach {
      case (file, footer) =>
        assert(writtenByVelox(footer) == velox, s"${file.path}: ${footer.getFileMetaData}")
        assert(fieldNames(footer) == columns, file.path)
    }
  }

  test("an unpartitioned table is written natively, with Delta's statistics") {
    withTempDir {
      dir =>
        val path = dir.getCanonicalPath
        createTable(path, partitioned = false)
        writeRows(path)

        assertWrittenBy(path, velox = true, Seq("id", "value", "part"))
        val (file, _) = footers(path).head
        val stats = parse(file.stats)
        assert(stats \ "numRecords" == JInt(10), file.stats)
        assert(stats \ "minValues" \ "id" == JInt(0), file.stats)
        assert(stats \ "maxValues" \ "id" == JInt(9), file.stats)
        assertRows(path)
    }
  }

  for (feature <- Seq(false, true); property <- Seq(None, Some(false), Some(true))) {
    test(s"native partition materialization: feature=$feature, property=$property") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          val properties = property.map(v => "delta.writePartitionColumnsToParquet" -> v.toString)
            .toSeq ++ (if (feature) {
                         Seq("delta.feature.materializePartitionColumns" -> "supported")
                       } else {
                         Seq.empty
                       })
          createTable(path, partitioned = true, properties: _*)
          writeRows(path)

          val snapshot = DeltaLog.forTable(spark, path).update()
          assert(snapshot.protocol.isFeatureSupported(MaterializePartitionColumnsTableFeature) ==
            feature)
          assert(snapshot.metadata.configuration.get("delta.writePartitionColumnsToParquet") ==
            property.map(_.toString))
          val materialize = feature || property.getOrElse(true)
          val columns = if (materialize) Seq("id", "value", "part") else Seq("id", "value")
          assertWrittenBy(path, velox = true, columns)
          withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
            footers(path).foreach {
              case (file, _) =>
                val stats = parse(file.stats)
                for (field <- Seq("minValues", "maxValues", "nullCount")) {
                  assert(stats \ field \ "part" == JNothing, file.stats)
                }
                if (materialize) {
                  assertPartitionValues(path, file)
                }
            }
          }
          assertRows(path)
      }
    }
  }

  test("native writes group correlated partition keys whose combined value IDs overflow") {
    withTempDir {
      dir =>
        val path = dir.getCanonicalPath
        // The first 11 columns alone have 64^11 possible combinations. Only the final key
        // distinguishes k = 0 from k = 64 (zero vs null). Each tuple occurs twice.
        val keys = (0 until 11).map(i => s"int(k % 64 + $i) AS p$i") :+
          "int(nullif(k, 64)) AS p11"
        val data = spark
          .range(0, 130, 1, 1)
          .selectExpr("id", "id % 65 AS k")
          .selectExpr(("id" +: keys): _*)
        data.write
          .format("delta")
          .partitionBy(data.columns.tail.toSeq: _*)
          .option("delta.writePartitionColumnsToParquet", "false")
          .mode("append")
          .save(path)

        assertWrittenBy(path, velox = true, Seq("id"))
        val result = spark.read.format("delta").load(path)
        assert(result.inputFiles.length == 65)
        assert(result.orderBy("id").collect().toSeq == data.collect().toSeq)
    }
  }

  // Small batches cross partition boundaries; a large batch requires splitting a single stripe.
  for (
    (batchSize, limit, collectStats) <- Seq((4, 4, false), (16, 4, true), (4, 0, true));
    materialize <- Seq(false, true)
  ) {
    test(s"native Delta partitioned files: batch=$batchSize, limit=$limit, " +
      s"stats=$collectStats, materialize=$materialize") {
      val schema = new StructType()
        .add("part", IntegerType).add("id", LongType).add("region", StringType)
      val input = Seq((null, "", 3), (Int.box(0), "east/region=0", 4), (Int.box(1), null, 9))
        .flatMap {
          case (part, region, count) =>
            (0 until count).map(i => Row(part, if (i % 3 == 0) null else Long.box(i / 2), region))
        }
      val expected = input.map {
        row => Row(row(0), row(1), Option(row.getString(2)).filter(_.nonEmpty).orNull)
      }
      withSQLConf(
        GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> batchSize.toString,
        DeltaSQLConf.DELTA_COLLECT_STATS.key -> collectStats.toString,
        DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0",
        SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true"
      ) {
        withTempDir {
          dir =>
            val path = dir.getCanonicalPath
            val writer = spark.createDataFrame(spark.sparkContext.parallelize(input, 1), schema)
              .write.format("delta").partitionBy("region", "part")
              .option("delta.writePartitionColumnsToParquet", "false")
              .option("maxRecordsPerFile", limit.toString)
            if (materialize) {
              writer.option("delta.feature.materializePartitionColumns", "supported")
            }
            val plans = DeltaTestUtils.withAllPlansCaptured(spark) {
              writer.save(path)
            }.map(_.executedPlan)
            assert(
              plans.exists(_.exists {
                case ExecutedCommandExec(_: GlutenDeltaLeafRunnableCommand) => true
                case ExecutedCommandExec(_: GlutenDeltaRunnableCommand) => true
                case _: GlutenDeltaLeafV2CommandExec => true
                case _ => false
              }),
              s"Expected a native Delta write:\n${plans.map(_.treeString).mkString}"
            )

            withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
              val snapshot = DeltaLog.forTable(spark, path).update()
              assert(
                snapshot.protocol.isFeatureSupported(MaterializePartitionColumnsTableFeature) ==
                  materialize)
              assert(snapshot.metadata.configuration("delta.writePartitionColumnsToParquet") ==
                "false")
              val columns = if (materialize) Seq("id", "region", "part") else Seq("id")
              val fileSizes = snapshot.allFiles.collect().toSeq.map {
                file =>
                  val metadata = footer(path, file.path)
                  assert(writtenByVelox(metadata), file.path)
                  assert(fieldNames(metadata) == columns, file.path)
                  val rows = physicalRows(path, file, columns: _*)
                  for (row <- rows; index <- 1 until columns.size) {
                    val value = Option(row(index)).map(_.toString).orNull
                    assert(value == file.partitionValues(columns(index)), file.path)
                  }
                  if (collectStats) {
                    val stats = parse(file.stats)
                    for (
                      field <- Seq("minValues", "maxValues", "nullCount");
                      partition <- Seq("region", "part")
                    ) {
                      assert(stats \ field \ partition == JNothing, file.stats)
                    }
                    val values = rows.filterNot(_.isNullAt(0)).map(_.getLong(0))
                    assert(stats \ "numRecords" == JInt(rows.size), file.stats)
                    assert(stats \ "nullCount" \ "id" == JInt(rows.size - values.size), file.stats)
                    assert(
                      stats \ "minValues" \ "id" ==
                        (if (values.isEmpty) JNothing else JInt(values.min)),
                      file.stats)
                    assert(
                      stats \ "maxValues" \ "id" ==
                        (if (values.isEmpty) JNothing else JInt(values.max)),
                      file.stats)
                  } else {
                    assert(file.stats == null || file.stats.isEmpty)
                  }
                  file.partitionValues("part") -> rows.size
              }.groupBy(_._1).map {
                case (part, sizes) => part -> sizes.map(_._2).sorted
              }
              assert(fileSizes == Map(
                (null, Seq(3)),
                "0" -> Seq(4),
                "1" -> (if (limit == 0) Seq(9) else Seq(1, 4, 4))))
              checkAnswer(
                spark.read.format("delta").load(path).select("part", "id", "region"),
                expected)
            }
        }
      }
    }
  }

  for (materialize <- Seq(false, true)) {
    test(
      s"native Delta keeps files grouped across oversized batch slices: materialize=$materialize") {
      withSQLConf(
        GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "262144",
        DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0"
      ) {
        withTempDir {
          dir =>
            val path = dir.getCanonicalPath
            val writer = spark.range(0, 131073, 1, 1)
              .selectExpr("id", "IF(id < 65537, CAST(NULL AS INT), 7) AS part")
              .write.format("delta").partitionBy("part")
              .option("delta.writePartitionColumnsToParquet", "false")
              .option("maxRecordsPerFile", "40000")
            if (materialize) {
              writer.option("delta.feature.materializePartitionColumns", "supported")
            }
            val plan = DeltaTestUtils.withNativeWritePlanCaptured {
              writer.save(path)
            }.getOrElse(fail("Expected a write by the Velox writer"))
            assert(plan.isInstanceOf[VeloxColumnarToCarrierRowExec], plan)
            assert(plan.metrics("numInputBatches").value == 1, plan)
            assert(plan.metrics("numOutputRows").value == 131073, plan)

            withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
              val columns = if (materialize) Seq("id", "part") else Seq("id")
              val fileSizes = footers(path).map {
                case (file, metadata) =>
                  assert(metadata.getFileMetaData.getCreatedBy.startsWith("parquet-cpp-velox"))
                  assert(fieldNames(metadata) == columns)
                  if (materialize) {
                    assertPartitionValues(path, file)
                  }
                  val rows = metadata.getBlocks.asScala.map(_.getRowCount).sum
                  file.partitionValues("part") -> rows
              }.groupBy(_._1).map { case (key, sizes) => key -> sizes.map(_._2).sorted }
              assert(fileSizes == Map((null, Seq(25537L, 40000L)), "7" -> Seq(25536L, 40000L)))
              val rows = spark.read.format("delta").load(path)
              assert(rows.where("NOT (part <=> IF(id < 65537, CAST(NULL AS INT), 7))").isEmpty)
              checkAnswer(
                rows.selectExpr("count(*)", "count(DISTINCT id)", "min(id)", "max(id)"),
                Row(131073L, 131073L, 0L, 131072L))
            }
        }
      }
    }
  }

  test("enabling materialization preserves reads of older files without partition columns") {
    withTempDir {
      dir =>
        val path = dir.getCanonicalPath
        createTable(path, partitioned = true, "delta.writePartitionColumnsToParquet" -> "false")
        writeRows(path)
        val oldFiles = footers(path).map(_._1.path).toSet

        sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES " +
          "('delta.feature.materializePartitionColumns' = 'supported')")
        writeRows(path)

        val files = footers(path)
        assert(files.exists { case (file, _) => !oldFiles.contains(file.path) })
        files.foreach {
          case (file, footer) =>
            assert(writtenByVelox(footer), file.path)
            val columns = if (oldFiles.contains(file.path)) {
              Seq("id", "value")
            } else {
              Seq("id", "value", "part")
            }
            assert(fieldNames(footer) == columns, file.path)
        }
        val expected = (0 until 10).flatMap(i => Seq.fill(2)(Row(i.toLong, i.toString, i % 2)))
        for (gluten <- Seq("false", "true")) {
          withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> gluten) {
            assert(spark.read.format("delta").load(path).orderBy("id").collect().toSeq == expected)
          }
        }
    }
  }

  test("native updates and deletes materialize partition columns like vanilla Delta") {
    withTempDir {
      nativeDir =>
        withTempDir {
          vanillaDir =>
            val nativePath = nativeDir.getCanonicalPath
            val vanillaPath = vanillaDir.getCanonicalPath
            val paths = Seq(nativePath -> "true", vanillaPath -> "false")
            paths.foreach {
              case (path, native) =>
                withSQLConf(VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> native) {
                  createTable(
                    path,
                    partitioned = true,
                    "delta.feature.materializePartitionColumns" -> "supported",
                    "delta.writePartitionColumnsToParquet" -> "false",
                    "delta.enableDeletionVectors" -> "false"
                  )
                  writeRows(path)
                }
            }
            val updatedRows = (0 until 10).map {
              case 0 => Row(0L, "updated", 2)
              case i => Row(i.toLong, i.toString, i % 2)
            }
            val commands = Seq(
              "UPDATE delta.`%s` SET part = part + 2, value = 'updated' WHERE id = 0" ->
                updatedRows,
              "DELETE FROM delta.`%s` WHERE id = 1" -> updatedRows.filterNot(_.getLong(0) == 1)
            )
            commands.foreach {
              case (command, expected) =>
                val oldFiles = footers(nativePath).map(_._1.path).toSet
                paths.foreach {
                  case (path, native) =>
                    withSQLConf(VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> native) {
                      sql(command.format(path)).collect()
                    }
                }
                val newFiles = footers(nativePath).filterNot {
                  case (file, _) => oldFiles.contains(file.path)
                }
                assert(newFiles.nonEmpty)
                newFiles.foreach {
                  case (file, footer) =>
                    assert(writtenByVelox(footer), file.path)
                    assert(fieldNames(footer) == Seq("id", "value", "part"), file.path)
                    assertPartitionValues(nativePath, file)
                    val stats = parse(file.stats)
                    for (field <- Seq("minValues", "maxValues", "nullCount")) {
                      assert(stats \ field \ "part" == JNothing, file.stats)
                    }
                }
                withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
                  for ((path, _) <- paths) {
                    val storedRows = footers(path).flatMap {
                      case (file, _) => physicalRows(path, file, "id", "value", "part")
                    }
                    assert(storedRows.sortBy(_.getLong(0)) == expected)
                    assert(spark.read.format("delta").load(path).orderBy("id").collect().toSeq ==
                      expected)
                  }
                }
            }
        }
    }
  }

  for (partitioned <- Seq(false, true)) {
    test(s"CDF UPDATE and DELETE write materialized files natively: partitioned=$partitioned") {
      withTempDir {
        nativeDir =>
          withTempDir {
            vanillaDir =>
              val nativePath = nativeDir.getCanonicalPath
              val vanillaPath = vanillaDir.getCanonicalPath
              val paths = Seq(nativePath -> "true", vanillaPath -> "false")
              paths.foreach {
                case (path, native) =>
                  withSQLConf(VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> native) {
                    createTable(
                      path,
                      partitioned,
                      "delta.feature.materializePartitionColumns" -> "supported",
                      "delta.writePartitionColumnsToParquet" -> "false",
                      "delta.enableChangeDataFeed" -> "true",
                      "delta.enableDeletionVectors" -> "false"
                    )
                    writeRows(path)
                  }
              }
              val commands = Seq(
                "UPDATE delta.`%s` SET part = part + 2, value = 'updated' WHERE id = 0" ->
                  Seq(
                    Row(0L, "0", 0, "update_preimage"),
                    Row(0L, "updated", 2, "update_postimage")),
                "DELETE FROM delta.`%s` WHERE id = 1" -> Seq(Row(1L, "1", 1, "delete"))
              )
              commands.foreach {
                case (command, expectedChanges) =>
                  paths.foreach {
                    case (path, native) =>
                      withSQLConf(VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> native) {
                        sql(command.format(path)).collect()
                      }
                  }
                  val nativeFiles = lastCommitFiles(nativePath)
                  val vanillaFiles = lastCommitFiles(vanillaPath)
                  val nativeData = nativeFiles.collect { case file: AddFile => file }
                  val vanillaData = vanillaFiles.collect { case file: AddFile => file }
                  val nativeChanges = nativeFiles.collect { case file: AddCDCFile => file }
                  val vanillaChanges = vanillaFiles.collect { case file: AddCDCFile => file }
                  assert(nativeData.nonEmpty && vanillaData.nonEmpty)
                  assert(nativeChanges.nonEmpty && vanillaChanges.nonEmpty)
                  for (
                    (nativeOutput, vanillaOutput) <-
                      Seq(nativeData -> vanillaData, nativeChanges -> vanillaChanges)
                  ) {
                    val expectedFields =
                      footer(vanillaPath, vanillaOutput.head.path).getFileMetaData.getSchema
                        .getFields.asScala.toSeq
                    nativeOutput.foreach {
                      file =>
                        val metadata = footer(nativePath, file.path)
                        assert(writtenByVelox(metadata), file.path)
                        assert(metadata.getFileMetaData.getSchema.getFields.asScala.toSeq ==
                          expectedFields)
                        if (partitioned) {
                          assertPartitionValues(nativePath, file)
                        }
                    }
                  }
                  if (partitioned) {
                    nativeData.foreach {
                      file =>
                        val stats = parse(file.stats)
                        for (field <- Seq("minValues", "maxValues", "nullCount")) {
                          assert(stats \ field \ "part" == JNothing, file.stats)
                        }
                    }
                  }
                  def sortChanges(rows: Seq[Row]): Seq[Row] =
                    rows.sortBy(row => (row.getLong(0), row.getString(3)))
                  for (
                    (path, changes) <- Seq(
                      nativePath -> nativeChanges,
                      vanillaPath -> vanillaChanges)
                  ) {
                    val storedChanges = changes.flatMap {
                      file => physicalRows(path, file, "id", "value", "part", "_change_type")
                    }
                    assert(sortChanges(storedChanges) == sortChanges(expectedChanges))
                    withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
                      val version = DeltaLog.forTable(spark, path).update().version.toString
                      val changeFeed = spark.read.format("delta")
                        .option("readChangeFeed", "true")
                        .option("startingVersion", version).option("endingVersion", version)
                        .load(path).select("id", "value", "part", "_change_type").collect().toSeq
                      assert(sortChanges(changeFeed) == sortChanges(expectedChanges))
                    }
                  }
                  val nativeRows = footers(nativePath).flatMap {
                    case (file, _) => physicalRows(nativePath, file, "id", "value", "part")
                  }
                  val vanillaRows = footers(vanillaPath).flatMap {
                    case (file, _) => physicalRows(vanillaPath, file, "id", "value", "part")
                  }
                  assert(nativeRows.sortBy(_.getLong(0)) == vanillaRows.sortBy(_.getLong(0)))
              }
          }
      }
    }
  }

  test("OPTIMIZE rewrites materialized partition columns into native files") {
    withTempDir {
      dir =>
        val path = dir.getCanonicalPath
        createTable(
          path,
          partitioned = true,
          "delta.feature.materializePartitionColumns" -> "supported",
          "delta.writePartitionColumnsToParquet" -> "false")
        writeRows(path)
        writeRows(path)
        val before = footers(path)
        assert(before.groupBy(_._1.partitionValues).values.forall(_.size > 1))
        val expected = before.flatMap {
          case (file, _) => physicalRows(path, file, "id", "value", "part")
        }.sortBy(_.getLong(0))

        sql(s"OPTIMIZE delta.`$path`").collect()

        val after = footers(path)
        assert(after.nonEmpty && after.size < before.size)
        assert(before.map(_._1.path).toSet.intersect(after.map(_._1.path).toSet).isEmpty)
        after.foreach {
          case (file, metadata) =>
            assert(writtenByVelox(metadata), file.path)
            assert(fieldNames(metadata) == Seq("id", "value", "part"), file.path)
            assertPartitionValues(path, file)
            val stats = parse(file.stats)
            assert(
              stats \ "numRecords" ==
                JInt(physicalRows(path, file, "id").size),
              file.stats)
            for (field <- Seq("minValues", "maxValues", "nullCount")) {
              assert(stats \ field \ "part" == JNothing, file.stats)
            }
        }
        val storedRows = after.flatMap {
          case (file, _) => physicalRows(path, file, "id", "value", "part")
        }.sortBy(_.getLong(0))
        assert(storedRows == expected)
    }
  }

  test("Parquet format version 2.12.0 falls back") {
    withTempDir {
      dir =>
        val path = dir.getCanonicalPath
        createTable(path, partitioned = false, "delta.parquet.format.version" -> "2.12.0")
        writeRows(path)

        footers(path).foreach { case (file, footer) => assert(!writtenByVelox(footer), file.path) }
        assertRows(path)
    }
  }

  test("the file system check passes local tables when the native library is loaded") {
    withTempDir {
      dir => assert(GlutenDeltaNativeWriteGate.unsupportedPath(new Path(dir.toURI)).isEmpty)
    }
  }

  test("a table on a file system the Velox writer cannot open falls back") {
    withTempDir {
      dir =>
        withSQLConf(
          s"fs.${FakeFileSystem.scheme}.impl" -> classOf[FakeFileSystem].getName,
          s"fs.${FakeFileSystem.scheme}.impl.disable.cache" -> "true") {
          val path = s"${FakeFileSystem.scheme}://${dir.getCanonicalPath}"
          createTable(path, partitioned = false)
          writeRows(path)

          assertWrittenBy(path, velox = false, Seq("id", "value", "part"))
          assertRows(path)
        }
    }
  }

  for (feature <- Seq(false, true)) {
    test(s"materialized writes and OPTIMIZE use filesystem fallback: feature=$feature") {
      withTempDir {
        dir =>
          withSQLConf(
            s"fs.${FakeFileSystem.scheme}.impl" -> classOf[FakeFileSystem].getName,
            s"fs.${FakeFileSystem.scheme}.impl.disable.cache" -> "true") {
            val path = s"${FakeFileSystem.scheme}://${dir.getCanonicalPath}"
            val properties = if (feature) {
              Seq(
                "delta.feature.materializePartitionColumns" -> "supported",
                "delta.writePartitionColumnsToParquet" -> "false")
            } else {
              Seq.empty
            }
            createTable(path, partitioned = true, properties: _*)
            writeRows(path)
            writeRows(path)

            val before = footers(path).map(_._1.path).toSet
            assertWrittenBy(path, velox = false, Seq("id", "value", "part"))
            footers(path).foreach { case (file, _) => assertPartitionValues(path, file) }

            sql(s"OPTIMIZE delta.`$path`").collect()

            val files = footers(path)
            assert(files.nonEmpty && files.size < before.size)
            assert(files.forall { case (file, _) => !before.contains(file.path) })
            assertWrittenBy(path, velox = false, Seq("id", "value", "part"))
            files.foreach { case (file, _) => assertPartitionValues(path, file) }
            val expected = (0 until 10).flatMap(i => Seq.fill(2)(Row(i.toLong, i.toString, i % 2)))
            assert(spark.read.format("delta").load(path).orderBy("id").collect().toSeq == expected)
          }
      }
    }
  }

  private def timestampTypeName(path: String, column: String): Seq[PrimitiveTypeName] =
    footers(path).map {
      case (_, footer) =>
        footer.getFileMetaData.getSchema.getFields.asScala
          .find(_.getName == column)
          .get
          .asPrimitiveType
          .getPrimitiveTypeName
    }

  test("timestamps are written natively only when Spark writes them as microseconds") {
    def writeTimestamps(path: String, tblProperties: String = ""): Unit = {
      sql(s"CREATE TABLE delta.`$path` (id BIGINT, ts TIMESTAMP) USING delta $tblProperties")
      spark
        .range(10)
        .selectExpr("id", "timestamp_seconds(1704067200 + id) AS ts")
        .coalesce(1)
        .write
        .format("delta")
        .mode("append")
        .save(path)
    }
    withTempDir {
      dir =>
        // Spark writes INT96 by default.
        val path = dir.getCanonicalPath
        writeTimestamps(path)
        footers(path).foreach { case (file, footer) => assert(!writtenByVelox(footer), file.path) }
        assert(timestampTypeName(path, "ts").forall(_ == PrimitiveTypeName.INT96))
    }
    withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          writeTimestamps(path)
          footers(path).foreach { case (file, footer) => assert(writtenByVelox(footer), file.path) }
          assert(timestampTypeName(path, "ts").forall(_ == PrimitiveTypeName.INT64))
      }
      withTempDir {
        dir =>
          // Table properties reach vanilla's writer through the job conf; Spark 4.2 honors this one.
          val path = dir.getCanonicalPath
          writeTimestamps(
            path,
            s"TBLPROPERTIES ('${SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key}' = 'INT96')")
          footers(path).foreach {
            case (file, footer) => assert(!writtenByVelox(footer), file.path)
          }
      }
    }
  }

  for (materialize <- Seq(false, true)) {
    test(s"sub-millisecond TIMESTAMP partitions fall back: materialize=$materialize") {
      withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
        withTempDir {
          dir =>
            val path = dir.getCanonicalPath
            sql(s"CREATE TABLE delta.`$path` (id BIGINT, part TIMESTAMP) USING delta " +
              "PARTITIONED BY (part) TBLPROPERTIES " +
              s"('delta.writePartitionColumnsToParquet' = '$materialize')")
            val input = spark.range(0, 4, 1, 1)
              .selectExpr("id", "timestamp_micros(1704067200000000 + id) AS part")
            val expected = input.collect().toSeq
            input.write.format("delta").mode("append").save(path)

            withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
              val files = footers(path)
              assert(files.size == 4)
              val columns = if (materialize) Seq("id", "part") else Seq("id")
              files.foreach {
                case (file, metadata) =>
                  assert(!writtenByVelox(metadata), file.path)
                  assert(fieldNames(metadata) == columns, file.path)
              }
              if (materialize) {
                val stored = files.flatMap {
                  case (file, _) => physicalRows(path, file, "id", "part")
                }
                assert(stored.sortBy(_.getLong(0)) == expected)
              }
              checkAnswer(spark.read.format("delta").load(path), expected)
            }
        }
      }
    }
  }

  test("TIMESTAMP_NTZ falls back, at any depth") {
    for (column <- Seq("ts", "named_struct('ts', ts)")) {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          val data = spark
            .range(10)
            .selectExpr("id", "CAST(timestamp_seconds(1704067200 + id) AS TIMESTAMP_NTZ) AS ts")
            .selectExpr("id", s"$column AS ts")
          // A DataFrame write, which Gluten offloads; plain INSERT INTO is never offloaded.
          data.coalesce(1).write.format("delta").save(path)

          footers(path).foreach {
            case (file, footer) =>
              assert(!writtenByVelox(footer), s"$column: ${file.path}")
              // The Delta protocol stores TIMESTAMP_NTZ with isAdjustedToUTC=false.
              def child(group: GroupType) = group.getFields.asScala.find(_.getName == "ts").get
              val field = child(footer.getFileMetaData.getSchema)
              val leaf = if (field.isPrimitive) field else child(field.asGroupType)
              assert(
                leaf.getLogicalTypeAnnotation ==
                  LogicalTypeAnnotation.timestampType(false, TimeUnit.MICROS),
                s"$column: $leaf")
          }
          assert(
            spark.read.format("delta").load(path).collect().toSet == data.collect().toSet,
            column)
      }
    }
  }

  test("maxRecordsPerFile falls back and splits files as vanilla Delta does") {
    for (useOption <- Seq(true, false)) {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          createTable(path, partitioned = false)
          val writer = spark
            .range(25)
            .selectExpr("id", "CAST(id AS STRING) AS value", "CAST(id % 2 AS INT) AS part")
            .coalesce(1)
            .write
            .format("delta")
            .mode("append")
          if (useOption) {
            writer.option("maxRecordsPerFile", "10").save(path)
          } else {
            withSQLConf(SQLConf.MAX_RECORDS_PER_FILE.key -> "10") {
              writer.save(path)
            }
          }
          val files = footers(path)
          files.foreach { case (file, footer) => assert(!writtenByVelox(footer), file.path) }
          assert(files.map(_._1.numLogicalRecords.get).sorted == Seq(5L, 10L, 10L), useOption)
      }
    }
  }

  for (mode <- Seq("name", "id"); partitioned <- Seq(false, true)) {
    test(s"$mode column mapping falls back and writes field IDs: partitioned=$partitioned") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          createTable(
            path,
            partitioned,
            "delta.columnMapping.mode" -> mode,
            "delta.feature.materializePartitionColumns" -> "supported")
          writeRows(path)

          footers(path).foreach {
            case (file, footer) =>
              assert(!writtenByVelox(footer), file.path)
              assert(
                footer.getFileMetaData.getSchema.getFields.asScala.forall(_.getId != null),
                file.path)
          }
          assertRows(path)
      }
    }
  }
}
