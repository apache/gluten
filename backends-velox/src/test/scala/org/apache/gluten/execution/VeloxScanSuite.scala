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

import org.apache.gluten.backendsapi.velox.VeloxBackendSettings
import org.apache.gluten.benchmarks.RandomParquetDataGenerator
import org.apache.gluten.config.{GlutenConfig, VeloxConfig}
import org.apache.gluten.utils.{Arm, VeloxFileSystemValidationJniWrapper}

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{Expression, GreaterThan}
import org.apache.spark.sql.execution.ScalarSubquery
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.SparkVersionUtil

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile

import scala.reflect.ClassTag

class VeloxScanSuite extends VeloxWholeStageTransformerSuite {
  protected val rootPath: String = getClass.getResource("/").getPath
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  protected val tpchQueries: String =
    rootPath + "../../../../tools/gluten-it/common/src/main/resources/tpch-queries"
  protected val queriesResults: String = rootPath + "queries-output"

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.adaptive.enabled", "false")

  override def beforeAll(): Unit = {
    super.beforeAll()
  }

  def checkQuery[T <: GlutenPlan: ClassTag](query: String, expectedResults: Seq[Row]): Unit = {
    val df = sql(query)
    checkAnswer(df, expectedResults)
    checkGlutenPlan[T](df)
  }

  test("the file scan's tree string names the scan once") {
    withTempPath {
      path =>
        spark.range(10).write.parquet(path.getCanonicalPath)
        val df = spark.read.parquet(path.getCanonicalPath)
        val scans = collect(df.queryExecution.executedPlan) {
          case s: FileSourceScanExecTransformerBase => s
        }
        assert(scans.size == 1)
        assert(scans.head.simpleString(10).startsWith("FileSourceScanExecTransformer parquet"))
    }
  }

  test("tpch q22 subquery filter pushdown - v1") {
    createTPCHNotNullTables()
    runTPCHQuery(22, tpchQueries, queriesResults, compareResult = false, noFallBack = false) {
      df =>
        val plan = df.queryExecution.executedPlan
        val exist = plan.collect { case scan: FileSourceScanExecTransformer => scan }.exists {
          scan =>
            scan.filterExprs().exists {
              case _ @GreaterThan(_, _: ScalarSubquery) => true
              case _ => false
            }
        }
        assert(exist)
    }
  }

  test("tpch q22 subquery filter pushdown - v2") {
    withSQLConf("spark.sql.sources.useV1SourceList" -> "") {
      // Tables must be created here, otherwise v2 scan will not be used.
      createTPCHNotNullTables()
      runTPCHQuery(22, tpchQueries, queriesResults, compareResult = false, noFallBack = false) {
        df =>
          val plan = df.queryExecution.executedPlan
          val exist = plan.collect { case scan: BatchScanExecTransformer => scan }.exists {
            scan =>
              scan.filterExprs().exists {
                case _ @GreaterThan(_, _: ScalarSubquery) => true
                case _ => false
              }
          }
          assert(exist)
      }
    }
  }

  test("Parquet data filter pushdown follows the Spark setting for V1 and V2 scans") {
    withTempPath {
      path =>
        spark
          .range(0, 4, 1, 1)
          .selectExpr("if(id = 3, double('NaN'), double(id + 1)) as c")
          .write
          .parquet(path.getCanonicalPath)
        for {
          v1Sources <- Seq("parquet", "")
          pushdown <- Seq(true, false)
        } {
          withSQLConf(
            SQLConf.USE_V1_SOURCE_LIST.key -> v1Sources,
            SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString) {
            val df = spark.read.parquet(path.getCanonicalPath).where("c > 1.0")
            checkAnswer(df, Seq(Row(2.0), Row(3.0), Row(Double.NaN)))
            val scans = getExecutedPlan(df).collect { case s: BasicScanExecTransformer => s }
            assert(scans.size == 1)
            assert(scans.head.filterExprs().exists(_.isInstanceOf[GreaterThan]) == pushdown)
          }
        }
    }
  }

  for ((version, v1Sources) <- Seq("V1" -> "parquet", "V2" -> "")) {
    test(s"$version Parquet scan keeps NaN above a finite footer maximum with pushdown disabled") {
      withSQLConf(
        SQLConf.USE_V1_SOURCE_LIST.key -> v1Sources,
        SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false",
        // Avoid Gluten's whole-plan ANSI fallback so Spark 4 also exercises the native scan.
        SQLConf.ANSI_ENABLED.key -> "false"
      ) {
        // PyArrow wrote [1.0, 2.0, 3.0, NaN] but excluded NaN from the row group's bounds.
        val path =
          new Path(getClass.getResource("/datasource/parquet/nan-excluded-max.parquet").toURI)
        val input = HadoopInputFile.fromPath(path, spark.sessionState.newHadoopConf())
        Arm.withResource(ParquetFileReader.open(input)) {
          reader =>
            val blocks = reader.getFooter.getBlocks
            assert(blocks.size() == 1)
            assert(blocks.get(0).getColumns.get(0).getStatistics.genericGetMax == Double.box(3.0))
        }

        val df = spark.read.parquet(path.toString).where("c >= 100.0")
        if (v1Sources.nonEmpty) {
          checkGlutenPlan[FileSourceScanExecTransformer](df)
        } else {
          checkGlutenPlan[BatchScanExecTransformer](df)
        }
        checkAnswer(df, Seq(Row(Double.NaN)))
      }
    }
  }

  test("coalesce v2 batch scan input partitions") {
    withTempDir {
      dir =>
        spark.range(8).repartition(4).write.mode("overwrite").parquet(dir.getCanonicalPath)

        withSQLConf(
          SQLConf.USE_V1_SOURCE_LIST.key -> "",
          SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1",
          GlutenConfig.COLUMNAR_BATCHSCAN_MAX_INPUT_PARTITIONS.key -> "2") {
          val df = spark.read.parquet(dir.getCanonicalPath)
          checkAnswer(df, spark.range(8).toDF())

          val scans = getExecutedPlan(df).collect { case scan: BatchScanExecTransformer => scan }
          assert(scans.size == 1)
          val partitions = scans.head.getPartitions
          assert(partitions.size == 2)
          assert(
            partitions
              .map(_.asInstanceOf[SparkDataSourceRDDPartition].inputPartitions.size)
              .sum > 2)
        }
    }
  }

  test("Test file scheme validation") {
    withTempPath {
      path =>
        withSQLConf(GlutenConfig.NATIVE_WRITER_ENABLED.key -> "false") {
          spark
            .range(100)
            .selectExpr("cast(id % 9 as int) as c1")
            .write
            .format("parquet")
            .save(path.getCanonicalPath)
          runQueryAndCompare(s"SELECT count(*) FROM `parquet`.`${path.getCanonicalPath}`") {
            df =>
              val plan = df.queryExecution.executedPlan
              val fileScan = collect(plan) { case s: FileSourceScanExecTransformer => s }
              assert(fileScan.size == 1)
              val rootPaths = fileScan.head.getRootPathsInternal
              assert(rootPaths.length == 1)
              assert(rootPaths.head.startsWith("file:/"))
              assert(
                VeloxFileSystemValidationJniWrapper.allSupportedByRegisteredFileSystems(
                  rootPaths.toArray))
          }
        }
    }
    val filteredRootPath =
      VeloxBackendSettings.distinctRootPaths(
        Seq("file:/test_path/", "test://test/s", "test://test1/s"))
    assert(filteredRootPath.length == 1)
    assert(filteredRootPath.head.startsWith("test://"))
    assert(
      VeloxFileSystemValidationJniWrapper.allSupportedByRegisteredFileSystems(
        Array("file:/test_path/")))
    assert(
      !VeloxFileSystemValidationJniWrapper.allSupportedByRegisteredFileSystems(
        Array("unsupported://test_path")))
    assert(
      !VeloxFileSystemValidationJniWrapper.allSupportedByRegisteredFileSystems(
        Array("file:/test_path/", "unsupported://test_path")))
  }

  test("scan with filter on decimal/timestamp/binary field") {
    withTempView("t") {
      withTempDir {
        dir =>
          val path = dir.getAbsolutePath
          val schema = StructType(
            Array(
              StructField("short_decimal_field", DecimalType(5, 2), nullable = true),
              StructField("long_decimal_field", DecimalType(32, 8), nullable = true),
              StructField("binary_field", BinaryType, nullable = true),
              StructField("timestamp_field", TimestampType, nullable = true)
            ))
          RandomParquetDataGenerator(0).generateRandomData(spark, schema, 10, Some(path))
          spark.catalog.createTable("t", path, "parquet")

          runQueryAndCompare(
            """select * from t where long_decimal_field = 3.14""".stripMargin
          )(checkGlutenPlan[FileSourceScanExecTransformer])

          runQueryAndCompare(
            """select * from t where short_decimal_field = 3.14""".stripMargin
          )(checkGlutenPlan[FileSourceScanExecTransformer])

          runQueryAndCompare(
            """select * from t where binary_field = '3.14'""".stripMargin
          )(checkGlutenPlan[FileSourceScanExecTransformer])

          runQueryAndCompare(
            """select * from t where timestamp_field = current_timestamp()""".stripMargin
          )(checkGlutenPlan[FileSourceScanExecTransformer])
      }
    }
  }

  test("filter on a timestamp _metadata field stays above the native scan") {
    withTempPath {
      path =>
        spark.range(0, 4, 1, 1).write.parquet(path.getCanonicalPath)
        // Mixing a data column into the predicate keeps Spark from pruning files with it, so only
        // the Filter above the scan can drop the rows that don't match.
        val df = spark.read
          .parquet(path.getCanonicalPath)
          .where("id = 0 OR _metadata.file_modification_time < timestamp'1970-01-01 00:00:00'")
          .select("id")
        checkAnswer(df, Row(0))
        val scans = getExecutedPlan(df).collect { case s: FileSourceScanExecTransformer => s }
        assert(scans.size == 1)
        val timestampMetadataIds = scans.head
          .getMetadataColumns()
          .filter(_.dataType == TimestampType)
          .map(_.exprId)
          .toSet
        val pushed =
          scans.head.filterExprs().filter(_.references.exists(a => timestampMetadataIds(a.exprId)))
        assert(pushed.isEmpty, pushed)
    }
  }

  test("supported _metadata filters still reach the native scan") {
    withTempPath {
      path =>
        spark.range(0, 4, 1, 1).write.parquet(path.getCanonicalPath)
        val df = spark.read
          .parquet(path.getCanonicalPath)
          .where(
            "_metadata.file_size > 0 AND " +
              "_metadata.file_modification_time > timestamp'1970-01-01 00:00:00' AND id >= 2")
          .select("id")
        checkAnswer(df, Seq(Row(2), Row(3)))
        val scans = getExecutedPlan(df).collect { case s: FileSourceScanExecTransformer => s }
        assert(scans.size == 1)
        val metadataColumns = scans.head.getMetadataColumns()
        def readsMetadata(filter: Expression, dataType: DataType): Boolean =
          filter.references.exists(
            a => metadataColumns.exists(m => m.exprId == a.exprId && m.dataType == dataType))
        val filters = scans.head.filterExprs()
        assert(filters.exists(readsMetadata(_, LongType)), filters)
        assert(!filters.exists(readsMetadata(_, TimestampType)), filters)
    }
  }

  test("filters on _metadata.file_block_start and file_block_length stay above the native scan") {
    withTempPath {
      path =>
        spark
          .range(0, 20000, 1, 1)
          .selectExpr("id", "cast(id * 7919 % 100003 as string) as s")
          .write
          .option("parquet.block.size", "4096")
          .parquet(path.getCanonicalPath)
        val fileSize = path.listFiles().filter(_.getName.endsWith(".parquet")).head.length()
        // Read the file as three splits: two of 40% of the file and a shorter last one, so only
        // some splits start at offset 0 or have the length of the last split.
        withSQLConf(
          SQLConf.FILES_MAX_PARTITION_BYTES.key -> (fileSize * 2 / 5).toString,
          SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0") {
          val all = spark.read
            .parquet(path.getCanonicalPath)
            .select("id", "_metadata.file_block_start", "_metadata.file_block_length")
            .collect()

          def check(predicate: String, field: String, expected: Seq[Row]): Unit = {
            assert(expected.nonEmpty && expected.size < all.length)
            val df = spark.read.parquet(path.getCanonicalPath).where(predicate).select("id")
            checkAnswer(df, expected)
            val scans = getExecutedPlan(df).collect { case s: FileSourceScanExecTransformer => s }
            assert(scans.size == 1)
            val fieldIds =
              scans.head.getMetadataColumns().filter(_.name == field).map(_.exprId).toSet
            def readsField(filter: Expression): Boolean =
              filter.references.exists(a => fieldIds(a.exprId))
            assert(scans.head.dataFilters.exists(readsField), scans.head.dataFilters)
            val pushed = scans.head.filterExprs().filter(readsField)
            assert(pushed.isEmpty, pushed)
            // The same filters pushed down to the scan, as PushDownFilterToScan does with a
            // Filter directly above it, stay out of the native scan too.
            val pushedDown = scans.head
              .withNewPushdownFilters(scans.head.dataFilters)
              .filterExprs()
              .filter(readsField)
            assert(pushedDown.isEmpty, pushedDown)
          }

          check(
            "_metadata.file_block_start = 0",
            "file_block_start",
            all.filter(_.getLong(1) == 0).map(r => Row(r.getLong(0))).toSeq)
          val lastSplitLength = all.maxBy(_.getLong(1)).getLong(2)
          check(
            s"_metadata.file_block_length = $lastSplitLength",
            "file_block_length",
            all.filter(_.getLong(2) == lastSplitLength).map(r => Row(r.getLong(0))).toSeq)
        }
    }
  }

  test("push partial filters to offload scan when filter need fallback - v1") {
    withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "add") {
      createTPCHNotNullTables()
      val query = "select l_partkey from lineitem where l_partkey + 1 > 5 and l_partkey - 1 < 8"
      runQueryAndCompare(query) {
        df =>
          {
            val executedPlan = getExecutedPlan(df)
            val scans = executedPlan.collect { case p: FileSourceScanExecTransformer => p }
            assert(scans.size == 1)
            // isnotnull(l_partkey) and l_partkey - 1 < 8
            assert(scans.head.filterExprs().size == 2)
          }
      }
    }
  }

  test("push partial filters to offload scan when filter need fallback - v2") {
    withSQLConf(
      GlutenConfig.EXPRESSION_BLACK_LIST.key -> "add",
      SQLConf.USE_V1_SOURCE_LIST.key -> "") {
      createTPCHNotNullTables()
      val query = "select l_partkey from lineitem where l_partkey + 1 > 5 and l_partkey - 1 < 8"
      runQueryAndCompare(query) {
        df =>
          {
            val executedPlan = getExecutedPlan(df)
            val scans = executedPlan.collect { case p: BatchScanExecTransformer => p }
            assert(scans.size == 1)
            // isnotnull(l_partkey) and l_partkey - 1 < 8
            assert(scans.head.filterExprs().size == 2)
          }
      }
    }
  }

  test("test binary as string") {
    withTempDir {
      dir =>
        val path = dir.getCanonicalPath
        spark
          .range(2)
          .selectExpr("id as a", "cast(cast(id + 10 as string) as binary) as b")
          .write
          .mode("overwrite")
          .parquet(path)

        withTable("test") {
          sql("create table test (a long, b string) using parquet options (path '" + path + "')")
          checkQuery[FileSourceScanExecTransformer](
            "select b from test group by b order by b",
            Seq(Row("10"), Row("11")))
        }
    }
  }

  test("parquet index based schema evolution") {
    withSQLConf(
      VeloxConfig.PARQUET_USE_COLUMN_NAMES.key -> "false") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          spark
            .range(2)
            .selectExpr("id as a", "cast(id + 10 as string) as b")
            .write
            .mode("overwrite")
            .parquet(path)

          withTable("test") {
            sql(s"""create table test (c long, d string, e float) using parquet options
                   |(path '$path')""".stripMargin)

            checkQuery[FileSourceScanExecTransformer](
              "select c, d from test",
              Seq(Row(0L, "10"), Row(1L, "11")))

            checkQuery[FileSourceScanExecTransformer](
              "select d from test",
              Seq(Row("10"), Row("11")))

            checkQuery[FileSourceScanExecTransformer]("select c from test", Seq(Row(0L), Row(1L)))

            checkQuery[FileSourceScanExecTransformer](
              "select d, c from test",
              Seq(Row("10", 0L), Row("11", 1L)))

            checkQuery[FileSourceScanExecTransformer](
              "select c, d, e from test",
              Seq(Row(0L, "10", null), Row(1L, "11", null)))

            checkQuery[FileSourceScanExecTransformer](
              "select e, d, c from test",
              Seq(Row(null, "10", 0L), Row(null, "11", 1L)))
          }
      }
    }
  }

  test("ORC positional schema evolution") {
    // Vanilla Spark maps ORC columns by position (not by name) only when
    // `orc.force.positional.evolution=true` or the file's physical names are all Hive placeholders
    // (see OrcUtils.requestedColumnIds). Here the file has real names (a, b) but the table uses
    // different names (c, d, e); positional mapping is forced so c<-a, d<-b, e<-missing.
    withSQLConf(
      GlutenConfig.SPARK_ORC_FORCE_POSITIONAL_EVOLUTION -> "true") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          spark
            .range(2)
            .selectExpr("id as a", "cast(id + 10 as string) as b")
            .write
            .mode("overwrite")
            .orc(path)

          withTable("test") {
            sql(s"""create table test (c long, d string, e float) using orc options
                   |(path '$path')""".stripMargin)

            checkQuery[FileSourceScanExecTransformer](
              "select c, d from test",
              Seq(Row(0L, "10"), Row(1L, "11")))

            checkQuery[FileSourceScanExecTransformer](
              "select d from test",
              Seq(Row("10"), Row("11")))

            checkQuery[FileSourceScanExecTransformer]("select c from test", Seq(Row(0L), Row(1L)))

            checkQuery[FileSourceScanExecTransformer](
              "select d, c from test",
              Seq(Row("10", 0L), Row("11", 1L)))

            checkQuery[FileSourceScanExecTransformer](
              "select c, d, e from test",
              Seq(Row(0L, "10", null), Row(1L, "11", null)))

            checkQuery[FileSourceScanExecTransformer](
              "select e, d, c from test",
              Seq(Row(null, "10", 0L), Row(null, "11", 1L)))
          }
      }
    }
  }

  test("ignoreMissingFiles read option overrides the session conf") {
    // Reads two parquet dirs, then deletes the files of the first dir before running the query.
    def readWithMissingFile(basePath: String, options: Map[String, String]): DataFrame = {
      val path1 = new Path(basePath, "first")
      val path2 = new Path(basePath, "second")
      spark.range(1).toDF("a").write.parquet(path1.toString)
      spark.range(1, 2).toDF("a").write.parquet(path2.toString)
      val df = spark.read.options(options).parquet(path1.toString, path2.toString)
      val fs = FileSystem.get(spark.sessionState.newHadoopConf())
      fs.listStatus(path1)
        .filter(f => f.isFile && !f.getPath.getName.startsWith("_"))
        .foreach(f => fs.delete(f.getPath, false))
      df
    }

    def isOffloaded(df: DataFrame): Boolean =
      df.queryExecution.executedPlan.collect { case s: BasicScanExecTransformer => s }.nonEmpty

    // (spark.sql.files.ignoreMissingFiles, read options, expected to ignore the missing file)
    val cases = Seq(
      ("true", Map.empty[String, String], true),
      ("false", Map("ignoreMissingFiles" -> "true"), true),
      ("false", Map.empty[String, String], false),
      ("true", Map("ignoreMissingFiles" -> "false"), false)
    )
    // "parquet" uses the V1 scan, "" uses the V2 scan.
    Seq("parquet", "").foreach {
      v1Sources =>
        cases.foreach {
          case (conf, options, ignored) =>
            withTempDir {
              dir =>
                withSQLConf(
                  SQLConf.USE_V1_SOURCE_LIST.key -> v1Sources,
                  SQLConf.IGNORE_MISSING_FILES.key -> conf) {
                  val df = readWithMissingFile(dir.getCanonicalPath, options)
                  if (ignored) {
                    checkAnswer(df, Seq(Row(1)))
                  } else {
                    intercept[Exception](df.collect())
                  }
                  // The native scan only reads the session conf, so it must fall back when
                  // the read option is set to a different value.
                  assert(isOffloaded(df) == options.isEmpty)
                }
            }
        }
    }
  }

  test("struct with all requested fields missing follows Spark's default nullness") {
    // Since Spark 4.1 (SPARK-53535), such a struct is null only where the struct in the file is
    // null. Before, it was always null. The conf is left unset to check the default.
    withTempPath {
      dir =>
        val path = dir.getCanonicalPath
        spark
          .range(3)
          .selectExpr("if(id = 1, null, named_struct('a', id, 'b', id)) as s")
          .write
          .parquet(path)
        val df = spark.read.schema("s struct<x: int>").parquet(path)
        val expected = if (SparkVersionUtil.gteSpark41) {
          Seq(Row(Row(null)), Row(null), Row(Row(null)))
        } else {
          Seq(Row(null), Row(null), Row(null))
        }
        checkAnswer(df, expected)
        checkGlutenPlan[FileSourceScanExecTransformer](df)
    }
  }

  test("fall back the scan when ignoreCorruptFiles is set") {
    // Reads a dir of the format and a dir whose only data file isn't of that format.
    def readWithCorruptFile(
        format: String,
        basePath: String,
        options: Map[String, String]): DataFrame = {
      val good = new Path(basePath, "good")
      val corrupt = new Path(basePath, "corrupt")
      spark.range(1).toDF("a").write.format(format).save(good.toString)
      spark.range(1, 2).toDF("a").write.format(format).save(corrupt.toString)
      val fs = FileSystem.get(spark.sessionState.newHadoopConf())
      fs.listStatus(corrupt)
        .filter(f => f.isFile && !f.getPath.getName.startsWith("_"))
        .foreach {
          f =>
            val out = fs.create(f.getPath, true)
            try out.write(s"not a $format file".getBytes)
            finally out.close()
        }
      // The schema is given, so reading the footers to infer it doesn't hit the corrupt file.
      spark.read
        .schema("a LONG")
        .options(options)
        .format(format)
        .load(good.toString, corrupt.toString)
    }

    def isOffloaded(df: DataFrame): Boolean =
      df.queryExecution.executedPlan.collect { case s: BasicScanExecTransformer => s }.nonEmpty

    // (spark.sql.files.ignoreCorruptFiles, read options, expected to ignore the corrupt file)
    val cases = Seq(
      ("true", Map.empty[String, String], true),
      ("false", Map("ignoreCorruptFiles" -> "true"), true),
      ("false", Map.empty[String, String], false),
      ("true", Map("ignoreCorruptFiles" -> "false"), false)
    )
    // The format in the V1 source list uses the V1 scan, "" uses the V2 scan.
    for {
      format <- Seq("parquet", "orc")
      v1Sources <- Seq(format, "")
      (conf, options, ignored) <- cases
    } {
      withTempDir {
        dir =>
          withSQLConf(
            SQLConf.USE_V1_SOURCE_LIST.key -> v1Sources,
            SQLConf.IGNORE_CORRUPT_FILES.key -> conf) {
            val df = readWithCorruptFile(format, dir.getCanonicalPath, options)
            if (ignored) {
              checkAnswer(df, Seq(Row(0)))
            } else {
              intercept[Exception](df.collect())
            }
            // The native scan fails on a corrupt file, so it must fall back when Spark
            // would skip the file, and only then.
            assert(isOffloaded(df) == !ignored)
          }
      }
    }

    // With the fallback disabled, the scan stays native and fails on the corrupt file
    withTempDir {
      dir =>
        withSQLConf(
          SQLConf.IGNORE_CORRUPT_FILES.key -> "true",
          GlutenConfig.SCAN_FALLBACK_ON_IGNORE_CORRUPT_FILES_ENABLED.key -> "false") {
          val df = readWithCorruptFile("parquet", dir.getCanonicalPath, Map.empty)
          intercept[Exception](df.collect())
          assert(isOffloaded(df))
        }
    }
  }
}
