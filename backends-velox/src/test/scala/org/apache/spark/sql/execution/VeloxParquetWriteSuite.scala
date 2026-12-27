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
package org.apache.spark.sql.execution

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.VeloxWholeStageTransformerSuite

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.datasources.velox.VeloxParquetWriterInjects
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StructField, StructType, TimestampNTZType, TimestampType}
import org.apache.spark.util.{SparkVersionUtil, Utils}

import org.apache.hadoop.fs.Path
import org.apache.parquet.Version
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.metadata.{ColumnChunkMetaData, CompressionCodecName}
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.LogicalTypeAnnotation.{TimestampLogicalTypeAnnotation, TimeUnit}
import org.apache.parquet.schema.PrimitiveType

import java.io.File

import scala.collection.JavaConverters._

class VeloxParquetWriteSuite extends VeloxWholeStageTransformerSuite with WriteUtils {

  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  // The parquet compression codec extensions
  private val parquetCompressionCodecExtensions = {
    Map(
      "none" -> "",
      "uncompressed" -> "",
      "snappy" -> ".snappy",
      "gzip" -> ".gz",
      "lzo" -> ".lzo",
      "lz4" -> (if (isSparkVersionGE("3.5")) ".lz4hadoop" else ".lz4"),
      "brotli" -> ".br",
      "zstd" -> ".zstd"
    )
  }

  private def getParquetFileExtension(codec: String): String = {
    s"${parquetCompressionCodecExtensions(codec)}.parquet"
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    createTPCHNotNullTables()
  }

  override protected def sparkConf: SparkConf = {
    super.sparkConf.set(GlutenConfig.NATIVE_WRITER_ENABLED.key, "true")
  }

  test("native Parquet write of filtered dictionary containing only empty strings") {
    import testImplicits._

    withTempPath {
      dir =>
        val inputPath = s"${dir.getCanonicalPath}/input"
        val outputPath = s"${dir.getCanonicalPath}/output"
        val values = Seq((0, ""), (1, "unreferenced-a"), (2, "unreferenced-b"))
        withSQLConf(GlutenConfig.NATIVE_WRITER_ENABLED.key -> "false") {
          Seq.fill(128)(values).flatten.toDF("id", "value").coalesce(1).write
            .option("parquet.enable.dictionary", "true")
            .parquet(inputPath)
        }

        // Keep unused, non-empty values in the source dictionary while selecting only empty
        // strings. Dictionary statistics may then shrink Arrow Take's value buffer to zero.
        checkNativeWrite(
          s"""INSERT OVERWRITE DIRECTORY '$outputPath'
             |USING PARQUET OPTIONS ('parquet.enable.dictionary' 'true')
             |SELECT value FROM parquet.`$inputPath` WHERE id % 3 = 0
             |""".stripMargin)
        checkAnswer(spark.read.parquet(outputPath), Seq.fill(128)(Row("")))
    }
  }

  test("test Array(Struct) fallback") {
    withTempPath {
      f =>
        val path = f.getCanonicalPath
        // TODO: maybe remove constant complex type restriction (Spark 3.4+)
        checkNativeWrite(
          s"INSERT OVERWRITE DIRECTORY '$path' USING PARQUET SELECT array(struct(1), null) as var1",
          expectNative = false)
    }
  }

  test("test write parquet decimal with writeLegacyFormat") {
    // writeLegacyFormat details see `VeloxWriterUtils.cc`
    Seq(
      false -> PrimitiveType.PrimitiveTypeName.INT32,
      true -> PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY)
      .foreach {
        case (legacyFormat, expectedType) =>
          withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> legacyFormat.toString) {
            withTempPath {
              f =>
                val path = f.getCanonicalPath
                val expected = spark.sql("SELECT CAST(123.456 AS DECIMAL(8, 3)) AS value")
                checkNativeWrite(
                  s"INSERT OVERWRITE DIRECTORY '$path' USING PARQUET " +
                    "SELECT CAST(123.456 AS DECIMAL(8, 3)) AS value")
                val parquetFiles = f.list((_, name) => name.contains("parquet"))
                assert(parquetFiles.nonEmpty)
                parquetFiles.foreach {
                  file =>
                    val filePath = new Path(path, file)
                    val in = HadoopInputFile.fromPath(filePath, spark.sessionState.newHadoopConf())
                    Utils.tryWithResource(ParquetFileReader.open(in)) {
                      reader =>
                        val physicalType = reader.getFooter.getFileMetaData.getSchema
                          .getFields.get(0).asPrimitiveType.getPrimitiveTypeName
                        assert(physicalType == expectedType)
                    }
                }
                checkAnswer(spark.read.parquet(path), expected)
            }
          }
      }
  }

  private def firstParquetColumn(dir: File): PrimitiveType = {
    val parquetFiles = dir.list((_, name) => name.endsWith(".parquet"))
    assert(parquetFiles.nonEmpty)
    val in = HadoopInputFile.fromPath(
      new Path(dir.getCanonicalPath, parquetFiles.head),
      spark.sessionState.newHadoopConf())
    Utils.tryWithResource(ParquetFileReader.open(in)) {
      reader => reader.getFooter.getFileMetaData.getSchema.getFields.get(0).asPrimitiveType
    }
  }

  private def timestampUnit(column: PrimitiveType): Option[TimeUnit] =
    Option(column.getLogicalTypeAnnotation).collect {
      case t: TimestampLogicalTypeAnnotation => t.getUnit
    }

  // Writes the timestamps with the native and the vanilla writer, checks that both use the
  // same Parquet type and read back the same values, and returns the native file's column.
  private def checkTimestampWrite(options: String): PrimitiveType = {
    val query =
      "SELECT * FROM VALUES (TIMESTAMP'2024-01-02 03:04:05.123456'), " +
        "(TIMESTAMP'1969-12-31 23:59:59.999999'), (CAST(NULL AS TIMESTAMP)) AS t(ts)"
    var nativeColumn: PrimitiveType = null
    withTempPath {
      dir =>
        val nativeDir = new File(dir, "native")
        val vanillaDir = new File(dir, "vanilla")
        checkNativeWrite(
          s"INSERT OVERWRITE DIRECTORY '${nativeDir.getCanonicalPath}' USING PARQUET " +
            s"$options $query")
        withSQLConf(GlutenConfig.NATIVE_WRITER_ENABLED.key -> "false") {
          spark.sql(
            s"INSERT OVERWRITE DIRECTORY '${vanillaDir.getCanonicalPath}' USING PARQUET " +
              s"$options $query")
        }
        nativeColumn = firstParquetColumn(nativeDir)
        assert(nativeColumn == firstParquetColumn(vanillaDir))
        checkAnswer(
          spark.read.parquet(nativeDir.getCanonicalPath),
          spark.read.parquet(vanillaDir.getCanonicalPath).collect().toSeq)
    }
    nativeColumn
  }

  test("test write parquet timestamp with outputTimestampType") {
    Seq(
      ("INT96", PrimitiveType.PrimitiveTypeName.INT96, None),
      ("TIMESTAMP_MICROS", PrimitiveType.PrimitiveTypeName.INT64, Some(TimeUnit.MICROS)),
      ("TIMESTAMP_MILLIS", PrimitiveType.PrimitiveTypeName.INT64, Some(TimeUnit.MILLIS))
    ).foreach {
      case (outputTimestampType, expectedType, expectedUnit) =>
        withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> outputTimestampType) {
          val column = checkTimestampWrite("")
          assert(column.getPrimitiveTypeName == expectedType)
          assert(timestampUnit(column) == expectedUnit)
        }
    }
  }

  test("test write parquet with outputTimestampType write option") {
    // Since Spark 4.2, the write option takes precedence over the session config; before, the
    // write option is ignored.
    withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
      val options = s"OPTIONS ('${SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key}' 'TIMESTAMP_MILLIS')"
      val expectedUnit = if (SparkVersionUtil.gteSpark42) TimeUnit.MILLIS else TimeUnit.MICROS
      assert(timestampUnit(checkTimestampWrite(options)).contains(expectedUnit))
    }
  }

  test("native Parquet writes have parquet-mr's created_by, as vanilla's") {
    withTempPath {
      dir =>
        checkNativeWrite(
          s"INSERT OVERWRITE DIRECTORY '${dir.getCanonicalPath}' USING PARQUET SELECT 1 AS id")
        val file = dir.listFiles().filter(_.getName.endsWith(".parquet")).head
        val in = HadoopInputFile.fromPath(
          new Path(file.getCanonicalPath),
          spark.sessionState.newHadoopConf())
        Utils.tryWithResource(ParquetFileReader.open(in)) {
          reader => assert(reader.getFooter.getFileMetaData.getCreatedBy == Version.FULL_VERSION)
        }
    }
  }

  test("native INT96 timestamps before 1900 read back with CORRECTED INT96 rebasing") {
    val query = "SELECT * FROM VALUES (TIMESTAMP'0001-01-01 00:00:00'), " +
      "(TIMESTAMP'1899-12-31 23:59:59.999999') AS t(ts)"
    withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96") {
      withTempPath {
        dir =>
          checkNativeWrite(
            s"INSERT OVERWRITE DIRECTORY '${dir.getCanonicalPath}' USING PARQUET $query")
          withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
            val read = spark.read.parquet(dir.getCanonicalPath)
            // Without org.apache.spark.version in the footer, Spark takes the rebase mode from
            // spark.sql.parquet.int96RebaseModeInRead, which is EXCEPTION before Spark 4.0.
            if (!SparkVersionUtil.gteSpark40) {
              val e = intercept[Exception](read.collect())
              assert(
                Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).exists(
                  _.getMessage.contains("INCONSISTENT_BEHAVIOR_CROSS_VERSION")),
                e)
            }
            withSQLConf(SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "CORRECTED") {
              checkAnswer(spark.read.parquet(dir.getCanonicalPath), spark.sql(query))
            }
          }
      }
    }
  }

  test("INT96 writes fall back when Spark rebases INT96 timestamps") {
    val query = "SELECT TIMESTAMP'2024-01-02 03:04:05' AS ts"
    withSQLConf(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
      withTempPath {
        dir =>
          withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96") {
            checkNativeWrite(
              s"INSERT OVERWRITE DIRECTORY '${dir.getCanonicalPath}' USING PARQUET $query",
              expectNative = false)
          }
          withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
            checkNativeWrite(
              s"INSERT OVERWRITE DIRECTORY '${dir.getCanonicalPath}' USING PARQUET $query")
          }
      }
    }
  }

  test("withNativeOutputTimestampType throws for timestamp encodings Velox cannot write") {
    val key = SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key
    val ntz = StructField("ntz", TimestampNTZType)
    val both = StructType(Seq(StructField("ts", TimestampType), ntz))
    val e = intercept[IllegalStateException] {
      VeloxParquetWriterInjects.withNativeOutputTimestampType(
        new java.util.HashMap(),
        "INT96",
        both)
    }
    assert(e.getMessage.contains("should have fallen back"))
    withSQLConf(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
      intercept[IllegalStateException] {
        VeloxParquetWriterInjects.withNativeOutputTimestampType(
          new java.util.HashMap(),
          "INT96",
          StructType(Seq(StructField("ts", TimestampType))))
      }
    }
    val ntzOnly = VeloxParquetWriterInjects
      .withNativeOutputTimestampType(new java.util.HashMap(), "INT96", StructType(Seq(ntz)))
    assert(ntzOnly.get(key) == "TIMESTAMP_MICROS")
  }

  test("test write parquet decimal with writeLegacyFormat write option") {
    // Since Spark 4.2, the write option takes precedence over the session config; before, the
    // write option is ignored.
    withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> "false") {
      withTempPath {
        f =>
          checkNativeWrite(
            s"INSERT OVERWRITE DIRECTORY '${f.getCanonicalPath}' USING PARQUET " +
              s"OPTIONS ('${SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key}' 'true') " +
              "SELECT CAST(123.456 AS DECIMAL(8, 3)) AS value")
          val expectedType =
            if (SparkVersionUtil.gteSpark42) PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY
            else PrimitiveType.PrimitiveTypeName.INT32
          assert(firstParquetColumn(f).getPrimitiveTypeName == expectedType)
      }
    }
  }

  test("test write parquet with compression codec") {
    // compression codec details see `VeloxParquetDatasource.cc`
    Seq("snappy", "gzip", "zstd", "lz4", "none", "uncompressed")
      .foreach {
        codec =>
          TPCHTableDataFrames.foreach {
            case (_, df) =>
              withTempPath {
                f =>
                  df.write
                    .format("parquet")
                    .option("compression", codec)
                    .save(f.getCanonicalPath)
                  val expectedCodec = codec match {
                    case "none" => "uncompressed"
                    case _ => codec
                  }
                  val parquetFiles = f.list((_, name) => name.contains("parquet"))
                  assert(parquetFiles.nonEmpty, expectedCodec)
                  assert(
                    parquetFiles.forall {
                      file =>
                        val path = new Path(f.getCanonicalPath, file)
                        assert(file.endsWith(getParquetFileExtension(codec)))
                        val in = HadoopInputFile.fromPath(path, spark.sessionState.newHadoopConf())
                        Utils.tryWithResource(ParquetFileReader.open(in)) {
                          reader =>
                            val column = reader.getFooter.getBlocks.get(0).getColumns.get(0)
                            expectedCodec.equalsIgnoreCase(column.getCodec.toString)
                        }
                    },
                    expectedCodec
                  )

                  val parquetDf = spark.read
                    .format("parquet")
                    .load(f.getCanonicalPath)
                  assert(df.schema.equals(parquetDf.schema))
                  checkAnswer(parquetDf, df)
              }
          }
      }
  }

  test("test insert into") {
    withTable("t") {
      spark.sql("CREATE TABLE t (id INT) USING PARQUET")
      checkNativeWrite("INSERT INTO t VALUES 1")
      checkAnswer(spark.sql("SELECT * FROM t"), Row(1))
    }
  }

  test("test insert into with struct type") {
    withTable("t", "src") {
      spark.sql("CREATE TABLE src (info STRUCT<name: STRING, age: INT>) USING PARQUET")
      checkNativeWrite("INSERT INTO src SELECT named_struct('name', 'alice', 'age', 30)")
      spark.sql("CREATE TABLE t (info STRUCT<name: STRING, age: INT>) USING PARQUET")
      checkNativeWrite("INSERT INTO t SELECT info FROM src")
      checkAnswer(spark.table("t"), Row(Row("alice", 30)))
    }
  }

  test("test insert into with array type") {
    withTable("t", "src") {
      spark.sql("CREATE TABLE src (ids ARRAY<INT>) USING PARQUET")
      // TODO: maybe remove constant complex type restriction (Spark 3.4+)
      checkNativeWrite(
        "INSERT INTO src SELECT array(1, 2, 3)",
        expectNative = false)
      spark.sql("CREATE TABLE t (ids ARRAY<INT>) USING PARQUET")
      checkNativeWrite("INSERT INTO t SELECT ids FROM src")
      checkAnswer(spark.table("t"), Row(Seq(1, 2, 3)))
    }
  }

  test("test insert into with map type") {
    withTable("t", "src") {
      spark.sql("CREATE TABLE src (kv MAP<STRING, INT>) USING PARQUET")
      // TODO: maybe remove constant complex type restriction (Spark 3.4+)
      checkNativeWrite(
        "INSERT INTO src SELECT map('a', 1, 'b', 2)",
        expectNative = false)
      spark.sql("CREATE TABLE t (kv MAP<STRING, INT>) USING PARQUET")
      checkNativeWrite("INSERT INTO t SELECT kv FROM src")
      checkAnswer(spark.table("t"), Row(Map("a" -> 1, "b" -> 2)))
    }
  }

  test("test insert into with nested struct type") {
    withTable("t", "src") {
      spark.sql(
        """CREATE TABLE src (info STRUCT<name: STRING, addr: STRUCT<city: STRING, zip: INT>>)
          |USING PARQUET""".stripMargin)
      checkNativeWrite(
        "INSERT INTO src SELECT named_struct('name', 'alice', " +
          "'addr', named_struct('city', 'hangzhou', 'zip', 310000))")
      spark.sql("""CREATE TABLE t (info STRUCT<name: STRING, addr: STRUCT<city: STRING, zip: INT>>)
                  |USING PARQUET""".stripMargin)
      checkNativeWrite("INSERT INTO t SELECT info FROM src")
      checkAnswer(spark.table("t"), Row(Row("alice", Row("hangzhou", 310000))))
    }
  }

  test("test ctas") {
    withTable("velox_ctas") {
      spark
        .range(100)
        .toDF("id")
        .createOrReplaceTempView("ctas_temp")
      checkNativeWrite("CREATE TABLE velox_ctas USING PARQUET AS SELECT * FROM ctas_temp")
    }
  }

  test("test insert overwrite dir") {
    withTempPath {
      f =>
        val path = f.getCanonicalPath
        spark
          .range(100)
          .selectExpr("id as c1", "id % 7 as p")
          .createOrReplaceTempView("temp")
        checkNativeWrite(s"INSERT OVERWRITE DIRECTORY '$path' USING PARQUET SELECT * FROM temp")
    }
  }

  test("test dynamic and static partition write table") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (c int, d long, e long)" +
          " USING PARQUET partitioned by (c, d)")
      checkNativeWrite(
        "INSERT OVERWRITE TABLE t partition(c=1, d)" +
          " SELECT 3 as e, 2 as d")
      checkAnswer(spark.table("t"), Row(3, 1, 2))
      checkAnswer(spark.sql("SHOW PARTITIONS t"), Seq(Row("c=1/d=2")))
    }
  }

  test("test parquet bucket write") {
    withTable("bucket") {
      spark
        .range(100)
        .selectExpr("id as c1", "id % 7 as p")
        .createOrReplaceTempView("bucket_temp")
      checkNativeWrite(
        "CREATE TABLE bucket USING PARQUET CLUSTERED BY (p) INTO 7 BUCKETS " +
          "AS SELECT * FROM bucket_temp",
        expectNative = false)
    }
  }

  test("test write parquet with custom block size, block rows and page size") {
    val blockSize = 64 * 1024 * 1024L // 64MB
    val blockRows = 10000000L // 10M
    val pageSize = 1024 * 1024L // 1MB

    withTempPath {
      f =>
        spark
          .range(100)
          .toDF("id")
          .write
          .format("parquet")
          .option(GlutenConfig.PARQUET_BLOCK_SIZE, blockSize.toString)
          .option(GlutenConfig.PARQUET_BLOCK_ROWS, blockRows.toString)
          .option(GlutenConfig.PARQUET_DATAPAGE_SIZE, pageSize.toString)
          .save(f.getCanonicalPath)

        val parquetDf = spark.read.parquet(f.getCanonicalPath)
        checkAnswer(parquetDf, spark.range(100).toDF("id"))
    }
  }

  test("test write parquet with block size, block rows and page size exceeding INT_MAX") {
    val largeBlockSize = 3L * 1024 * 1024 * 1024 // 3GB
    val largeBlockRows = 3L * 1000 * 1000 * 1000 // 3 billion
    val largePageSize = 3L * 1024 * 1024 * 1024 // 3GB

    withTempPath {
      f =>
        spark
          .range(100)
          .toDF("id")
          .write
          .format("parquet")
          .option(GlutenConfig.PARQUET_BLOCK_SIZE, largeBlockSize.toString)
          .option(GlutenConfig.PARQUET_BLOCK_ROWS, largeBlockRows.toString)
          .option(GlutenConfig.PARQUET_DATAPAGE_SIZE, largePageSize.toString)
          .save(f.getCanonicalPath)

        val parquetDf = spark.read.parquet(f.getCanonicalPath)
        checkAnswer(parquetDf, spark.range(100).toDF("id"))
    }
  }

  test("test write parquet with page index enabled/disabled/default") {
    Seq(Some(true), Some(false), None).foreach {
      enablePageIndex =>
        withTempPath {
          f =>
            val writer = spark
              .range(0, 100000, 1, 1)
              .selectExpr("id", "cast(id % 100 as int) as v")
              .write
              .format("parquet")
              .option(GlutenConfig.PARQUET_DATAPAGE_SIZE, (4 * 1024).toString)
            enablePageIndex.foreach(
              v => writer.option(GlutenConfig.PARQUET_ENABLE_PAGE_INDEX, v.toString))
            writer.save(f.getCanonicalPath)

            val expectPageIndex = enablePageIndex.getOrElse(true)
            val parquetFiles = f.list((_, name) => name.contains("parquet"))
            assert(parquetFiles.nonEmpty)
            val indexRefs = parquetFiles.flatMap {
              file =>
                val path = new Path(f.getCanonicalPath, file)
                val in = HadoopInputFile.fromPath(path, spark.sessionState.newHadoopConf())
                Utils.tryWithResource(ParquetFileReader.open(in)) {
                  reader =>
                    reader.getFooter.getBlocks.asScala.flatMap {
                      block =>
                        block.getColumns.asScala.map {
                          col =>
                            (
                              col.getColumnIndexReference != null,
                              col.getOffsetIndexReference != null)
                        }
                    }
                }
            }
            val hasColumnIndex = indexRefs.exists(_._1)
            val hasOffsetIndex = indexRefs.exists(_._2)
            assert(
              hasColumnIndex == expectPageIndex,
              s"expected column index present=$expectPageIndex but found $hasColumnIndex")
            assert(
              hasOffsetIndex == expectPageIndex,
              s"expected offset index present=$expectPageIndex but found $hasOffsetIndex")

            checkAnswer(
              spark.read.parquet(f.getCanonicalPath),
              spark.range(0, 100000, 1, 1).selectExpr("id", "cast(id % 100 as int) as v"))
        }
    }
  }
}

class VeloxParquetWriteHadoopConfSuite extends VeloxWholeStageTransformerSuite with WriteUtils {

  override protected val resourcePath: String = ""
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(GlutenConfig.NATIVE_WRITER_ENABLED.key, "true")
      .set(s"spark.hadoop.parquet.enable.dictionary", "false")
      .set("spark.hadoop.parquet.compression", "gzip")
  }

  private val dictionaryEncodingNames = Set("PLAIN_DICTIONARY", "RLE_DICTIONARY")

  private def parquetColumnChunks(dir: File): Seq[ColumnChunkMetaData] = {
    val parquetFiles = dir.list((_, name) => name.contains("parquet"))
    assert(parquetFiles.nonEmpty)
    parquetFiles.toSeq.flatMap {
      file =>
        val path = new Path(dir.getAbsolutePath, file)
        val in = HadoopInputFile.fromPath(path, spark.sessionState.newHadoopConf())
        Utils.tryWithResource(ParquetFileReader.open(in)) {
          reader => reader.getFooter.getBlocks.asScala.flatMap(_.getColumns.asScala)
        }
    }
  }

  private def parquetColumnEncodings(dir: File): Seq[Set[String]] =
    parquetColumnChunks(dir).map(_.getEncodings.asScala.map(_.name()).toSet)

  test("native writer should respect parquet dictionary config from spark.hadoop config") {
    spark
      .range(0, 20000, 1, 1)
      .selectExpr("concat('gluten-parquet-dictionary-', CAST(id % 10 AS STRING)) AS payload")
      .createOrReplaceTempView("parquet_dictionary_source")

    withTempPath {
      hadoopConfDir =>
        checkNativeWrite(
          s"""
             |INSERT OVERWRITE DIRECTORY USING PARQUET
             |OPTIONS ('path' '${hadoopConfDir.getCanonicalPath}')
             |SELECT * FROM parquet_dictionary_source
             |""".stripMargin)
        val columnEncodings = parquetColumnEncodings(hadoopConfDir)
        assert(columnEncodings.nonEmpty)
        assert(!columnEncodings.exists(_.exists(dictionaryEncodingNames.contains)))
    }
  }

  test("native writer should prefer Spark SQL codec over spark.hadoop.parquet.compression") {
    withSQLConf(SQLConf.PARQUET_COMPRESSION.key -> "zstd") {
      withTempPath {
        dir =>
          checkNativeWrite(
            s"INSERT OVERWRITE DIRECTORY '${dir.getCanonicalPath}' USING PARQUET SELECT 1 AS id")
          assert(parquetColumnChunks(dir).map(_.getCodec).toSet == Set(CompressionCodecName.ZSTD))
      }
    }
  }
}
