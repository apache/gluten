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
package org.apache.gluten.utils

import org.apache.gluten.config.{GlutenConfig, VeloxConfig}

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.execution.datasources.parquet.{ParquetOptions, ParquetUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.example.data.simple.SimpleGroup
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{LogicalTypeAnnotation, MessageType, PrimitiveType, Type, Types}
import org.junit.Assert._

import java.sql.{Date, Timestamp}
import java.util.Collections

/**
 * Tests for Parquet LEGACY datetime/INT96 rebase metadata detection in [[ParquetMetadataUtils]].
 */
class ParquetLegacyRebaseMetadataSuite extends SharedSparkSession {

  override def sparkConf: SparkConf = {
    super.sparkConf
      .set(GlutenConfig.PARQUET_UNEXPECTED_METADATA_FALLBACK_ENABLED.key, "true")
  }

  private def validate(path: String, dataSchema: StructType): Option[String] = {
    val parquetOptions = new ParquetOptions(CaseInsensitiveMap(Map()), SQLConf.get)
    ParquetMetadataUtils
      .validateMetadata(Seq(path), new Configuration(), parquetOptions, 10, dataSchema)
  }

  private val dateFileSchema: MessageType = Types
    .buildMessage()
    .addField(
      Types
        .primitive(PrimitiveType.PrimitiveTypeName.INT32, Type.Repetition.REQUIRED)
        .as(LogicalTypeAnnotation.dateType())
        .named("d"))
    .named("DateSchema")

  private val unannotatedInt32FileSchema: MessageType = Types
    .buildMessage()
    .addField(
      Types
        .primitive(PrimitiveType.PrimitiveTypeName.INT32, Type.Repetition.REQUIRED)
        .named("d"))
    .named("UnannotatedInt32Schema")

  private val int64TimestampFileSchema: MessageType = Types
    .buildMessage()
    .addField(
      Types
        .primitive(PrimitiveType.PrimitiveTypeName.INT64, Type.Repetition.REQUIRED)
        .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
        .named("ts"))
    .named("Int64TimestampSchema")

  private val int96TimestampFileSchema: MessageType = Types
    .buildMessage()
    .addField(
      Types
        .primitive(PrimitiveType.PrimitiveTypeName.INT96, Type.Repetition.REQUIRED)
        .named("ts"))
    .named("Int96TimestampSchema")

  private val mixedInt96AndNtzFileSchema: MessageType = Types
    .buildMessage()
    .addField(
      Types
        .primitive(PrimitiveType.PrimitiveTypeName.INT96, Type.Repetition.REQUIRED)
        .named("ts_int96"))
    .addField(
      Types
        .primitive(PrimitiveType.PrimitiveTypeName.INT64, Type.Repetition.REQUIRED)
        .as(LogicalTypeAnnotation.timestampType(false, LogicalTypeAnnotation.TimeUnit.MICROS))
        .named("ts_ntz"))
    .named("MixedTimestampSchema")

  private val fieldIdDateFileSchema: MessageType = Types
    .buildMessage()
    .addField(
      Types
        .primitive(PrimitiveType.PrimitiveTypeName.INT32, Type.Repetition.REQUIRED)
        .as(LogicalTypeAnnotation.dateType())
        .id(7)
        .named("old_d"))
    .named("FieldIdDateSchema")

  private val legacyTwoLevelListDateFileSchema: MessageType = Types
    .buildMessage()
    .addField(
      Types
        .optionalGroup()
        .as(LogicalTypeAnnotation.listType())
        .addField(
          Types
            .primitive(PrimitiveType.PrimitiveTypeName.INT32, Type.Repetition.REPEATED)
            .as(LogicalTypeAnnotation.dateType())
            .named("array"))
        .named("dates"))
    .named("LegacyListDateSchema")

  private def writeRawParquet(
      path: String,
      schema: MessageType,
      populate: SimpleGroup => Unit,
      extraMetaData: java.util.Map[String, String] = Collections.emptyMap()): Unit = {
    val writer = ExampleParquetWriter
      .builder(new Path(path))
      .withConf(new Configuration())
      .withType(schema)
      .withExtraMetaData(extraMetaData)
      .withWriteMode(org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE)
      .build()
    try {
      val group = new SimpleGroup(schema)
      populate(group)
      writer.write(group)
    } finally {
      writer.close()
    }
  }

  private def writeRawDateParquet(
      path: String,
      extraMetaData: java.util.Map[String, String] = Collections.emptyMap()): Unit = {
    writeRawParquet(path, dateFileSchema, _.add("d", 100), extraMetaData)
  }

  private def writeRawInt64TimestampParquet(
      path: String,
      extraMetaData: java.util.Map[String, String] = Collections.emptyMap()): Unit = {
    writeRawParquet(path, int64TimestampFileSchema, _.add("ts", 1000L), extraMetaData)
  }

  private def writeRawInt96TimestampParquet(
      path: String,
      extraMetaData: java.util.Map[String, String] = Collections.emptyMap()): Unit = {
    writeRawParquet(
      path,
      int96TimestampFileSchema,
      _.add("ts", Binary.fromConstantByteArray(new Array[Byte](12))),
      extraMetaData)
  }

  test("LEGACY-written parquet without Date/Timestamp columns does not fall back") {
    withSQLConf(
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY",
      SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
      withTempDir {
        dir =>
          val path = s"${dir.getAbsolutePath}/no_date_or_timestamp"
          spark.range(10).toDF("id").write.parquet(path)
          val schema = StructType(Seq(StructField("id", LongType)))
          assertTrue(
            "A table without Date/Timestamp columns must not fall back",
            validate(path, schema).isEmpty)
      }
    }
  }

  test("native TimestampNTZ parquet does not fall back, but DATE widened to TimestampNTZ does") {
    withSQLConf(
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY",
      SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
      withTempDir {
        dir =>
          import testImplicits._
          val ntzPath = s"${dir.getAbsolutePath}/timestamp_ntz_only"
          spark.sql("SELECT TIMESTAMP_NTZ '2020-01-01 00:00:00' AS ts").write.parquet(ntzPath)
          val ntzSchema = StructType(Seq(StructField("ts", TimestampNTZType)))
          assertTrue(
            "Native TimestampNTZ parquet has no calendar/timezone rebase and must not fall back",
            validate(ntzPath, ntzSchema).isEmpty)

          val widenedDatePath = s"${dir.getAbsolutePath}/date_widened_to_ntz"
          Seq(Date.valueOf("2020-01-01")).toDF("d").write.parquet(widenedDatePath)
          val widenedSchema = StructType(Seq(StructField("d", TimestampNTZType)))
          assertTrue(
            "Parquet DATE column widened to TimestampNTZType still requires DATE rebase",
            validate(widenedDatePath, widenedSchema).isDefined)
      }
    }
  }

  test("LEGACY-written parquet with top-level or nested Date/Timestamp columns falls back") {
    withSQLConf(
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY",
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
      withTempDir {
        dir =>
          import testImplicits._
          val d = Date.valueOf("2020-01-01")
          val ts = Timestamp.valueOf("2020-01-01 00:00:00")

          val cases = Seq(
            ("top_date", Seq(d).toDF("d")),
            ("nested_struct", Seq(Tuple1(Tuple1(d))).toDF("s")),
            ("nested_array", Seq(Seq(d)).toDF("a")),
            ("nested_map", Seq(Map("k" -> ts)).toDF("m"))
          )
          cases.foreach {
            case (name, df) =>
              val path = s"${dir.getAbsolutePath}/$name"
              df.write.parquet(path)
              assertTrue(
                s"LEGACY-written parquet for $name (${df.schema}) must fall back",
                validate(path, df.schema).isDefined)
          }
      }
    }
  }

  test("INT64 vs INT96 timestamp rebase checks are isolated to matching physical types") {
    withTempDir {
      dir =>
        import testImplicits._
        val ts = Timestamp.valueOf("2020-01-01 00:00:00")
        val tsSchema = StructType(Seq(StructField("ts", TimestampType)))
        val dateSchema = StructType(Seq(StructField("d", DateType)))

        // INT64 timestamp written with datetime=CORRECTED, int96=LEGACY: must NOT fall back.
        val int64CorrectedPath = s"${dir.getAbsolutePath}/int64_dt_corrected_int96_legacy"
        withSQLConf(
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS",
          SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY"
        ) {
          Seq(ts).toDF("ts").write.parquet(int64CorrectedPath)
        }
        assertTrue(
          "INT64 timestamp file must not fall back when only INT96 rebase mode is LEGACY",
          validate(int64CorrectedPath, tsSchema).isEmpty)

        // INT64 timestamp written with datetime=LEGACY, int96=CORRECTED: MUST fall back.
        val int64LegacyPath = s"${dir.getAbsolutePath}/int64_dt_legacy_int96_corrected"
        withSQLConf(
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS",
          SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "CORRECTED"
        ) {
          Seq(ts).toDF("ts").write.parquet(int64LegacyPath)
        }
        assertTrue(
          "INT64 timestamp file must fall back when datetime rebase mode is LEGACY",
          validate(int64LegacyPath, tsSchema).isDefined)

        // INT96 timestamp written with datetime=LEGACY, int96=CORRECTED: must NOT fall back.
        val int96CorrectedPath = s"${dir.getAbsolutePath}/int96_dt_legacy_int96_corrected"
        withSQLConf(
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96",
          SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "CORRECTED"
        ) {
          Seq(ts).toDF("ts").write.parquet(int96CorrectedPath)
        }
        assertTrue(
          "INT96 timestamp file must not fall back when only datetime rebase mode is LEGACY",
          validate(int96CorrectedPath, tsSchema).isEmpty)

        // INT96 timestamp written with datetime=CORRECTED, int96=LEGACY: MUST fall back.
        val int96LegacyPath = s"${dir.getAbsolutePath}/int96_dt_corrected_int96_legacy"
        withSQLConf(
          SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96",
          SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "LEGACY"
        ) {
          Seq(ts).toDF("ts").write.parquet(int96LegacyPath)
        }
        assertTrue(
          "INT96 timestamp file must fall back when INT96 rebase mode is LEGACY",
          validate(int96LegacyPath, tsSchema).isDefined)
        assertTrue(
          "DateType-only schema must not fall back for INT96 LEGACY file",
          validate(int96LegacyPath, dateSchema).isEmpty)
    }
  }

  test("unannotated INT32 column read as DateType falls back under LEGACY mode") {
    withTempDir {
      dir =>
        val path = s"${dir.getAbsolutePath}/unannotated_int32.parquet"
        writeRawParquet(path, unannotatedInt32FileSchema, _.add("d", 100))

        withSQLConf(
          SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "LEGACY",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "CORRECTED") {
          assertTrue(
            "Unannotated INT32 column read as DateType must fall back under LEGACY mode",
            validate(path, StructType(Seq(StructField("d", DateType)))).isDefined)
          assertTrue(
            "Unannotated INT32 column read as IntegerType must not fall back",
            validate(path, StructType(Seq(StructField("d", IntegerType)))).isEmpty)
          assertTrue(
            "Unannotated INT32 read as TimestampNTZType must not trigger DATE widening check",
            validate(path, StructType(Seq(StructField("d", TimestampNTZType)))).isEmpty
          )
          assertTrue(
            "Missing DateType column must not cross-match an unrelated INT32 column",
            validate(
              path,
              StructType(Seq(StructField("d", IntegerType), StructField("other_d", DateType))))
              .isEmpty
          )
        }
    }
  }

  test("mixed INT96 TimestampType and INT64 TimestampNTZType columns do not cross-pair") {
    withTempDir {
      dir =>
        val path = s"${dir.getAbsolutePath}/mixed_int96_and_ntz.parquet"
        writeRawParquet(
          path,
          mixedInt96AndNtzFileSchema,
          group => {
            group.add("ts_int96", Binary.fromConstantByteArray(new Array[Byte](12)))
            group.add("ts_ntz", 1000L)
          })

        val mixedSchema = StructType(
          Seq(StructField("ts_int96", TimestampType), StructField("ts_ntz", TimestampNTZType)))

        withSQLConf(
          SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "LEGACY",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "CORRECTED") {
          assertTrue(
            "INT96 TimestampType (CORRECTED) + INT64 TimestampNTZType must not fall back",
            validate(path, mixedSchema).isEmpty)
        }

        withSQLConf(
          SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "CORRECTED",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "LEGACY") {
          assertTrue(
            "INT96 TimestampType must fall back when INT96 read mode is LEGACY",
            validate(path, mixedSchema).isDefined)
        }
    }
  }

  test(
    "column matching supports case-insensitivity, field IDs, positional mode, and 2-level lists") {
    withTempDir {
      dir =>
        val datePath = s"${dir.getAbsolutePath}/case_date.parquet"
        writeRawDateParquet(datePath)

        val fieldIdPath = s"${dir.getAbsolutePath}/field_id_date.parquet"
        writeRawParquet(fieldIdPath, fieldIdDateFileSchema, _.add("old_d", 100))

        val legacyListPath = s"${dir.getAbsolutePath}/legacy_list_date.parquet"
        writeRawParquet(
          legacyListPath,
          legacyTwoLevelListDateFileSchema,
          _.addGroup("dates").add("array", 100))

        withSQLConf(
          SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "LEGACY",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "CORRECTED") {
          // Case-insensitive match
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
            assertTrue(validate(datePath, StructType(Seq(StructField("D", DateType)))).isDefined)
          }
          withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
            assertTrue(validate(datePath, StructType(Seq(StructField("D", DateType)))).isEmpty)
          }

          // Parquet field ID match
          val fieldIdMeta = new MetadataBuilder()
            .putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 7L)
            .build()
          val renamedFieldIdSchema =
            StructType(Seq(StructField("renamed_d", DateType, metadata = fieldIdMeta)))
          withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true") {
            assertTrue(validate(fieldIdPath, renamedFieldIdSchema).isDefined)
          }
          withSQLConf(SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "false") {
            assertTrue(validate(fieldIdPath, renamedFieldIdSchema).isEmpty)
          }

          // Positional matching when parquetUseColumnNames=false
          withSQLConf(VeloxConfig.PARQUET_USE_COLUMN_NAMES.key -> "false") {
            assertTrue(
              validate(datePath, StructType(Seq(StructField("renamed_d", DateType)))).isDefined)
            // Delta name column mapping forces name-based matching even when
            // parquetUseColumnNames=false.
            val deltaPhysicalMeta = new MetadataBuilder()
              .putString("delta.columnMapping.physicalName", "d")
              .build()
            val reorderedDeltaSchema = StructType(
              Seq(
                StructField("extra_col", IntegerType),
                StructField("d", DateType, metadata = deltaPhysicalMeta)))
            assertTrue(validate(datePath, reorderedDeltaSchema).isDefined)
          }

          // Legacy 2-level Parquet LIST of DATE
          val listSchema = StructType(Seq(StructField("dates", ArrayType(DateType))))
          assertTrue(validate(legacyListPath, listSchema).isDefined)
        }
    }
  }

  test("CORRECTED-written parquet with Date/Timestamp columns does not fall back") {
    withSQLConf(
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED",
      SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key -> "CORRECTED") {
      withTempDir {
        dir =>
          val path = s"${dir.getAbsolutePath}/corrected_with_date"
          import testImplicits._
          Seq((Date.valueOf("2020-01-01"), Timestamp.valueOf("2020-01-01 00:00:00")))
            .toDF("d", "ts")
            .write
            .parquet(path)
          val schema = StructType(Seq(StructField("d", DateType), StructField("ts", TimestampType)))
          assertTrue(validate(path, schema).isEmpty)
      }
    }
  }

  test("untagged parquet (e.g. Hive / Spark 2.4) falls back when read mode is LEGACY") {
    withTempDir {
      dir =>
        val datePath = s"${dir.getAbsolutePath}/untagged_date.parquet"
        val int64TsPath = s"${dir.getAbsolutePath}/untagged_int64_ts.parquet"
        val int96TsPath = s"${dir.getAbsolutePath}/untagged_int96_ts.parquet"
        writeRawDateParquet(datePath)
        writeRawInt64TimestampParquet(int64TsPath)
        writeRawInt96TimestampParquet(int96TsPath)

        val dateSchema = StructType(Seq(StructField("d", DateType)))
        val ntzSchema = StructType(Seq(StructField("d", TimestampNTZType)))
        val tsSchema = StructType(Seq(StructField("ts", TimestampType)))
        val intSchema = StructType(Seq(StructField("id", IntegerType)))

        withSQLConf(
          SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "LEGACY",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "CORRECTED") {
          assertTrue(validate(datePath, dateSchema).isDefined)
          assertTrue(validate(datePath, ntzSchema).isDefined)
          assertTrue(validate(int64TsPath, tsSchema).isDefined)
          assertTrue(validate(int96TsPath, tsSchema).isEmpty)
          assertTrue(validate(datePath, intSchema).isEmpty)
        }

        withSQLConf(
          SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "CORRECTED",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "LEGACY") {
          assertTrue(validate(int96TsPath, tsSchema).isDefined)
          assertTrue(validate(int64TsPath, tsSchema).isEmpty)
          assertTrue(validate(datePath, dateSchema).isEmpty)
        }

        withSQLConf(
          SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "CORRECTED",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "CORRECTED") {
          assertTrue(validate(datePath, dateSchema).isEmpty)
          assertTrue(validate(int64TsPath, tsSchema).isEmpty)
          assertTrue(validate(int96TsPath, tsSchema).isEmpty)
        }
    }
  }

  test("Spark 2.4 and 3.0 tagged parquet without timezone resolves rebase mode by version") {
    withTempDir {
      dir =>
        val sparkVersionKey = "org.apache.spark.version"
        val spark24Meta = Collections.singletonMap(sparkVersionKey, "2.4.8")
        val spark30Meta = Collections.singletonMap(sparkVersionKey, "3.0.3")

        val s24Date = s"${dir.getAbsolutePath}/spark24_date.parquet"
        val s24Int64 = s"${dir.getAbsolutePath}/spark24_int64.parquet"
        val s24Int96 = s"${dir.getAbsolutePath}/spark24_int96.parquet"
        writeRawDateParquet(s24Date, spark24Meta)
        writeRawInt64TimestampParquet(s24Int64, spark24Meta)
        writeRawInt96TimestampParquet(s24Int96, spark24Meta)

        val s30Date = s"${dir.getAbsolutePath}/spark30_date.parquet"
        val s30Int64 = s"${dir.getAbsolutePath}/spark30_int64.parquet"
        val s30Int96 = s"${dir.getAbsolutePath}/spark30_int96.parquet"
        writeRawDateParquet(s30Date, spark30Meta)
        writeRawInt64TimestampParquet(s30Int64, spark30Meta)
        writeRawInt96TimestampParquet(s30Int96, spark30Meta)

        val dateSchema = StructType(Seq(StructField("d", DateType)))
        val tsSchema = StructType(Seq(StructField("ts", TimestampType)))

        withSQLConf(
          SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "CORRECTED",
          SQLConf.PARQUET_INT96_REBASE_MODE_IN_READ.key -> "CORRECTED") {
          assertTrue(validate(s24Date, dateSchema).isDefined)
          assertTrue(validate(s24Int64, tsSchema).isDefined)
          assertTrue(validate(s24Int96, tsSchema).isDefined)

          assertTrue(validate(s30Date, dateSchema).isEmpty)
          assertTrue(validate(s30Int64, tsSchema).isEmpty)
          assertTrue(validate(s30Int96, tsSchema).isDefined)
        }
    }
  }
}
