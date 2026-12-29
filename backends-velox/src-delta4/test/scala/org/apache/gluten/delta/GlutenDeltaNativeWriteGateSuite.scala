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
package org.apache.gluten.delta

import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.delta.GlutenDeltaNativeWriteGate
import org.apache.spark.sql.delta.actions.Metadata
import org.apache.spark.sql.delta.shims.VariantShreddingShims
import org.apache.spark.sql.delta.util.TableParquetVersionOption
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

import org.apache.hadoop.fs.Path

class GlutenDeltaNativeWriteGateSuite extends SharedSparkSession {

  private val plainSchema = new StructType().add("id", LongType).add("s", StringType)
  private val partitionColumn = AttributeReference("part", IntegerType)()

  /** The options Delta 4.4's writeFiles passes for a table with these properties. */
  private def deltaOptions(
      writePartitionColumns: Boolean = true,
      tableProperties: Map[String, String] = Map.empty,
      writerOptions: Map[String, String] = Map.empty): Map[String, String] = {
    val filtered = writerOptions + ("writePartitionColumns" -> writePartitionColumns.toString)
    filtered ++
      VariantShreddingShims.getVariantInferShreddingSchemaOptions(false) ++
      TableParquetVersionOption.getWriterOptions(spark, filtered, tableProperties)
  }

  /** As writeFiles calls the gate: the job conf holds the session conf and table properties. */
  private def unsupported(
      options: Map[String, String] = deltaOptions(),
      schema: StructType = plainSchema,
      partitioned: Boolean = false,
      configuration: Map[String, String] = Map.empty,
      partitionColumns: Seq[AttributeReference] = Seq(partitionColumn)): Option[String] =
    GlutenDeltaNativeWriteGate.unsupportedWrite(
      spark.sessionState.conf,
      spark.sessionState.newHadoopConfWithOptions(configuration),
      options,
      schema,
      if (partitioned) partitionColumns else Seq.empty,
      Metadata(configuration = configuration)
    )

  test("Delta's default options for a plain table are written natively") {
    assert(unsupported().isEmpty)
    for (codec <- Seq("uncompressed", "snappy", "gzip", "lz4", "zstd")) {
      assert(unsupported(deltaOptions(writerOptions = Map("compression" -> codec))).isEmpty, codec)
    }
  }

  test("codecs the Velox writer does not map fall back, from the option or the session") {
    assert(unsupported(deltaOptions(writerOptions = Map("compression" -> "lz4_raw"))).isDefined)
    assert(unsupported(deltaOptions(writerOptions = Map("compression" -> "brotli"))).isDefined)
    withSQLConf(SQLConf.PARQUET_COMPRESSION.key -> "lz4_raw") {
      assert(unsupported().isDefined)
    }
  }

  test("maxRecordsPerFile falls back for unpartitioned writes, from the option or the session") {
    val limited = deltaOptions(writerOptions = Map("maxRecordsPerFile" -> "10"))
    assert(unsupported(limited).isDefined)
    withSQLConf(SQLConf.MAX_RECORDS_PER_FILE.key -> "10") {
      assert(unsupported().isDefined)
    }
    // The partitioned native writer splits batches by the limit.
    val partitionedLimited = deltaOptions(
      writePartitionColumns = false,
      writerOptions = Map("maxRecordsPerFile" -> "10"))
    assert(unsupported(partitionedLimited, partitioned = true).isEmpty)
  }

  test("partition columns can be written to data files, without concurrent output writers") {
    for (materialize <- Seq(false, true)) {
      val options = deltaOptions(writePartitionColumns = materialize)
      val schema = plainSchema.add(partitionColumn.name, IntegerType)
      assert(unsupported(options, schema, partitioned = true).isEmpty)
      withSQLConf(SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "2") {
        assert(unsupported(options, schema, partitioned = true).isDefined)
      }
    }
  }

  test("unsupported partition key types fall back with or without materialization") {
    for (dataType <- Seq(FloatType, DoubleType); materialize <- Seq(false, true)) {
      val column = AttributeReference("part", dataType)()
      val reason = unsupported(
        deltaOptions(writePartitionColumns = materialize),
        plainSchema.add(column.name, dataType),
        partitioned = true,
        partitionColumns = Seq(column))
      assert(reason.contains(
        s"${dataType.sql} partition columns are not supported by the native Delta writer"))
    }
  }

  test("timestamp encoding checks only apply to partition keys stored in the file") {
    val part = AttributeReference("part", TimestampType)()
    val schema = plainSchema.add(part.name, TimestampType)
    for ((encoding, mode) <- Seq(("INT96", "CORRECTED"), ("TIMESTAMP_MICROS", "LEGACY"))) {
      withSQLConf(
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> encoding,
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> mode) {
        for (materialize <- Seq(false, true)) {
          val reason = unsupported(
            deltaOptions(writePartitionColumns = materialize),
            schema,
            partitioned = true,
            partitionColumns = Seq(part))
          assert(reason.isDefined == materialize, s"$encoding, $mode, $materialize: $reason")
        }
      }
    }
  }

  test("timestamps fall back unless both the session and the option ask for microseconds") {
    val withTimestamp = plainSchema.add("ts", TimestampType)
    // Spark's default is INT96.
    assert(unsupported(schema = withTimestamp).isDefined)
    assert(
      unsupported(
        deltaOptions(writerOptions =
          Map(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS")),
        withTimestamp).isDefined)
    withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MICROS") {
      assert(unsupported(schema = withTimestamp).isEmpty)
      assert(unsupported(schema = new StructType().add("a", ArrayType(TimestampType))).isEmpty)
      assert(
        unsupported(
          deltaOptions(writerOptions = Map(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96")),
          withTimestamp).isDefined)
    }
    withSQLConf(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MILLIS") {
      assert(unsupported(schema = new StructType().add("a", ArrayType(TimestampType))).isDefined)
    }
  }

  test("a datetime rebase mode other than CORRECTED falls back for dates and timestamps") {
    withSQLConf(SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
      assert(unsupported(schema = plainSchema.add("d", DateType)).isDefined)
      assert(unsupported().isEmpty)
    }
  }

  test("date partition columns not written to the files do not require rebasing") {
    val schema = plainSchema.add(partitionColumn.name, DateType)
    val datePartition = AttributeReference(partitionColumn.name, DateType)()
    withSQLConf(SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "LEGACY") {
      assert(
        unsupported(
          deltaOptions(writePartitionColumns = false),
          schema,
          partitioned = true,
          partitionColumns = Seq(datePartition)).isEmpty)
      assert(unsupported(schema = schema).isDefined)
    }
  }

  test("a table property for the timestamp type falls back, as Spark 4.2 honors it") {
    val withTimestamp = plainSchema.add("ts", TimestampType)
    val key = SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key
    withSQLConf(key -> "TIMESTAMP_MICROS") {
      for (timestampType <- Seq("INT96", "TIMESTAMP_MILLIS")) {
        assert(
          unsupported(schema = withTimestamp, configuration = Map(key -> timestampType)).isDefined,
          timestampType)
      }
      // Hadoop's Configuration trims keys.
      assert(
        unsupported(schema = withTimestamp, configuration = Map(s" $key" -> "INT96")).isDefined)
      assert(
        unsupported(schema = withTimestamp, configuration = Map(key -> "TIMESTAMP_MICROS")).isEmpty)
      assert(unsupported(configuration = Map(key -> "INT96")).isEmpty)
    }
  }

  test("a job conf legacy Parquet layout that differs from the session conf falls back") {
    val key = SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key
    val withDecimal = plainSchema.add("d", DecimalType(9, 2))
    // Spark 4.2 writes the decimal as FIXED_LEN_BYTE_ARRAY, the Velox writer as INT32.
    assert(unsupported(schema = withDecimal, configuration = Map(key -> "true")).isDefined)
    assert(unsupported(schema = withDecimal, configuration = Map(key -> "false")).isEmpty)
    withSQLConf(key -> "true") {
      assert(unsupported(schema = withDecimal, configuration = Map(key -> "false")).isDefined)
      assert(unsupported(schema = withDecimal, configuration = Map(key -> "true")).isEmpty)
      assert(unsupported(schema = withDecimal).isEmpty)
    }
  }

  test("Parquet encryption falls back, from a table property or the session") {
    val factory = "parquet.crypto.factory.class"
    for (key <- Seq(factory, s" $factory ")) {
      val reason = unsupported(configuration = Map(key -> "secret-value"))
      assert(reason.exists(!_.contains("secret-value")), key)
    }
    withSQLConf(factory -> "org.example.CryptoFactory") {
      assert(unsupported().isDefined)
    }
    // parquet-mr writes plaintext unless a crypto factory is named.
    assert(unsupported(configuration = Map("parquet.encryption.footer.key" -> "k")).isEmpty)
  }

  test("a Parquet writer version other than v1 in the job conf falls back") {
    for (version <- Seq("v2", "PARQUET_2_0", "unknown")) {
      assert(
        unsupported(configuration = Map("parquet.writer.version" -> version)).isDefined,
        version)
    }
    for (version <- Seq("v1", "PARQUET_1_0")) {
      assert(unsupported(configuration = Map("parquet.writer.version" -> version)).isEmpty, version)
    }
  }

  test("Parquet tuning settings in the job conf are written natively") {
    val tuning = Map(
      "parquet.block.size" -> "1048576",
      "parquet.page.size" -> "65536",
      "parquet.enable.dictionary" -> "false",
      "parquet.bloom.filter.enabled" -> "true")
    assert(unsupported(schema = plainSchema.add("d", DecimalType(9, 2)), configuration = tuning)
      .isEmpty)
  }

  test("Parquet field IDs fall back, at any depth") {
    val fieldId = new MetadataBuilder().putLong("parquet.field.id", 5).build()
    assert(
      unsupported(schema = plainSchema.add("a", IntegerType, nullable = true, fieldId)).isDefined)
    assert(
      unsupported(schema =
        plainSchema.add("n", new StructType().add("a", IntegerType, nullable = true, fieldId)))
        .isDefined)
  }

  test("the legacy Parquet layout falls back for arrays and maps") {
    withSQLConf(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key -> "true") {
      assert(unsupported(schema = plainSchema.add("a", ArrayType(IntegerType))).isDefined)
      assert(unsupported(schema = plainSchema.add("m", MapType(StringType, IntegerType))).isDefined)
      assert(unsupported().isEmpty)
    }
  }

  test("Parquet v2 falls back") {
    assert(
      unsupported(
        deltaOptions(tableProperties = Map("delta.parquet.format.version" -> "2.12.0"))).isDefined)
    assert(
      unsupported(deltaOptions(writerOptions = Map("parquet.writer.version" -> "v2"))).isDefined)
  }

  test("variant shredding and unknown options fall back") {
    assert(
      unsupported(
        deltaOptions() ++ VariantShreddingShims.getVariantInferShreddingSchemaOptions(true))
        .isDefined == VariantShreddingShims.getVariantInferShreddingSchemaOptions(true).nonEmpty)
    assert(unsupported(deltaOptions() + ("someNewDeltaOption" -> "x")).isDefined)
  }

  test("column mapping and Iceberg compatibility fall back") {
    for (mode <- Seq("name", "id")) {
      assert(unsupported(configuration = Map("delta.columnMapping.mode" -> mode)).isDefined, mode)
    }
    assert(
      unsupported(configuration =
        Map("delta.columnMapping.mode" -> "name", "delta.enableIcebergCompatV2" -> "true"))
        .isDefined)
  }

  test("VOID columns fall back, at any depth") {
    assert(GlutenDeltaNativeWriteGate.unsupportedSchema(plainSchema).isEmpty)
    for (
      dataType <- Seq(
        NullType,
        new StructType().add("v", NullType),
        ArrayType(NullType),
        MapType(StringType, NullType)
      )
    ) {
      val schema = plainSchema.add("c", dataType)
      assert(GlutenDeltaNativeWriteGate.unsupportedSchema(schema).isDefined, dataType)
      assert(unsupported(schema = schema).isDefined, dataType)
    }
  }

  test("filesystems the Velox writer does not open fall back") {
    val registered: String => Boolean = _ => true
    for (
      path <- Seq(
        "file:/tmp/t",
        "hdfs://nn:8020/t",
        "s3://b/t",
        "s3a://b/t",
        "oss://b/t",
        "gs://b/t",
        "abfss://c@a.dfs.core.windows.net/t")
    ) {
      assert(GlutenDeltaNativeWriteGate.unsupportedPath(new Path(path), registered).isEmpty, path)
    }
    for (
      path <- Seq(
        "viewfs://cluster/t",
        "wasbs://c@a.blob.core.windows.net/t",
        "s3n://b/t",
        "failing-fs:/tmp/t",
        "/tmp/t")
    ) {
      assert(GlutenDeltaNativeWriteGate.unsupportedPath(new Path(path), registered).isDefined, path)
    }
  }

  test("filesystems compiled out of the Velox build fall back") {
    val localOnly: String => Boolean = _.startsWith("file:")
    assert(GlutenDeltaNativeWriteGate.unsupportedPath(new Path("file:/tmp/t"), localOnly).isEmpty)
    for (
      path <- Seq("hdfs://nn:8020/t", "s3a://b/t", "gs://b/t", "abfss://c@a.dfs.core.windows.net/t")
    ) {
      assert(
        GlutenDeltaNativeWriteGate
          .unsupportedPath(new Path(path), localOnly)
          .exists(_.contains("not available in this build")),
        path)
    }
  }

  test("a filesystem probe that cannot run falls back and says so") {
    for (
      failure <- Seq[Throwable](
        new UnsatisfiedLinkError("allSupportedByRegisteredFileSystems"),
        new IllegalStateException("backend not initialized"))
    ) {
      val failing: String => Boolean = _ => throw failure
      for (path <- Seq("file:/tmp/t", "s3a://b/t")) {
        val reason = GlutenDeltaNativeWriteGate.unsupportedPath(new Path(path), failing)
        assert(
          reason.exists(_.contains("Could not check Velox filesystem registration")),
          s"$path: $reason")
        assert(reason.exists(_.contains(failure.getMessage)), s"$path: $reason")
        assert(!reason.exists(_.contains("not available in this build")), s"$path: $reason")
      }
    }
    // A scheme the Velox writer never opens is refused before the probe runs.
    val neverCalled: String => Boolean = _ => fail("The probe must not run")
    assert(
      GlutenDeltaNativeWriteGate
        .unsupportedPath(new Path("viewfs://cluster/t"), neverCalled)
        .exists(_.contains("are not written by the Velox writer")))
  }

  test("the default filesystem probe does not throw") {
    // This suite loads no Gluten plugin, so the native probe cannot run here. The gate must still
    // return a reason (or none, if another suite loaded the library) without throwing.
    GlutenDeltaNativeWriteGate.unsupportedPath(new Path("s3a://b/t"))
  }

  test("TIMESTAMP_NTZ is written natively at any depth, independently of LTZ encoding") {
    for (
      dataType <- Seq(
        TimestampNTZType,
        new StructType().add("t", TimestampNTZType),
        ArrayType(TimestampNTZType),
        MapType(TimestampNTZType, TimestampNTZType)
      );
      timestampType <- Seq("INT96", "TIMESTAMP_MILLIS", "TIMESTAMP_MICROS");
      rebaseMode <- Seq("LEGACY", "EXCEPTION", "CORRECTED")
    ) {
      val schema = plainSchema.add("c", dataType)
      withSQLConf(
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> timestampType,
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> rebaseMode) {
        assert(GlutenDeltaNativeWriteGate.unsupportedSchema(schema).isEmpty, dataType)
        assert(unsupported(schema = schema).isEmpty, dataType)
        val mixed = schema.add("ltz", TimestampType)
        assert(
          unsupported(schema = mixed).isEmpty ==
            (timestampType == "TIMESTAMP_MICROS" && rebaseMode == "CORRECTED"),
          s"$dataType, $timestampType, $rebaseMode")
      }
    }

  }

  test("TIMESTAMP_NTZ still falls back when native type validation rejects it") {
    withSQLConf(
      "spark.gluten.sql.columnar.backend.velox.enableTimestampNtzValidation" -> "true") {
      for (
        dataType <- Seq(
          TimestampNTZType,
          new StructType().add("t", TimestampNTZType),
          ArrayType(TimestampNTZType),
          MapType(TimestampNTZType, TimestampNTZType))
      ) {
        val schema = plainSchema.add("c", dataType)
        assert(GlutenDeltaNativeWriteGate.unsupportedSchema(schema).isDefined, dataType)
        assert(unsupported(schema = schema).isDefined, dataType)
      }
    }
  }
}
