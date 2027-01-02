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
package org.apache.spark.sql.execution.datasources.velox

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.ParquetOutputTimestampType
import org.apache.spark.sql.types.{StructType, TimestampNTZType, TimestampType}
import org.apache.spark.util.SparkVersionUtil

import org.apache.parquet.Version

import scala.collection.JavaConverters.mapAsJavaMapConverter
import scala.collection.mutable

class VeloxParquetWriterInjects extends VeloxFormatWriterInjects {
  override def nativeConf(
      options: Map[String, String],
      compressionCodec: String): java.util.Map[String, String] = {
    // pass options to native so that velox can take user-specified conf to write parquet,
    // i.e., compression, block size, block rows.
    val sparkOptions = new mutable.HashMap[String, String]()
    sparkOptions.put(SQLConf.PARQUET_COMPRESSION.key, compressionCodec)
    sparkOptions.put(
      SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key,
      VeloxParquetWriterInjects.writeConf(
        options.get,
        SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key,
        SQLConf.get.writeLegacyParquetFormat.toString)
    )
    sparkOptions.put(
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key,
      VeloxParquetWriterInjects.outputTimestampType(options.get))
    // Readers that convert INT96 timestamps unless the file was written by parquet-mr, as Spark's
    // spark.sql.parquet.int96TimestampConversion and Hive do, read the files as vanilla's.
    sparkOptions.put(VeloxParquetWriterInjects.PARQUET_CREATED_BY, Version.FULL_VERSION)
    val blockSize = options.getOrElse(
      GlutenConfig.PARQUET_BLOCK_SIZE,
      GlutenConfig.get.columnarParquetWriteBlockSize.toString)
    sparkOptions.put(GlutenConfig.PARQUET_BLOCK_SIZE, blockSize)
    val blockRows = options.getOrElse(
      GlutenConfig.PARQUET_BLOCK_ROWS,
      GlutenConfig.get.columnarParquetWriteBlockRows.toString)
    sparkOptions.put(GlutenConfig.PARQUET_BLOCK_ROWS, blockRows)
    sparkOptions.put(
      SQLConf.SESSION_LOCAL_TIMEZONE.key,
      options.getOrElse(
        SQLConf.SESSION_LOCAL_TIMEZONE.key,
        SQLConf.SESSION_LOCAL_TIMEZONE.defaultValueString))
    options
      .get(GlutenConfig.PARQUET_GZIP_WINDOW_SIZE)
      .foreach(sparkOptions.put(GlutenConfig.PARQUET_GZIP_WINDOW_SIZE, _))

    Seq(
      GlutenConfig.PARQUET_ZSTD_COMPRESSION_LEVEL,
      GlutenConfig.PARQUET_DATAPAGE_SIZE,
      GlutenConfig.PARQUET_ENABLE_DICTIONARY,
      GlutenConfig.PARQUET_ENABLE_PAGE_INDEX,
      GlutenConfig.PARQUET_WRITER_VERSION
    ).foreach(key => options.get(key).foreach(sparkOptions.put(key, _)))
    sparkOptions.asJava
  }

  override val formatName: String = "parquet"
}

object VeloxParquetWriterInjects {
  private val timestampMicros = ParquetOutputTimestampType.TIMESTAMP_MICROS.toString

  /** The created_by of the files that the Velox writer writes, as parquet-mr writes it. */
  val PARQUET_CREATED_BY = "parquet.created.by"

  /** Hive SerDe writes ignore spark.sql.parquet.outputTimestampType and write INT96. */
  val hiveSerDeOutputTimestampType: String = ParquetOutputTimestampType.INT96.toString

  /**
   * As in Spark's ParquetUtils.prepareWrite: since Spark 4.2 (SPARK-56414), a value in the write's
   * options or Hadoop configuration takes precedence over the session config; before, the session
   * config always wins.
   */
  def writeConf(lookup: String => Option[String], key: String, sessionValue: String): String =
    if (SparkVersionUtil.gteSpark42) lookup(key).getOrElse(sessionValue) else sessionValue

  /** The spark.sql.parquet.outputTimestampType of a Parquet data source write. */
  def outputTimestampType(lookup: String => Option[String]): String =
    writeConf(
      lookup,
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key,
      SQLConf.get.parquetOutputTimestampType.toString)

  /**
   * The encoding the Velox writer uses for the timestamps of `dataSchema`, or the timestamps it
   * cannot write as Spark does. Spark writes TIMESTAMP columns as `outputTimestampType` and
   * TIMESTAMP_NTZ columns always as INT64 microseconds. The Velox writer uses one encoding for all
   * timestamp columns of a file, so it writes microseconds when there is no TIMESTAMP column, and
   * cannot write both column types unless `outputTimestampType` is TIMESTAMP_MICROS. It doesn't
   * rebase INT96 timestamps to the hybrid calendar either.
   */
  def nativeOutputTimestampType(
      outputTimestampType: String,
      dataSchema: StructType,
      int96RebaseMode: String = SQLConf.get
        .getConf(SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE)
        .toString): Either[String, String] = {
    if (!dataSchema.existsRecursively(_ == TimestampType)) {
      Right(timestampMicros)
    } else if (
      !outputTimestampType.equalsIgnoreCase(timestampMicros) &&
      dataSchema.existsRecursively(_ == TimestampNTZType)
    ) {
      Left(s"TIMESTAMP ($outputTimestampType) and TIMESTAMP_NTZ columns in one file")
    } else if (
      outputTimestampType.equalsIgnoreCase(ParquetOutputTimestampType.INT96.toString) &&
      int96RebaseMode.equalsIgnoreCase("LEGACY")
    ) {
      Left(s"INT96 timestamps with ${SQLConf.PARQUET_INT96_REBASE_MODE_IN_WRITE.key}=LEGACY")
    } else {
      Right(outputTimestampType)
    }
  }

  /**
   * Sets the timestamp encoding in the `nativeConf` of a write of `dataSchema`. Throws if the Velox
   * writer cannot write the timestamps as Spark does; such writes must fall back before this.
   */
  def withNativeOutputTimestampType(
      nativeConf: java.util.Map[String, String],
      outputTimestampType: String,
      dataSchema: StructType): java.util.Map[String, String] = {
    val conf = new java.util.HashMap[String, String](nativeConf)
    conf.put(
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key,
      nativeOutputTimestampType(outputTimestampType, dataSchema).fold(
        reason =>
          throw new IllegalStateException(
            s"Native Parquet write doesn't support $reason; the write should have fallen back"),
        identity)
    )
    conf
  }
}
