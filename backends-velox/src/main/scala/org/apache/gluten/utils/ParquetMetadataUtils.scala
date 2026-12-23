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

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.datasources.DataSourceUtils
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFooterReaderShim, ParquetOptions}
import org.apache.spark.sql.types._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, LocatedFileStatus, Path}
import org.apache.parquet.crypto.ParquetCryptoRuntimeException
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.schema.LogicalTypeAnnotation.{DateLogicalTypeAnnotation, TimestampLogicalTypeAnnotation}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

object ParquetMetadataUtils extends Logging {

  private def containsDataType(dt: DataType, predicate: DataType => Boolean): Boolean = {
    if (predicate(dt)) {
      return true
    }
    dt match {
      case StructType(fields) => fields.exists(f => containsDataType(f.dataType, predicate))
      case ArrayType(elementType, _) => containsDataType(elementType, predicate)
      case MapType(keyType, valueType, _) =>
        containsDataType(keyType, predicate) || containsDataType(valueType, predicate)
      case udt: UserDefinedType[_] => containsDataType(udt.sqlType, predicate)
      case _ => false
    }
  }

  /**
   * Validates whether Parquet metadata is unsupported for the given paths.
   *
   *   - If there is at least one Parquet file with encryption enabled, fail the validation.
   *
   * @param rootPaths
   *   List of file paths to scan
   * @param hadoopConf
   *   Hadoop configuration
   * @param dataSchema
   *   Schema of the data being read, used to determine whether datetime/INT96 LEGACY rebase checks
   *   apply
   * @return
   *   [[Option[String]]] Empty if the Parquet metadata is supported. Fallback reason otherwise.
   */
  def validateMetadata(
      rootPaths: Seq[String],
      hadoopConf: Configuration,
      parquetOptions: ParquetOptions,
      fileLimit: Int,
      dataSchema: StructType
  ): Option[String] = {
    if (!GlutenConfig.get.parquetMetadataValidationEnabled) {
      None
    } else {
      val samplePercentage = GlutenConfig.get.parquetMetadataFallbackSamplePercentage
      val sampledPaths = sampleRootPaths(rootPaths, samplePercentage)

      logDebug(s"Parquet metadata validation: total rootPaths=${rootPaths.size}, " +
        s"sampled=${sampledPaths.size}, samplePercentage=$samplePercentage, " +
        s"fileLimit=$fileLimit")

      sampledPaths.foreach {
        rootPath =>
          val fs = new Path(rootPath).getFileSystem(hadoopConf)
          try {
            val maybeReason =
              checkForUnexpectedMetadataWithLimit(
                fs,
                new Path(rootPath),
                hadoopConf,
                parquetOptions,
                dataSchema,
                fileLimit = fileLimit)
            if (maybeReason.isDefined) {
              return maybeReason
            }
          } catch {
            case e: Exception =>
              logWarning("Catch exception when validating parquet file metadata", e)
          }
      }
      None
    }
  }

  /**
   * Samples root paths based on the given percentage. When the number of root paths is large,
   * sampling reduces the cost of metadata validation significantly.
   *
   * The sampling strategy selects paths at evenly spaced intervals to ensure good coverage across
   * different partitions.
   *
   * @param rootPaths
   *   All root paths to sample from
   * @param samplePercentage
   *   Percentage of paths to sample, in range (0, 1.0]
   * @return
   *   Sampled subset of root paths
   */
  private def sampleRootPaths(rootPaths: Seq[String], samplePercentage: Double): Seq[String] = {
    if (samplePercentage >= 1.0 || rootPaths.size <= 1) {
      return rootPaths
    }
    val sampleCount = math.max(1, math.ceil(rootPaths.size * samplePercentage).toInt)
    if (sampleCount >= rootPaths.size) {
      return rootPaths
    }
    // Use evenly spaced interval sampling for better coverage across partitions
    val step = rootPaths.size.toDouble / sampleCount
    (0 until sampleCount).map(i => rootPaths((i * step).toInt))
  }

  def validateCodec(footer: ParquetMetadata): Option[String] = {
    val blocks = footer.getBlocks
    if (blocks.isEmpty) {
      return None
    }
    val codec = blocks.get(0).getColumns.get(0).getCodec
    val unsupportedCodec = SparkShimLoader.getSparkShims.unsupportedCodec
    if (unsupportedCodec.contains(codec)) {
      return Some(s"Unsupported codec ${codec.name()}.")
    }
    None
  }

  /**
   * Check any Parquet file under the given path is with unexpected metadata using a recursive
   * iterator. Only the first `fileLimit` files are processed for efficiency.
   *
   * @param fs
   *   FileSystem to use
   * @param path
   *   Root path to check
   * @param conf
   *   Hadoop configuration
   * @param fileLimit
   *   Maximum number of files to inspect
   * @return
   *   (String, Int) if an unsupported metadata is detected,empty otherwise and the number of
   *   checked files
   */
  private def checkForUnexpectedMetadataWithLimit(
      fs: FileSystem,
      path: Path,
      conf: Configuration,
      parquetOptions: ParquetOptions,
      dataSchema: StructType,
      fileLimit: Int
  ): Option[String] = {
    val filesIterator = fs.listFiles(path, true)
    var checkedFileCount = 0
    while (filesIterator.hasNext && checkedFileCount < fileLimit) {
      val fileStatus = filesIterator.next()
      checkedFileCount += 1
      val metadataUnsupported = isUnsupportedMetadata(fileStatus, conf, parquetOptions, dataSchema)
      if (metadataUnsupported.isDefined) {
        return metadataUnsupported
      }
    }
    None
  }

  private def isUnsupportedMetadata(
      fileStatus: LocatedFileStatus,
      conf: Configuration,
      parquetOptions: ParquetOptions,
      dataSchema: StructType): Option[String] = {
    val footer =
      try {
        ParquetFooterReaderShim.readFooter(conf, fileStatus, ParquetMetadataConverter.NO_FILTER)
      } catch {
        case e: Exception if ExceptionUtils.hasCause(e, classOf[ParquetCryptoRuntimeException]) =>
          return Some("Encrypted Parquet footer detected.")
        case _: RuntimeException =>
          // Ignored as it's could be a "Not a Parquet file" exception.
          return None
      }
    val validationChecks = Seq(
      validateCodec(footer),
      isUnsupportedDatetimeRebase(footer, parquetOptions, dataSchema)
    )

    // Variant annotation check: Velox native reader does not check variant annotations,
    // so fallback to vanilla Spark when detected.
    if (SparkShimLoader.getSparkShims.shouldFallbackForParquetVariantAnnotation(footer)) {
      return Some("Variant annotation detected in Parquet file.")
    }

    for (check <- validationChecks) {
      if (check.isDefined) {
        return check
      }
    }

    // Previous Spark3.4 version uses toString to check if the data is encrypted,
    // so place the check to the end
    if (SparkShimLoader.getSparkShims.isParquetFileEncrypted(footer)) {
      return Some("Encrypted Parquet file detected.")
    }
    None
  }

  /**
   * Checks whether this Parquet file requires a LEGACY datetime/INT96 rebase that Velox does not
   * support, gated on `dataSchema` types and the Parquet file's leaf column types:
   *   - `datetimeRebaseSpec` applies when `dataSchema` contains `DateType` (covering both
   *     `DATE`-annotated and unannotated `INT32` columns), when `dataSchema` contains
   *     `TimestampNTZType` and the file contains a `DATE` column (Spark 4.0+ `DATE ->
   *     TIMESTAMP_NTZ` widening), or when `dataSchema` contains `TimestampType` and the file
   *     contains an `INT64` timestamp column. Native `TimestampNTZType` (`INT64` timestamp read as
   *     `TimestampNTZType`) has no rebase behavior and is excluded.
   *   - `int96RebaseSpec` applies when `dataSchema` contains `TimestampType` and the file contains
   *     an `INT96` column.
   */
  private def isUnsupportedDatetimeRebase(
      footer: ParquetMetadata,
      parquetOptions: ParquetOptions,
      dataSchema: StructType): Option[String] = {
    val schemaHasDate = containsDataType(dataSchema, _ == DateType)
    val schemaHasTimestamp = containsDataType(dataSchema, _ == TimestampType)
    val schemaHasTimestampNTZ = containsDataType(dataSchema, _ == TimestampNTZType)
    if (!schemaHasDate && !schemaHasTimestamp && !schemaHasTimestampNTZ) {
      return None
    }

    var fileHasDate = false
    var fileHasInt64Timestamp = false
    var fileHasInt96 = false
    val fileSchema = footer.getFileMetaData.getSchema
    if (fileSchema != null) {
      val columns = fileSchema.getColumns
      var i = 0
      while (i < columns.size() && !(fileHasDate && fileHasInt64Timestamp && fileHasInt96)) {
        val pt = columns.get(i).getPrimitiveType
        if (pt.getPrimitiveTypeName == PrimitiveTypeName.INT96) {
          fileHasInt96 = true
        } else {
          pt.getLogicalTypeAnnotation match {
            case _: DateLogicalTypeAnnotation => fileHasDate = true
            case _: TimestampLogicalTypeAnnotation => fileHasInt64Timestamp = true
            case _ =>
          }
        }
        i += 1
      }
    }

    val needsDatetimeRebaseCheck =
      schemaHasDate ||
        (schemaHasTimestampNTZ && fileHasDate) ||
        (schemaHasTimestamp && fileHasInt64Timestamp)
    val needsInt96RebaseCheck = schemaHasTimestamp && fileHasInt96
    if (!needsDatetimeRebaseCheck && !needsInt96RebaseCheck) {
      return None
    }

    val keyValueMetaData = footer.getFileMetaData.getKeyValueMetaData
    if (needsDatetimeRebaseCheck) {
      val datetimeRebaseSpec = DataSourceUtils.datetimeRebaseSpec(
        keyValueMetaData.get,
        parquetOptions.datetimeRebaseModeInRead)
      if (datetimeRebaseSpec.mode.toString.equalsIgnoreCase("LEGACY")) {
        return Some("Legacy datetime rebase mode found.")
      }
    }
    if (needsInt96RebaseCheck) {
      val int96RebaseSpec = DataSourceUtils.int96RebaseSpec(
        keyValueMetaData.get,
        parquetOptions.int96RebaseModeInRead)
      if (int96RebaseSpec.mode.toString.equalsIgnoreCase("LEGACY")) {
        return Some("Legacy INT96 rebase mode found.")
      }
    }
    None
  }

}
