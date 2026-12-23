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
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.datasources.DataSourceUtils
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFooterReaderShim, ParquetOptions, ParquetUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, LocatedFileStatus, Path}
import org.apache.parquet.crypto.ParquetCryptoRuntimeException
import org.apache.parquet.format.converter.ParquetMetadataConverter
import org.apache.parquet.hadoop.metadata.ParquetMetadata
import org.apache.parquet.schema.{Type => ParquetType}
import org.apache.parquet.schema.LogicalTypeAnnotation.{DateLogicalTypeAnnotation, ListLogicalTypeAnnotation, TimestampLogicalTypeAnnotation}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName
import org.apache.parquet.schema.Type.Repetition

import java.util.Locale

import scala.annotation.tailrec
import scala.collection.mutable

object ParquetMetadataUtils extends Logging {

  @tailrec
  private def unwrapUdt(dt: DataType): DataType = dt match {
    case udt: UserDefinedType[_] => unwrapUdt(udt.sqlType)
    case other => other
  }

  private def containsPotentialRebaseType(dt: DataType): Boolean = unwrapUdt(dt) match {
    case DateType | TimestampType | TimestampNTZType => true
    case StructType(fields) => fields.exists(f => containsPotentialRebaseType(f.dataType))
    case ArrayType(elementType, _) => containsPotentialRebaseType(elementType)
    case MapType(keyType, valueType, _) =>
      containsPotentialRebaseType(keyType) || containsPotentialRebaseType(valueType)
    case _ => false
  }

  private def isLegacyListElement(repeatedName: String, parentName: String): Boolean = {
    repeatedName == "array" || repeatedName == s"${parentName}_tuple"
  }

  /**
   * Matches columns between Spark's `dataSchema` and the Parquet file schema to determine whether
   * any matched column can be affected by `datetimeRebaseSpec` or `int96RebaseSpec`.
   */
  private def collectRequiredRebaseChecks(
      dataSchema: StructType,
      fileSchema: ParquetType,
      caseSensitive: Boolean,
      useFieldId: Boolean,
      useColumnNames: Boolean): (Boolean, Boolean) = {
    var needsDatetime = false
    var needsInt96 = false

    def visit(dt: DataType, pt: ParquetType, currentUseColumnNames: Boolean): Unit = {
      if (needsDatetime && needsInt96) {
        return
      }
      unwrapUdt(dt) match {
        case DateType if pt.isPrimitive =>
          if (pt.asPrimitiveType().getPrimitiveTypeName == PrimitiveTypeName.INT32) {
            needsDatetime = true
          }
        case TimestampNTZType if pt.isPrimitive =>
          val prim = pt.asPrimitiveType()
          if (
            prim.getPrimitiveTypeName == PrimitiveTypeName.INT32 &&
            prim.getLogicalTypeAnnotation.isInstanceOf[DateLogicalTypeAnnotation]
          ) {
            needsDatetime = true
          }
        case TimestampType if pt.isPrimitive =>
          val prim = pt.asPrimitiveType()
          prim.getPrimitiveTypeName match {
            case PrimitiveTypeName.INT96 =>
              needsInt96 = true
            case PrimitiveTypeName.INT64
                if prim.getLogicalTypeAnnotation.isInstanceOf[TimestampLogicalTypeAnnotation] =>
              needsDatetime = true
            case _ =>
          }
        case StructType(fields) if !pt.isPrimitive =>
          val group = pt.asGroupType()
          // Delta name column mapping always reads by physical column name regardless of
          // parquetUseColumnNames (see DeltaScanTransformer.getSplitInfosFromPartitions).
          val effectiveUseColumnNames = currentUseColumnNames ||
            fields.exists(_.metadata.contains("delta.columnMapping.physicalName"))
          if (!effectiveUseColumnNames) {
            var i = 0
            while (i < fields.length && i < group.getFieldCount) {
              visit(fields(i).dataType, group.getType(i), effectiveUseColumnNames)
              i += 1
            }
          } else {
            val parquetFields = group.getFields
            val byId = mutable.HashMap.empty[Int, ParquetType]
            val byName = mutable.HashMap.empty[String, mutable.ArrayBuffer[ParquetType]]
            var i = 0
            while (i < parquetFields.size()) {
              val pf = parquetFields.get(i)
              if (useFieldId && pf.getId != null) {
                byId.put(pf.getId.intValue(), pf)
              }
              val key = if (caseSensitive) pf.getName else pf.getName.toLowerCase(Locale.ROOT)
              byName.getOrElseUpdate(key, mutable.ArrayBuffer.empty) += pf
              i += 1
            }
            fields.foreach {
              field =>
                if (useFieldId && ParquetUtils.hasFieldId(field)) {
                  byId.get(ParquetUtils.getFieldId(field)) match {
                    case Some(pf) => visit(field.dataType, pf, effectiveUseColumnNames)
                    case None if byId.isEmpty =>
                      val key =
                        if (caseSensitive) field.name else field.name.toLowerCase(Locale.ROOT)
                      byName
                        .get(key)
                        .foreach(_.foreach(visit(field.dataType, _, effectiveUseColumnNames)))
                    case None =>
                  }
                } else {
                  val key = if (caseSensitive) field.name else field.name.toLowerCase(Locale.ROOT)
                  byName
                    .get(key)
                    .foreach(_.foreach(visit(field.dataType, _, effectiveUseColumnNames)))
                }
            }
          }
        case ArrayType(elementType, _) =>
          if (
            pt.isRepetition(Repetition.REPEATED) &&
            !pt.getLogicalTypeAnnotation.isInstanceOf[ListLogicalTypeAnnotation]
          ) {
            // Bare repeated primitive or group field without a LIST wrapper.
            visit(elementType, pt, currentUseColumnNames)
          } else if (!pt.isPrimitive) {
            val group = pt.asGroupType()
            if (group.getFieldCount == 1) {
              val repeated = group.getType(0)
              if (repeated.isPrimitive) {
                visit(elementType, repeated, currentUseColumnNames)
              } else {
                val repeatedGroup = repeated.asGroupType()
                if (repeatedGroup.getFieldCount > 1) {
                  // Legacy 2-level LIST of structs.
                  visit(elementType, repeatedGroup, currentUseColumnNames)
                } else if (repeatedGroup.getFieldCount == 1) {
                  val inner = repeatedGroup.getType(0)
                  unwrapUdt(elementType) match {
                    case _: StructType
                        if inner.isPrimitive ||
                          isLegacyListElement(repeatedGroup.getName, group.getName) =>
                      visit(elementType, repeatedGroup, currentUseColumnNames)
                    case _ =>
                      visit(elementType, inner, currentUseColumnNames)
                  }
                }
              }
            }
          }
        case MapType(keyType, valueType, _) if !pt.isPrimitive =>
          val group = pt.asGroupType()
          if (group.getFieldCount == 1 && !group.getType(0).isPrimitive) {
            val kvGroup = group.getType(0).asGroupType()
            if (kvGroup.getFieldCount >= 1) {
              visit(keyType, kvGroup.getType(0), currentUseColumnNames)
            }
            if (kvGroup.getFieldCount >= 2) {
              visit(valueType, kvGroup.getType(1), currentUseColumnNames)
            }
          }
        case _ =>
      }
    }

    visit(dataSchema, fileSchema, useColumnNames)
    (needsDatetime, needsInt96)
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
   * support, by matching columns between `dataSchema` and the Parquet file's schema:
   *   - `datetimeRebaseSpec` applies when reading a Parquet `INT32` column as `DateType` (with or
   *     without a `DATE` annotation), a Parquet `DATE` column widened to `TimestampNTZType`, or an
   *     `INT64` timestamp column as `TimestampType`.
   *   - `int96RebaseSpec` applies when reading a Parquet `INT96` column as `TimestampType`.
   *   - Native `TimestampNTZType` (`INT64` timestamp read as `TimestampNTZType`) has no rebase
   *     behavior and is excluded.
   */
  private def isUnsupportedDatetimeRebase(
      footer: ParquetMetadata,
      parquetOptions: ParquetOptions,
      dataSchema: StructType): Option[String] = {
    if (!containsPotentialRebaseType(dataSchema)) {
      return None
    }
    val fileSchema = footer.getFileMetaData.getSchema
    if (fileSchema == null) {
      return None
    }

    val sqlConf = SQLConf.get
    val (needsDatetimeRebaseCheck, needsInt96RebaseCheck) = collectRequiredRebaseChecks(
      dataSchema,
      fileSchema,
      caseSensitive = sqlConf.caseSensitiveAnalysis,
      useFieldId = sqlConf.parquetFieldIdReadEnabled,
      useColumnNames = VeloxConfig.get.parquetUseColumnNames
    )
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
