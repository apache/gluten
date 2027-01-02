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
package org.apache.gluten.backendsapi.velox

import org.apache.gluten.GlutenBuildInfo._
import org.apache.gluten.backendsapi._
import org.apache.gluten.config.{GlutenConfig, VeloxConfig}
import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.execution.ValidationResult
import org.apache.gluten.execution.WriteFilesExecTransformer
import org.apache.gluten.expression.WindowFunctionsBuilder
import org.apache.gluten.extension.columnar.cost.{LegacyCoster, LongCoster, RoughCoster}
import org.apache.gluten.extension.columnar.transition.{Convention, ConventionFunc}
import org.apache.gluten.substrait.rel.LocalFilesNode
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat.{DwrfReadFormat, KafkaReadFormat, OrcReadFormat, ParquetReadFormat, TextReadFormat}
import org.apache.gluten.utils._

import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.expressions.{Alias, CumeDist, DenseRank, Descending, Expression, Lag, Lead, NamedExpression, NthValue, NTile, PercentRank, RangeFrame, Rank, RowNumber, SortOrder, SpecialFrameBoundary, SpecifiedWindowFrame}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, ApproximatePercentile, Count, HyperLogLogPlusPlus, Percentile}
import org.apache.spark.sql.catalyst.plans.{JoinType, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, CharVarcharUtils}
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.execution.{ColumnarCachedBatchSerializer, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.FileFormat
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFileFormat, ParquetOptions}
import org.apache.spark.sql.execution.datasources.velox.VeloxParquetWriterInjects
import org.apache.spark.sql.hive.execution.HiveFileFormat
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

import java.util.Locale

import scala.util.Try
import scala.util.control.Breaks.breakable

class VeloxBackend extends SubstraitBackend {
  import VeloxBackend._

  override def name(): String = VeloxBackend.BACKEND_NAME
  override def info(): Map[String, String] = {
    Map(
      "velox_branch" -> VELOX_BRANCH,
      "velox_revision" -> VELOX_REVISION,
      "velox_revisionTime" -> VELOX_REVISION_TIME)
  }
  override def iteratorApi(): IteratorApi = new VeloxIteratorApi
  override def sparkPlanExecApi(): SparkPlanExecApi = new VeloxSparkPlanExecApi
  override def transformerApi(): TransformerApi = new VeloxTransformerApi
  override def validatorApi(): ValidatorApi = new VeloxValidatorApi
  override def metricsApi(): MetricsApi = new VeloxMetricsApi
  override def listenerApi(): ListenerApi = new VeloxListenerApi
  override def ruleApi(): RuleApi = new VeloxRuleApi
  override def settings(): BackendSettingsApi = VeloxBackendSettings
  override def convFuncOverride(): ConventionFunc.Override = new ConvFunc()
  override def costers(): Seq[LongCoster] = Seq(LegacyCoster, RoughCoster)
}

object VeloxBackend {
  val BACKEND_NAME: String = "velox"
  val CONF_PREFIX: String = GlutenConfig.prefixOf(BACKEND_NAME)

  private class ConvFunc() extends ConventionFunc.Override {
    override def batchTypeOf: PartialFunction[SparkPlan, Convention.BatchType] = {
      case a: AdaptiveSparkPlanExec if a.supportsColumnar =>
        VeloxBatchType
      case i: InMemoryTableScanExec
          if i.supportsColumnar && i.relation.cacheBuilder.serializer
            .isInstanceOf[ColumnarCachedBatchSerializer] =>
        VeloxBatchType
    }
  }
}

object VeloxBackendSettings extends BackendSettingsApi {
  override def supportNativeIncrementMetric(): Boolean = true

  val SHUFFLE_SUPPORTED_CODEC = Set("lz4", "zstd")
  val GLUTEN_VELOX_UDF_LIB_PATHS = VeloxBackend.CONF_PREFIX + ".udfLibraryPaths"
  val GLUTEN_VELOX_DRIVER_UDF_LIB_PATHS = VeloxBackend.CONF_PREFIX + ".driver.udfLibraryPaths"
  val GLUTEN_VELOX_INTERNAL_UDF_LIB_PATHS = VeloxBackend.CONF_PREFIX + ".internal.udfLibraryPaths"
  val GLUTEN_VELOX_UDF_ALLOW_TYPE_CONVERSION = VeloxBackend.CONF_PREFIX + ".udfAllowTypeConversion"

  val GLUTEN_VELOX_BROADCAST_CACHE_EXPIRED_TIME: String =
    VeloxBackend.CONF_PREFIX + ("broadcast.cache.expired.time")
  // unit: SECONDS, default 1 day
  val GLUTEN_VELOX_BROADCAST_CACHE_EXPIRED_TIME_DEFAULT: Int = 86400

  // Columns produced by the native Kafka reader. Kafka headers are not supported.
  private val kafkaColumns = Map(
    "key" -> BinaryType,
    "value" -> BinaryType,
    "topic" -> StringType,
    "partition" -> IntegerType,
    "offset" -> LongType,
    "timestamp" -> TimestampType,
    "timestamptype" -> IntegerType
  )

  // Only offload consumer settings whose semantics are preserved by KafkaDataSource. In
  // particular, ignoring Java-only authentication settings can make a working Spark scan fail.
  private val kafkaConsumerProperties = Set(
    "bootstrap.servers",
    "group.id",
    "client.id",
    "metadata.max.age.ms",
    "isolation.level",
    "security.protocol",
    "key.deserializer",
    "value.deserializer",
    "auto.offset.reset",
    "enable.auto.commit",
    "receive.buffer.bytes"
  )

  private def validateKafkaProperties(properties: Map[String, String]): Option[String] = {
    val unsupported = properties.keys.toSeq.sorted.find {
      case "security.protocol" => !properties("security.protocol").equalsIgnoreCase("PLAINTEXT")
      case "isolation.level" =>
        !Set("read_uncommitted", "read_committed").contains(properties("isolation.level"))
      case "metadata.max.age.ms" =>
        Try(properties("metadata.max.age.ms").toLong).toOption
          .forall(value => value < 1L || value > 86400000L)
      // Spark inserts this Java client default. The native reader does not translate custom
      // receive buffer sizes to librdkafka's socket.receive.buffer.bytes.
      case "receive.buffer.bytes" => properties("receive.buffer.bytes") != "65536"
      case key => !kafkaConsumerProperties.contains(key)
    }
    // Report the option name only: values may contain credentials or other sensitive data.
    unsupported.map(key => s"Unsupported Kafka consumer property $key for native Kafka scan.")
  }

  override def primaryBatchType: Convention.BatchType = VeloxBatchType

  override def supportTimestampNtz: Boolean = true

  override def supportLargeVarTypes: Boolean = true

  override def validateScanFileSchemes(rootPaths: Seq[String]): Option[String] = {
    val filteredRootPaths = distinctRootPaths(rootPaths)
    if (
      filteredRootPaths.nonEmpty &&
      !VeloxFileSystemValidationJniWrapper.allSupportedByRegisteredFileSystems(
        filteredRootPaths.toArray)
    ) {
      Some(s"Scheme of [$filteredRootPaths] is not supported by registered file systems.")
    } else {
      None
    }
  }

  override def validateScanExec(
      format: ReadFileFormat,
      fields: Array[StructField],
      dataSchema: StructType,
      rootPaths: Seq[String],
      properties: Map[String, String],
      hadoopConf: Configuration,
      partitionFileFormats: Set[ReadFileFormat]): ValidationResult = {

    def validateFormat(format: ReadFileFormat): Option[String] = {
      def validateTypes(
          validatorFunc: PartialFunction[StructField, String],
          fieldsToValidate: Array[StructField]): Option[String] = {
        // Collect unsupported types.
        val unsupportedDataTypeReason = fieldsToValidate.collect(validatorFunc)
        if (unsupportedDataTypeReason.nonEmpty) {
          Some(
            s"Found unsupported data type in $format: ${unsupportedDataTypeReason.mkString(", ")}.")
        } else {
          None
        }
      }

      def isCharType(stringType: StringType, metadata: Metadata): Boolean = {
        val charTypePattern = "char\\((\\d+)\\)".r
        GlutenConfig.get.forceOrcCharTypeScanFallbackEnabled && charTypePattern
          .findFirstIn(
            CharVarcharUtils
              .getRawTypeString(metadata)
              .getOrElse(stringType.catalogString))
          .isDefined
      }

      format match {
        case ParquetReadFormat =>
          val parquetOptions = new ParquetOptions(CaseInsensitiveMap(properties), SQLConf.get)
          if (parquetOptions.mergeSchema) {
            // https://github.com/apache/gluten/issues/7174
            Some(s"not support when merge schema is true")
          } else {
            None
          }
        case DwrfReadFormat => None
        case OrcReadFormat =>
          if (!VeloxConfig.get.veloxOrcScanEnabled) {
            Some(s"Velox ORC scan is turned off, ${VeloxConfig.VELOX_ORC_SCAN_ENABLED.key}")
          } else {
            val fieldTypeValidator: PartialFunction[StructField, String] = {
              case StructField(_, arrayType: ArrayType, _, _)
                  if arrayType.elementType.isInstanceOf[StructType] =>
                "StructType as element in ArrayType"
              case StructField(_, arrayType: ArrayType, _, _)
                  if arrayType.elementType.isInstanceOf[ArrayType] =>
                "ArrayType as element in ArrayType"
              case StructField(_, mapType: MapType, _, _)
                  if mapType.keyType.isInstanceOf[StructType] =>
                "StructType as Key in MapType"
              case StructField(_, mapType: MapType, _, _)
                  if mapType.valueType.isInstanceOf[ArrayType] =>
                "ArrayType as Value in MapType"
              case StructField(_, TimestampType, _, _) => "TimestampType"
            }

            val schemaTypeValidator: PartialFunction[StructField, String] = {
              case StructField(_, stringType: StringType, _, metadata)
                  if isCharType(stringType, metadata) =>
                CharVarcharUtils.getRawTypeString(metadata) + "(force fallback)"
            }
            validateTypes(fieldTypeValidator, fields)
              .orElse(validateTypes(schemaTypeValidator, dataSchema.fields))
          }
        case ReadFileFormat.PaimonReadFormat => None
        case KafkaReadFormat =>
          validateKafkaProperties(properties).orElse {
            fields
              .find(f => !kafkaColumns.get(f.name.toLowerCase(Locale.ROOT)).contains(f.dataType))
              .map(f => s"Unsupported Kafka column ${f.name}: ${f.dataType.simpleString}.")
          }
        case TextReadFormat => validateHiveTextScan(properties, dataSchema.fields)
        case _ => Some(s"Unsupported file format $format.")
      }
    }

    def validateFormats(): Option[String] = {
      val distinctFileFormats = partitionFileFormats + format
      distinctFileFormats.iterator
        .foldLeft(Option.empty[String]) {
          (acc, format) =>
            if (acc.isDefined) acc
            else validateFormat(format)
        }
    }

    def validateMetadata(): Option[String] = {
      if (format != ParquetReadFormat || rootPaths.isEmpty || dataSchema.isEmpty) {
        // Only Parquet is needed for metadata validation so far.
        return None
      }
      // Skip root paths that do not exist yet (e.g., during INSERT operations where
      // the target directory may not be created yet). Do not filter out local
      // (file://) paths here because metadata validation is independent of native
      // file system registration and must still run for local paths in test envs.
      val existingRootPaths = rootPaths.filter {
        p =>
          try {
            val path = new Path(p)
            path.getFileSystem(hadoopConf).exists(path)
          } catch {
            case _: Exception => false
          }
      }
      if (existingRootPaths.isEmpty) {
        return None
      }
      val fileLimit = GlutenConfig.get.parquetMetadataFallbackFileLimit
      val parquetOptions = new ParquetOptions(CaseInsensitiveMap(properties), SQLConf.get)
      ParquetMetadataUtils
        .validateMetadata(existingRootPaths, hadoopConf, parquetOptions, fileLimit)
        .map(reason => s"Detected unsupported metadata in parquet files: $reason")
    }

    def validateDataSchema(): Option[String] = {
      if (VeloxConfig.get.parquetUseColumnNames) {
        return None
      }

      // If we are using column indices for schema evolution, we need to pass the table schema to
      // Velox. We need to ensure all types in the table schema are supported.
      val validationResults =
        dataSchema.fields.flatMap(field => VeloxValidatorApi.validateSchema(field.dataType))
      if (validationResults.nonEmpty) {
        Some(s"""Found unsupported data type(s) in file
                |schema: ${validationResults.mkString(", ")}.""".stripMargin)
      } else {
        None
      }
    }
    val validationChecks = Seq(
      validateScanFileSchemes(rootPaths),
      validateFormats(),
      // Skip the storage I/O of the root-path pre-check when the validation is off.
      if (GlutenConfig.get.parquetMetadataValidationEnabled) validateMetadata() else None,
      validateDataSchema()
    )

    for (check <- validationChecks) {
      if (check.isDefined) {
        return ValidationResult.failed(check.get)
      }
    }

    ValidationResult.succeeded
  }

  // Velox reads text files as Hive's LazySimpleSerDe does. Only Hive text tables carry their SerDe
  // properties; other text scans, such as of the CSV file source, fall back.
  private def validateHiveTextScan(
      properties: Map[String, String],
      dataFields: Array[StructField]): Option[String] = {
    def serdeProperty(key: String): Option[String] =
      properties.get(LocalFilesNode.HIVE_SERDE_PROPERTY_PREFIX + key)

    // The types that Velox reads as Hive does. Velox fails on a malformed DATE or TIMESTAMP where
    // Hive reads NULL, decodes BINARY only from strict base64, doesn't truncate CHAR and VARCHAR
    // values to their length, and differs from Hive for a MAP with duplicate keys and a NULL
    // STRUCT. For FLOAT and DOUBLE, it reads inf, INF and infinity as Infinity where Hive reads
    // NULL, and hexadecimal values such as 0x1.8p1 as NULL where Hive reads a number. It parses
    // every column of a row, so a column that the query doesn't read counts too.
    def isSupportedType(dataType: DataType): Boolean = dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | _: DecimalType |
          _: StringType =>
        true
      case ArrayType(elementType, _) => isSupportedType(elementType)
      case _ => false
    }
    def isSupportedField(field: StructField): Boolean =
      isSupportedType(field.dataType) &&
        !CharVarcharUtils.getRawType(field.metadata).exists(CharVarcharUtils.hasCharVarchar)
    def hasBoolean(dataType: DataType): Boolean = dataType match {
      case BooleanType => true
      case ArrayType(elementType, _) => hasBoolean(elementType)
      case _ => false
    }

    serdeProperty("serialization.lib") match {
      case Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe") =>
        // Properties that Velox's text reader doesn't implement, with the values that keep Hive's
        // default behavior.
        Seq(
          "line.delim" -> "\n",
          "serialization.last.column.takes.rest" -> "false",
          "serialization.escape.crlf" -> "false",
          "serialization.encoding" -> "UTF-8",
          "serialization.extend.nesting.levels" -> "false",
          "serialization.extend.additional.nesting.levels" -> "false",
          "timestamp.formats" -> ""
        ).collectFirst {
          case (key, default)
              if serdeProperty(key).exists(v => v.nonEmpty && !v.equalsIgnoreCase(default)) =>
            s"Unsupported Hive text table property $key=${serdeProperty(key).get}."
        }.orElse {
          // Session Hadoop settings that Velox's text reader doesn't implement. Velox splits
          // records at line ends only, and reads only true and false as BOOLEAN values.
          if (properties.contains("textinputformat.record.delimiter")) {
            Some("Unsupported setting textinputformat.record.delimiter for Hive text tables.")
          } else if (
            properties
              .get("hive.lazysimple.extended_boolean_literal")
              .exists(_.trim.equalsIgnoreCase("true")) &&
            dataFields.exists(f => hasBoolean(f.dataType))
          ) {
            Some(
              "Unsupported setting hive.lazysimple.extended_boolean_literal=true for Hive text " +
                "tables with BOOLEAN columns.")
          } else {
            None
          }
        }.orElse(dataFields.find(!isSupportedField(_)).map {
          f =>
            val typeName = CharVarcharUtils.getRawTypeString(f.metadata)
              .getOrElse(f.dataType.simpleString)
            s"Unsupported data type in Hive text table: ${f.name} $typeName."
        })
      case Some(serde) => Some(s"Unsupported Hive text table SerDe $serde.")
      case None => Some("Text scan is only supported for Hive text tables.")
    }
  }

  def distinctRootPaths(paths: Seq[String]): Seq[String] = {
    // Skip native validation for local path, as local file system is always registered.
    // For evey file scheme, only one path is kept.
    paths
      .map(p => (new Path(p).toUri.getScheme, p))
      .groupBy(_._1)
      .filter(_._1 != "file")
      .map(_._2.head._2)
      .toSeq
  }

  override def getSubstraitReadFileFormatV1(
      fileFormat: FileFormat): LocalFilesNode.ReadFileFormat = {
    fileFormat.getClass.getSimpleName match {
      case "OrcFileFormat" => ReadFileFormat.OrcReadFormat
      case "ParquetFileFormat" => ReadFileFormat.ParquetReadFormat
      case "DwrfFileFormat" => ReadFileFormat.DwrfReadFormat
      case "CSVFileFormat" => ReadFileFormat.TextReadFormat
      case _ => ReadFileFormat.UnknownFormat
    }
  }

  override def getSubstraitReadFileFormatV2(scan: Scan): LocalFilesNode.ReadFileFormat = {
    scan.getClass.getSimpleName match {
      case "OrcScan" => ReadFileFormat.OrcReadFormat
      case "ParquetScan" => ReadFileFormat.ParquetReadFormat
      case "DwrfScan" => ReadFileFormat.DwrfReadFormat
      case _ => ReadFileFormat.UnknownFormat
    }
  }

  override def supportWriteFilesExec(
      format: FileFormat,
      fields: Array[StructField],
      bucketSpec: Option[BucketSpec],
      isPartitionedTable: Boolean,
      options: Map[String, String]): ValidationResult = {

    def validateFileFormat(): Option[String] = {
      format match {
        case _: ParquetFileFormat => None
        case h: HiveFileFormat if GlutenConfig.get.enableHiveFileFormatWriter =>
          // Validate HiveFileFormat is backed by Parquet
          val fileSinkConfField = format.getClass.getDeclaredField("fileSinkConf")
          fileSinkConfField.setAccessible(true)
          val fileSinkConf = fileSinkConfField.get(h)
          val tableInfoField = fileSinkConf.getClass.getDeclaredField("tableInfo")
          tableInfoField.setAccessible(true)
          val tableInfo = tableInfoField.get(fileSinkConf)
          val outputFormat = tableInfo.getClass
            .getDeclaredMethod("getOutputFileFormatClassName")
            .invoke(tableInfo)
          outputFormat match {
            case "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat" => None
            case _ => Some("HiveFileFormat is supported only with Parquet as the output file type")
          }
        case _ => Some("Only ParquetFileFormat and HiveFileFormat are supported.")
      }
    }

    def validateCompressionCodec(): Option[String] = {
      val unSupportedCompressions = Set("brotli", "lzo", "lz4raw", "lz4_raw")
      val compressionCodec = WriteFilesExecTransformer.getCompressionCodec(options)
      if (unSupportedCompressions.contains(compressionCodec)) {
        Some(s"$compressionCodec compression codec is unsupported in Velox backend.")
      } else {
        None
      }
    }

    def validateWriteFilesOptions(): Option[String] = {
      val maxRecordsPerFile = options
        .get("maxRecordsPerFile")
        .map(_.toLong)
        .getOrElse(SQLConf.get.maxRecordsPerFile)
      if (maxRecordsPerFile > 0) {
        Some("Unsupported native write: maxRecordsPerFile not supported.")
      } else {
        None
      }
    }

    def validateBucketSpec(): Option[String] = {
      val isHiveCompatibleBucketTable = bucketSpec.nonEmpty && options
        .getOrElse("__hive_compatible_bucketed_table_insertion__", "false")
        .equals("true")
      // Currently, the velox backend only supports bucketed tables compatible with Hive and
      // is limited to partitioned tables. Therefore, we should add this condition restriction.
      // After velox supports bucketed non-partitioned tables, we can remove the restriction on
      // partitioned tables.
      if (bucketSpec.isEmpty || isHiveCompatibleBucketTable) {
        None
      } else {
        Some("Unsupported native write: non-compatible hive bucket write is not supported.")
      }
    }

    def validateDataTypes(): Option[String] = {
      def hasUnsupportedType(dt: DataType): Boolean = dt match {
        case _: YearMonthIntervalType => true
        case st: StructType => st.fields.exists(f => hasUnsupportedType(f.dataType))
        case at: ArrayType => hasUnsupportedType(at.elementType)
        case mt: MapType => hasUnsupportedType(mt.keyType) || hasUnsupportedType(mt.valueType)
        case _ => false
      }

      val unsupported = fields.filter(f => hasUnsupportedType(f.dataType))
      if (unsupported.nonEmpty) {
        Some(
          unsupported
            .map(_.dataType.simpleString)
            .mkString("Found unsupported type:", ",", ""))
      } else {
        None
      }
    }

    def validateTimestampEncoding(): Option[String] = format match {
      case _: ParquetFileFormat =>
        VeloxParquetWriterInjects
          .nativeOutputTimestampType(
            VeloxParquetWriterInjects.outputTimestampType(options.get),
            StructType(fields))
          .left
          .toOption
          .map(reason => s"Native Parquet write doesn't support $reason")
      case _ => None
    }

    def validateFieldMetadata(): Option[String] = {
      fields.find(_.metadata != Metadata.empty).map {
        filed =>
          s"StructField contain the metadata information: $filed, metadata: ${filed.metadata}"
      }
    }

    validateFileFormat()
      .orElse(validateCompressionCodec())
      .orElse(validateFieldMetadata())
      .orElse(validateDataTypes())
      .orElse(validateTimestampEncoding())
      .orElse(validateWriteFilesOptions())
      .orElse(validateBucketSpec()) match {
      case Some(reason) => ValidationResult.failed(reason)
      case _ => ValidationResult.succeeded
    }
  }

  override def supportSortExec(): Boolean = true

  override def supportSortMergeJoinExec(): Boolean = {
    GlutenConfig.get.enableColumnarSortMergeJoin
  }

  override def supportWindowGroupLimitExec(rankLikeFunction: Expression): Boolean = {
    rankLikeFunction match {
      case _: RowNumber | _: Rank | _: DenseRank => true
      case _ => false
    }
  }

  override def supportWindowExec(windowFunctions: Seq[NamedExpression]): Boolean = {
    var allSupported = true
    breakable {
      windowFunctions.foreach(
        func => {
          val windowExpression = func match {
            case alias: Alias =>
              val we = WindowFunctionsBuilder.extractWindowExpression(alias.child)
              if (we == null) {
                throw new GlutenNotSupportException(s"$func is not supported.")
              }
              we
            case _ => throw new GlutenNotSupportException(s"$func is not supported.")
          }

          def checkLimitations(swf: SpecifiedWindowFrame, orderSpec: Seq[SortOrder]): Unit = {
            def doCheck(bound: Expression): Unit = {
              bound match {
                case _: SpecialFrameBoundary =>
                case e if e.foldable =>
                  orderSpec.foreach(
                    order =>
                      order.direction match {
                        case Descending =>
                          throw new GlutenNotSupportException(
                            "DESC order is not supported when" +
                              " literal bound type is used!")
                        case _ =>
                      })
                  orderSpec.foreach(
                    order =>
                      order.dataType match {
                        case ByteType | ShortType | IntegerType | LongType | DateType =>
                        case _ =>
                          throw new GlutenNotSupportException(
                            "Only integral type & date type are" +
                              " supported for sort key when literal bound type is used!")
                      })
                  WindowFunctionsBuilder.checkRangeFrameLiteralBound(e)
                case _ =>
              }
            }
            doCheck(swf.upper)
            doCheck(swf.lower)
          }

          windowExpression.windowSpec.frameSpecification match {
            case swf: SpecifiedWindowFrame =>
              swf.frameType match {
                case RangeFrame =>
                  checkLimitations(swf, windowExpression.windowSpec.orderSpec)
                case _ =>
              }
            case _ =>
          }
          windowExpression.windowFunction match {
            case _: RowNumber | _: Rank | _: CumeDist | _: DenseRank | _: PercentRank | _: NTile =>
            case _: NthValue =>
            case _: Lag =>
            case _: Lead =>
            case ae: AggregateExpression =>
              // Spark 4.2+ allows FILTER on window aggregates. The native window conversion does
              // not pass the FILTER to Velox, so fall back rather than ignore it.
              if (ae.filter.isDefined) {
                allSupported = false
              }
              // Velox only supports count() and count(T) signatures for the window count
              // function. Spark's count(c1, c2, ...) (counts rows where ALL arguments are
              // non-null) is normally rewritten to single-arg form by RewriteMultiChildrenCount.
              // If the rewrite did not run (e.g., the rule is disabled), keep us safe by
              // falling back to vanilla Spark instead of crashing inside Velox.
              ae.aggregateFunction match {
                case c: Count if c.children.size > 1 =>
                  allSupported = false
                case _: ApproximatePercentile | _: Percentile | _: HyperLogLogPlusPlus =>
                  allSupported = false
                case _ =>
              }
            case _ =>
              allSupported = false
          }
        })
    }
    allSupported
  }

  override def enableJoinKeysRewrite(): Boolean = false

  override def supportColumnarShuffleExec(): Boolean = {
    val conf = GlutenConfig.get
    conf.enableColumnarShuffle &&
    (conf.isUseGlutenShuffleManager || conf.shuffleManagerSupportsColumnarShuffle)
  }

  override def supportHashBuildJoinTypeOnLeft: JoinType => Boolean = {
    t =>
      if (super.supportHashBuildJoinTypeOnLeft(t)) {
        true
      } else {
        t match {
          // OPPRO-266: For Velox backend, build right and left are both supported for
          // LeftOuter.
          // TODO: Support LeftSemi after resolve issue
          // https://github.com/facebookincubator/velox/issues/9980
          case LeftOuter => true
          case _ => false
        }
      }
  }
  override def supportHashBuildJoinTypeOnRight: JoinType => Boolean = {
    t =>
      if (super.supportHashBuildJoinTypeOnRight(t)) {
        true
      } else {
        t match {
          // OPPRO-266: For Velox backend, build right and left are both supported for RightOuter.
          case RightOuter => true
          case _ => false
        }
      }
  }

  override def fallbackAggregateWithEmptyOutputChild(): Boolean = true

  override def recreateJoinExecOnFallback(): Boolean = true

  override def shuffleSupportedCodec(): Set[String] = SHUFFLE_SUPPORTED_CODEC

  override def insertPostProjectForGenerate(): Boolean = true

  override def alwaysFailOnMapExpression(): Boolean = true

  override def requiredChildOrderingForWindowGroupLimit(): Boolean = false

  override def staticPartitionWriteOnly(): Boolean = true

  override def enableNativeWriteFiles(): Boolean = {
    GlutenConfig.get.enableNativeWriter.getOrElse(true)
  }

  override def shouldRewriteCount(): Boolean = {
    // Velox backend does not support count if it has more that one child,
    // so we should rewrite it.
    true
  }

  override def supportCartesianProductExec(): Boolean = true

  override def supportSampleExec(): Boolean = true

  override def supportColumnarArrowUdf(): Boolean = true

  override def needPreComputeRangeFrameBoundary(): Boolean = true

  override def guardFilteredAggregateInputs(): Boolean = true

  override def supportIcebergEqualityDeleteRead(): Boolean = false

  override def supportIcebergInitialDefaultRead(): Boolean = true

  override def reorderColumnsForPartitionWrite(): Boolean = true

  override def enableEnhancedFeatures(): Boolean = VeloxConfig.get.enableEnhancedFeatures()

  override def supportAppendDataExec(): Boolean = enableEnhancedFeatures()

  override def supportReplaceDataExec(): Boolean = enableEnhancedFeatures()

  override def supportOverwriteByExpression(): Boolean = enableEnhancedFeatures()

  override def supportOverwritePartitionsDynamic(): Boolean = enableEnhancedFeatures()

  override def supportWriteToDataSourceV2(): Boolean = enableEnhancedFeatures()

  /** Velox does not support columnar shuffle with empty schema. */
  override def supportEmptySchemaColumnarShuffle(): Boolean = false
}
