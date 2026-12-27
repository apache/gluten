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
package org.apache.spark.sql.hive

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.execution.{BasicScanExecTransformer, ValidationResult}
import org.apache.gluten.metrics.{MetricsUpdater, ScanMetricsUtil}
import org.apache.gluten.substrait.rel.LocalFilesNode
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.Partition
import org.apache.spark.internal.config.IGNORE_CORRUPT_FILES
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, HiveTableRelation}
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, AttributeSeq, Expression}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.hive.HiveTableScanExecTransformer._
import org.apache.spark.sql.hive.client.HiveClientImpl
import org.apache.spark.sql.hive.execution.{AbstractHiveTableScanExec, HiveTableScanExec}
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.{SparkVersionUtil, Utils}

import org.apache.hadoop.hive.ql.io.orc.OrcInputFormat
import org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat
import org.apache.hadoop.hive.ql.metadata.{Partition => HivePartition}
import org.apache.hadoop.hive.ql.plan.TableDesc
import org.apache.hadoop.mapred.{InputFormat, TextInputFormat}

import java.net.URI

case class HiveTableScanExecTransformer(
    requestedAttributes: Seq[Attribute],
    relation: HiveTableRelation,
    partitionPruningPred: Seq[Expression],
    prunedOutput: Seq[Attribute] = Seq.empty[Attribute])(
    @transient newSession: SparkSession,
    @transient val fileListing: HivePartitionConverter.FileListing =
      HivePartitionConverter.newFileListing())
  extends AbstractHiveTableScanExec(
    requestedAttributes,
    relation,
    partitionPruningPred,
    prunedOutput)(newSession)
  with BasicScanExecTransformer {

  @transient override lazy val metrics: Map[String, SQLMetric] =
    BackendsApiManager.getMetricsApiInstance.genHiveTableScanTransformerMetrics(sparkContext)

  @transient private lazy val hiveQlTable = HiveClientImpl.toHiveTable(relation.tableMeta)

  @transient private lazy val tableDesc = new TableDesc(
    hiveQlTable.getInputFormatClass,
    hiveQlTable.getOutputFormatClass,
    hiveQlTable.getMetadata)

  override def scanFilters: Seq[Expression] = Seq.empty

  override def supportPushDownFilters: Boolean = false

  override def pushDownFilters: Option[Seq[Expression]] = None

  override def getMetadataColumns(): Seq[AttributeReference] = Seq.empty

  // Spark reads a Hive table with a HadoopRDD, which skips a file that fails to read with an
  // IOException. Since Spark 4.0 (SPARK-45316) it does so by spark.sql.files.ignoreCorruptFiles,
  // before by the core conf spark.files.ignoreCorruptFiles.
  override protected def ignoreCorruptFiles: Boolean =
    if (SparkVersionUtil.gteSpark40) {
      conf.ignoreCorruptFiles
    } else {
      sparkContext.conf.get(IGNORE_CORRUPT_FILES)
    }

  override def otherCopyArgs: Seq[AnyRef] = Seq(sparkSession, fileListing)

  override protected def doValidateInternal(): ValidationResult = {
    val result = super.doValidateInternal()
    if (!result.ok()) {
      return result
    }
    val validatorApi = BackendsApiManager.getValidatorApiInstance
    val otherPropertiesPartition =
      if (validatorApi.needsSameTextSerDePropertiesForPartitions) {
        textPartitionWithOtherProperties
      } else {
        None
      }
    val validation = otherPropertiesPartition
      .map(
        partition =>
          ValidationResult.failed(
            s"Hive text partition ${partition.getName} has other SerDe properties than its table."))
      .orElse(
        validatorApi.supportedTextCompressionCodecs
          .flatMap(hivePartitionConverter.unsupportedCompressionCodec(textFileLocations, _))
          .map(
            codec =>
              ValidationResult.failed(s"Unsupported compression codec $codec of text files.")))
      .getOrElse(result)
    // The scan falls back, so the transformer that would have used the files listed here won't.
    if (!validation.ok()) {
      fileListing.clear()
    }
    validation
  }

  // The partitions of a partitioned table that the scan may read as text files. They are pruned
  // statically only, since validation must not run the subqueries of dynamic pruning.
  @transient private lazy val textPartitions: Seq[HivePartition] =
    if (!relation.isPartitioned) {
      Seq.empty
    } else {
      val tableInputFormatClass = tableDesc.getInputFileFormatClass
      val formatCache =
        collection.mutable.Map[(Class[_ <: InputFormat[_, _]], Option[String]), ReadFileFormat]()
      basePrunedPartitions.filter {
        partition =>
          val cls = partition.getInputFormatClass
          val format =
            if (cls == tableInputFormatClass) {
              fileFormat
            } else {
              getReadFileFormatFromCache(cls, partition, formatCache)
            }
          format == ReadFileFormat.TextReadFormat
      }
    }

  // The locations of the text files that the scan may read.
  private def textFileLocations: Seq[URI] =
    if (!relation.isPartitioned) {
      if (fileFormat == ReadFileFormat.TextReadFormat) {
        relation.tableMeta.storage.locationUri.toSeq
      } else {
        Seq.empty
      }
    } else {
      textPartitions.map(_.getDataLocation.toUri)
    }

  // Spark's HadoopTableReader reads a partition with the partition's SerDe and properties over
  // the table's, but the scan passes the table's properties to the backend for every file. The
  // columns of a partition are always the table's: Spark's catalog keeps none for a partition.
  private def textPartitionWithOtherProperties: Option[HivePartition] = {
    val tableProperties = tableDesc.getProperties
    textPartitions.find {
      partition =>
        val partitionProperties = partition.getMetadataFromPartitionSchema
        TEXT_SERDE_PROPERTIES.exists {
          key =>
            Option(partitionProperties.getProperty(key))
              .exists(_ != tableProperties.getProperty(key))
        }
    }
  }

  override def getPartitions: Seq[Partition] = partitions

  override def getPartitionWithReadFileFormats: Seq[(Partition, ReadFileFormat)] =
    partitionWithReadFileFormats

  // Only used for file format validation on the driver side. Must not trigger subquery execution.
  override def getDistinctPartitionReadFileFormats: Set[ReadFileFormat] = {
    if (!relation.isPartitioned) {
      return Set(fileFormat)
    }
    // Single pass: use getInputFormatClass (cheap) to classify each partition.
    // formatCache deduplicates by (InputFormatClass, Option[serdeClass]) so that
    // HiveClientImpl.fromHivePartition is called at most once per distinct format combination.
    val tableInputFormatClass = tableDesc.getInputFileFormatClass
    var hasTableFormatPartitions = false
    val formatCache =
      collection.mutable.Map[(Class[_ <: InputFormat[_, _]], Option[String]), ReadFileFormat]()
    basePrunedPartitions.foreach {
      partition =>
        val cls = partition.getInputFormatClass
        if (cls == tableInputFormatClass) {
          hasTableFormatPartitions = true
        } else {
          getReadFileFormatFromCache(cls, partition, formatCache)
        }
    }
    val otherFormats = formatCache.values.toSet
    if (otherFormats.isEmpty) {
      Set(fileFormat)
    } else if (hasTableFormatPartitions) {
      otherFormats + fileFormat
    } else {
      otherFormats
    }
  }

  override def getPartitionSchema: StructType = relation.tableMeta.partitionSchema

  override def getDataSchema: StructType = relation.tableMeta.dataSchema

  // TODO: get root paths from hive table.
  override def getRootPathsInternal: Seq[String] = Seq.empty

  override def metricsUpdater(): MetricsUpdater =
    BackendsApiManager.getMetricsApiInstance.genHiveTableScanTransformerMetricsUpdater(
      ScanMetricsUtil.filterExecutorMetrics(metrics))

  @transient private lazy val hadoopConf = session.sessionState.newHadoopConf()

  @transient private lazy val hivePartitionConverter =
    new HivePartitionConverter(hadoopConf, session, fileListing)

  @transient private lazy val partitionWithReadFileFormats: Seq[(Partition, ReadFileFormat)] = {
    val built = if (!relation.isPartitioned) {
      val tableLocation: URI = relation.tableMeta.storage.locationUri.getOrElse {
        throw new UnsupportedOperationException("Table path not set.")
      }

      hivePartitionConverter.createFilePartition(tableLocation).map((_, fileFormat))
    } else {
      // Optimized: use the same caching strategy as getDistinctPartitionReadFileFormats
      // to avoid redundant HiveClientImpl.fromHivePartition calls
      val tableInputFormatClass = tableDesc.getInputFileFormatClass
      val formatCache =
        collection.mutable.Map[(Class[_ <: InputFormat[_, _]], Option[String]), ReadFileFormat]()

      val readFileFormats = prunedPartitions.map {
        partition =>
          val cls = partition.getInputFormatClass
          if (cls == tableInputFormatClass) {
            fileFormat
          } else {
            getReadFileFormatFromCache(cls, partition, formatCache)
          }
      }

      hivePartitionConverter.createFilePartition(
        prunedPartitions,
        relation.partitionCols.map(_.dataType),
        readFileFormats)
    }
    // The partitions hold the files they read, so the listing that the validation of this scan
    // shared with it is no longer needed.
    fileListing.clear()
    built
  }

  @transient private lazy val partitions: Seq[Partition] = partitionWithReadFileFormats.unzip._1

  @transient override lazy val fileFormat: ReadFileFormat =
    getReadFileFormat(relation.tableMeta.storage)

  // Looks up or computes the ReadFileFormat for a partition whose InputFormat differs from the
  // table-level format. The serde class is included in the cache key for TextInputFormat, since
  // its ReadFileFormat depends on both the InputFormat and the serde (e.g. JsonSerDe ->
  // JsonReadFormat). For all other formats the serde is irrelevant and the key is None.
  private def getReadFileFormatFromCache(
      cls: Class[_ <: InputFormat[_, _]],
      partition: HivePartition,
      formatCache: collection.mutable.Map[
        (Class[_ <: InputFormat[_, _]], Option[String]),
        ReadFileFormat]): ReadFileFormat = {
    val serdeKey =
      if (TEXT_INPUT_FORMAT_CLASS.isAssignableFrom(cls)) {
        Option(partition.getTPartition.getSd.getSerdeInfo.getSerializationLib)
      } else {
        None
      }
    formatCache.getOrElseUpdate(
      (cls, serdeKey),
      getReadFileFormat(HiveClientImpl.fromHivePartition(partition).storage))
  }

  private def getReadFileFormat(storage: CatalogStorageFormat): ReadFileFormat = {
    storage.inputFormat match {
      case Some(inputFormat)
          if TEXT_INPUT_FORMAT_CLASS.isAssignableFrom(Utils.classForName(inputFormat)) =>
        storage.serde match {
          case Some("org.openx.data.jsonserde.JsonSerDe") | Some(
                "org.apache.hive.hcatalog.data.JsonSerDe") =>
            ReadFileFormat.JsonReadFormat
          case _ => ReadFileFormat.TextReadFormat
        }
      case Some(inputFormat)
          if ORC_INPUT_FORMAT_CLASS.isAssignableFrom(Utils.classForName(inputFormat)) =>
        ReadFileFormat.OrcReadFormat
      case Some(inputFormat)
          if PARQUET_INPUT_FORMAT_CLASS.isAssignableFrom(Utils.classForName(inputFormat)) =>
        ReadFileFormat.ParquetReadFormat
      case _ => ReadFileFormat.UnknownFormat
    }
  }

  private def createDefaultTextOption(): Map[String, String] = {
    var options: Map[String, String] = Map()
    relation.tableMeta.storage.serde match {
      case Some("org.apache.hadoop.hive.serde2.OpenCSVSerde") =>
        options += ("field_delimiter" -> ",")
        options += ("quote" -> "\"")
        options += ("escape" -> "\\")
      case _ =>
        options += ("field_delimiter" -> DEFAULT_FIELD_DELIMITER.toString)
        options += ("nullValue" -> NULL_VALUE.toString)
        options += ("escape" -> "\\")
    }

    options
  }

  override def getProperties: Map[String, String] = {
    var properties: Map[String, String] = Map()
    tableDesc.getProperties
      .entrySet()
      .forEach(e => properties += (e.getKey.toString -> e.getValue.toString))

    var options: Map[String, String] = createDefaultTextOption()
    // property key string read from org.apache.hadoop.hive.serde.serdeConstants
    properties.foreach {
      case ("separatorChar", v) =>
        // If separatorChar, we should use default separatorChar
        // for org.apache.hadoop.hive.serde2.OpenCSVSerde
        // It fixed issue: https://github.com/oap-project/gluten/issues/3108
        val nv = if (v.isEmpty) "," else v
        options += ("field_delimiter" -> nv)
      case ("field.delim", v) =>
        // If field.delim is empty, we should use default field delimiter
        // for org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe
        // It fixed issue: https://github.com/oap-project/gluten/issues/3108
        val nv = if (v.isEmpty) DEFAULT_FIELD_DELIMITER.toString else v
        options += ("field_delimiter" -> nv)
      case ("quoteChar", v) => options += ("quote" -> v)
      case ("quote.delim", v) => options += ("quote" -> v)
      case ("skip.header.line.count", v) => options += ("header" -> v)
      case ("escapeChar", v) => options += ("escape" -> v)
      case ("escape.delim", v) => options += ("escape" -> v)
      case ("serialization.null.format", v) => options += ("nullValue" -> v)
      case (_, _) =>
    }
    options ++ properties.collect {
      case (k, v) if TEXT_SERDE_PROPERTIES.contains(k) =>
        (LocalFilesNode.HIVE_SERDE_PROPERTY_PREFIX + k) -> v
    } ++ TEXT_HADOOP_SETTINGS.flatMap(key => Option(hadoopConf.get(key)).map(key -> _))
  }

  override def nodeName: String = s"NativeScan hive ${relation.tableMeta.qualifiedName}"

  override def doCanonicalize(): HiveTableScanExecTransformer = {
    val input: AttributeSeq = relation.output
    HiveTableScanExecTransformer(
      requestedAttributes.map(QueryPlan.normalizeExpressions(_, input)),
      relation.canonicalized.asInstanceOf[HiveTableRelation],
      QueryPlan.normalizePredicates(partitionPruningPred, input)
    )(sparkSession)
  }
}

object HiveTableScanExecTransformer {

  private val NULL_VALUE: Char = 0x00
  private val DEFAULT_FIELD_DELIMITER: Char = 0x01
  // The properties of org.apache.hadoop.hive.serde.serdeConstants that shape how a text table
  // is read, passed to the backend under their Hive names. skip.header.line.count and
  // skip.footer.line.count are not among them: Spark reads header and footer lines as rows.
  // Neither is collection.delim, which Hive 3 and later write and read, but Spark's built-in
  // Hive 2.3 ignores: it reads the collection delimiter from colelction.delim only.
  val TEXT_SERDE_PROPERTIES: Set[String] = Set(
    "serialization.lib",
    "field.delim",
    "serialization.format",
    "colelction.delim",
    "mapkey.delim",
    "escape.delim",
    "line.delim",
    "serialization.null.format",
    "serialization.last.column.takes.rest",
    "serialization.escape.crlf",
    "serialization.encoding",
    "serialization.extend.nesting.levels",
    "serialization.extend.additional.nesting.levels",
    "timestamp.formats"
  )
  // The session Hadoop settings that Spark's Hive reader honors for text files: the record
  // delimiter of TextInputFormat and the extended boolean literals of LazySimpleSerDe. They are
  // passed to the backend under their names, if set.
  val TEXT_HADOOP_SETTINGS: Seq[String] =
    Seq("textinputformat.record.delimiter", "hive.lazysimple.extended_boolean_literal")
  // The files that the scans offloaded from a HiveTableScanExec have listed. Validation offloads
  // the scan to a transformer of its own, so the transformer that runs lists the files again
  // otherwise.
  private val FILE_LISTING_TAG =
    TreeNodeTag[HivePartitionConverter.FileListing]("org.apache.gluten.hive.fileListing")
  val TEXT_INPUT_FORMAT_CLASS: Class[TextInputFormat] =
    Utils.classForName("org.apache.hadoop.mapred.TextInputFormat")
  val ORC_INPUT_FORMAT_CLASS: Class[OrcInputFormat] =
    Utils.classForName("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat")
  val PARQUET_INPUT_FORMAT_CLASS: Class[MapredParquetInputFormat] =
    Utils.classForName("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat")
  def isHiveTableScan(plan: SparkPlan): Boolean = {
    plan.isInstanceOf[HiveTableScanExec]
  }

  def apply(plan: SparkPlan): HiveTableScanExecTransformer = {
    plan match {
      case hiveTableScan: HiveTableScanExec =>
        val fileListing = hiveTableScan.getTagValue(FILE_LISTING_TAG).getOrElse {
          val listing = HivePartitionConverter.newFileListing()
          hiveTableScan.setTagValue(FILE_LISTING_TAG, listing)
          listing
        }
        new HiveTableScanExecTransformer(
          hiveTableScan.requestedAttributes,
          hiveTableScan.relation,
          hiveTableScan.partitionPruningPred)(hiveTableScan.session, fileListing)
      case _ =>
        throw new UnsupportedOperationException(
          s"Can't transform HiveTableScanExecTransformer from ${plan.getClass.getSimpleName}")
    }
  }
}
