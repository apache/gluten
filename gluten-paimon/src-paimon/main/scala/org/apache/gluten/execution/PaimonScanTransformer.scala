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

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.substrait.rel.{PaimonLocalFilesBuilder, SplitInfo}
import org.apache.gluten.substrait.rel.LocalFilesNode.ColumnMappingMode
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.Partition
import org.apache.spark.rdd.RDD
import org.apache.spark.softaffinity.SoftAffinity
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.catalog.ExternalCatalogUtils
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, DynamicPruningExpression, Expression, Literal}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.Table
import org.apache.spark.sql.connector.read.{InputPartition, Scan}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, PaimonRuntimeFiltering}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.apache.spark.sql.vectorized.ColumnarBatch

import com.google.protobuf.ByteString
import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions
import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions.{PaimonDeletionFile, PaimonSplitReadSpec}
import org.apache.paimon.CoreOptions
import org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH
import org.apache.paimon.io.DataOutputSerializer
import org.apache.paimon.spark.{PaimonInputPartition, PaimonScan}
import org.apache.paimon.table.{DataTable, FileStoreTable}
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.utils.InternalRowPartitionComputer

import java.lang.{Long => JLong}
import java.util.{HashMap => JHashMap, Map => JMap}

import scala.collection.JavaConverters._
import scala.collection.mutable

case class PaimonScanTransformer(
    override val output: Seq[AttributeReference],
    @transient override val scan: Scan,
    override val runtimeFilters: Seq[Expression],
    @transient override val table: Table,
    override val keyGroupedPartitioning: Option[Seq[Expression]] = None,
    override val commonPartitionValues: Option[Seq[(InternalRow, Int)]] = None,
    override val pushDownFilters: Option[Seq[Expression]] = None,
    sdkFormats: Option[Set[String]] = None)
  extends BatchScanExecTransformerBase(
    output = output,
    scan = scan,
    runtimeFilters = runtimeFilters,
    table = table,
    keyGroupedPartitioning = keyGroupedPartitioning,
    commonPartitionValues = commonPartitionValues
  ) {

  @transient private lazy val paimonScan = scan match {
    case p: PaimonScan => p
    case _ => throw new GlutenNotSupportException("Only support PaimonScan.")
  }
  @transient private lazy val fileStore = paimonScan.table.asInstanceOf[FileStoreTable]
  private lazy val coreOptions: CoreOptions = paimonScan.table match {
    case t: DataTable => t.coreOptions()
    case _ => throw new GlutenNotSupportException("Only support Paimon DataTable.")
  }

  private def paimonCppEnabled: Boolean = sdkFormats.exists(_.nonEmpty)

  @transient private lazy val readPlanner = new PaimonReadPlanner(
    fileStore,
    scan.readSchema(),
    rawFormat)

  @transient private lazy val sdkReadSpec: PaimonSplitReadSpec = {
    val readSchema = scan.readSchema()
    val spec = PaimonSplitReadSpec.newBuilder()
      .setTablePath(fileStore.location().toString)
      .setBranch(Option(coreOptions.branch()).getOrElse(""))
      // Spark tasks provide parallelism. Keep the SDK's Parquet decoder on the calling
      // thread and size its output for Gluten. Explicit Paimon options take precedence.
      .putReadOptions(CoreOptions.READ_BATCH_SIZE.key(), glutenConf.maxBatchSize.toString)
      .putReadOptions("parquet.read.executor.thread-count", "0")
      .putAllReadOptions(fileStore.options())
      .setTableSchema(fileStore.schema().toString)
      .addAllReadFields(readSchema.fieldNames.toSeq.asJava)
    def addFieldNames(dataType: DataType): Unit = dataType match {
      case struct: StructType =>
        struct.foreach {
          field =>
            val normalized = ConverterUtils.normalizeColName(field.name)
            if (normalized != field.name) {
              spec.putNormalizedFieldNames(field.name, normalized)
            }
            addFieldNames(field.dataType)
        }
      case ArrayType(element, _) => addFieldNames(element)
      case MapType(key, value, _) =>
        addFieldNames(key)
        addFieldNames(value)
      case _ =>
    }
    addFieldNames(readSchema)
    PaimonPredicateConverter.addPredicates(
      spec,
      fileStore.schema().logicalRowType(),
      paimonScan.pushedDataFilters,
      pushDownFilters.getOrElse(Seq.empty))
    if (spec.getBranch.nonEmpty && spec.getBranch != DEFAULT_MAIN_BRANCH) {
      spec.setTableSchemaPath(
        fileStore.schemaManager().toSchemaPath(fileStore.schema().id()).toString)
    }
    spec.build()
  }

  @transient private lazy val sdkValidationFailure =
    Option(PaimonReadJniWrapper.validateRead(sdkReadSpec.toByteArray))

  @transient private lazy val projectedSchemas = {
    val partitionKeys = paimonScan.table.partitionKeys().asScala.toSet
    val (partition, data) = paimonScan.readSchema().partition(f => partitionKeys.contains(f.name))
    (StructType(partition), StructType(data))
  }
  override def getPartitionSchema: StructType = projectedSchemas._1
  override def getDataSchema: StructType = projectedSchemas._2

  override protected def partitionsAfterRuntimeFiltering: Seq[Seq[InputPartition]] = {
    if (sdkFormats.isDefined && runtimeFilters.nonEmpty) {
      // A new Paimon scan could select a later snapshot with different reader requirements.
      PaimonRuntimeFiltering.prune(paimonScan, runtimeFilters, partitions)
    } else {
      super.partitionsAfterRuntimeFiltering
    }
  }

  override def withNewPushdownFilters(filters: Seq[Expression]): PaimonScanTransformer = {
    this.copy(pushDownFilters = Some(filters))
  }

  override def withOutput(newOutput: Seq[AttributeReference]): BatchScanExecTransformerBase = {
    this.copy(output = newOutput)
  }

  private lazy val rawFormat: ReadFileFormat = {
    val formatStr = coreOptions.fileFormatString()
    if ("parquet".equalsIgnoreCase(formatStr)) {
      ReadFileFormat.ParquetReadFormat
    } else if ("orc".equalsIgnoreCase(formatStr)) {
      ReadFileFormat.OrcReadFormat
    } else {
      ReadFileFormat.UnknownFormat
    }
  }

  // The SDK uses its own format plugins. Apply the Hive reader's format/type
  // validation only when deciding whether a physical file can use that reader.
  @transient private lazy val rawFormatSupported = !paimonCppEnabled ||
    validateScanFormat(rawFormat).ok()

  override lazy val fileFormat: ReadFileFormat =
    if (rawFormatSupported) rawFormat else ReadFileFormat.PaimonReadFormat

  private def useRaw(split: DataSplit): Boolean =
    if (sdkFormats.isEmpty) split.rawConvertible()
    else rawFormatSupported && readPlanner.canReadRaw(split, paimonCppEnabled)

  override def doValidateInternal(): ValidationResult = {
    if (!scan.isInstanceOf[PaimonScan]) {
      return ValidationResult.failed("Only support PaimonScan.")
    }
    if (!paimonScan.table.isInstanceOf[FileStoreTable]) {
      return ValidationResult.failed(
        s"Not support Paimon ${paimonScan.table.getClass.getSimpleName} table.")
    }
    if (coreOptions.queryAuthEnabled()) {
      return ValidationResult.failed("Paimon query authorization requires the catalog reader.")
    }
    if (!paimonCppEnabled && rawFormat == ReadFileFormat.UnknownFormat) {
      return ValidationResult.failed("Only support parquet/orc Paimon table.")
    }
    if (
      !paimonCppEnabled && (!fileStore.primaryKeys().isEmpty || coreOptions.deletionVectorsEnabled())
    ) {
      return ValidationResult.failed("Not support Paimon PK/DV table.")
    }
    sdkFormats.flatMap(validateNativeRead) match {
      case Some(reason) => ValidationResult.failed(reason)
      case None => super.doValidateInternal()
    }
  }

  private def validateNativeRead(formats: Set[String]): Option[String] = {
    val descriptors = coreOptions.blobDescriptorField().asScala.toSet
    if (
      descriptors.nonEmpty && !coreOptions.blobAsDescriptor() && (
        scan.readSchema().fieldNames.exists(descriptors.contains) ||
          pushDownFilters.iterator.flatten.flatMap(_.references.iterator).exists(
            a => descriptors.contains(a.name)) ||
          paimonScan.pushedDataFilters.exists(PaimonPredicateConverter.referencesAny(
            _,
            descriptors)))
    ) {
      return Some(
        "Reading the contents of inline BLOB descriptors requires the Paimon Java reader.")
    }
    if (
      !readPlanner.supportsProjection ||
      output.exists(attr => !fileStore.schema().logicalRowType().containsField(attr.name))
    ) {
      return Some("Native Paimon scan cannot supply metadata or rewritten fields.")
    }
    // Paimon uses TopN and limit for best-effort split pruning. Spark retains
    // the final operators. A pushed search also supplies index results to the reader.
    if (paimonScan.pushedVectorSearch.nonEmpty || paimonScan.pushedFullTextSearch.nonEmpty) {
      return Some("Native Paimon scan cannot reproduce this pushed search.")
    }
    // Runtime filters prune these same splits after their subqueries finish.
    val batchSplits = inputPartitions.iterator.flatMap {
      case p: PaimonInputPartition => p.splits
      case _ => return Some("Native Paimon scan requires Paimon input partitions.")
    }.map {
      case s: DataSplit if !s.isStreaming => s
      case _ => return Some("Native Paimon scan requires batch DataSplits.")
    }.toVector
    if (glutenConf.scanFileSchemeValidationEnabled) {
      val paths = PaimonReadPlanner.fileSystemPaths(fileStore.location().toString, batchSplits)
      val reason = BackendsApiManager.getSettings.validateScanFileSchemes(paths)
      if (reason.isDefined) return reason
    }
    val sdkSplits = batchSplits.iterator.filterNot(useRaw)
    if (!sdkSplits.hasNext) None
    else if (formats.isEmpty) Some("Paimon split requires the paimon-cpp reader.")
    else readPlanner.sdkFallbackReason(sdkSplits, formats).orElse(sdkValidationFailure)
  }

  override def doExecuteColumnar(): RDD[ColumnarBatch] = throw new UnsupportedOperationException()

  override def getSplitInfosFromPartitions(
      partitions: Seq[(Partition, ReadFileFormat)]): Seq[SplitInfo] = {
    val partitionComputer = new InternalRowPartitionComputer(
      ExternalCatalogUtils.DEFAULT_PARTITION_NAME,
      fileStore.schema().logicalPartitionType(),
      fileStore.partitionKeys.asScala.toArray,
      false)
    partitions.map { case (partition, _) => partitionToSplitInfo(partition, partitionComputer) }
  }

  private def partitionToSplitInfo(
      partition: Partition,
      partitionComputer: InternalRowPartitionComputer): SplitInfo = {
    partition match {
      case p: SparkDataSourceRDDPartition =>
        val paths = mutable.ListBuffer.empty[String]
        val starts = mutable.ListBuffer.empty[JLong]
        val lengths = mutable.ListBuffer.empty[JLong]
        val partitionColumns = mutable.ListBuffer.empty[JMap[String, String]]

        val paimonFiles = mutable.ArrayBuffer.empty[(Int, PaimonReadOptions)]
        def addFile(path: String, start: Long, length: Long, values: JMap[String, String]): Unit = {
          paths += path
          starts += start
          lengths += length
          partitionColumns += values
        }
        p.inputPartitions.foreach {
          case partition: PaimonInputPartition =>
            partition.splits.foreach {
              split =>
                val dataSplit = split.asInstanceOf[DataSplit]
                val partitionCols = partitionComputer.generatePartValues(dataSplit.partition())
                if (useRaw(dataSplit)) {
                  val rawFiles = dataSplit.convertToRawFiles().get().asScala
                  if (paimonCppEnabled) {
                    dataSplit.deletionFiles().ifPresent(_.asScala.zipWithIndex.foreach {
                      case (d, i) if d != null =>
                        val deletion = PaimonDeletionFile.newBuilder()
                          .setPath(d.path()).setOffset(d.offset()).setLength(d.length())
                        Option(d.cardinality()).foreach(n => deletion.setCardinality(n.longValue()))
                        paimonFiles += ((
                          paths.size + i,
                          PaimonReadOptions.newBuilder().setDeletionFile(deletion).build()))
                      case _ =>
                    })
                  }
                  rawFiles.foreach(
                    file => addFile(file.path(), file.offset(), file.length(), partitionCols))
                } else {
                  require(paimonCppEnabled, "Unexpected Paimon split requiring paimon-cpp")
                  val bytes = new DataOutputSerializer(1024)
                  dataSplit.serialize(bytes)
                  val spec = sdkReadSpec.toBuilder
                    .setSerializedDataSplit(ByteString.copyFrom(bytes.getCopyOfBuffer))
                    .build()
                  paimonFiles += ((
                    paths.size,
                    PaimonReadOptions.newBuilder().setSplitReadSpec(spec).build()))
                  addFile(spec.getTablePath, 0L, 0L, partitionCols)
                }
            }
          case o =>
            throw new GlutenNotSupportException(s"Unsupported input partition type: $o")
        }

        val localFiles = PaimonLocalFilesBuilder.makePaimonLocalFiles(
          p.index,
          paths.asJava,
          starts.asJava,
          lengths.asJava,
          partitionColumns.asJava,
          rawFormat,
          SoftAffinity
            .getFilePartitionLocations(paths.toArray, p.preferredLocations())
            .toList
            .asJava,
          new JHashMap[String, String]()
        )
        paimonFiles.foreach { case (index, options) => localFiles.setPaimonRead(index, options) }
        // Spark executes CHAR/VARCHAR as strings. Preserve Paimon's logical types in
        // the SDK read spec and use Spark's physical representation in Substrait.
        localFiles.setFileSchema(
          CharVarcharUtils.replaceCharVarcharWithStringInSchema(getDataSchema))
        if (rawFormat != ReadFileFormat.UnknownFormat) {
          localFiles.setColumnMappingMode(ColumnMappingMode.NAME)
        }
        localFiles
      case _ => throw new GlutenNotSupportException()
    }
  }

  override def doCanonicalize(): PaimonScanTransformer = {
    this.copy(
      output = output.map(QueryPlan.normalizeExpressions(_, output)),
      runtimeFilters = QueryPlan.normalizePredicates(
        runtimeFilters.filterNot(_ == DynamicPruningExpression(Literal.TrueLiteral)),
        output),
      pushDownFilters = pushDownFilters.map(QueryPlan.normalizePredicates(_, output))
    )
  }

  override protected[this] def supportsBatchScan(scan: Scan): Boolean =
    PaimonScanTransformer.supportsBatchScan(scan)
}

object PaimonScanTransformer {
  def apply(batchScan: BatchScanExec): PaimonScanTransformer = {
    new PaimonScanTransformer(
      batchScan.output,
      batchScan.scan,
      batchScan.runtimeFilters,
      table = batchScan.table,
      keyGroupedPartitioning = batchScan.keyGroupedPartitioning,
      commonPartitionValues = SparkShimLoader.getSparkShims.getCommonPartitionValues(batchScan)
    )
  }

  def supportsBatchScan(scan: Scan): Boolean = {
    scan.getClass == classOf[PaimonScan]
  }
}
