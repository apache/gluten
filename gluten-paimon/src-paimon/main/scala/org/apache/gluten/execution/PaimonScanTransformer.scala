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

import org.apache.gluten.exception.GlutenNotSupportException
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
import org.apache.spark.sql.connector.catalog.{Table => SparkTable}
import org.apache.spark.sql.connector.read.{InputPartition, Scan}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, PaimonRuntimeFiltering}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch

import com.google.protobuf.ByteString
import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions
import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions.{PaimonDeletionFile, PaimonSplitReadSpec}
import io.substrait.proto.ReadRel.LocalFiles.PaimonScanSpec
import org.apache.paimon.CoreOptions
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
    @transient override val table: SparkTable,
    override val keyGroupedPartitioning: Option[Seq[Expression]] = None,
    override val commonPartitionValues: Option[Seq[(InternalRow, Int)]] = None,
    override val pushDownFilters: Option[Seq[Expression]] = None,
    readPlanner: Option[PaimonReadPlanner] = None)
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

  private def sdkEnabled: Boolean = readPlanner.exists(_.sdkEnabled)

  @transient private lazy val projectedSchemas = {
    val partitionKeys = paimonScan.table.partitionKeys().asScala.toSet
    val (partition, data) = paimonScan.readSchema().partition(f => partitionKeys.contains(f.name))
    (StructType(partition), StructType(data))
  }
  override def getPartitionSchema: StructType = projectedSchemas._1
  override def getDataSchema: StructType = projectedSchemas._2

  override protected def partitionsAfterRuntimeFiltering: Seq[Seq[InputPartition]] = {
    if (readPlanner.isDefined && runtimeFilters.nonEmpty) {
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
  @transient private lazy val rawFormatSupported = !sdkEnabled ||
    validateScanFormat(rawFormat).ok()

  override lazy val fileFormat: ReadFileFormat =
    if (rawFormatSupported) rawFormat else ReadFileFormat.PaimonReadFormat

  @transient private lazy val readPlan = readPlanner.map(planSnapshot)

  private def planSnapshot(planner: PaimonReadPlanner): Either[String, PaimonReadPlan] = {
    if (output.exists(attr => !fileStore.schema().logicalRowType().containsField(attr.name))) {
      return Left("Native Paimon scan cannot supply metadata fields.")
    }
    // Search results may contain extra index data required by the Java reader.
    if (paimonScan.pushedVectorSearch.nonEmpty || paimonScan.pushedFullTextSearch.nonEmpty) {
      return Left("Native Paimon scan cannot reproduce this pushed search.")
    }
    val splits = inputPartitions.iterator.flatMap {
      case p: PaimonInputPartition => p.splits
      case _ => return Left("Native Paimon scan requires Paimon input partitions.")
    }.map {
      case s: DataSplit if !s.isStreaming => s
      case _ => return Left("Native Paimon scan requires batch DataSplits.")
    }.toVector
    planner.plan(
      paimonScan,
      splits,
      if (rawFormatSupported) rawFormat else ReadFileFormat.UnknownFormat,
      pushDownFilters.getOrElse(Seq.empty))
  }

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
    if (!sdkEnabled && rawFormat == ReadFileFormat.UnknownFormat) {
      return ValidationResult.failed("Only support parquet/orc Paimon table.")
    }
    if (!sdkEnabled && (!fileStore.primaryKeys().isEmpty || coreOptions.deletionVectorsEnabled())) {
      return ValidationResult.failed("Not support Paimon PK/DV table.")
    }
    readPlan match {
      case Some(Left(reason)) => ValidationResult.failed(reason)
      case _ => super.doValidateInternal()
    }
  }

  override def doExecuteColumnar(): RDD[ColumnarBatch] = throw new UnsupportedOperationException()

  override def getSplitInfosFromPartitions(
      partitions: Seq[(Partition, ReadFileFormat)]): Seq[SplitInfo] = {
    val reader: DataSplit => PaimonReadPlan.Reader = readPlan match {
      case Some(Right(plan)) => plan.reader
      case Some(Left(reason)) => throw new GlutenNotSupportException(reason)
      case None =>
        // Backends without a split planner retain their existing raw-file path.
        val computer = new InternalRowPartitionComputer(
          ExternalCatalogUtils.DEFAULT_PARTITION_NAME,
          fileStore.schema().logicalPartitionType(),
          fileStore.partitionKeys.asScala.toArray,
          false)
        split => PaimonReadPlan.Raw(computer.generatePartValues(split.partition()))
    }
    partitions.map { case (partition, _) => partitionToSplitInfo(partition, reader) }
  }

  private def partitionToSplitInfo(
      partition: Partition,
      reader: DataSplit => PaimonReadPlan.Reader): SplitInfo = {
    partition match {
      case p: SparkDataSourceRDDPartition =>
        val paths = mutable.ListBuffer.empty[String]
        val starts = mutable.ListBuffer.empty[JLong]
        val lengths = mutable.ListBuffer.empty[JLong]
        val partitionColumns = mutable.ListBuffer.empty[JMap[String, String]]

        var scanSpec = Option.empty[PaimonScanSpec]
        var firstSdkPath = Option.empty[String]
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
                reader(dataSplit) match {
                  case PaimonReadPlan.Raw(values) =>
                    val rawFiles = dataSplit.convertToRawFiles().get().asScala
                    if (sdkEnabled) {
                      dataSplit.deletionFiles().ifPresent(_.asScala.zipWithIndex.foreach {
                        case (d, i) if d != null =>
                          val deletion = PaimonDeletionFile.newBuilder()
                            .setPath(d.path()).setOffset(d.offset()).setLength(d.length())
                          Option(d.cardinality()).foreach(
                            n => deletion.setCardinality(n.longValue()))
                          paimonFiles += ((
                            paths.size + i,
                            PaimonReadOptions.newBuilder().setDeletionFile(deletion).build()))
                        case _ =>
                      })
                    }
                    rawFiles.foreach(
                      file => addFile(file.path(), file.offset(), file.length(), values))
                  case sdk: PaimonReadPlan.Sdk =>
                    if (scanSpec.isEmpty) scanSpec = Some(sdk.spec)
                    // Soft affinity hashes the first file. Keep the table path in the
                    // serialized split, but schedule by the first physical data file.
                    if (paths.isEmpty) {
                      firstSdkPath = Some(PaimonScanTransformer.affinityPath(dataSplit))
                    }
                    val bytes = new DataOutputSerializer(1024)
                    dataSplit.serialize(bytes)
                    val splitSpec = PaimonSplitReadSpec.newBuilder()
                      .setSerializedDataSplit(ByteString.copyFrom(bytes.getCopyOfBuffer))
                    paimonFiles += ((
                      paths.size,
                      PaimonReadOptions.newBuilder().setSplitReadSpec(splitSpec).build()))
                    addFile(sdk.spec.getTablePath, 0L, 0L, java.util.Collections.emptyMap())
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
            .getFilePartitionLocations(
              firstSdkPath.orElse(paths.headOption).toArray,
              p.preferredLocations())
            .toList
            .asJava,
          new JHashMap[String, String]()
        )
        scanSpec.foreach(localFiles.setPaimonScan)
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
  private[execution] def affinityPath(split: DataSplit): String = {
    val bucket = split.bucketPath()
    split.dataFiles().asScala.headOption match {
      case Some(file) => file.externalPath().orElseGet(() => s"$bucket/${file.fileName()}")
      case None => bucket
    }
  }

  def apply(batchScan: BatchScanExec): PaimonScanTransformer = apply(batchScan, None)

  def apply(batchScan: BatchScanExec, planner: Option[PaimonReadPlanner]): PaimonScanTransformer = {
    new PaimonScanTransformer(
      batchScan.output,
      batchScan.scan,
      batchScan.runtimeFilters,
      table = batchScan.table,
      keyGroupedPartitioning = batchScan.keyGroupedPartitioning,
      commonPartitionValues = SparkShimLoader.getSparkShims.getCommonPartitionValues(batchScan),
      readPlanner = planner
    )
  }

  def supportsBatchScan(scan: Scan): Boolean = {
    scan.getClass == classOf[PaimonScan]
  }
}
