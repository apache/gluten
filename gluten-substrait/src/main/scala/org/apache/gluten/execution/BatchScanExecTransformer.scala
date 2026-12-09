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
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.metrics.MetricsUpdater
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat
import org.apache.gluten.utils.FileIndexUtil

import org.apache.spark.Partition
import org.apache.spark.sql.catalyst.{FileSourceOptions, InternalRow}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.physical.UnknownPartitioning
import org.apache.spark.sql.catalyst.util.truncatedString
import org.apache.spark.sql.connector.catalog.Table
import org.apache.spark.sql.connector.read.{InputPartition, Scan}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExecShim, FileScan}
import org.apache.spark.sql.execution.datasources.v2.orc.OrcScan
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetScan
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.StructType

import com.google.common.base.Objects

import scala.collection.JavaConverters._

/** Columnar Based BatchScanExec. */
case class BatchScanExecTransformer(
    override val output: Seq[AttributeReference],
    @transient override val scan: Scan,
    override val runtimeFilters: Seq[Expression],
    override val keyGroupedPartitioning: Option[Seq[Expression]] = None,
    override val ordering: Option[Seq[SortOrder]] = None,
    @transient override val table: Table,
    override val commonPartitionValues: Option[Seq[(InternalRow, Int)]] = None,
    override val applyPartialClustering: Boolean = false,
    override val replicatePartitions: Boolean = false,
    override val pushDownFilters: Option[Seq[Expression]] = None,
    override val requiredMapSubfields: Map[String, Seq[SubfieldPath]] = Map.empty)
  extends BatchScanExecTransformerBase(
    output,
    scan,
    runtimeFilters,
    keyGroupedPartitioning,
    ordering,
    table,
    commonPartitionValues,
    applyPartialClustering,
    replicatePartitions) {

  protected[this] def supportsBatchScan(scan: Scan): Boolean = {
    scan.isInstanceOf[FileScan]
  }

  override def doCanonicalize(): BatchScanExecTransformer = {
    this.copy(
      output = output.map(QueryPlan.normalizeExpressions(_, output)),
      runtimeFilters = QueryPlan.normalizePredicates(
        runtimeFilters.filterNot(_ == DynamicPruningExpression(Literal.TrueLiteral)),
        output),
      keyGroupedPartitioning = keyGroupedPartitioning.map(
        _.map(QueryPlan.normalizeExpressions(_, output))),
      pushDownFilters = pushDownFilters.map(QueryPlan.normalizePredicates(_, output))
    )
  }

  override def withNewPushdownFilters(filters: Seq[Expression]): BatchScanExecTransformerBase = {
    this.copy(pushDownFilters = Some(filters))
  }

  override def supportsMapKeyPruning: Boolean = true

  override def withRequiredMapSubfields(
      subfields: Map[String, Seq[SubfieldPath]]): BatchScanExecTransformerBase = {
    this.copy(requiredMapSubfields = subfields)
  }

  override def withOutput(newOutput: Seq[AttributeReference]): BatchScanExecTransformerBase = {
    this.copy(output = newOutput)
  }
}

abstract class BatchScanExecTransformerBase(
    override val output: Seq[AttributeReference],
    @transient override val scan: Scan,
    override val runtimeFilters: Seq[Expression],
    override val keyGroupedPartitioning: Option[Seq[Expression]] = None,
    override val ordering: Option[Seq[SortOrder]] = None,
    @transient override val table: Table,
    override val commonPartitionValues: Option[Seq[(InternalRow, Int)]] = None,
    override val applyPartialClustering: Boolean = false,
    override val replicatePartitions: Boolean = false)
  extends BatchScanExecShim(
    output,
    scan,
    runtimeFilters,
    keyGroupedPartitioning,
    ordering,
    table,
    commonPartitionValues = commonPartitionValues,
    applyPartialClustering = applyPartialClustering,
    replicatePartitions = replicatePartitions
  )
  with BasicScanExecTransformer {

  // Note: "metrics" is made transient to avoid sending driver-side metrics to tasks.
  @transient override lazy val metrics: Map[String, SQLMetric] =
    BackendsApiManager.getMetricsApiInstance.genBatchScanTransformerMetrics(
      sparkContext) ++ customMetrics

  override def scanFilters: Seq[Expression] = scan match {
    case fileScan: FileScan => fileScan.dataFilters
    case _ =>
      // todo: support other DSv2 scan
      Seq.empty
  }

  override def getMetadataColumns(): Seq[AttributeReference] = Seq.empty

  override def getPartitions: Seq[Partition] = finalPartitions

  override def getPartitionWithReadFileFormats: Seq[(Partition, ReadFileFormat)] =
    finalPartitions.map((_, fileFormat))

  override def getPartitionSchema: StructType = scan match {
    case fileScan: FileScan => fileScan.readPartitionSchema
    case _ => new StructType()
  }

  override def getDataSchema: StructType = scan match {
    case fileScan: FileScan => fileScan.readDataSchema
    case _ => new StructType()
  }

  override def getReadOptions: Map[String, String] = {
    scan match {
      case parquetScan: ParquetScan => parquetScan.options.asCaseSensitiveMap.asScala.toMap
      case orcScan: OrcScan => orcScan.options.asCaseSensitiveMap.asScala.toMap
      case _ => Map.empty
    }
  }

  override protected def ignoreCorruptFiles: Boolean = scan match {
    case _: ParquetScan | _: OrcScan => new FileSourceOptions(getReadOptions).ignoreCorruptFiles
    case _ => false
  }

  override def getRootPathsInternal: Seq[String] = {
    scan match {
      case fileScan: FileScan =>
        FileIndexUtil.getRootPath(fileScan.fileIndex)
      case _ => Seq.empty
    }
  }

  protected[this] def supportsBatchScan(scan: Scan): Boolean

  override def doValidateInternal(): ValidationResult = {
    if (!supportsBatchScan(scan)) {
      return ValidationResult.failed(s"Unsupported scan $scan")
    }

    scan match {
      case fileScan: FileScan =>
        val defaultsValidation = validateExistenceDefaults(fileScan.readDataSchema)
        if (!defaultsValidation.ok()) {
          return defaultsValidation
        }
      case _ =>
    }

    if (pushedAggregate.nonEmpty) {
      return ValidationResult.failed(s"Unsupported aggregation push down for $scan.")
    }

    val hasRowIndexColumn =
      SparkShimLoader.getSparkShims.findRowIndexColumnIndexInSchema(schema) >= 0 ||
        output.exists(isRowIndexMetadataColumn)
    if (
      hasRowIndexColumn &&
      !BackendsApiManager.getSettings.supportNativeRowIndexColumn()
    ) {
      return ValidationResult.failed("Unsupported row index column scan in native.")
    }

    if (hasUnsupportedColumns) {
      return ValidationResult.failed(s"Unsupported columns scan in native.")
    }

    super.doValidateInternal()
  }

  override def metricsUpdater(): MetricsUpdater =
    BackendsApiManager.getMetricsApiInstance.genBatchScanTransformerMetricsUpdater(metrics)

  protected def partitionsAfterRuntimeFiltering: Seq[Seq[InputPartition]] = filteredPartitions

  @transient protected lazy val finalPartitions: Seq[Partition] = {
    val orderedPartitions =
      SparkShimLoader.getSparkShims.orderPartitions(
        this,
        scan,
        keyGroupedPartitioning,
        partitionsAfterRuntimeFiltering,
        outputPartitioning,
        commonPartitionValues,
        applyPartialClustering,
        replicatePartitions
      )

    val target = GlutenConfig.get.batchScanMaxInputPartitions
    val taskPartitions =
      if (
        orderedPartitions.size > target &&
        // Coalescing changes task boundaries. Only do it when Spark does not advertise a
        // distribution whose partition groups must remain aligned, such as key-grouped
        // partitioning used by storage-partitioned joins.
        outputPartitioning.isInstanceOf[UnknownPartitioning]
      ) {
        Seq.tabulate(target) {
          index =>
            val from = index * orderedPartitions.size / target
            val until = (index + 1) * orderedPartitions.size / target
            orderedPartitions.slice(from, until).flatten
        }
      } else {
        orderedPartitions
      }

    taskPartitions.zipWithIndex.map {
      case (inputPartitions, index) => new SparkDataSourceRDDPartition(index, inputPartitions)
    }
  }

  @transient override lazy val fileFormat: ReadFileFormat =
    BackendsApiManager.getSettings.getSubstraitReadFileFormatV2(scan)

  override def equals(other: Any): Boolean = other match {
    case other: BatchScanExecTransformerBase =>
      this.keyGroupedPartitioning == other.keyGroupedPartitioning &&
      this.pushDownFilters == other.pushDownFilters &&
      this.requiredMapSubfields == other.requiredMapSubfields &&
      super.equals(other)
    case _ =>
      false
  }

  override def hashCode(): Int =
    Objects.hashCode(
      batch,
      runtimeFilters,
      keyGroupedPartitioning,
      pushDownFilters,
      requiredMapSubfields)

  /** Return a copy of this scan with a new output schema. */
  def withOutput(newOutput: Seq[AttributeReference]): BatchScanExecTransformerBase

  override def simpleString(maxFields: Int): String = {
    val truncatedOutputString = truncatedString(output, "[", ", ", "]", maxFields)
    val runtimeFiltersString = s"RuntimeFilters: ${runtimeFilters.mkString("[", ",", "]")}"
    val nativeFiltersString = s"NativeFilters: ${filterExprs().mkString("[", ",", "]")}"
    val result = s"$nodeName$truncatedOutputString ${scan.description()}" +
      s" $runtimeFiltersString $nativeFiltersString"
    redact(result)
  }

  override def nodeName: String = {
    // Table is added in BatchScanExec since Spark3.4.
    if (table == null) {
      s"${getClass.getSimpleName}"
    } else {
      s"${getClass.getSimpleName} ${table.name()}".trim
    }
  }
}
