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

import org.apache.gluten.delta.{DeletionVectorReadMetrics, DeltaDeletionVectorScanInfo}
import org.apache.gluten.extension.DeltaPostTransformRules
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.substrait.rel.{DeltaLocalFilesBuilder, LocalFilesNode, SplitInfo}
import org.apache.gluten.substrait.rel.LocalFilesNode.ColumnMappingMode
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.Partition
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression, FileSourceConstantMetadataAttribute}
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.connector.read.streaming.SparkDataStream
import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaParquetFileFormat, IdMapping, NameMapping, NoMapping}
import org.apache.spark.sql.delta.files.{CdcAddFileIndex, TahoeFileIndex, TahoeRemoveFileIndex}
import org.apache.spark.sql.delta.stats.PreparedDeltaFileIndex
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.{FilePartition, HadoopFsRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, MetadataBuilder, StructType}
import org.apache.spark.util.collection.BitSet

import scala.collection.JavaConverters._

case class DeltaScanTransformer(
    @transient override val relation: HadoopFsRelation,
    @transient stream: Option[SparkDataStream],
    override val output: Seq[Attribute],
    override val requiredSchema: StructType,
    override val partitionFilters: Seq[Expression],
    override val optionalBucketSet: Option[BitSet],
    override val optionalNumCoalescedBuckets: Option[Int],
    override val dataFilters: Seq[Expression],
    override val tableIdentifier: Option[TableIdentifier],
    override val disableBucketedScan: Boolean = false,
    override val pushDownFilters: Option[Seq[Expression]] = None,
    override val requiredMapSubfields: Map[String, Seq[SubfieldPath]] = Map.empty)
  extends FileSourceScanExecTransformerBase(
    relation,
    stream,
    output,
    requiredSchema,
    partitionFilters,
    optionalBucketSet,
    optionalNumCoalescedBuckets,
    dataFilters,
    tableIdentifier,
    disableBucketedScan
  ) {

  override lazy val fileFormat: ReadFileFormat = ReadFileFormat.ParquetReadFormat

  override protected def additionalScanMetrics: Map[String, SQLMetric] = Map(
    "dvDescriptorPreparationTime" ->
      SQLMetrics.createNanoTimingMetric(
        sparkContext,
        "Delta deletion vector descriptor preparation time"),
    "dvDescriptorCount" ->
      SQLMetrics.createMetric(sparkContext, "Delta deletion vector descriptor count"),
    "dvPayloadReadTime" ->
      SQLMetrics.createNanoTimingMetric(sparkContext, "Delta deletion vector payload read time"),
    "dvPayloadReadBytes" ->
      SQLMetrics.createSizeMetric(sparkContext, "Delta deletion vector payload bytes read"),
    "dvPayloadReadAttempts" ->
      SQLMetrics.createMetric(sparkContext, "Delta deletion vector payload read attempts")
  )

  @transient private lazy val deletionVectorReadMetrics =
    DeletionVectorReadMetrics(
      metrics("dvPayloadReadTime"),
      metrics("dvPayloadReadBytes"),
      metrics("dvPayloadReadAttempts"))

  // Delta CDF over a deletion-vector-enabled table needs DV-aware, row-level reconciliation that
  // the native scan path does not do yet: it would surface rows that are still live (not covered
  // by the DV) as CDF `delete` change rows. Fall back to Spark for both CDF scan sides -- the add
  // side (`CdcAddFileIndex`) and the remove side (`TahoeRemoveFileIndex`) -- whenever the touched
  // files carry DVs. Normal (non-CDF) DV scans are unaffected: those apply the DV natively through
  // the per-file split-info handoff and never reach this guard.
  override protected def doValidateInternal(): ValidationResult = {
    // Delta adds Parquet field IDs during the post-transform schema rewrite, after validation.
    // Check the mapping mode here rather than relying on the generic scan's hasFieldIds check.
    relation.fileFormat match {
      case format: DeltaParquetFileFormat if format.columnMappingMode == IdMapping =>
        return ValidationResult.failed(DeltaScanTransformer.ID_MAPPING_UNSUPPORTED)
      case _ =>
    }
    if (cdfFilesHaveDeletionVectors) {
      return ValidationResult.failed(DeltaScanTransformer.DELETION_VECTOR_UNSUPPORTED)
    }
    super.doValidateInternal()
  }

  override protected def getValidationDataSchema: StructType = relation.fileFormat match {
    case d: DeltaParquetFileFormat
        if d.columnMappingMode == NameMapping &&
          !DeltaPostTransformRules.isColumnMappingRuleApplied(this) =>
      val physicalSchema = DeltaColumnMapping.createPhysicalSchema(
        relation.dataSchema,
        d.referenceSchema,
        d.columnMappingMode)
      DeltaScanTransformer.stripParquetFieldIds(physicalSchema).asInstanceOf[StructType]
    case _ => getDataSchema
  }

  private def cdfFilesHaveDeletionVectors: Boolean = relation.location match {
    case index: TahoeRemoveFileIndex =>
      index.filesByVersion.exists(_.actions.exists(_.deletionVector != null))
    case index: CdcAddFileIndex =>
      index.addFiles.exists(_.deletionVector != null)
    case _ => false
  }

  // For Delta column-mapping tables, `dataFilters` on the scan node are LOGICAL-named so Delta's
  // file index (`PreparedDeltaFileIndex.matchingFiles`, `Snapshot.filesForScan`) can do partition
  // pruning and stats-based file skipping -- both resolve filter attrs against logical schemas.
  //
  // The native (Velox) side, however, must see PHYSICAL names: `output` and `dataSchema` are
  // physical (so the parquet reader finds the right column), and `BasicScanExecTransformer`
  // matches `scanFilters` against `pushDownFilters` (built from a `Filter` that references the
  // physical-named scan output) by `AttributeReference.equals`, which compares names. Without
  // this override, the logical-named `scanFilters` and physical-named `pushDownFilters` would
  // never match, causing duplicate filter evaluation in the substrait plan.
  //
  // Translate by exprId match against `output` rather than by re-running Delta's column-mapping
  // helpers; exprIds are stable across the post-transform rewrite and don't require a second
  // metadata lookup.
  //
  // See `DeltaPostTransformRules.transformColumnMappingPlan` for the full picture of which
  // fields stay logical vs. become physical, and the longer-term cleanup direction (do all
  // physical translation at substrait emission time so this override and the alias-back
  // ProjectExec both go away).
  //
  // Filters on constant `_metadata` fields, such as `base_row_id` or `file_name`, are not pushed
  // into the native scan (see `isNativeScanFilter`).
  override lazy val scanFilters: Seq[Expression] = {
    val filters = relation.fileFormat match {
      case d: DeltaParquetFileFormat if d.columnMappingMode != NoMapping =>
        val physicalByExprId =
          output.collect { case ar: AttributeReference => ar.exprId -> ar }.toMap
        dataFilters.map(_.transformDown {
          case ar: AttributeReference => physicalByExprId.getOrElse(ar.exprId, ar)
        })
      case _ => dataFilters
    }
    filters.filter(DeltaScanTransformer.isNativeScanFilter)
  }

  /**
   * Decorates the generically built split infos with per-file deletion-vector read options so the
   * native Delta scan can apply DV filtering. Delta-specific extraction happens here -- where Delta
   * classes are directly linkable -- rather than in the backend iterator API, mirroring
   * `IcebergScanTransformer`. Splits without any DV keep the generic representation.
   */
  override def getSplitInfosFromPartitions(
      partitions: Seq[(Partition, ReadFileFormat)]): Seq[SplitInfo] = {
    val splitInfos = super.getSplitInfosFromPartitions(partitions)
    // Keep Delta's split decoration narrow. The generic Parquet path has already attached the
    // session-derived split mapping mode and only attaches file schema when position mapping
    // needs it. Delta name column mapping is the one case that must force name mapping regardless
    // of the generic Parquet setting because Gluten rewrites the scan schema to physical names.
    splitInfos.foreach {
      case localFiles: LocalFilesNode =>
        deltaColumnMappingMode.foreach {
          mode =>
            localFiles.clearFileSchema()
            localFiles.setColumnMappingMode(mode)
        }
      case _ =>
    }
    // PreparedDeltaFileIndex contains the exact AddFiles selected for this scan. Use these as the
    // source of truth because PartitionedFile metadata can retain an older DV descriptor after
    // repeated DML updates the same data file.
    relation.location match {
      case prepared: PreparedDeltaFileIndex =>
        val tableRootPath = prepared.path
        val lookupStartedAt = System.nanoTime()
        val addFileLookup =
          try {
            DeltaDeletionVectorScanInfo
              .buildAddFileLookup(tableRootPath, prepared.preparedScan.files)
          } finally {
            metrics("dvDescriptorPreparationTime").add(System.nanoTime() - lookupStartedAt)
          }
        splitInfos.zip(partitions).map {
          case (localFiles: LocalFilesNode, (filePartition: FilePartition, _)) =>
            val startedAt = System.nanoTime()
            val normalized =
              try {
                DeltaDeletionVectorScanInfo
                  .normalizeFromAddFiles(
                    filePartition.files.toSeq,
                    tableRootPath,
                    addFileLookup,
                    Some(deletionVectorReadMetrics))
              } finally {
                metrics("dvDescriptorPreparationTime").add(System.nanoTime() - startedAt)
              }
            normalized
              .map {
                case (otherMetadataColumns, deltaReadOptions) =>
                  metrics("dvDescriptorCount")
                    .add(deltaReadOptions.count(_.hasDeletionVector()).toLong)
                  DeltaLocalFilesBuilder.makeDeltaLocalFiles(
                    localFiles,
                    otherMetadataColumns.asJava,
                    deltaReadOptions.asJava): SplitInfo
              }
              .getOrElse(localFiles)
          case (splitInfo, _) => splitInfo
        }
      // Other Tahoe indexes, such as CDF indexes, encode the row-index filter type and DV
      // descriptor in PartitionedFile metadata. Keep using that metadata for these specialized
      // scans because their semantics are not necessarily IF_CONTAINED.
      case tahoe: TahoeFileIndex =>
        val tableRootPath = tahoe.path
        splitInfos.zip(partitions).map {
          case (localFiles: LocalFilesNode, (filePartition: FilePartition, _)) =>
            val startedAt = System.nanoTime()
            val normalized =
              try {
                DeltaDeletionVectorScanInfo.normalize(
                  filePartition.files.toSeq,
                  tableRootPath,
                  Some(deletionVectorReadMetrics))
              } finally {
                metrics("dvDescriptorPreparationTime").add(System.nanoTime() - startedAt)
              }
            normalized
              .map {
                case (otherMetadataColumns, deltaReadOptions) =>
                  metrics("dvDescriptorCount")
                    .add(deltaReadOptions.count(_.hasDeletionVector()).toLong)
                  DeltaLocalFilesBuilder.makeDeltaLocalFiles(
                    localFiles,
                    otherMetadataColumns.asJava,
                    deltaReadOptions.asJava): SplitInfo
              }
              .getOrElse(localFiles)
          case (splitInfo, _) => splitInfo
        }
      case _ =>
        splitInfos
    }
  }

  private def deltaColumnMappingMode: Option[ColumnMappingMode] = relation.fileFormat match {
    case d: DeltaParquetFileFormat =>
      d.columnMappingMode match {
        case NameMapping => Some(ColumnMappingMode.NAME)
        // Preserves the previous Spark fallback behavior for IdMapping.
        case _ => None
      }
    case _ => None
  }

  override def doCanonicalize(): DeltaScanTransformer = {
    DeltaScanTransformer(
      relation,
      None,
      output.map(QueryPlan.normalizeExpressions(_, output)),
      requiredSchema,
      QueryPlan.normalizePredicates(
        filterUnusedDynamicPruningExpressions(partitionFilters),
        output),
      optionalBucketSet,
      optionalNumCoalescedBuckets,
      QueryPlan.normalizePredicates(dataFilters, output),
      None,
      disableBucketedScan,
      pushDownFilters.map(QueryPlan.normalizePredicates(_, output)),
      requiredMapSubfields
    )
  }

  override def withNewPushdownFilters(filters: Seq[Expression]): BasicScanExecTransformer =
    copy(pushDownFilters = Some(filters.filter(DeltaScanTransformer.isNativeScanFilter)))

  // Under name or id column mapping the scan reads physical `col-<uuid>` names, which the rule
  // renders from the logical schema; the paths would not match the file. Only a Delta Parquet
  // format without column mapping prunes; any other format cannot be checked and is not pruned.
  override def supportsMapKeyPruning: Boolean = relation.fileFormat match {
    case d: DeltaParquetFileFormat => d.columnMappingMode == NoMapping
    case _ => false
  }

  override def withRequiredMapSubfields(
      subfields: Map[String, Seq[SubfieldPath]]): BasicScanExecTransformer =
    copy(requiredMapSubfields = subfields)
}

object DeltaScanTransformer {

  val DELETION_VECTOR_UNSUPPORTED = "Deletion vector is not supported in native."
  val ID_MAPPING_UNSUPPORTED = "Delta column mapping mode 'id' is not supported in native scans."

  /**
   * Whether a filter can be pushed into the native Delta scan. Velox reads constant `_metadata`
   * fields as synthesized split columns and fails the scan when a pushed filter on one of them
   * rejects a split, since it expects the planner to have pruned such splits already. Delta's file
   * index does not prune files by these fields, so the filter must stay in the Filter above the
   * scan, which evaluates it natively.
   */
  private def isNativeScanFilter(filter: Expression): Boolean =
    !filter.references.exists {
      case FileSourceConstantMetadataAttribute(_) => true
      case _ => false
    }

  private def stripParquetFieldIds(dt: DataType): DataType = dt match {
    case StructType(fields) =>
      StructType(fields.map {
        f =>
          val metadata =
            if (f.metadata.contains(ParquetUtils.FIELD_ID_METADATA_KEY)) {
              new MetadataBuilder()
                .withMetadata(f.metadata)
                .remove(ParquetUtils.FIELD_ID_METADATA_KEY)
                .build()
            } else {
              f.metadata
            }
          f.copy(dataType = stripParquetFieldIds(f.dataType), metadata = metadata)
      })
    case ArrayType(elementType, containsNull) =>
      ArrayType(stripParquetFieldIds(elementType), containsNull)
    case MapType(keyType, valueType, valueContainsNull) =>
      MapType(stripParquetFieldIds(keyType), stripParquetFieldIds(valueType), valueContainsNull)
    case other => other
  }

  def apply(scanExec: FileSourceScanExec): DeltaScanTransformer = {
    new DeltaScanTransformer(
      scanExec.relation,
      SparkShimLoader.getSparkShims.getFileSourceScanStream(scanExec),
      scanExec.output,
      scanExec.requiredSchema,
      scanExec.partitionFilters,
      scanExec.optionalBucketSet,
      scanExec.optionalNumCoalescedBuckets,
      scanExec.dataFilters,
      scanExec.tableIdentifier,
      scanExec.disableBucketedScan
    )
  }

}
