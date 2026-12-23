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
import org.apache.gluten.expression.{ConverterUtils, ExpressionConverter}
import org.apache.gluten.extension.columnar.PushDownInputFileExpression
import org.apache.gluten.substrait.`type`.ColumnTypeNode
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.extensions.ExtensionBuilder
import org.apache.gluten.substrait.rel.{ReadRelNode, RelBuilder, RelNode, SplitInfo}
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.Partition
import org.apache.spark.sql.catalyst.FileSourceOptions
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.execution.adaptive.InputStats
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType

import com.google.protobuf.StringValue
import io.substrait.proto.NamedStruct

import scala.collection.JavaConverters._

trait BasicScanExecTransformer extends LeafTransformSupport with BaseDataSource {
  import org.apache.spark.sql.catalyst.util._

  /** Returns the filters that can be pushed down to native file scan */
  final def filterExprs(): Seq[Expression] = {
    if (pushDownFilters.nonEmpty) {
      val (_, scanFiltersNotInPushDownFilters) =
        scanFilters.partition(pushDownFilters.get.contains(_))
      // For filters that only exists in scan, we need to check if they are supported.
      val unsupportedFilters = scanFiltersNotInPushDownFilters.filterNot(isSupportedScanFilter)
      if (unsupportedFilters.nonEmpty) {
        throw new UnsupportedOperationException(
          "Found unsupported filter in scan " + unsupportedFilters.mkString(", "))
      }
      val supportedPushDownFilters = pushDownFilters.get.filter(isSupportedScanFilter)
      FilterHandler.combineFilters(supportedPushDownFilters, scanFiltersNotInPushDownFilters)
    } else {
      // todo: When PushDownFilterToScan is not performed, find a way to throw an
      //  exception to trigger scan fallback when encountering unsupported scan filters,
      //  instead of simply filtering them out.
      scanFilters.filter(isSupportedScanFilter)
    }
  }

  protected def isSupportedScanFilter(filter: Expression): Boolean = {
    !filter.references.exists(isRowIndexMetadataColumn) &&
    BackendsApiManager.getSparkPlanExecApiInstance.isSupportedScanFilter(filter, this)
  }

  /** Returns the filters that already exists in scan. */
  def scanFilters: Seq[Expression]

  /** Whether the scan supports push down filters. */
  def supportPushDownFilters: Boolean = true

  /**
   * Returns the filters that pushed by
   * [[org.apache.gluten.extension.columnar.PushDownFilterToScan]].
   */
  def pushDownFilters: Option[Seq[Expression]]

  /** Copy the scan with filters that pushed by filterNode. */
  def withNewPushdownFilters(filters: Seq[Expression]): BasicScanExecTransformer = {
    throw new UnsupportedOperationException(
      s"${getClass.toString} does not support push down filters.")
  }

  /**
   * Required subfields per top-level column, set by the backend map-key pruning rule. Key is the
   * normalized column name; values are the paths the query accesses under it, for example
   * `c.m["k1"].f1`. Serialized into the ReadRel advanced extension so the native reader keeps only
   * the map entries those paths name.
   */
  def requiredMapSubfields: Map[String, Seq[SubfieldPath]] = Map.empty

  /** Whether this scan supports map-key pruning via required subfields. */
  def supportsMapKeyPruning: Boolean = false

  /** Copy the scan with required subfield paths for map-key pruning. */
  def withRequiredMapSubfields(
      subfields: Map[String, Seq[SubfieldPath]]): BasicScanExecTransformer = {
    throw new UnsupportedOperationException(
      s"${getClass.toString} does not support map-key pruning.")
  }

  def getMetadataColumns(): Seq[AttributeReference]

  /** This can be used to report FileFormat for a file based scan operator. */
  val fileFormat: ReadFileFormat

  def getRootFilePaths: Seq[String] = {
    if (GlutenConfig.get.scanFileSchemeValidationEnabled) {
      getRootPathsInternal
    } else {
      Seq.empty
    }
  }

  /** Returns the file format properties. */
  def getProperties: Map[String, String] = Map.empty

  /** Returns the options given to this read, e.g. `spark.read.option(...)`. */
  def getReadOptions: Map[String, String] = Map.empty

  /**
   * Whether Spark's own scan would skip corrupt files. File sources do so when
   * `spark.sql.files.ignoreCorruptFiles` or the `ignoreCorruptFiles` read option is set, and Hive
   * tables by `spark.sql.files.ignoreCorruptFiles` since Spark 4.0, by the core conf
   * `spark.files.ignoreCorruptFiles` before. Scans that honor neither, such as Iceberg's, keep the
   * default.
   */
  protected def ignoreCorruptFiles: Boolean = false

  def getInputStats: Option[InputStats] = Option.empty

  protected def validateExistenceDefaults(readSchema: StructType): ValidationResult = {
    if (!GlutenConfig.get.scanFallbackOnExistenceDefaultsEnabled) {
      return ValidationResult.succeeded
    }

    val columns = readSchema.fields
      .zip(ResolveDefaultColumns.getExistenceDefaultValues(readSchema))
      .collect { case (field, value) if value != null => field.name }
    if (columns.nonEmpty) {
      // Missing fields need their original default, while explicitly stored nulls must stay null.
      ValidationResult.failed(
        "Native file scans do not support non-null existence defaults (EXISTS_DEFAULT) " +
          s"on columns: ${columns.mkString(", ")}.")
    } else {
      ValidationResult.succeeded
    }
  }

  protected def neededInputFileRelatedMetadataKeys: Seq[String] = {
    val inputFileRelatedMetadataKeys = Seq(
      InputFileName().prettyName,
      InputFileBlockStart().prettyName,
      InputFileBlockLength().prettyName)

    inputFileRelatedMetadataKeys.filter(k => output.exists(_.name == k))
  }

  override def getSplitInfos: Seq[SplitInfo] = {
    getSplitInfosFromPartitions(getPartitionWithReadFileFormats)
  }

  def getSplitInfosFromPartitions(partitions: Seq[(Partition, ReadFileFormat)]): Seq[SplitInfo] = {
    partitions.map {
      case (partition, readFileFormat) => partitionToSplitInfo(partition, readFileFormat)
    }
  }

  private def partitionToSplitInfo(
      partition: Partition,
      readFileFormat: ReadFileFormat): SplitInfo = {
    val part = partition match {
      case sp: SparkDataSourceRDDPartition => sp.inputPartitions.map(_.asInstanceOf[Partition])
      case _ => Seq(partition)
    }

    val metadataFromSpark = getMetadataColumns().map(_.name)

    val metadataColumnNames = (metadataFromSpark ++ neededInputFileRelatedMetadataKeys).distinct

    BackendsApiManager.getIteratorApiInstance
      .genSplitInfo(
        partition.index,
        part,
        getPartitionSchema,
        getDataSchema,
        readFileFormat,
        metadataColumnNames,
        getProperties)
  }

  /**
   * Returns the data schema passed to scan validation (such as Parquet metadata checks). Subclasses
   * whose physical file schema differs from `getDataSchema` prior to post-transform rewriting (e.g.
   * Delta name column mapping) can override this to provide the physical read schema without
   * mutating the logical schema used for file-index pruning.
   */
  protected def getValidationDataSchema: StructType = getDataSchema

  override protected def doValidateInternal(): ValidationResult = {
    // A collision tag is placed by PushDownInputFileExpression.PreOffload when an injected
    // input-file attribute would share a normalized name with a user column in this scan.
    // Velox cannot simultaneously produce two columns with the same normalized name, so we
    // fail validation here to keep the scan on vanilla Spark where the file-path thread-local
    // is set by the JVM scan iterator.
    if (getTagValue(PushDownInputFileExpression.INPUT_FILE_NAME_COLLISION_TAG).getOrElse(false)) {
      return ValidationResult.failed(
        "input_file_name() column name collision with a user data column under case-insensitive " +
          "resolution: native scan cannot produce both simultaneously")
    }

    // The native scan only gets spark.sql.files.ignoreMissingFiles from the session conf.
    // Spark also accepts ignoreMissingFiles as a read option, and the option wins over the conf.
    // When the two differ, the native scan would use the wrong value, so fall back.
    val ignoreMissingFiles = new FileSourceOptions(getReadOptions).ignoreMissingFiles
    if (ignoreMissingFiles != SQLConf.get.ignoreMissingFiles) {
      return ValidationResult.failed(
        s"The ignoreMissingFiles read option ($ignoreMissingFiles) is different from " +
          s"${SQLConf.IGNORE_MISSING_FILES.key} (${SQLConf.get.ignoreMissingFiles}).")
    }

    // The native scan fails on a corrupt file, where Spark skips it, so fall back. A MergeTree
    // scan stays native, as Spark can't read MergeTree parts.
    if (
      ignoreCorruptFiles &&
      fileFormat != ReadFileFormat.MergeTreeReadFormat &&
      GlutenConfig.get.scanFallbackOnIgnoreCorruptFilesEnabled
    ) {
      return ValidationResult.failed(
        "The native scan can't skip corrupt files, which ignoreCorruptFiles asks for.")
    }

    val validationResult = BackendsApiManager.getSettings
      .validateScanExec(
        fileFormat,
        schema.fields,
        getValidationDataSchema,
        getRootFilePaths,
        getProperties,
        sparkContext.hadoopConfiguration,
        getDistinctPartitionReadFileFormats
      )
    if (!validationResult.ok()) {
      return validationResult
    }

    val substraitContext = new SubstraitContext
    val relNode = transform(substraitContext).root

    doNativeValidation(substraitContext, relNode)
  }

  protected def isRowIndexMetadataColumn(attr: Attribute): Boolean = {
    BackendsApiManager.getSparkPlanExecApiInstance.isRowIndexMetadataColumn(attr.name)
  }

  private def makeColumnTypeNode(attr: Attribute): ColumnTypeNode = {
    if (getPartitionSchema.exists(_.name.equals(attr.name))) {
      new ColumnTypeNode(NamedStruct.ColumnType.PARTITION_COL)
    } else if (isRowIndexMetadataColumn(attr)) {
      new ColumnTypeNode(NamedStruct.ColumnType.ROWINDEX_COL)
    } else if (attr.isMetadataCol) {
      new ColumnTypeNode(NamedStruct.ColumnType.METADATA_COL)
    } else {
      new ColumnTypeNode(NamedStruct.ColumnType.NORMAL_COL)
    }
  }

  override protected def doTransform(context: SubstraitContext): TransformContext = {
    TransformContext(output, makeReadRel(context, output, context.nextOperatorId(this.nodeName)))
  }

  protected def makeReadRel(
      context: SubstraitContext,
      attributes: Seq[Attribute],
      operatorId: java.lang.Long): RelNode = {
    val typeNodes = ConverterUtils.collectAttributeTypeNodes(attributes)
    val nameList = ConverterUtils.collectAttributeNamesWithoutExprId(attributes)
    val columnTypeNodes = attributes.map(makeColumnTypeNode).asJava
    // Will put all filter expressions into an AND expression
    val exprNode = FilterHandler
      .combineConjuncts(filterExprs().map(ExpressionConverter.replaceAttributeReference))
      .map(ExpressionConverter.replaceWithExpressionTransformer(_, attributes))
      .map(_.doTransform(context))
      .orNull

    // used by CH backend
    val mergeTreeFlag = if (this.fileFormat == ReadFileFormat.MergeTreeReadFormat) "1" else "0"
    val optimization =
      BackendsApiManager.getTransformerApiInstance.packPBMessage(
        StringValue.newBuilder.setValue(s"isMergeTree=$mergeTreeFlag\n").build)
    val enhancement = if (requiredMapSubfields.isEmpty) {
      null
    } else {
      BackendsApiManager.getTransformerApiInstance.packRequiredSubfields(requiredMapSubfields)
    }
    val extensionNode = ExtensionBuilder.makeAdvancedExtension(optimization, enhancement)

    val readNode = RelBuilder.makeReadRel(
      typeNodes,
      nameList,
      exprNode,
      columnTypeNodes,
      extensionNode,
      context,
      operatorId)
    getInputStats.foreach(
      inputStats => {
        logInfo(s"hit scan inputStats with $inputStats")
        readNode.asInstanceOf[ReadRelNode].setInputStats(inputStats)
      })
    readNode
  }
}
