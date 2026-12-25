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
package org.apache.gluten.sql.shims

import org.apache.gluten.GlutenBuildInfo.SPARK_COMPILE_VERSION
import org.apache.gluten.expression.Sig

import org.apache.spark.{SparkContext, SparkException}
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BinaryArithmetic, Expression, RaiseError}
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.QueryPlan
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, PartitioningCollection}
import org.apache.spark.sql.connector.read.{InputPartition, Scan}
import org.apache.spark.sql.connector.read.streaming.SparkDataStream
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.execution.datasources.parquet.ParquetFilters
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2ScanExecBase}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeLike, ShuffleExchangeLike}
import org.apache.spark.sql.execution.window.WindowGroupLimitExecShim
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StringType, StructType}
import org.apache.spark.storage.{GlutenShuffleBlockFetcherIteratorBase, ShuffleBlockFetcherIteratorParams}
import org.apache.spark.util.SparkShimVersionUtil

import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.parquet.hadoop.metadata.{CompressionCodecName, ParquetMetadata}
import org.apache.parquet.schema.MessageType

import java.util.{Map => JMap}

import scala.collection.JavaConverters._

case class SparkShimDescriptor(major: Int, minor: Int, patch: Int) {
  override def toString(): String = s"$major.$minor.$patch"

  def matches(other: SparkShimDescriptor): Boolean = {
    major == other.major && minor == other.minor
  }
}

object SparkShimDescriptor {
  def apply(version: String): SparkShimDescriptor = {
    SparkShimVersionUtil.sparkMajorMinorPatchVersion(version) match {
      case Some((major, minor, patch)) => SparkShimDescriptor(major, minor, patch)
      case None =>
        val (major, minor) = SparkShimVersionUtil.sparkMajorMinorVersion(version)
        SparkShimDescriptor(major, minor, 0)
    }
  }

  // Default shim descriptor being detected from the Spark version at compile time
  val DESCRIPTOR: SparkShimDescriptor = SparkShimDescriptor(SPARK_COMPILE_VERSION)
}

case class KeyGroupedShuffleInfo(
    partitioning: Partitioning,
    expressions: Seq[Expression],
    partitionValues: Seq[InternalRow]) {
  require(partitioning.numPartitions == partitionValues.size)
}

trait SparkShims {

  def scalarExpressionMappings: Seq[Sig]

  def aggregateExpressionMappings: Seq[Sig]

  def runtimeReplaceableExpressionMappings: Seq[Sig]

  def filesGroupedToBuckets(
      selectedPartitions: Array[PartitionDirectory]): Map[Int, Array[PartitionedFile]]

  def isWindowGroupLimitExec(plan: SparkPlan): Boolean = false

  /**
   * Whether the given plan is an EmptyRelationExec. The node only exists on Spark 4.0+
   * (SPARK-47217) so the default implementation returns false; Spark 4.0+ shims override it.
   */
  def isEmptyRelationExec(plan: SparkPlan): Boolean = false

  /**
   * The seed of a [[SampleExec]]. Spark 4.2 (SPARK-53564) made the seed optional and resolves it
   * lazily via `resolvedSeed`, so the accessor is shimmed per version.
   */
  def getSampleSeed(plan: SampleExec): Long

  /**
   * Whether the partitioning is Spark's storage-partitioned-join partitioning. Spark 4.2
   * (SPARK-53401) renamed `KeyGroupedPartitioning` to `KeyedPartitioning`, so the type test is
   * shimmed per version.
   */
  def isKeyGroupedPartitioning(partitioning: Partitioning): Boolean

  /**
   * Returns key-grouped shuffle metadata when native execution is safe.
   *
   * Returns the input partitioning only when it already has one distinct partition value per
   * partition. Spark 4.2 also rejects layouts whose key order would change when grouped. `None`
   * means the caller must retain the vanilla shuffle. Every returned value satisfies
   * `partitioning.numPartitions == partitionValues.size`.
   */
  def getKeyGroupedShuffleInfo(partitioning: Partitioning): Option[KeyGroupedShuffleInfo] = None

  /**
   * Whether the runtime Spark's key-grouped partitioner hashes unknown keys using the comparable
   * row wrapper introduced by SPARK-59054 instead of the legacy evaluated-value sequence.
   */
  lazy val keyGroupedUnknownKeyUsesComparableHash: Boolean = {
    try {
      classOf[org.apache.spark.Partitioner]
        .getClassLoader
        .loadClass("org.apache.spark.KeyGroupedPartitioner")
        .getDeclaredConstructors
        .exists {
          constructor =>
            constructor.getParameterTypes.headOption.exists(
              _.getName == "scala.collection.immutable.Map")
        }
    } catch {
      case _: ClassNotFoundException => false
    }
  }

  /**
   * The output partitioning of an inner shuffled join over the partitionings of its children. Spark
   * 4.3 requires the `KeyedPartitioning`s of one `PartitioningCollection` to agree on their
   * partition keys and flags, see `ShuffledJoin.outputPartitioning`.
   */
  def innerShuffledJoinOutputPartitioning(partitionings: Seq[Partitioning]): Partitioning =
    PartitioningCollection(partitionings)

  /**
   * Drops a k-way merge that `EnsureRequirements` planned on a `GroupPartitionsExec` (Spark 4.3+)
   * when offloading put a node that is not `SafeForKWayMerge` below it. Such a merge would fail at
   * execution, so the node coalesces by concatenation instead and `EnsureLocalSortRequirements`
   * adds the sort the parent needs.
   */
  def dropUnsafeKWayMerge(plan: SparkPlan): SparkPlan = plan

  def getWindowGroupLimitExecShim(plan: SparkPlan): WindowGroupLimitExecShim = null

  def getWindowGroupLimitExec(windowGroupLimitExecShim: WindowGroupLimitExecShim): SparkPlan = null

  // To be compatible with Spark-3.5 and later
  // See https://github.com/apache/spark/pull/41440
  def setJobDescriptionOrTagForBroadcastExchange(
      sc: SparkContext,
      broadcastExchange: BroadcastExchangeLike): Unit
  def cancelJobGroupForBroadcastExchange(
      sc: SparkContext,
      broadcastExchange: BroadcastExchangeLike): Unit

  // Compatible with Spark-3.5 and later
  def getShuffleAdvisoryPartitionSize(shuffle: ShuffleExchangeLike): Option[Long] = None

  def getFileStatus(partition: PartitionDirectory): Seq[(FileStatus, Map[String, Any])]

  def isFileSplittable(relation: HadoopFsRelation, filePath: Path, sparkSchema: StructType): Boolean

  def isRowIndexMetadataColumn(name: String): Boolean

  def findRowIndexColumnIndexInSchema(sparkSchema: StructType): Int

  def splitFiles(
      sparkSession: SparkSession,
      file: FileStatus,
      filePath: Path,
      isSplitable: Boolean,
      maxSplitBytes: Long,
      partitionValues: InternalRow,
      metadata: Map[String, Any] = Map.empty): Seq[PartitionedFile]

  // For compatibility with Spark-3.5.
  def getAnalysisExceptionPlan(ae: AnalysisException): Option[LogicalPlan]

  def getCommonPartitionValues(batchScan: BatchScanExec): Option[Seq[(InternalRow, Int)]]

  /**
   * Most of the code in this method is copied from
   * [[org.apache.spark.sql.execution.datasources.v2.BatchScanExec.inputRDD]].
   */
  def orderPartitions(
      batchScan: DataSourceV2ScanExecBase,
      scan: Scan,
      keyGroupedPartitioning: Option[Seq[Expression]],
      filteredPartitions: Seq[Seq[InputPartition]],
      outputPartitioning: Partitioning,
      commonPartitionValues: Option[Seq[(InternalRow, Int)]],
      applyPartialClustering: Boolean,
      replicatePartitions: Boolean,
      joinKeyPositions: Option[Seq[Int]] = None): Seq[Seq[InputPartition]]

  def extractExpressionTimestampAddUnit(timestampAdd: Expression): Option[Seq[String]]

  def isNullIntolerant(expr: Expression): Boolean

  def createParquetFilters(
      conf: SQLConf,
      schema: MessageType,
      caseSensitive: Option[Boolean] = None): ParquetFilters

  /** Shim method for usages from GlutenExplainUtils.scala. */
  def withOperatorIdMap[T](idMap: java.util.Map[QueryPlan[_], Int])(body: => T): T = {
    body
  }

  /** Shim method for usages from GlutenExplainUtils.scala. */
  def getOperatorId(plan: QueryPlan[_]): Option[Int]

  /** Shim method for usages from GlutenExplainUtils.scala. */
  def setOperatorId(plan: QueryPlan[_], opId: Int): Unit

  /** Shim method for usages from GlutenExplainUtils.scala. */
  def unsetOperatorId(plan: QueryPlan[_]): Unit

  /**
   * Returns the streaming source associated with a [[LocalTableScanExec]], if any. The `stream`
   * field only exists on Spark 4.0+ (where `LocalTableScanExec` mixes in
   * `StreamSourceAwareSparkPlan`); on Spark 3.x local relations have no streaming concept, so the
   * default implementation returns None.
   */
  def getLocalTableScanStream(plan: LocalTableScanExec): Option[SparkDataStream] = None

  /**
   * Whether the given plan is Spark 4.1+'s `OneRowRelationExec`. Earlier Spark versions do not
   * define this node and retain the default `false`; callers should use this hook only for exact
   * plan recognition and must not infer zero-input semantics from `false`.
   */
  def isOneRowRelationExec(plan: SparkPlan): Boolean = false

  def isParquetFileEncrypted(footer: ParquetMetadata): Boolean

  def shouldFallbackForParquetVariantAnnotation(footer: ParquetMetadata): Boolean = false

  def getOtherConstantMetadataColumnValues(file: PartitionedFile): JMap[String, Object] =
    Map.empty[String, Any].asJava.asInstanceOf[JMap[String, Object]]

  // Spark 4.1+ (SPARK-53968) embeds allowDecimalPrecisionLoss in each arithmetic expression's
  // evalContext at analysis time. Spark41Shims overrides this to read from the expression.
  // All earlier versions have no evalContext field, so reading SQLConf.get here is correct.
  def decimalAllowPrecisionLoss(expr: BinaryArithmetic): Boolean =
    SQLConf.get.decimalOperationsAllowPrecisionLoss

  def getRewriteCreateTableAsSelect(session: SparkSession): SparkStrategy = _ => Seq.empty

  /** Shim method for get the "errorMessage" value for Spark 4.0 and above */
  def getErrorMessage(raiseError: RaiseError): Option[Expression]

  def throwExceptionInWrite(t: Throwable, writePath: String, descriptionPath: String): Unit = {
    throw new SparkException(
      s"Task failed while writing rows to staging path: $writePath, " +
        s"output path: $descriptionPath",
      t)
  }

  // Compatibility method for Spark 4.0: rethrows the exception cause to maintain API compatibility
  def enrichWriteException(cause: Throwable, path: String): Nothing = {
    throw cause
  }

  def getFileSourceScanStream(scan: FileSourceScanExec): Option[SparkDataStream] = {
    None
  }

  /**
   * Whether this file scan reads archive files (e.g. zip, tar, tar.gz, 7z) as directories of their
   * entries (Spark 4.3+, `spark.sql.files.archive.reader.enabled`).
   */
  def readsArchiveFiles(scan: FileSourceScanLike): Boolean = false

  def unsupportedCodec: Seq[CompressionCodecName] = {
    Seq(CompressionCodecName.LZO, CompressionCodecName.BROTLI)
  }

  /**
   * Shim layer for QueryExecution to maintain compatibility across different Spark versions.
   * @since Spark
   *   4.1
   */
  def createSparkPlan(
      sparkSession: SparkSession,
      planner: SparkPlanner,
      plan: LogicalPlan): SparkPlan

  /**
   * Checks if the given JoinType is LeftSingle. LeftSingle is a Spark 4.0+ join type, semantically
   * similar to LeftOuter. Default implementation returns false for Spark 3.x compatibility.
   */
  def isLeftSingleJoinType(joinType: JoinType): Boolean = false

  /**
   * Returns true iff the given StringType uses the UTF8_BINARY collation (id == 0).
   *
   * Spark 4.0 introduced collation-aware StringType. Bound computation in gluten cached batch
   * partition-stats uses unsigned byte order, which only matches Spark's predicate semantics for
   * UTF8_BINARY. Non-binary collations must be gated out of the dispatch fast path;
   * deserializeStats fills a sentinel bound so vanilla
   * SimpleMetricsCachedBatchSerializer.buildFilter pass-throughs them.
   *
   * Default returns true (Spark 3.x has no collation concept; all StringType is binary). Any future
   * Spark 4.0+ shim MUST override and consult collationId, otherwise the binary-only invariant
   * degrades silently to "accept any collation".
   */
  def isBinaryCollationString(dt: StringType): Boolean = true

  def getShuffleBlockFetcherIterator(params: ShuffleBlockFetcherIteratorParams)
      : GlutenShuffleBlockFetcherIteratorBase
}
