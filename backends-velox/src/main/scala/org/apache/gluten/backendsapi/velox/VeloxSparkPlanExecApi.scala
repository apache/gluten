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

import org.apache.gluten.backendsapi.SparkPlanExecApi
import org.apache.gluten.config.{GlutenConfig, HashShuffleWriterType, ReservedKeys, RssSortShuffleWriterType, ShuffleWriterType, SortShuffleWriterType, VeloxConfig}
import org.apache.gluten.exception.{GlutenExceptionUtil, GlutenNotSupportException}
import org.apache.gluten.execution._
import org.apache.gluten.expression._
import org.apache.gluten.expression.aggregate.{HLLAdapter, VeloxBloomFilterAggregate, VeloxCollectList, VeloxCollectSet, VeloxHLLAdapter}
import org.apache.gluten.extension.{BroadcastJoinContextInfo, BroadcastJoinContextTag}
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.extension.columnar.offload.OffloadJoin
import org.apache.gluten.shuffle.NeedCustomColumnarBatchSerializer
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression.{ExpressionBuilder, ExpressionNode, WindowFunctionNode}
import org.apache.gluten.utils.VeloxIntermediateData
import org.apache.gluten.vectorized.{ColumnarBatchSerializer, ColumnarBatchSerializeResult}

import org.apache.spark.{ShuffleDependency, SparkEnv}
import org.apache.spark.api.python.{ColumnarArrowEvalPythonExec, PullOutArrowEvalPythonPreProjectHelper}
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.serializer.Serializer
import org.apache.spark.shuffle.{GenShuffleReaderParameters, GenShuffleWriterParameters, GlutenShuffleReaderWrapper, GlutenShuffleWriterWrapper, VeloxShuffleUtils}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.catalog.CatalogTypes.TablePartitionSpec
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, CollectList, CollectSet}
import org.apache.spark.sql.catalyst.expressions.objects.{AssertNotNull, StaticInvoke}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildSide}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, FullOuter, InnerLike, JoinType, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.Join
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.AQEShuffleReadExec
import org.apache.spark.sql.execution.datasources.FileFormat
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetScan
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.{BuildSideRelation, HashedRelationBroadcastMode, SortMergeJoinExec, SparkHashJoinUtils}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.python.{ArrowEvalPythonExec, ArrowEvalPythonUDTFShim, ColumnarArrowEvalPythonUDTFExec}
import org.apache.spark.sql.execution.unsafe.UnsafeColumnarBuildSideRelation
import org.apache.spark.sql.execution.utils.ExecUtil
import org.apache.spark.sql.expression.{UDFExpression, UDFResolver, UserDefinedAggregateFunction}
import org.apache.spark.sql.hive.HiveUDAFInspector
import org.apache.spark.sql.hive.VeloxHiveUDFTransformer
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.task.TaskResources
import org.apache.spark.unsafe.types.UTF8String

import io.substrait.proto.JoinRel
import org.apache.commons.lang3.ClassUtils

import java.net.URI
import java.nio.charset.{Charset, IllegalCharsetNameException, UnsupportedCharsetException}
import java.util.{ArrayList => JArrayList, List => JList}
import java.util.Locale
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

class VeloxSparkPlanExecApi extends SparkPlanExecApi with Logging {
  import VeloxSparkPlanExecApi._

  /** Velox/Bolt evaluate regexes with RE2, so Java patterns must be translated first. */
  override def rewriteRegexPattern(pattern: Expression): Expression =
    Re2PatternUtils.rewriteRegexPattern(pattern)

  /** Transform GetArrayItem to Substrait. */
  override def genGetArrayItemTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: Expression): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(left, right), original)
  }

  /** Transform NaNvl to Substrait. */
  override def genNaNvlTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: NaNvl): ExpressionTransformer = {
    val condExpr = IsNaN(original.left)
    val condFuncName = ExpressionMappings.expressionsMap(classOf[IsNaN])
    val newExpr = If(condExpr, original.right, original.left)
    IfTransformer(
      substraitExprName,
      GenericExpressionTransformer(condFuncName, Seq(left), condExpr),
      right,
      left,
      newExpr)
  }

  override def genAtLeastNNonNullsTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      original: AtLeastNNonNulls): ExpressionTransformer = {
    GenericExpressionTransformer(
      substraitExprName,
      Seq(LiteralTransformer(Literal(original.n))) ++ children,
      original)
  }

  /** Transform Uuid to Substrait. */
  override def genUuidTransformer(
      substraitExprName: String,
      original: Uuid): ExpressionTransformer = {
    GenericExpressionTransformer(
      substraitExprName,
      Seq(LiteralTransformer(original.randomSeed.get)),
      original)
  }

  override def genTryArithmeticTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: TryEval,
      checkArithmeticExprName: String): ExpressionTransformer = {
    original.child.dataType match {
      case LongType | IntegerType | ShortType | ByteType =>
      case _ => throw new GlutenNotSupportException(s"$substraitExprName is not supported")
    }
    // Offload to velox for only IntegralTypes.
    GenericExpressionTransformer(
      substraitExprName,
      Seq(GenericExpressionTransformer(checkArithmeticExprName, Seq(left, right), original)),
      original)
  }

  /**
   * Map arithmetic expr to different functions based on EvalMode: substraitExprName by default,
   * checkArithmeticExprName in ANSI mode, and Velox's try_ function in TRY mode.
   */
  override def genArithmeticTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: Expression,
      checkArithmeticExprName: String): ExpressionTransformer = {
    if (ExpressionUtils.withTryEvalMode(original)) {
      original.dataType match {
        case LongType | IntegerType | ShortType | ByteType =>
        case _ =>
          throw new GlutenNotSupportException(s"$substraitExprName with try mode is not supported")
      }
      // Offload to velox for only IntegralTypes. The try_ functions return NULL only when the
      // operation overflows, so an error in an argument still throws, as in Spark.
      original match {
        case _: Add =>
          GenericExpressionTransformer(ExpressionNames.TRY_ADD, Seq(left, right), original)
        case _: Subtract =>
          GenericExpressionTransformer(ExpressionNames.TRY_SUBTRACT, Seq(left, right), original)
        case _: Multiply =>
          GenericExpressionTransformer(ExpressionNames.TRY_MULTIPLY, Seq(left, right), original)
        case _ =>
          // TODO: Remove try(checkArithmeticExprName) and genTryArithmeticTransformer once Velox
          // supports all relevant try_* functions.
          GenericExpressionTransformer(
            ExpressionMappings.expressionsMap(classOf[TryEval]),
            Seq(GenericExpressionTransformer(checkArithmeticExprName, Seq(left, right), original)),
            original)
      }
    } else if (ExpressionUtils.withAnsiEvalMode(original)) {
      GenericExpressionTransformer(checkArithmeticExprName, Seq(left, right), original)
    } else {
      GenericExpressionTransformer(substraitExprName, Seq(left, right), original)
    }
  }

  /**
   * In ANSI mode, decimal Add, Subtract and Multiply map to Velox's checked_ functions, which throw
   * on overflow instead of returning null.
   */
  override def getDecimalArithmeticExprName(
      exprName: String,
      original: BinaryArithmetic,
      allowPrecisionLoss: Boolean): String = {
    val name = if (ExpressionUtils.withAnsiEvalMode(original)) {
      original match {
        case _: Add => ExpressionNames.CHECKED_ADD
        case _: Subtract => ExpressionNames.CHECKED_SUBTRACT
        case _: Multiply => ExpressionNames.CHECKED_MULTIPLY
        case _ => exprName
      }
    } else {
      exprName
    }
    if (!allowPrecisionLoss) { name + "_deny_precision_loss" }
    else { name }
  }

  /** Transform map_entries to Substrait. */
  override def genMapEntriesTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      expr: Expression): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(child), expr)
  }

  /** Transform transform_keys to Substrait. Velox honors either map key dedup policy. */
  override def genTransformKeysTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      expr: TransformKeys): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, children, expr)
  }

  /** Transform array filter to Substrait. */
  override def genArrayFilterTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArrayFilter): ExpressionTransformer = {
    expr.function match {
      // Transformer for array_compact.
      case LambdaFunction(IsNotNull(element: NamedLambdaVariable), Seq(variable), _)
          if element.exprId == variable.exprId =>
        GenericExpressionTransformer(ExpressionNames.ARRAY_COMPACT, Seq(argument), expr)
      case _ => GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)
    }
  }

  /** Transform array forall to Substrait. */
  override def genArrayForAllTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArrayForAll): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)
  }

  override def genArraySortTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArraySort): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)
  }

  /** Transform array exists to Substrait */
  override def genArrayExistsTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArrayExists): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)
  }

  /** Transform array transform to Substrait. */
  override def genArrayTransformTransformer(
      substraitExprName: String,
      argument: ExpressionTransformer,
      function: ExpressionTransformer,
      expr: ArrayTransform): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(argument, function), expr)
  }

  /** Transform posexplode to Substrait. */
  override def genPosExplodeTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      original: PosExplode,
      attrSeq: Seq[Attribute]): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(child), attrSeq.head)
  }

  /** Transform inline to Substrait. */
  override def genInlineTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      expr: Expression): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(child), expr)
  }

  override def genLikeTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: Like): ExpressionTransformer = {
    original match {
      case Like(_, r: Literal, '\\') if !r.value.toString.contains('\\') =>
        GenericExpressionTransformer(substraitExprName, Seq(left, right), original)
      case _ =>
        GenericExpressionTransformer(
          substraitExprName,
          Seq(left, right, LiteralTransformer(original.escapeChar)),
          original)
    }
  }

  /** Transform make_timestamp to Substrait. */
  override def genMakeTimestampTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      expr: Expression): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, children, expr)
  }

  override def genDateDiffTransformer(
      substraitExprName: String,
      endDate: ExpressionTransformer,
      startDate: ExpressionTransformer,
      original: DateDiff): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(endDate, startDate), original)
  }

  /** Transform map_from_entries to Substrait. */
  override def genMapFromEntriesTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      expr: Expression): ExpressionTransformer = {
    GenericExpressionTransformer(substraitExprName, Seq(child), expr)
  }

  override def genPreciseTimestampConversionTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      expr: PreciseTimestampConversion): ExpressionTransformer = {
    // Expression used internally to convert the TimestampType to Long and back without losing
    // precision, i.e. in microseconds.
    val (newSubstraitName, newExpr) = expr match {
      case _ @PreciseTimestampConversion(_, TimestampType, LongType) =>
        (ExpressionMappings.expressionsMap(classOf[UnixMicros]), UnixMicros(expr.child))
      case _ @PreciseTimestampConversion(_, LongType, TimestampType) =>
        (
          ExpressionMappings.expressionsMap(classOf[MicrosToTimestamp]),
          MicrosToTimestamp(expr.child))
      case _ =>
        // TimestampNTZType is not supported here.
        throw new GlutenNotSupportException("PreciseTimestampConversion is not supported")
    }
    GenericExpressionTransformer(newSubstraitName, children, newExpr)
  }

  override def genArrayInsertTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      original: Expression): ExpressionTransformer = {
    children match {
      case Seq(left, posExpr, right, _) if posExpr.original == Literal(1) =>
        // Transformer for array_prepend.
        GenericExpressionTransformer(ExpressionNames.ARRAY_PREPEND, Seq(left, right), original)
      case _ =>
        GenericExpressionTransformer(substraitExprName, children, original)
    }
  }

  /**
   * Generate FilterExecTransformer.
   *
   * @param condition
   *   : the filter condition
   * @param child
   *   : the child of FilterExec
   * @return
   *   the transformer of FilterExec
   */
  override def genFilterExecTransformer(
      condition: Expression,
      child: SparkPlan): FilterExecTransformerBase = {
    FilterExecTransformer(condition, child)
  }

  override def isSupportedScanFilter(filter: Expression, scan: LeafExecNode): Boolean = {
    // Spark keeps a residual for Parquet data filters. When pushdown is off, leave it there:
    // a finite Parquet footer max need not include NaN, which Spark orders above finite values.
    val parquetPushdownDisabled = !scan.conf.parquetFilterPushDown && (scan match {
      case s: FileSourceScanExecTransformerBase =>
        s.relation.fileFormat.isInstanceOf[ParquetFileFormat]
      case s: BatchScanExecTransformerBase => s.scan.isInstanceOf[ParquetScan]
      case _ => false
    })
    !parquetPushdownDisabled && super.isSupportedScanFilter(filter, scan)
  }

  /** Generate HashAggregateExecTransformer. */
  override def genHashAggregateExecTransformer(
      requiredChildDistributionExpressions: Option[Seq[Expression]],
      groupingExpressions: Seq[NamedExpression],
      aggregateExpressions: Seq[AggregateExpression],
      aggregateAttributes: Seq[Attribute],
      initialInputBufferOffset: Int,
      resultExpressions: Seq[NamedExpression],
      child: SparkPlan): HashAggregateExecBaseTransformer =
    RegularHashAggregateExecTransformer(
      requiredChildDistributionExpressions,
      groupingExpressions,
      aggregateExpressions,
      aggregateAttributes,
      initialInputBufferOffset,
      resultExpressions,
      child)

  override def genSortAggregateExecTransformer(
      requiredChildDistributionExpressions: Option[Seq[Expression]],
      groupingExpressions: Seq[NamedExpression],
      aggregateExpressions: Seq[AggregateExpression],
      aggregateAttributes: Seq[Attribute],
      initialInputBufferOffset: Int,
      resultExpressions: Seq[NamedExpression],
      child: SparkPlan): HashAggregateExecBaseTransformer =
    SortHashAggregateExecTransformer(
      requiredChildDistributionExpressions,
      groupingExpressions,
      aggregateExpressions,
      aggregateAttributes,
      initialInputBufferOffset,
      resultExpressions,
      child)

  /** Generate HashAggregateExecPullOutHelper */
  override def genHashAggregateExecPullOutHelper(
      aggregateExpressions: Seq[AggregateExpression],
      aggregateAttributes: Seq[Attribute]): HashAggregateExecPullOutBaseHelper =
    HashAggregateExecPullOutHelper(aggregateExpressions, aggregateAttributes)

  override def genColumnarShuffleExchange(shuffle: ShuffleExchangeExec): SparkPlan = {
    def allowHashOnMap[T](f: => T): T = {
      val originalAllowHash = SQLConf.get.getConf(SQLConf.LEGACY_ALLOW_HASH_ON_MAPTYPE)
      try {
        SQLConf.get.setConf(SQLConf.LEGACY_ALLOW_HASH_ON_MAPTYPE, true)
        f
      } finally {
        SQLConf.get.setConf(SQLConf.LEGACY_ALLOW_HASH_ON_MAPTYPE, originalAllowHash)
      }
    }

    val child = shuffle.child

    val newShuffle = shuffle.outputPartitioning match {
      case HashPartitioning(exprs, _) =>
        val hashExpr = if (exprs.isEmpty) {
          // In Spark, a hash expression with empty input is not resolvable and an
          // `WRONG_NUM_ARGS.WITHOUT_SUGGESTION` error will be reported when validating the project
          // transformer. So we directly return the seed here, which is the intended hashed value
          // for empty input given Spark's murmur3 hash logic.
          Literal(new Murmur3Hash(Nil).seed, IntegerType)
        } else {
          new Murmur3Hash(exprs)
        }
        val projectList = Seq(Alias(hashExpr, "hash_partition_key")()) ++ child.output
        val projectTransformer = ProjectExecTransformer(projectList, child)
        val validationResult = projectTransformer.doValidate()
        if (validationResult.ok()) {
          ColumnarShuffleExchangeExec(
            shuffle,
            projectTransformer,
            projectTransformer.output.drop(1))
        } else {
          FallbackTags.add(shuffle, validationResult)
          shuffle.withNewChildren(child :: Nil)
        }
      case RoundRobinPartitioning(num) if SQLConf.get.sortBeforeRepartition && num > 1 =>
        // scalastyle:off line.size.limit
        // Temporarily allow hash on map if it's disabled, otherwise HashExpression will fail to get
        // resolved if its child contains map type.
        // See https://github.com/apache/spark/blob/609bd4839e5d504917de74ed1cb9c23645fba51f/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/hash.scala#L279-L283
        // scalastyle:on line.size.limit
        allowHashOnMap {
          // Velox hash expression does not support null type and we also do not need to sort
          // null type since the value always be null.
          val columnsForHash = child.output.filterNot(_.dataType == NullType)
          if (columnsForHash.isEmpty) {
            ColumnarShuffleExchangeExec(shuffle, child, child.output)
          } else {
            val hashExpr = new Murmur3Hash(columnsForHash)
            val projectList = Seq(Alias(hashExpr, "hash_partition_key")()) ++ child.output
            val projectTransformer = ProjectExecTransformer(projectList, child)
            val projectBeforeSortValidationResult = projectTransformer.doValidate()
            // Make sure we support offload hash expression
            val projectBeforeSort = if (projectBeforeSortValidationResult.ok()) {
              projectTransformer
            } else {
              val project = ProjectExec(projectList, child)
              FallbackTags.add(project, projectBeforeSortValidationResult)
              project
            }
            val sortOrder = SortOrder(projectBeforeSort.output.head, Ascending)
            val sortByHashCode =
              SortExecTransformer(Seq(sortOrder), global = false, projectBeforeSort)
            val dropSortColumnTransformer =
              ProjectExecTransformer(projectList.drop(1), sortByHashCode)
            val validationResult = dropSortColumnTransformer.doValidate()
            if (validationResult.ok()) {
              ColumnarShuffleExchangeExec(
                shuffle,
                dropSortColumnTransformer,
                dropSortColumnTransformer.output)
            } else {
              FallbackTags.add(shuffle, validationResult)
              shuffle.withNewChildren(child :: Nil)
            }
          }
        }
      case p if SparkShimLoader.getSparkShims.isKeyGroupedPartitioning(p) =>
        FallbackTags.add(
          shuffle,
          ValidationResult.failed(
            "KeyGroupedPartitioning is not supported by Gluten native shuffle"))
        shuffle.withNewChildren(child :: Nil)
      case _ =>
        ColumnarShuffleExchangeExec(shuffle, child, null)
    }
    newShuffle
  }

  /** Generate ShuffledHashJoinExecTransformer. */
  override def genShuffledHashJoinExecTransformer(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      buildSide: BuildSide,
      condition: Option[Expression],
      left: SparkPlan,
      right: SparkPlan,
      isSkewJoin: Boolean): ShuffledHashJoinExecTransformerBase =
    ShuffledHashJoinExecTransformer(
      leftKeys,
      rightKeys,
      joinType,
      buildSide,
      condition,
      left,
      right,
      isSkewJoin)

  /** Generate BroadcastHashJoinExecTransformer. */
  override def genBroadcastHashJoinExecTransformer(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      buildSide: BuildSide,
      condition: Option[Expression],
      left: SparkPlan,
      right: SparkPlan,
      isNullAwareAntiJoin: Boolean = false): BroadcastHashJoinExecTransformerBase =
    BroadcastHashJoinExecTransformer(
      leftKeys,
      rightKeys,
      joinType,
      buildSide,
      condition,
      left,
      right,
      isNullAwareAntiJoin)

  override def genSampleExecTransformer(
      lowerBound: Double,
      upperBound: Double,
      withReplacement: Boolean,
      seed: Long,
      child: SparkPlan): SampleExecTransformer = {
    SampleExecTransformer(lowerBound, upperBound, withReplacement, seed, child)
  }

  override def genSortMergeJoinExecTransformer(
      plan: SortMergeJoinExec): SortMergeJoinExecTransformerBase = {
    val swappable = plan.joinType match {
      case _: InnerLike | LeftOuter | RightOuter | FullOuter => true
      case _ => false
    }
    val switchChildren = VeloxConfig.get.optimizeSortMergeJoinStreamedSide &&
      !GlutenConfig.get.forceShuffledHashJoin && swappable && !plan.isSkewJoin &&
      plan.leftKeys.nonEmpty && plan.logicalLink.exists {
        case join: Join =>
          val sizes = Seq(join.left.stats.sizeInBytes, join.right.stats.sizeInBytes)
          sizes.forall(size => size >= 0 && size != SQLConf.get.defaultSizeInBytes) &&
          OffloadJoin.getOptimalBuildSide(join) == BuildLeft
        case _ => false
      }
    SortMergeJoinExecTransformer(
      plan.leftKeys,
      plan.rightKeys,
      plan.joinType,
      plan.condition,
      plan.left,
      plan.right,
      plan.isSkewJoin,
      switchChildren = switchChildren)
  }

  override def genSortMergeJoinExecTransformer(
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      condition: Option[Expression],
      left: SparkPlan,
      right: SparkPlan,
      isSkewJoin: Boolean = false,
      projectList: Seq[NamedExpression] = null): SortMergeJoinExecTransformerBase = {
    SortMergeJoinExecTransformer(
      leftKeys,
      rightKeys,
      joinType,
      condition,
      left,
      right,
      isSkewJoin,
      projectList)
  }

  override def genCartesianProductExecTransformer(
      left: SparkPlan,
      right: SparkPlan,
      condition: Option[Expression]): CartesianProductExecTransformer = {
    CartesianProductExecTransformer(
      ColumnarCartesianProductBridge(left),
      ColumnarCartesianProductBridge(right),
      condition)
  }

  override def genBroadcastNestedLoopJoinExecTransformer(
      left: SparkPlan,
      right: SparkPlan,
      buildSide: BuildSide,
      joinType: JoinType,
      condition: Option[Expression]): BroadcastNestedLoopJoinExecTransformer =
    VeloxBroadcastNestedLoopJoinExecTransformer(left, right, buildSide, joinType, condition)

  override def genHashExpressionTransformer(
      substraitExprName: String,
      exprs: Seq[ExpressionTransformer],
      original: HashExpression[_]): ExpressionTransformer = {
    VeloxHashExpressionTransformer(substraitExprName, exprs, original)
  }

  /**
   * Generate ShuffleDependency for ColumnarShuffleExchangeExec.
   *
   * @return
   */
  // scalastyle:off argcount
  override def genShuffleDependency(
      rdd: RDD[ColumnarBatch],
      childOutputAttributes: Seq[Attribute],
      projectOutputAttributes: Seq[Attribute],
      newPartitioning: Partitioning,
      serializer: Serializer,
      writeMetrics: Map[String, SQLMetric],
      metrics: Map[String, SQLMetric],
      shuffleWriterType: ShuffleWriterType)
      : ShuffleDependency[Int, ColumnarBatch, ColumnarBatch] = {
    // scalastyle:on argcount
    ExecUtil.genShuffleDependency(
      rdd,
      childOutputAttributes,
      newPartitioning,
      serializer,
      writeMetrics,
      metrics,
      shuffleWriterType)
  }
  // scalastyle:on argcount

  /** Determine whether to use sort-based shuffle based on shuffle partitioning and output. */
  override def getShuffleWriterType(
      partitioning: Partitioning,
      output: Seq[Attribute],
      executionMode: Option[StageExecutionMode] = None): ShuffleWriterType = {
    if (executionMode.contains(GPUStageMode)) {
      return HashShuffleWriterType
    }

    val conf = GlutenConfig.get
    // Celeborn also auto-selects sort-based shuffle when the partitioning / output size crosses
    // the same thresholds as the local columnar shuffle, so that wide / many-partition Celeborn
    // jobs don't get stuck with the hash writer.
    val preferSortShuffle = partitioning != SinglePartition &&
      (partitioning.numPartitions >= GlutenConfig.get.columnarShuffleSortPartitionsThreshold ||
        output.size >= GlutenConfig.get.columnarShuffleSortColumnsThreshold)
    // todo: remove isUseCelebornShuffleManager here
    if (conf.isUseCelebornShuffleManager) {
      if (
        conf.celebornShuffleWriterType == ReservedKeys.GLUTEN_SORT_SHUFFLE_WRITER ||
        preferSortShuffle
      ) {
        if (conf.useCelebornRssSort) {
          RssSortShuffleWriterType
        } else if (partitioning != SinglePartition) {
          SortShuffleWriterType
        } else {
          // If not using rss sort, we still use hash shuffle writer for single partitioning.
          HashShuffleWriterType
        }
      } else {
        HashShuffleWriterType
      }
    } else {
      if (preferSortShuffle) {
        SortShuffleWriterType
      } else {
        HashShuffleWriterType
      }
    }
  }

  /**
   * Generate ColumnarShuffleWriter for ColumnarShuffleManager.
   *
   * @return
   */
  override def genColumnarShuffleWriter[K, V](
      parameters: GenShuffleWriterParameters[K, V]): GlutenShuffleWriterWrapper[K, V] = {
    VeloxShuffleUtils.genColumnarShuffleWriter(parameters)
  }

  override def genColumnarShuffleReader[K, C](
      parameters: GenShuffleReaderParameters[K, C]): GlutenShuffleReaderWrapper[K, C] = {
    VeloxShuffleUtils.genColumnarShuffleReader(parameters)
  }

  override def createColumnarWriteFilesExec(
      child: WriteFilesExecTransformer,
      noop: SparkPlan,
      fileFormat: FileFormat,
      partitionColumns: Seq[Attribute],
      bucketSpec: Option[BucketSpec],
      options: Map[String, String],
      staticPartitions: TablePartitionSpec): ColumnarWriteFilesExec = {
    VeloxColumnarWriteFilesExec(
      child,
      noop,
      child,
      fileFormat,
      partitionColumns,
      bucketSpec,
      options,
      staticPartitions)
  }

  override def createColumnarArrowEvalPythonExec(
      udfs: Seq[PythonUDF],
      resultAttrs: Seq[Attribute],
      child: SparkPlan,
      evalType: Int): SparkPlan = {
    ColumnarArrowEvalPythonExec(udfs, resultAttrs, child, evalType)
  }

  override def createColumnarArrowEvalPythonUDTFExec(plan: SparkPlan): SparkPlan = plan match {
    case ArrowEvalPythonUDTFShim(udtf, requiredChildOutput, resultAttrs, child, evalType) =>
      ColumnarArrowEvalPythonUDTFExec(udtf, requiredChildOutput, resultAttrs, child, evalType)
    case other => other
  }

  /**
   * Generate ColumnarBatchSerializer for ColumnarShuffleExchangeExec.
   *
   * @return
   */
  override def createColumnarBatchSerializer(
      schema: StructType,
      metrics: Map[String, SQLMetric],
      shuffleWriterType: ShuffleWriterType): Serializer = {
    val numOutputRows = metrics("numOutputRows")
    val deserializeTime = metrics("deserializeTime")
    val readBatchNumRows = metrics("avgReadBatchNumRows")
    val decompressTime = metrics("decompressTime")
    SparkEnv.get.shuffleManager match {
      case serializer: NeedCustomColumnarBatchSerializer =>
        val className = serializer.columnarBatchSerializerClass()
        val clazz = ClassUtils.getClass(className)
        val constructor =
          clazz.getConstructor(
            classOf[StructType],
            classOf[SQLMetric],
            classOf[SQLMetric],
            classOf[ShuffleWriterType])
        constructor
          .newInstance(schema, readBatchNumRows, numOutputRows, shuffleWriterType)
          .asInstanceOf[Serializer]
      case _ =>
        new ColumnarBatchSerializer(
          schema,
          readBatchNumRows,
          numOutputRows,
          deserializeTime,
          decompressTime,
          shuffleWriterType)
    }
  }

  /** Create broadcast relation for BroadcastExchangeExec */
  override def createBroadcastRelation(
      mode: BroadcastMode,
      child: SparkPlan,
      numOutputRows: SQLMetric,
      dataSize: SQLMetric,
      buildThreads: SQLMetric,
      buildHashTableTimeMetric: SQLMetric,
      serializeHashTableTimeMetric: SQLMetric,
      serializedHashTableSizeMetric: SQLMetric): BuildSideRelation = {

    @scala.annotation.tailrec
    def findLogicalLink(
        plan: SparkPlan): Option[org.apache.spark.sql.catalyst.plans.logical.LogicalPlan] = {
      plan.logicalLink match {
        case some @ Some(_) => some
        case None =>
          plan.children match {
            case Seq(child) => findLogicalLink(child)
            case _ => None
          }
      }
    }

    val buildKeys = mode match {
      case mode1: HashedRelationBroadcastMode =>
        mode1.key
      case _ =>
        // IdentityBroadcastMode
        Seq.empty
    }
    if (
      mode.isInstanceOf[HashedRelationBroadcastMode] &&
      VeloxConfig.get.benchmarkDumpRequested &&
      VeloxConfig.get.getConf(VeloxConfig.VELOX_BROADCAST_BUILD_HASHTABLE_ONCE_PER_EXECUTOR) &&
      warnedBroadcastBuildOncePerExecutorIgnored.compareAndSet(false, true)
    ) {
      logWarning(
        s"${VeloxConfig.VELOX_BROADCAST_BUILD_HASHTABLE_ONCE_PER_EXECUTOR.key} is ignored " +
          "while whole stage dumping is requested: the broadcast hash table is built per task " +
          "so that the micro benchmark can replay the dumped build side.")
    }
    var offload = true
    val (newChild, newOutput, newBuildKeys) =
      if (VeloxConfig.get.enableBroadcastBuildOncePerExecutor) {

        // Try to lookup from TreeNodeTag using child's logical plan
        val newBuildKeys = findLogicalLink(child)
          .flatMap {
            logicalPlan =>
              logicalPlan
                .getTagValue(BroadcastJoinContextTag.BROADCAST_JOIN_CONTEXT)
                .flatMap {
                  contexts =>
                    val childOutputSet = child.outputSet
                    contexts.find {
                      ctx =>
                        val buildOutputSet = ctx.buildOutputSet
                        childOutputSet.subsetOf(buildOutputSet) && buildOutputSet.subsetOf(
                          childOutputSet)
                    }
                }.map {
                  ctx =>
                    if (ctx.buildRight) {
                      ctx.originalRightKeys
                    } else {
                      ctx.originalLeftKeys
                    }
                }
          }
          .getOrElse {
            if (SparkHashJoinUtils.canRewriteAsLongType(buildKeys) && buildKeys.nonEmpty) {
              SparkHashJoinUtils.getOriginalKeysFromPacked(buildKeys.head)
            } else {
              buildKeys
            }
          }

        val noNeedPreOp = newBuildKeys.forall {
          case _: AttributeReference | _: BoundReference => true
          case _ => false
        }

        if (noNeedPreOp) {
          (child, child.output, Seq.empty[Expression])
        } else {
          // pre projection in case of expression join keys
          val appendedProjections = new ArrayBuffer[NamedExpression]()
          val preProjectionBuildKeys = newBuildKeys.zipWithIndex.map {
            case (e, idx) =>
              e match {
                case b: BoundReference => child.output(b.ordinal)
                case a: AttributeReference => a
                case o: Expression =>
                  val newExpr = Alias(o, "col_" + idx)()
                  appendedProjections += newExpr
                  newExpr
              }
          }

          def wrapChild(child: SparkPlan): SparkPlan = {
            val childWithAdapter =
              ColumnarCollapseTransformStages.wrapInputIteratorTransformer(child)
            val projectExecTransformer =
              ProjectExecTransformer(child.output ++ appendedProjections, childWithAdapter)
            val validationResult = projectExecTransformer.doValidate()
            if (validationResult.ok()) {
              WholeStageTransformer(
                ProjectExecTransformer(child.output ++ appendedProjections, childWithAdapter))(
                ColumnarCollapseTransformStages
                  .getTransformStageCounter(childWithAdapter)
                  .incrementAndGet()
              )
            } else {
              offload = false
              child
            }
          }

          val newChild = child match {
            case wt: WholeStageTransformer =>
              val projectTransformer =
                ProjectExecTransformer(child.output ++ appendedProjections, wt.child)
              if (projectTransformer.doValidate().ok()) {
                wt.withNewChildren(
                  Seq(ProjectExecTransformer(child.output ++ appendedProjections, wt.child)))

              } else {
                offload = false
                child
              }
            case w: WholeStageCodegenExec =>
              w.withNewChildren(Seq(ProjectExec(child.output ++ appendedProjections, w.child)))
            case r: AQEShuffleReadExec if r.supportsColumnar =>
              // when aqe is open
              // TODO: remove this after pushdowning preprojection
              wrapChild(r)
            case r2c: RowToVeloxColumnarExec =>
              wrapChild(r2c)
            case union: ColumnarUnionExec =>
              wrapChild(union)
            case ordered: TakeOrderedAndProjectExecTransformer =>
              wrapChild(ordered)
            case a2v: ArrowColumnarToVeloxColumnarExec =>
              wrapChild(a2v)
            case other =>
              offload = false
              logWarning(
                "Not supported operator " + other.nodeName +
                  " for BroadcastRelation and fallback to shuffle hash join")
              child
          }

          if (offload) {
            (
              newChild,
              (child.output ++ appendedProjections).map(_.toAttribute),
              preProjectionBuildKeys)
          } else {
            (child, child.output, Seq.empty[Expression])
          }
        }
      } else {
        offload = false
        (child, child.output, buildKeys)
      }

    val useOffheapBroadcastBuildRelation =
      VeloxConfig.get.enableBroadcastBuildRelationInOffheap

    val serialized: Seq[ColumnarBatchSerializeResult] = newChild
      .executeColumnar()
      .mapPartitions(itr => Iterator(BroadcastUtils.serializeStream(itr)))
      .filter(_.numRows != 0)
      .collect
    val buildSideRowCount = serialized.map(_.numRows).sum
    val rawSize = serialized.map(_.sizeInBytes()).sum
    if (rawSize >= GlutenConfig.get.maxBroadcastTableSize) {
      throw BroadcastUtils.cannotBroadcastTableOverMaxTableBytesError(
        GlutenConfig.get.maxBroadcastTableSize,
        rawSize)
    }
    numOutputRows += buildSideRowCount
    dataSize += rawSize

    val rawThreads =
      math
        .ceil(dataSize.value.toDouble / VeloxConfig.get.veloxBroadcastHashTableBuildTargetBytes)
        .toInt
    val buildThreadsValue = if (rawThreads < 1) 1 else rawThreads
    buildThreads += buildThreadsValue

    // Create the base ColumnarBuildSideRelation first
    val columnarRelation = if (useOffheapBroadcastBuildRelation) {
      TaskResources.runUnsafe {
        UnsafeColumnarBuildSideRelation(
          newOutput,
          serialized.flatMap(_.offHeapData().asScala),
          mode,
          newBuildKeys,
          offload,
          buildThreadsValue)
      }
    } else {
      ColumnarBuildSideRelation(
        newOutput,
        serialized.flatMap(_.onHeapData().asScala).toArray,
        mode,
        newBuildKeys,
        offload,
        buildThreadsValue)
    }

    // Check if we should build hash table on driver (Spark-native approach)
    // Only do this for HashedRelationBroadcastMode and when offload is enabled
    val shouldBuildOnDriver = VeloxConfig.get.enableDriverSideBroadcastHashTableBuild &&
      mode.isInstanceOf[HashedRelationBroadcastMode] &&
      offload

    if (shouldBuildOnDriver) {
      // Try to get broadcast join context from logical plan tag
      // In multi-join scenarios, there may be multiple contexts. Find the one that matches
      // the current broadcast child's output.
      val joinContextOpt: Option[BroadcastJoinContextInfo] =
        findLogicalLink(child).flatMap {
          logicalPlan =>
            logicalPlan.getTagValue(
              BroadcastJoinContextTag.BROADCAST_JOIN_CONTEXT
            ).flatMap {
              contexts =>
                val childOutputSet = AttributeSet(newOutput)
                // Find the context whose build output matches the child's output
                contexts.find {
                  ctx =>
                    val buildOutputMatches = childOutputSet.subsetOf(ctx.buildOutputSet) &&
                      ctx.buildOutputSet.subsetOf(childOutputSet)
                    buildOutputMatches
                }
            }
        }

      joinContextOpt match {
        case Some(joinContext) =>
          // We have join context information - build hash table on driver
          logInfo(
            s"Building hash table on driver in BroadcastExchangeExec " +
              s"with join context: $joinContext")

          // Create a broadcast ID for this hash table
          val broadcastId = s"broadcast_exchange_${child.id}_${System.identityHashCode(mode)}"

          // Convert Spark JoinType to Substrait JoinType
          val substraitJoinType = joinContext.joinType match {
            case _: InnerLike =>
              JoinRel.JoinType.JOIN_TYPE_INNER
            case FullOuter =>
              JoinRel.JoinType.JOIN_TYPE_OUTER
            case LeftOuter |
                RightOuter =>
              JoinRel.JoinType.JOIN_TYPE_LEFT
            case LeftSemi |
                ExistenceJoin(_) =>
              JoinRel.JoinType.JOIN_TYPE_LEFT_SEMI
            case LeftAnti =>
              JoinRel.JoinType.JOIN_TYPE_LEFT_ANTI
            case _ =>
              JoinRel.JoinType.UNRECOGNIZED
          }

          // Extract filter information from join condition
          val (filterBuildColumns, filterPropagatesNulls, hasMixedFiltCondition) =
            joinContext.condition match {
              case Some(cond) =>
                val buildAttrs = joinContext.buildOutputSet
                val cols: Array[String] = cond.references.toSeq.collect {
                  case a: Attribute if buildAttrs.contains(a) =>
                    ConverterUtils.genColumnNameWithExprId(a)
                }.toArray
                val propagatesNulls =
                  BroadcastHashJoinFilter.isNullOnNullBuildColumn(cond, buildAttrs)
                (cols, propagatesNulls, true)
              case None =>
                (Array.empty[String], false, false)
            }

          // Calculate bloom filter pushdown size if enabled
          val bloomFilterPushdownSize = if (VeloxConfig.get.hashProbeDynamicFilterPushdownEnabled) {
            VeloxConfig.get.hashProbeBloomFilterPushdownMaxSize
          } else {
            -1
          }

          // Use the join keys from the matched context
          // Since we already matched the context by comparing outputs,
          // we know this is the correct one
          val joinKeys = if (joinContext.buildRight) {
            joinContext.originalRightKeys
          } else {
            joinContext.originalLeftKeys
          }
          val buildContext = BroadcastHashJoinContext(
            buildSideJoinKeys = if (newBuildKeys.nonEmpty) newBuildKeys else joinKeys,
            substraitJoinType = substraitJoinType,
            buildRight = joinContext.buildRight,
            hasMixedFiltCondition = hasMixedFiltCondition,
            isExistenceJoin = joinContext.joinType
              .isInstanceOf[ExistenceJoin],
            buildSideStructure = newOutput,
            filterBuildColumns = filterBuildColumns,
            filterPropagatesNulls = filterPropagatesNulls,
            buildHashTableId = broadcastId,
            isNullAwareAntiJoin = joinContext.isNullAwareAntiJoin,
            bloomFilterPushdownSize = bloomFilterPushdownSize,
            buildHashTableTimeMetric = Option(buildHashTableTimeMetric),
            serializeHashTableTimeMetric = Option(serializeHashTableTimeMetric),
            serializedHashTableSizeMetric = Option(serializedHashTableSizeMetric)
          )

          try {
            // Build and serialize hash table on driver
            val (serializedHashTable, safeMode) = columnarRelation match {
              case rel: ColumnarBuildSideRelation =>
                (
                  VeloxBroadcastBuildSideCache
                    .buildAndSerializeOnDriverInBroadcastExchange(
                      rel,
                      buildContext,
                      buildSideRowCount),
                  rel.safeBroadcastMode
                )
              case rel: UnsafeColumnarBuildSideRelation =>
                (
                  VeloxBroadcastBuildSideCache
                    .buildAndSerializeOnDriverInBroadcastExchange(
                      rel,
                      buildContext,
                      buildSideRowCount),
                  rel.getSafeBroadcastMode
                )
            }

            logInfo(
              s"Successfully built hash table on driver: " +
                s"size=${serializedHashTable.sizeInBytes} bytes, " +
                s"rows=${serializedHashTable.numRows}, " +
                s"joinType=${joinContext.joinType}, " +
                s"broadcastId=$broadcastId")

            // Return SerializedHashTableBroadcastRelation
            SerializedHashTableBroadcastRelation(
              serializedHashTable,
              safeMode,
              newOutput,
              0L, // buildTimeMs - tracked inside SerializedBroadcastHashTable
              0L // serializeTimeMs - tracked inside SerializedBroadcastHashTable
            )
          } catch {
            case e: Exception =>
              logWarning(
                s"Failed to build hash table on driver for broadcastId=$broadcastId, " +
                  s"falling back to executor-side build: ${e.getMessage}",
                e)
              columnarRelation
          }

        case None =>
          // No join context available - fall back to executor-side build
          logInfo(s"No broadcast join context found in logical plan, using executor-side build")
          columnarRelation
      }
    } else {
      // Return ColumnarBuildSideRelation for executor-side build (legacy approach)
      columnarRelation
    }
  }

  override def doCanonicalizeForBroadcastMode(mode: BroadcastMode): BroadcastMode = {
    mode match {
      case hash: HashedRelationBroadcastMode
          // TODO: Build keys are sensitive when `enableBroadcastBuildOncePerExecutor` is enabled.
          // For expression join keys, the build HashRelation needs pre-projection, in which case
          // the reuse of broadcast exchange may cause incorrect results.
          // Remove this limitation after supporting join-key pre-projection plan rewriting.
          if !VeloxConfig.get.enableBroadcastBuildOncePerExecutor =>
        // Note: It's different with vanilla Spark.
        // Vanilla Spark build HashRelation at driver side, so it is build keys sensitive.
        // But we broadcast byte array and build HashRelation at executor side,
        // the build keys are actually meaningless for the broadcast value.
        // This change allows us reuse broadcast exchange for different build keys with same table.
        hash.copy(key = Seq.empty)
      case _ => mode.canonicalized
    }
  }

  /**
   * * Expressions.
   */

  /**
   * Generate Alias transformer.
   *
   * @return
   *   a transformer for alias
   */
  override def genAliasTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      original: Expression): ExpressionTransformer =
    VeloxAliasTransformer(substraitExprName, child, original)

  /** Generate an expression transformer to transform GetMapValue to Substrait. */
  override def genGetMapValueTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: GetMapValue): ExpressionTransformer = {
    // Emitted as get_map_value (Gluten function overlay) rather than rewritten
    // to element_at: the map-only subscript is subfield-pushdown capable, so a
    // scan remaining filter on m['k'] extracts m["k"] and keeps map-key
    // pruning effective.
    GenericExpressionTransformer(substraitExprName, Seq(left, right), original)
  }

  /**
   * ElementAt on a map is emitted as get_map_value, like GetMapValue, so that a scan remaining
   * filter such as element_at(m, 'k').x = 1 extracts the subfield m["k"] and map-key pruning stays
   * effective; Velox's element_at also serves arrays and is not subfield-pushdown capable, so it
   * would add the bare column m and keep every entry. The two agree on maps: the value under the
   * key, or NULL when it is absent. In ANSI mode a missing key is an error instead, and the mapped
   * element_at is kept.
   */
  override def genElementAtTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: ElementAt): ExpressionTransformer = {
    if (original.left.dataType.isInstanceOf[MapType] && !original.failOnError) {
      GenericExpressionTransformer(ExpressionNames.GET_MAP_VALUE, Seq(left, right), original)
    } else {
      GenericExpressionTransformer(substraitExprName, Seq(left, right), original)
    }
  }

  override def genFormatNumberTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      expr: Expression): ExpressionTransformer = {
    // Velox registers format_number only for integral and floating-point input with an integer
    // number of decimal places. Reject the other Spark forms here so the fallback reason names
    // the documented restriction instead of a generic native validation failure.
    expr.children.head.dataType match {
      case _: DecimalType =>
        GlutenExceptionUtil.throwsNotFullySupported(
          ExpressionNames.FORMAT_NUMBER,
          FormatNumberRestrictions.NOT_SUPPORT_DECIMAL_INPUT)
      case _ =>
    }
    expr.children(1).dataType match {
      case _: StringType =>
        GlutenExceptionUtil.throwsNotFullySupported(
          ExpressionNames.FORMAT_NUMBER,
          FormatNumberRestrictions.NOT_SUPPORT_STRING_FORMAT)
      case _ =>
    }
    GenericExpressionTransformer(substraitExprName, children, expr)
  }

  /** Generate an expression transformer to transform JsonToStructs to Substrait. */
  override def genFromJsonTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      expr: JsonToStructs): ExpressionTransformer = {
    val enablePartialResults =
      try {
        SQLConf.get.getConfString(s"spark.sql.json.enablePartialResults").toBoolean
      } catch {
        case _: NoSuchElementException =>
          // Before spark 3.4, this config is not defined, and partial result parsing is not
          // supported. Therefore we need to return false.
          false
      }
    if (!enablePartialResults) {
      // Velox only supports partial results mode. We need to fall back this when
      // 'spark.sql.json.enablePartialResults' is set to false or not defined.
      GlutenExceptionUtil.throwsNotFullySupported(
        ExpressionNames.FROM_JSON,
        FromJsonRestrictions.MUST_ENABLE_PARTIAL_RESULTS
      )
    }
    if (expr.options.nonEmpty) {
      GlutenExceptionUtil.throwsNotFullySupported(
        ExpressionNames.FROM_JSON,
        FromJsonRestrictions.NOT_SUPPORT_WITH_OPTIONS)
    }
    if (SQLConf.get.caseSensitiveAnalysis) {
      GlutenExceptionUtil.throwsNotFullySupported(
        ExpressionNames.FROM_JSON,
        FromJsonRestrictions.NOT_SUPPORT_CASE_SENSITIVE)
    }

    val hasDuplicateKey = expr.schema match {
      case s: StructType =>
        s.names.distinct.size != s.names.size ||
        !s.filter(
          f =>
            !s.names
              .filter(
                n => n != f.name && n.toLowerCase(Locale.ROOT) == f.name.toLowerCase(Locale.ROOT))
              .isEmpty)
          .isEmpty
      case other =>
        false
    }
    if (hasDuplicateKey) {
      GlutenExceptionUtil.throwsNotFullySupported(
        ExpressionNames.FROM_JSON,
        FromJsonRestrictions.NOT_SUPPORT_DUPLICATE_KEYS)
    }
    val hasCorruptRecord = expr.schema match {
      case s: StructType =>
        !s.filter(_.name == SQLConf.get.getConf(SQLConf.COLUMN_NAME_OF_CORRUPT_RECORD)).isEmpty
      case other =>
        false
    }
    if (hasCorruptRecord) {
      GlutenExceptionUtil.throwsNotFullySupported(
        ExpressionNames.FROM_JSON,
        FromJsonRestrictions.NOT_SUPPORT_COLUMN_CORRUPT_RECORD)
    }
    VeloxFromJsonTransformer(substraitExprName, children, expr)
  }

  /** Generate an expression transformer to transform StructsToJson to Substrait. */
  override def genToJsonTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      expr: StructsToJson): ExpressionTransformer = {
    if (!expr.options.isEmpty) {
      GlutenExceptionUtil.throwsNotFullySupported(
        ExpressionNames.TO_JSON,
        ToJsonRestrictions.NOT_SUPPORT_WITH_OPTIONS)
    }
    if (
      !SQLConf.get.caseSensitiveAnalysis &&
      ExpressionUtils.hasUppercaseStructFieldName(child.dataType)
    ) {
      GlutenExceptionUtil.throwsNotFullySupported(
        ExpressionNames.TO_JSON,
        ToJsonRestrictions.NOT_SUPPORT_UPPERCASE_STRUCT)
    }
    ToJsonTransformer(substraitExprName, child, expr)
  }

  override def genUnbase64Transformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      expr: UnBase64): ExpressionTransformer = {
    if (expr.failOnError) {
      GlutenExceptionUtil
        .throwsNotFullySupported(
          ExpressionNames.UNBASE64,
          Unbase64Restrictions.NOT_SUPPORT_FAIL_ON_ERROR
        )
    }
    GenericExpressionTransformer(substraitExprName, child, expr)
  }

  override def genBase64StaticInvokeTransformer(
      substraitExprName: String,
      child: ExpressionTransformer,
      expr: StaticInvoke): ExpressionTransformer = {
    if (!SQLConf.get.getConfString("spark.sql.chunkBase64String.enabled", "true").toBoolean) {
      GlutenExceptionUtil
        .throwsNotFullySupported(
          ExpressionNames.BASE64,
          Base64Restrictions.NOT_SUPPORT_DISABLE_CHUNK_BASE64_STRING)
    }
    GenericExpressionTransformer(
      ExpressionNames.BASE64,
      child,
      expr
    )
  }

  override def genEncodeTransformer(
      substraitExprName: String,
      childTransformers: Seq[ExpressionTransformer],
      expr: Expression): ExpressionTransformer = {
    if (!GlutenConfig.get.enableNativeEncode) {
      throw new GlutenNotSupportException("Native encode is disabled")
    }

    val arguments = expr match {
      case i: StaticInvoke if i.arguments.length == 4 => i.arguments
      case r: RuntimeReplaceable =>
        r.replacement match {
          case i: StaticInvoke if i.arguments.length == 4 => i.arguments
          case _ => throw new GlutenNotSupportException("Unsupported encode replacement")
        }
      case _: Encode => expr.children
      case _ => throw new GlutenNotSupportException("Unsupported encode expression")
    }
    val (legacyCharsets, legacyErrorAction) = arguments match {
      case Seq(_, _) => (true, true)
      case Seq(
            _,
            _,
            Literal(charsets: Boolean, BooleanType),
            Literal(errorAction: Boolean, BooleanType)) =>
        (charsets, errorAction)
      case _ => throw new GlutenNotSupportException("Unsupported encode policy arguments")
    }
    // Velox's strict errors do not yet have Spark's character-coding exception identity.
    // Also reject policies captured before the session's native error action changed.
    if (!legacyErrorAction || !GlutenConfig.get.legacyCodingErrorAction) {
      throw new GlutenNotSupportException(
        "Native encode requires replacement coding-error mode matching the expression")
    }

    val charset = arguments(1)
    if (!charset.foldable || !charset.dataType.isInstanceOf[StringType]) {
      throw new GlutenNotSupportException("Native encode requires a constant string charset")
    }
    val charsetName = charset.eval() match {
      case value: org.apache.spark.unsafe.types.UTF8String
          if value.numBytes() <= 64 =>
        value.toString
      case _ => throw new GlutenNotSupportException("Unsupported native encode charset")
    }
    val canonical =
      try {
        Charset.forName(charsetName).name()
      } catch {
        case _: IllegalCharsetNameException | _: UnsupportedCharsetException =>
          throw new GlutenNotSupportException("Unsupported native encode charset")
      }
    val supportedCharsets =
      Set("US-ASCII", "ISO-8859-1", "UTF-8", "UTF-16", "UTF-16BE", "UTF-16LE", "UTF-32")
    if (
      !supportedCharsets.contains(canonical) ||
      (!legacyCharsets && !charsetName.equalsIgnoreCase(canonical))
    ) {
      throw new GlutenNotSupportException("Charset is outside native encode's supported subset")
    }

    new ExpressionTransformer {
      override val substraitExprName: String = ExpressionNames.ENCODE
      override val original: Expression = expr
      override val children: Seq[ExpressionTransformer] =
        Seq(childTransformers.head, LiteralTransformer(Literal(canonical)))

      override def doTransform(context: SubstraitContext): ExpressionNode = {
        // Spark 4.x carries two policy booleans; the native signature has only two strings.
        val functionId = context.registerFunction(
          ConverterUtils.makeFuncName(substraitExprName, children.map(_.dataType)))
        ExpressionBuilder.makeScalarFunction(
          functionId,
          children.map(_.doTransform(context)).asJava,
          ConverterUtils.getTypeNode(dataType, nullable))
      }
    }
  }

  /** Generate an expression transformer to transform NamedStruct to Substrait. */
  override def genNamedStructTransformer(
      substraitExprName: String,
      children: Seq[ExpressionTransformer],
      original: CreateNamedStruct,
      attributeSeq: Seq[Attribute]): ExpressionTransformer = {
    VeloxNamedStructTransformer(substraitExprName, original, attributeSeq)
  }

  /** Generate an ExpressionTransformer to transform GetStructFiled expression. */
  override def genGetStructFieldTransformer(
      substraitExprName: String,
      childTransformer: ExpressionTransformer,
      ordinal: Int,
      original: GetStructField): ExpressionTransformer = {
    VeloxGetStructFieldTransformer(substraitExprName, childTransformer, ordinal, original)
  }

  /**
   * To align with spark in casting string type input to other types, add trim node for trimming
   * space or whitespace. See spark's Cast.scala.
   */
  override def genCastWithNewChild(c: Cast): Cast = {
    // scalastyle:off nonascii
    // Common whitespace to be trimmed, including: ' ', '\n', '\r', '\f', etc.
    val trimWhitespaceStr = " \t\n\u000B\u000C\u000D\u001C\u001D\u001E\u001F"
    // Space separator.
    val trimSpaceSepStr = "\u1680\u2008\u2009\u200A\u205F\u3000" +
      ('\u2000' to '\u2006').toList.mkString
    // Line separator.
    val trimLineSepStr = "\u2028"
    // Paragraph separator.
    val trimParaSepStr = "\u2029"
    // Needs to be trimmed for casting to float/double/decimal
    val trimSpaceStr = ('\u0000' to '\u0020').toList.mkString
    // ISOControl characters, refer java.lang.Character.isISOControl(int)
    val isoControlStr = (('\u0000' to '\u001F') ++ ('\u007F' to '\u009F')).toList.mkString
    // scalastyle:on nonascii
    if (VeloxConfig.get.castFromVarcharAddTrimNode && c.child.dataType == StringType) {
      val trimStr = c.dataType match {
        case BinaryType | _: ArrayType | _: MapType | _: StructType | _: UserDefinedType[_] =>
          None
        case FloatType | DoubleType | _: DecimalType =>
          Some(trimSpaceStr)
        case _ =>
          Some(
            (trimWhitespaceStr + trimSpaceSepStr + trimLineSepStr
              + trimParaSepStr + isoControlStr).toSet.mkString
          )
      }
      trimStr
        .map {
          trim =>
            c.withNewChildren(Seq(StringTrim(c.child, Some(Literal(trim))))).asInstanceOf[Cast]
        }
        .getOrElse(c)
    } else {
      c
    }
  }

  /**
   * Spark replaces `right(str, len)` with
   * `If(IsNull(str), null, If(len <= 0, "", Substring(str, -len, Int.MaxValue)))` before physical
   * planning. Convert that shape to `If(IsNull(str), null, right(str, len))` so that Velox runs the
   * Spark `right` function directly instead of `if` and `substring`.
   */
  private object SparkRightShape {
    private def unwrapKnownNotNull(expression: Expression): Expression = expression match {
      case KnownNotNull(child) => unwrapKnownNotNull(child)
      case other => other
    }

    def unapply(expression: Expression): Option[(Expression, Expression, If)] = expression match {
      case outer @ If(
            IsNull(nullCheckedStr),
            Literal(null, _),
            If(
              LessThanOrEqual(nonPositiveLen, Literal(0, IntegerType)),
              Literal(empty: UTF8String, StringType),
              Substring(substringStr, UnaryMinus(substringLen, _), Literal(Int.MaxValue, _))
            )
          )
          if empty == UTF8String.EMPTY_UTF8 &&
            unwrapKnownNotNull(nullCheckedStr).semanticEquals(
              unwrapKnownNotNull(substringStr)) &&
            nonPositiveLen.semanticEquals(substringLen) =>
        Some((nullCheckedStr, nonPositiveLen, outer))
      case _ => None
    }
  }

  /** Define backend specfic expression mappings. */
  override def extraExpressionMappings: Seq[Sig] = {
    Seq(
      Sig[HLLAdapter](ExpressionNames.APPROX_DISTINCT),
      Sig[VeloxHLLAdapter](ExpressionNames.APPROX_DISTINCT),
      Sig[HLLNormalizeFloatingPoint](ExpressionNames.CASE_WHEN),
      Sig[UDFExpression](ExpressionNames.UDF_PLACEHOLDER),
      Sig[UserDefinedAggregateFunction](ExpressionNames.UDAF_PLACEHOLDER),
      Sig[NaNvl](ExpressionNames.NANVL),
      Sig[VeloxCollectList](ExpressionNames.COLLECT_LIST),
      Sig[CollectList](ExpressionNames.COLLECT_LIST),
      Sig[VeloxCollectSet](ExpressionNames.COLLECT_SET),
      Sig[CollectSet](ExpressionNames.COLLECT_SET),
      Sig[VeloxBloomFilterMightContain](ExpressionNames.MIGHT_CONTAIN),
      Sig[VeloxBloomFilterAggregate](ExpressionNames.BLOOM_FILTER_AGG),
      Sig[MapFilter](ExpressionNames.MAP_FILTER),
      Sig[AssertNotNull](ExpressionNames.ASSERT_NOT_NULL),
      Sig[IncrementMetricCall](ExpressionNames.INCREMENT_METRIC),
      Sig[MonotonicallyIncreasingID](ExpressionNames.MONOTONICALLY_INCREASING_ID),
      // For test purpose.
      Sig[VeloxDummyExpression](VeloxDummyExpression.VELOX_DUMMY_EXPRESSION)
    )
  }

  override def extraExpressionConverter(
      substraitExprName: String,
      expr: Expression,
      attributeSeq: Seq[Attribute]): Option[ExpressionTransformer] = {
    expr match {
      case SparkRightShape(str, len, original) =>
        // `substraitExprName` is the outer `if`. If any function in Spark's replacement or in the
        // converted expression is blacklisted, keep Spark's replacement, which Gluten converts or
        // falls back as usual.
        val blacklist = GlutenConfig.get.expressionBlacklist
        val usedFunctions =
          Seq(
            substraitExprName,
            ExpressionNames.RIGHT,
            ExpressionNames.IS_NULL,
            ExpressionNames.NEGATIVE,
            ExpressionNames.LESS_THAN_OR_EQUAL,
            ExpressionNames.SUBSTRING,
            ExpressionNames.LITERAL
          )
        val hasBlacklistedKnownNotNull =
          blacklist.contains(ExpressionNames.KNOWN_NOT_NULL) &&
            original.exists(_.isInstanceOf[KnownNotNull])
        if (usedFunctions.exists(blacklist.contains) || hasBlacklistedKnownNotNull) {
          None
        } else {
          val strTransformer =
            ExpressionConverter.replaceWithExpressionTransformer(str, attributeSeq)
          val lenTransformer =
            ExpressionConverter.replaceWithExpressionTransformer(len, attributeSeq)
          Some(
            IfTransformer(
              substraitExprName,
              GenericExpressionTransformer(
                ExpressionNames.IS_NULL,
                Seq(strTransformer),
                IsNull(str)),
              LiteralTransformer(Literal.create(null, original.dataType)),
              GenericExpressionTransformer(
                ExpressionNames.RIGHT,
                Seq(strTransformer, lenTransformer),
                Right(str, len)),
              original
            ))
        }
      case rc: RoundCeil if rc.child.dataType.isInstanceOf[DecimalType] =>
        Some(
          DecimalCeilFloorTransformer(
            substraitExprName,
            ExpressionConverter.replaceWithExpressionTransformer(rc.child, attributeSeq),
            rc,
            rc.scale))
      case rf: RoundFloor if rf.child.dataType.isInstanceOf[DecimalType] =>
        Some(
          DecimalCeilFloorTransformer(
            substraitExprName,
            ExpressionConverter.replaceWithExpressionTransformer(rf.child, attributeSeq),
            rf,
            rf.scale))
      case n: HLLNormalizeFloatingPoint =>
        // Spark rejects non-deterministic aggregate arguments, so Velox compiles the repeated
        // child once.
        Some(ExpressionConverter.replaceWithExpressionTransformer(n.asCaseWhen, attributeSeq))
      case _ => None
    }
  }

  override def rewriteSpillPath(path: String): String = {
    val fs = VeloxConfig.get.veloxSpillFileSystem
    fs match {
      case "local" =>
        path
      case "heap-over-local" =>
        val rewritten = new URI("jol", null, path, null, null).toString
        rewritten
      case other =>
        throw new IllegalStateException(s"Unsupported fs: $other")
    }
  }

  override def genGenerateTransformer(
      generator: Generator,
      requiredChildOutput: Seq[Attribute],
      outer: Boolean,
      generatorOutput: Seq[Attribute],
      child: SparkPlan): GenerateExecTransformerBase = {
    GenerateExecTransformer(generator, requiredChildOutput, outer, generatorOutput, child)
  }

  override def genPreProjectForGenerate(generate: GenerateExec): SparkPlan = {
    PullOutGenerateProjectHelper.pullOutPreProject(generate)
  }

  override def genPostProjectForGenerate(generate: GenerateExec): SparkPlan = {
    PullOutGenerateProjectHelper.pullOutPostProject(generate)
  }

  override def genPreProjectForArrowEvalPythonExec(
      arrowEvalPythonExec: ArrowEvalPythonExec): SparkPlan = {
    PullOutArrowEvalPythonPreProjectHelper.pullOutPreProject(arrowEvalPythonExec)
  }

  override def maybeCollapseTakeOrderedAndProject(
      plan: SparkPlan,
      metrics: Map[String, SQLMetric]): SparkPlan = {
    // This to-top-n optimization assumes exchange operators were already placed in input plan.
    plan.transformUp {
      case p @ LimitExecTransformer(SortExecTransformer(sortOrder, _, child, _), 0, count) =>
        val global = child.outputPartitioning.satisfies(AllTuples)
        val topN = TopNTransformer(count, sortOrder, global, child)(metrics)
        if (topN.doValidate().ok()) {
          topN
        } else {
          p
        }
      case other => other
    }
  }

  override def genHiveUDFTransformer(
      expr: Expression,
      attributeSeq: Seq[Attribute]): ExpressionTransformer = {
    VeloxHiveUDFTransformer.replaceWithExpressionTransformer(expr, attributeSeq)
  }

  override def genColumnarCollectLimitExec(
      limit: Int,
      child: SparkPlan,
      offset: Int): ColumnarCollectLimitBaseExec =
    ColumnarCollectLimitExec(limit, child, offset)

  override def genColumnarRangeExec(rangeExec: RangeExec): ColumnarRangeBaseExec =
    ColumnarRangeExec(rangeExec.range)

  override def isSupportRDDScanExec(plan: RDDScanExec): Boolean = {
    if (!VeloxConfig.get.enableRddScan) {
      logDebug(
        "RDDScan offload skipped: " +
          s"${VeloxConfig.COLUMNAR_VELOX_RDD_SCAN_ENABLED.key}=false")
      return false
    }
    // Exclude any scan planned within a Structured Streaming query (micro-batch or its
    // foreachBatch callback). The per-batch source RDD is a materialized snapshot that
    // otherwise slips past the plan-level logicalLink.isStreaming fallback, yet offloading
    // it into a streaming/state-store pipeline can deadlock the micro-batch.
    if (isWithinStreamingQuery) {
      logDebug("RDDScan offload skipped: within a streaming query (micro-batch/foreachBatch)")
      return false
    }
    true
  }

  /**
   * Whether the current thread is planning/executing a Structured Streaming query -- including the
   * `DataFrameWriter.foreachBatch` user callback, which Spark runs on the StreamExecution driver
   * thread. That thread sets the `sql.streaming.queryId` local property
   * (`StreamExecution.QUERY_ID_KEY`) for the whole lifetime of the query. We match on the literal
   * key rather than referencing the class so this stays agnostic to the per-Spark-version package
   * of `StreamExecution` across shims.
   */
  private def isWithinStreamingQuery: Boolean =
    SparkSession.getActiveSession
      .map(_.sparkContext)
      .flatMap(sc => Option(sc.getLocalProperty("sql.streaming.queryId")))
      .isDefined

  override def getRDDScanTransform(plan: RDDScanExec): RDDScanTransformer =
    VeloxRDDScanTransformer.replace(plan)

  override def genOneRowRelationExecTransformer(plan: SparkPlan): SparkPlan = {
    val transformer = OneRowRelationExecTransformer()
    transformer.copyTagsFrom(plan)
    transformer
  }

  override def genColumnarTailExec(limit: Int, child: SparkPlan): ColumnarCollectTailBaseExec =
    ColumnarCollectTailExec(limit, child)

  override def genColumnarToCarrierRow(plan: SparkPlan): SparkPlan = {
    VeloxColumnarToCarrierRowExec.enforce(plan)
  }

  override def isSupportEmptyRelationExec(plan: SparkPlan): Boolean = {
    if (!GlutenConfig.get.enableColumnarEmptyRelation) {
      logDebug(
        "EmptyRelationExec offload skipped: " +
          s"${GlutenConfig.COLUMNAR_EMPTY_RELATION_ENABLED.key}=false")
      return false
    }
    true
  }

  override def isSupportLocalTableScanExec(plan: LocalTableScanExec): Boolean = {
    // `rows` is @transient, so it becomes null after Java serialization (e.g. an AQE sub-plan
    // shipped across an RPC boundary). A null rows payload signals a deserialized plan that can
    // no longer be executed natively, so offload must be skipped to avoid a later NPE.
    if (plan.rows == null) {
      logDebug("LocalTableScan offload skipped: deserialized plan with null transient rows")
      return false
    }
    // A streaming source (Spark 4.0+ only) must keep vanilla execution.
    if (SparkShimLoader.getSparkShims.getLocalTableScanStream(plan).isDefined) {
      logDebug("LocalTableScan offload skipped: streaming source detected")
      return false
    }
    if (!GlutenConfig.get.enableColumnarLocalTableScan) {
      logDebug(
        "LocalTableScan offload skipped: " +
          s"${GlutenConfig.COLUMNAR_LOCAL_TABLE_SCAN_ENABLED.key}=false")
      return false
    }
    true
  }

  override def getEmptyRelationExecTransform(plan: SparkPlan): EmptyRelationExecTransformer =
    EmptyRelationExecTransformer(plan.output)

  override def getLocalTableScanTransform(plan: LocalTableScanExec): LocalTableScanTransformer =
    VeloxLocalTableScanTransformer.replace(plan)

  override def genTimestampAddTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: Expression): ExpressionTransformer = {
    val extract =
      SparkShimLoader.getSparkShims.extractExpressionTimestampAddUnit(original)
    if (extract.isEmpty) {
      throw new UnsupportedOperationException("Not support expression TimestampAdd.")
    }
    TimestampAddTransformer(substraitExprName, extract.get.head, left, right, original)
  }

  override def genTimestampDiffTransformer(
      substraitExprName: String,
      left: ExpressionTransformer,
      right: ExpressionTransformer,
      original: Expression): ExpressionTransformer = {
    val unit = original match {
      case timestampDiff: TimestampDiff => timestampDiff.unit
      case _ =>
        throw new UnsupportedOperationException("Not support expression TimestampDiff.")
    }
    TimestampDiffTransformer(substraitExprName, unit, left, right, original)
  }

  override def genToUnixTimestampTransformer(
      substraitExprName: String,
      timeExp: ExpressionTransformer,
      format: ExpressionTransformer,
      original: Expression): ExpressionTransformer = {
    ToUnixTimestampTransformer(substraitExprName, timeExp, format, original)
  }

  override def genMonthsBetweenTransformer(
      substraitExprName: String,
      date1: ExpressionTransformer,
      date2: ExpressionTransformer,
      roundOff: ExpressionTransformer,
      original: MonthsBetween): ExpressionTransformer = {
    MonthsBetweenTransformer(substraitExprName, date1, date2, roundOff, original)
  }

  override def getErrorMessage(raiseError: RaiseError): Expression = {
    SparkShimLoader.getSparkShims.getErrorMessage(raiseError) match {
      case Some(msg) => msg
      case None =>
        GlutenExceptionUtil.throwsNotFullySupported(
          ExpressionNames.RAISE_ERROR,
          RaiseErrorRestrictions.ONLY_SUPPORT_ERROR_MESSAGE)
    }
  }

  override def genWindowFunctionsNode(
      windowExpression: Seq[NamedExpression],
      windowExpressionNodes: JList[WindowFunctionNode],
      originalInputAttributes: Seq[Attribute],
      context: SubstraitContext): Unit = {
    windowExpression.foreach {
      windowExpr =>
        val aliasExpr = windowExpr.asInstanceOf[Alias]
        val columnName = s"${aliasExpr.name}_${aliasExpr.exprId.id}"
        val wExpression = aliasExpr.child.asInstanceOf[WindowExpression]
        wExpression.windowFunction match {
          case wf @ (RowNumber() | Rank(_) | DenseRank(_) | CumeDist() | PercentRank(_)) =>
            val aggWindowFunc = wf.asInstanceOf[AggregateWindowFunction]
            val frame = aggWindowFunc.frame.asInstanceOf[SpecifiedWindowFrame]
            val windowFunctionNode = ExpressionBuilder.makeWindowFunction(
              WindowFunctionsBuilder.create(context, aggWindowFunc).toInt,
              new JArrayList[ExpressionNode](),
              columnName,
              ConverterUtils.getTypeNode(aggWindowFunc.dataType, aggWindowFunc.nullable),
              frame.upper,
              frame.lower,
              frame.frameType.sql,
              originalInputAttributes.asJava
            )
            windowExpressionNodes.add(windowFunctionNode)
          case aggExpression: AggregateExpression =>
            val frame = wExpression.windowSpec.frameSpecification.asInstanceOf[SpecifiedWindowFrame]
            val originalAggFunc = aggExpression.aggregateFunction
            val aggregateFunc =
              try {
                AggregateFunctionsBuilder.getSubstraitFunctionName(originalAggFunc)
                originalAggFunc
              } catch {
                case e: GlutenNotSupportException =>
                  HiveUDAFInspector.getUDAFClassName(originalAggFunc) match {
                    case Some(udafClass) if UDFResolver.UDAFNames.contains(udafClass) =>
                      UDFResolver.getUdafExpression(udafClass)(originalAggFunc.children)
                    case _ => throw e
                  }
              }

            val childrenNodeList = VeloxIntermediateData
              .getRawInputs(aggregateFunc)
              .map(
                ExpressionConverter
                  .replaceWithExpressionTransformer(_, originalInputAttributes)
                  .doTransform(context))
              .asJava

            val functionId = VeloxAggregateFunctionsBuilder
              .create(context, aggregateFunc, aggExpression.mode)
              .toInt
            val windowFunctionNode = ExpressionBuilder.makeWindowFunction(
              functionId,
              childrenNodeList,
              columnName,
              ConverterUtils.getTypeNode(aggExpression.dataType, aggExpression.nullable),
              frame.upper,
              frame.lower,
              frame.frameType.sql,
              originalInputAttributes.asJava
            )
            windowExpressionNodes.add(windowFunctionNode)
          case wf @ (_: Lead | _: Lag) =>
            val offsetWf = wf.asInstanceOf[FrameLessOffsetWindowFunction]
            val frame = offsetWf.frame.asInstanceOf[SpecifiedWindowFrame]
            val childrenNodeList = new JArrayList[ExpressionNode]()
            childrenNodeList.add(
              ExpressionConverter
                .replaceWithExpressionTransformer(
                  offsetWf.input,
                  attributeSeq = originalInputAttributes)
                .doTransform(context))
            val offset = offsetWf.offset.eval(EmptyRow).asInstanceOf[Int]
            val offsetNode = ExpressionBuilder.makeLiteral(Math.abs(offset.toLong), LongType, false)
            childrenNodeList.add(offsetNode)
            if (offsetWf.default.dataType != NullType) {
              childrenNodeList.add(
                ExpressionConverter
                  .replaceWithExpressionTransformer(
                    offsetWf.default,
                    attributeSeq = originalInputAttributes)
                  .doTransform(context))
            }
            val windowFunctionNode = ExpressionBuilder.makeWindowFunction(
              WindowFunctionsBuilder.create(context, offsetWf).toInt,
              childrenNodeList,
              columnName,
              ConverterUtils.getTypeNode(offsetWf.dataType, offsetWf.nullable),
              frame.upper,
              frame.lower,
              frame.frameType.sql,
              offsetWf.ignoreNulls,
              originalInputAttributes.asJava
            )
            windowExpressionNodes.add(windowFunctionNode)
          case wf @ NthValue(input, offset: Literal, ignoreNulls: Boolean) =>
            val frame = wExpression.windowSpec.frameSpecification.asInstanceOf[SpecifiedWindowFrame]
            val childrenNodeList = new JArrayList[ExpressionNode]()
            childrenNodeList.add(
              ExpressionConverter
                .replaceWithExpressionTransformer(input, attributeSeq = originalInputAttributes)
                .doTransform(context))
            childrenNodeList.add(LiteralTransformer(offset).doTransform(context))
            val windowFunctionNode = ExpressionBuilder.makeWindowFunction(
              WindowFunctionsBuilder.create(context, wf).toInt,
              childrenNodeList,
              columnName,
              ConverterUtils.getTypeNode(wf.dataType, wf.nullable),
              frame.upper,
              frame.lower,
              frame.frameType.sql,
              ignoreNulls,
              originalInputAttributes.asJava
            )
            windowExpressionNodes.add(windowFunctionNode)
          case wf @ NTile(buckets: Expression) =>
            val frame = wExpression.windowSpec.frameSpecification.asInstanceOf[SpecifiedWindowFrame]
            val childrenNodeList = new JArrayList[ExpressionNode]()
            val literal = buckets.asInstanceOf[Literal]
            childrenNodeList.add(LiteralTransformer(literal).doTransform(context))
            val windowFunctionNode = ExpressionBuilder.makeWindowFunction(
              WindowFunctionsBuilder.create(context, wf).toInt,
              childrenNodeList,
              columnName,
              ConverterUtils.getTypeNode(wf.dataType, wf.nullable),
              frame.upper,
              frame.lower,
              frame.frameType.sql,
              originalInputAttributes.asJava
            )
            windowExpressionNodes.add(windowFunctionNode)
          case _ =>
            throw new GlutenNotSupportException(
              "unsupported window function type: " +
                wExpression.windowFunction)
        }
    }
  }
}

object VeloxSparkPlanExecApi {
  // A new VeloxSparkPlanExecApi is created per call to Backend.sparkPlanExecApi(), so state that
  // must be shared across calls lives here.
  private val warnedBroadcastBuildOncePerExecutorIgnored = new AtomicBoolean(false)
}
