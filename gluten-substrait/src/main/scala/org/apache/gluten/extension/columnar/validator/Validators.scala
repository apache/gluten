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
package org.apache.gluten.extension.columnar.validator

import org.apache.gluten.backendsapi.{BackendsApiManager, BackendSettingsApi}
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution._
import org.apache.gluten.expression.ExpressionUtils
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.extension.columnar.offload.OffloadSingleNode
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.analysis.PartitionSpec
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, BinaryComparison, BoundReference, CaseWhen, Cast, Coalesce, ConvertTimezone, DenseRank, Expression, GetStructField, Greatest, Hour, If, In, InSet, IsNotNull, IsNull, Lag, Lead, Least, Literal, MakeTimestamp, Minute, NthValue, PercentRank, RangeFrame, Rank, Second, SortOrder, SpecialFrameBoundary, SpecifiedWindowFrame, TimestampAdd, ToUnixTimestamp, UnixTimestamp, WindowExpression, WindowFrame, WindowSpecDefinition}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, First, Last, Max, Min}
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.aggregate.{HashAggregateExec, ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.datasources.WriteFilesExec
import org.apache.spark.sql.execution.datasources.v2.{AppendDataExec, BatchScanExec, OverwriteByExpressionExec, OverwritePartitionsDynamicExec, ReplaceDataExec, WriteToDataSourceV2Exec}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins._
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.hive.HiveTableScanExecTransformer
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StringType, StructType, TimestampNTZType, UserDefinedType}

import scala.util.control.NonFatal

object Validators {
  implicit class ValidatorBuilderImplicits(builder: Validator.Builder) {
    private val conf = GlutenConfig.get
    private val settings = BackendsApiManager.getSettings

    // Get VeloxConfig if available
    private val veloxConf: Option[Any] = {
      try {
        // scalastyle:off classforname
        val veloxConfigClass = Class.forName("org.apache.gluten.config.VeloxConfig")
        // scalastyle:on classforname
        val getMethod = veloxConfigClass.getMethod("get")
        Some(getMethod.invoke(null))
      } catch {
        case _: Exception => None
      }
    }

    /** Fails validation if a plan node was already tagged with TRANSFORM_UNSUPPORTED. */
    def fallbackByHint(): Validator.Builder = {
      builder.add(FallbackByHint)
    }

    /**
     * Fails validation if a plan node includes an expression that is considered too complex to
     * executed by native library. By default, we use a threshold option in config to make the
     * decision.
     */
    def fallbackComplexExpressions(): Validator.Builder = {
      builder.add(new FallbackComplexExpressions(conf.fallbackExpressionsThreshold))
    }

    /** Fails validation on non-scan plan nodes if Gluten is running as scan-only mode. */
    def fallbackIfScanOnly(): Validator.Builder = {
      builder.add(new FallbackIfScanOnly(conf.enableScanOnly))
    }

    /**
     * Fails validation if native-execution of a plan node is not supported by current backend
     * implementation by checking the active BackendSettings.
     */
    def fallbackByBackendSettings(): Validator.Builder = {
      builder.add(new FallbackByBackendSettings(settings))
    }

    /**
     * Fails validation if native-execution of a plan node is disabled by Gluten/Spark
     * configuration.
     */
    def fallbackByUserOptions(): Validator.Builder = {
      builder.add(new FallbackByUserOptions(conf))
    }

    def fallbackByTestInjects(): Validator.Builder = {
      builder.add(new FallbackByTestInjects())
    }

    /**
     * Fails validation for unsupported TimestampNTZType schemas, and for NTZ expressions on
     * backends without TimestampNTZ support.
     */
    def fallbackByTimestampNTZ(): Validator.Builder = {
      builder.add(new FallbackByTimestampNTZ(veloxConf, settings.supportTimestampNtz))
    }

    /**
     * Fails validation on non-scan plan nodes if Gluten is running as scan-only mode. Also, passes
     * validation on filter for the exception that filter + scan is detected. Because filters can be
     * pushed into scan then the filter conditions will be processed only in scan.
     */
    def fallbackIfScanOnlyWithFilterPushed(scanOnly: Boolean): Validator.Builder = {
      builder.add(new FallbackIfScanOnlyWithFilterPushed(scanOnly))
    }

    /**
     * Attempts to offload the input query plan node and check native validation result. Fails when
     * native validation failed.
     */
    def fallbackByNativeValidation(rules: Seq[OffloadSingleNode]): Validator.Builder = {
      builder.add(new FallbackByNativeValidation(rules))
    }
  }

  private object FallbackByHint extends Validator {
    override def validate(plan: SparkPlan): Validator.OutCome = {
      if (FallbackTags.nonEmpty(plan)) {
        val tag = FallbackTags.get(plan)
        return fail(tag.reason())
      }
      pass()
    }
  }

  private[gluten] object FallbackByCollation extends Validator {
    private def hasUnsupportedCollation(dataType: DataType): Boolean = dataType match {
      case string: StringType => !SparkShimLoader.getSparkShims.isBinaryCollationString(string)
      case ArrayType(elementType, _) => hasUnsupportedCollation(elementType)
      case MapType(keyType, valueType, _) =>
        hasUnsupportedCollation(keyType) || hasUnsupportedCollation(valueType)
      case struct: StructType => struct.fields.exists(f => hasUnsupportedCollation(f.dataType))
      case udt: UserDefinedType[_] => hasUnsupportedCollation(udt.sqlType)
      case _ => false
    }

    override def validate(plan: SparkPlan): Validator.OutCome = {
      val attributes = plan.output ++ plan.children.flatMap(_.output)
      if (attributes.exists(a => hasUnsupportedCollation(a.dataType))) {
        return fail(s"${plan.nodeName} has non-binary collation in input/output schema")
      }
      pass()
    }
  }

  private class FallbackComplexExpressions(threshold: Int) extends Validator {
    override def validate(plan: SparkPlan): Validator.OutCome = {
      if (ExpressionUtils.hasComplexExpressions(plan, threshold)) {
        return fail(
          s"Disabled because at least one present expression exceeded depth threshold: " +
            s"${plan.nodeName}")
      }
      pass()
    }
  }

  private class FallbackIfScanOnly(scanOnly: Boolean) extends Validator {
    override def validate(plan: SparkPlan): Validator.OutCome = plan match {
      case _: BatchScanExec => pass()
      case _: FileSourceScanExec => pass()
      case p if HiveTableScanExecTransformer.isHiveTableScan(p) => pass()
      case p if scanOnly => fail(p)
      case _ => pass()
    }
  }

  private class FallbackByBackendSettings(settings: BackendSettingsApi) extends Validator {
    override def validate(plan: SparkPlan): Validator.OutCome = plan match {
      case p: ShuffleExchangeExec if !settings.supportColumnarShuffleExec() => fail(p)
      case p: SortMergeJoinExec if !settings.supportSortMergeJoinExec() => fail(p)
      case p: WriteFilesExec if !settings.enableNativeWriteFiles() =>
        fail(p)
      case p: CartesianProductExec if !settings.supportCartesianProductExec() => fail(p)
      case p: TakeOrderedAndProjectExec if !settings.supportColumnarShuffleExec() => fail(p)
      case p: AppendDataExec if !settings.supportAppendDataExec() => fail(p)
      case p: ReplaceDataExec if !settings.supportReplaceDataExec() => fail(p)
      case p: OverwriteByExpressionExec if !settings.supportOverwriteByExpression() => fail(p)
      case p: OverwritePartitionsDynamicExec if !settings.supportOverwritePartitionsDynamic() =>
        fail(p)
      case p: WriteToDataSourceV2Exec if !settings.supportWriteToDataSourceV2() => fail(p)
      case _ => pass()
    }
  }

  private class FallbackByUserOptions(glutenConf: GlutenConfig) extends Validator {
    override def validate(plan: SparkPlan): Validator.OutCome = plan match {
      case p: SortExec if !glutenConf.enableColumnarSort => fail(p)
      case p: WindowExec if !glutenConf.enableColumnarWindow => fail(p)
      case p: SortMergeJoinExec if !glutenConf.enableColumnarSortMergeJoin => fail(p)
      case p: BatchScanExec if !glutenConf.enableColumnarBatchScan => fail(p)
      case p: FileSourceScanExec if !glutenConf.enableColumnarFileScan => fail(p)
      case p: ProjectExec if !glutenConf.enableColumnarProject => fail(p)
      case p: FilterExec if !glutenConf.enableColumnarFilter => fail(p)
      case p: UnionExec if !glutenConf.enableColumnarUnion => fail(p)
      case p: ExpandExec if !glutenConf.enableColumnarExpand => fail(p)
      case p: SortAggregateExec if !glutenConf.forceToUseHashAgg => fail(p)
      case p: ShuffledHashJoinExec if !glutenConf.enableColumnarShuffledHashJoin => fail(p)
      case p: ShuffleExchangeExec if !glutenConf.enableColumnarShuffle => fail(p)
      case p: BroadcastExchangeExec if !glutenConf.enableColumnarBroadcastExchange => fail(p)
      case p: AppendDataExec if !glutenConf.enableAppendData => fail(p)
      case p: ReplaceDataExec if !glutenConf.enableReplaceData => fail(p)
      case p: OverwriteByExpressionExec if !glutenConf.enableOverwriteByExpression => fail(p)
      case p: OverwritePartitionsDynamicExec if !glutenConf.enableOverwritePartitionsDynamic =>
        fail(p)
      case p: WriteToDataSourceV2Exec if !glutenConf.enableColumnarWriteToDataSourceV2 => fail(p)
      case p @ (_: LocalLimitExec | _: GlobalLimitExec) if !glutenConf.enableColumnarLimit =>
        fail(p)
      case p: GenerateExec if !glutenConf.enableColumnarGenerate => fail(p)
      case p: CoalesceExec if !glutenConf.enableColumnarCoalesce => fail(p)
      case p: CartesianProductExec if !glutenConf.enableColumnarCartesianProduct => fail(p)
      case p: TakeOrderedAndProjectExec
          if !(glutenConf.enableTakeOrderedAndProject && glutenConf.enableColumnarSort &&
            glutenConf.enableColumnarShuffle && glutenConf.enableColumnarProject) =>
        fail(p)
      case p: BroadcastHashJoinExec if !glutenConf.enableColumnarBroadcastJoin =>
        fail(p)
      case p: BroadcastNestedLoopJoinExec
          if !(glutenConf.enableColumnarBroadcastJoin &&
            glutenConf.enableColumnarBroadcastNestedLoopJoin) =>
        fail(p)
      case p @ (_: HashAggregateExec | _: SortAggregateExec | _: ObjectHashAggregateExec)
          if !glutenConf.enableColumnarHashAgg =>
        fail(p)
      case p
          if SparkShimLoader.getSparkShims.isWindowGroupLimitExec(
            plan) && !glutenConf.enableColumnarWindowGroupLimit =>
        fail(p)
      case p
          if HiveTableScanExecTransformer.isHiveTableScan(
            p) && !glutenConf.enableColumnarHiveTableScan =>
        fail(p)
      case p: SampleExec
          if !(glutenConf.enableColumnarSample && BackendsApiManager.getSettings
            .supportSampleExec()) =>
        fail(p)
      case p: RangeExec if !glutenConf.enableColumnarRange => fail(p)
      case p: CollectLimitExec if !glutenConf.enableColumnarCollectLimit => fail(p)
      case p: CollectTailExec if !glutenConf.enableColumnarCollectTail => fail(p)
      case _ => pass()
    }
  }

  private class FallbackByTestInjects() extends Validator {
    override def validate(plan: SparkPlan): Validator.OutCome = {
      if (FallbackInjects.shouldFallback(plan)) {
        return fail(plan)
      }
      pass()
    }
  }

  private[validator] class FallbackByTimestampNTZ(
      veloxConf: Option[Any],
      backendSupportsTimestampNtz: Boolean)
    extends Validator {
    // Check if TimestampNTZ validation is enabled via VeloxConfig
    // Default to true (enabled) if VeloxConfig is not available or method call fails
    private val enableValidation: Boolean = veloxConf
      .flatMap {
        config =>
          try {
            val enableMethod = config.getClass.getMethod("enableTimestampNtzValidation")
            Some(enableMethod.invoke(config).asInstanceOf[Boolean])
          } catch {
            case _: Exception => None
          }
      }
      .getOrElse(true)

    override def validate(plan: SparkPlan): Validator.OutCome = {
      def containsNTZ(dataType: DataType): Boolean = dataType match {
        case TimestampNTZType => true
        case st: StructType => st.exists(f => containsNTZ(f.dataType))
        case at: ArrayType => containsNTZ(at.elementType)
        case mt: MapType => containsNTZ(mt.keyType) || containsNTZ(mt.valueType)
        case _ => false
      }
      def isNTZ(dataType: DataType): Boolean = dataType == TimestampNTZType
      def isDirectNtzProjection(expression: Expression): Boolean = expression match {
        case alias: Alias => isDirectNtzProjection(alias.child)
        case attribute: Attribute => containsNTZ(attribute.dataType)
        case field: GetStructField => containsNTZ(field.dataType)
        case _ => false
      }
      val hasNTZ = plan.output.exists(a => containsNTZ(a.dataType)) ||
        plan.children.exists(_.output.exists(a => containsNTZ(a.dataType)))
      if (!hasNTZ) {
        if (
          !backendSupportsTimestampNtz &&
          plan.expressions.exists(_.exists {
            // These metadata nodes have no dataType; exists still visits their children.
            case _: WindowSpecDefinition | _: WindowFrame | _: PartitionSpec => false
            case expr => containsNTZ(expr.dataType)
          })
        ) {
          return fail(s"${plan.nodeName} has TimestampNTZType in expressions")
        }
        return pass()
      }

      if (!enableValidation && backendSupportsTimestampNtz) {
        // Validation is disabled, allow supported operators.
        val isScan = plan match {
          case _: BatchScanExec => true
          case _: FileSourceScanExec => true
          case p if HiveTableScanExecTransformer.isHiveTableScan(p) => true
          case _ => false
        }
        val isSupportedNtz = plan match {
          case _: HashAggregateExec | _: ObjectHashAggregateExec | _: SortAggregateExec => true
          case _: ShuffleExchangeExec => true
          case p: ProjectExec =>
            p.projectList.forall {
              expr =>
                (!containsNTZ(expr.dataType) &&
                  !expr.references.exists(a => containsNTZ(a.dataType))) ||
                isDirectNtzProjection(expr) ||
                expr.exists {
                  case Hour(child, _) => containsNTZ(child.dataType)
                  case Minute(child, _) => containsNTZ(child.dataType)
                  case Second(child, _) => containsNTZ(child.dataType)
                  case TimestampAdd(_, _, child, _) => containsNTZ(child.dataType)
                  case ConvertTimezone(_, _, child) => containsNTZ(child.dataType)
                  case u: UnixTimestamp => containsNTZ(u.timeExp.dataType)
                  case t: ToUnixTimestamp => containsNTZ(t.timeExp.dataType)
                  case m: MakeTimestamp if isNTZ(m.dataType) => true
                  case c: Cast if isNTZ(c.dataType) || isNTZ(c.child.dataType) => true
                  case IsNull(child) => containsNTZ(child.dataType)
                  case IsNotNull(child) => containsNTZ(child.dataType)
                  case _ => false
                }
            }
          case p if isNtzPassThroughOperator(p) =>
            p.expressions.forall(isSupportedNtzExpression) && !hasNtzRangeFrameOffset(p)
          case _ => false
        }
        if (isScan || isSupportedNtz) {
          return pass()
        }
      }
      fail(s"${plan.nodeName} has TimestampNTZType in input/output schema")
    }

    /**
     * Operators that move, sort, join or filter TimestampNTZ values without NTZ-specific semantics.
     * They are allowed when every expression touching NTZ passes [[isSupportedNtzExpression]].
     * Native validation still checks the functions and signatures they use, e.g. comparisons
     * between NTZ values.
     */
    private def isNtzPassThroughOperator(plan: SparkPlan): Boolean = plan match {
      case _: SortExec | _: FilterExec | _: TakeOrderedAndProjectExec => true
      case _: SortMergeJoinExec | _: ShuffledHashJoinExec | _: BroadcastHashJoinExec => true
      case _: BroadcastNestedLoopJoinExec | _: CartesianProductExec => true
      case _: BroadcastExchangeExec | _: ExpandExec | _: UnionExec | _: CoalesceExec => true
      case _: GlobalLimitExec | _: LocalLimitExec | _: CollectLimitExec => true
      case _: WindowExec => true
      case p => SparkShimLoader.getSparkShims.isWindowGroupLimitExec(p)
    }

    private def containsNtzType(dataType: DataType): Boolean = dataType match {
      case TimestampNTZType => true
      case st: StructType => st.exists(f => containsNtzType(f.dataType))
      case at: ArrayType => containsNtzType(at.elementType)
      case mt: MapType => containsNtzType(mt.keyType) || containsNtzType(mt.valueType)
      case _ => false
    }

    private def hasNtzType(expression: Expression): Boolean = expression match {
      // These metadata nodes have no data type.
      case _: WindowSpecDefinition | _: WindowFrame | _: PartitionSpec => false
      case e =>
        try {
          containsNtzType(e.dataType)
        } catch {
          case NonFatal(_) => false
        }
    }

    /**
     * Returns true if every node of `expression` that produces or consumes TimestampNTZ is one that
     * only references, compares or conditionally passes NTZ values, or is an NTZ function already
     * supported natively.
     */
    private def isSupportedNtzExpression(expression: Expression): Boolean =
      expression.find {
        node => (hasNtzType(node) || node.children.exists(hasNtzType)) && !isSupportedNtzNode(node)
      }.isEmpty

    private def isSupportedNtzNode(expression: Expression): Boolean = expression match {
      case _: Attribute | _: BoundReference | _: Alias | _: Literal | _: GetStructField => true
      case _: SortOrder | _: IsNull | _: IsNotNull | _: BinaryComparison => true
      case _: In | _: InSet | _: Greatest | _: Least => true
      case _: If | _: CaseWhen | _: Coalesce => true
      case _: Cast | _: Hour | _: Minute | _: Second | _: TimestampAdd | _: ConvertTimezone => true
      case _: MakeTimestamp => true
      case _: AggregateExpression | _: Min | _: Max | _: First | _: Last | _: Count => true
      case _: WindowExpression | _: WindowSpecDefinition | _: SpecifiedWindowFrame => true
      case _: Lag | _: Lead | _: NthValue => true
      // Their children are the window order keys, which they only compare.
      case _: Rank | _: DenseRank | _: PercentRank => true
      case _ => false
    }

    /** RANGE frames with value offsets over an NTZ order key are not offloaded. */
    private def hasNtzRangeFrameOffset(plan: SparkPlan): Boolean =
      plan.expressions.exists(_.exists {
        case WindowSpecDefinition(_, orderSpec, SpecifiedWindowFrame(RangeFrame, lower, upper)) =>
          !(lower.isInstanceOf[SpecialFrameBoundary] && upper.isInstanceOf[SpecialFrameBoundary]) &&
          orderSpec.exists(order => hasNtzType(order.child))
        case _ => false
      })
  }

  private class FallbackIfScanOnlyWithFilterPushed(scanOnly: Boolean) extends Validator {
    override def validate(plan: SparkPlan): Validator.OutCome = {
      if (!scanOnly) {
        return pass()
      }
      // Scan-only mode
      plan match {
        case _: BatchScanExec => pass()
        case _: FileSourceScanExec => pass()
        case p if HiveTableScanExecTransformer.isHiveTableScan(p) => pass()
        case filter: FilterExec =>
          val childIsScan = filter.child.isInstanceOf[FileSourceScanExec] ||
            filter.child.isInstanceOf[BatchScanExec] || filter.child
              .isInstanceOf[BasicScanExecTransformer]
          if (childIsScan) {
            pass()
          } else {
            fail(filter)
          }
        case other => fail(other)
      }
    }
  }

  private class FallbackByNativeValidation(offloadRules: Seq[OffloadSingleNode])
    extends Validator
    with Logging {
    override def validate(plan: SparkPlan): Validator.OutCome = {
      val offloadedNode = offloadAttempt.apply(plan)
      val out = offloadedNode match {
        case v: ValidatablePlan =>
          v.doValidate().toValidatorOutcome()
        case other =>
          // Currently we assume a plan to be offload-able by default.
          pass()
      }
      out
    }

    private val offloadAttempt: SparkPlan => SparkPlan = {
      node =>
        offloadRules.foldLeft(node) {
          case (node, rule) =>
            rule.offload(node)
        }
    }
  }

  /**
   * A standard validator for legacy planner that does native validation.
   *
   * The native validation is ordered in the latest validator, namely the one created by
   * #fallbackByNativeValidation. The validator accepts offload rules for doing offload attempts,
   * then call native validation code on the offloaded plan.
   *
   * Once the native validation fails, the validator then gives negative outcome.
   */
  def newValidator(conf: GlutenConfig, offloads: Seq[OffloadSingleNode]): Validator = {
    val nativeValidator = Validator.builder().fallbackByNativeValidation(offloads).build()
    newValidator(conf).andThen(nativeValidator)
  }

  /**
   * A validator that doesn't involve native validation.
   *
   * This could also be used in legacy planner for doing trivial offload without the help of rewrite
   * rules.
   */
  def newValidator(conf: GlutenConfig): Validator = {
    Validator
      .builder()
      .fallbackByHint()
      .add(FallbackByCollation)
      .fallbackIfScanOnlyWithFilterPushed(conf.enableScanOnly)
      .fallbackComplexExpressions()
      .fallbackByBackendSettings()
      .fallbackByUserOptions()
      .fallbackByTimestampNTZ()
      .fallbackByTestInjects()
      .build()
  }
}
