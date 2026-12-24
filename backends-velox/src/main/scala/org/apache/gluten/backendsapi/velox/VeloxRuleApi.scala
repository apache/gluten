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

import org.apache.gluten.backendsapi.{BackendsApiManager, RuleApi}
import org.apache.gluten.config.{GlutenConfig, VeloxConfig}
import org.apache.gluten.extension._
import org.apache.gluten.extension.columnar._
import org.apache.gluten.extension.columnar.MiscColumnarRules.{PreventBatchTypeMismatchInTableCache, RemoveGlutenTableCacheColumnarToRow, RemoveTopmostColumnarToRow, RewriteSubqueryBroadcast}
import org.apache.gluten.extension.columnar.V2WritePostRule
import org.apache.gluten.extension.columnar.heuristic.{ExpandFallbackPolicy, HeuristicTransform}
import org.apache.gluten.extension.columnar.offload.{OffloadExchange, OffloadJoin, OffloadOthers}
import org.apache.gluten.extension.columnar.rewrite._
import org.apache.gluten.extension.columnar.transition.{InsertTransitions, RemoveTransitions}
import org.apache.gluten.extension.columnar.validator.{Validator, Validators}
import org.apache.gluten.extension.injector.{Injector, SparkInjector}
import org.apache.gluten.extension.injector.GlutenInjector.LegacyInjector
import org.apache.gluten.extension.joinagg.{ImplementJoinAggregate, PushAggregateThroughJoinBatch}
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.datasources.noop.GlutenNoopWriterRule
import org.apache.spark.sql.expression.UDFResolver

class VeloxRuleApi extends RuleApi {
  import VeloxRuleApi._

  override def injectRules(injector: Injector): Unit = {
    injectSpark(injector.spark)
    injectLegacy(injector.gluten.legacy)
  }
}

object VeloxRuleApi {
  private val offloads =
    Seq(OffloadOthers(), OffloadExchange(), OffloadJoin()).map(_.toStrcitRule())
  private val validatorBuilder: GlutenConfig => Validator = conf =>
    Validators.newValidator(conf, offloads)
  private val rewrites =
    Seq(
      RewriteMultiChildrenCount,
      RewriteJoin,
      PullOutPreProject,
      PullOutPostProject,
      ProjectColumnPruning)
  private val transformBuilder: GlutenConfig => Rule[SparkPlan] = conf =>
    HeuristicTransform.WithRewrites(validatorBuilder(conf), rewrites, offloads)

  // The pre-transform rules that tag fallbacks, followed by the transform.
  private[gluten] def offloadDryRun(session: SparkSession): SparkPlan => SparkPlan = plan =>
    Seq(
      FallbackOnANSIMode(session),
      FallbackMultiCodegens(session),
      transformBuilder(GlutenConfig.get)).foldLeft(plan)((p, rule) => rule(p))

  /**
   * Registers Spark rules or extensions, except for Gluten's columnar rules that are supposed to be
   * injected through [[injectLegacy]].
   */
  private def injectSpark(injector: SparkInjector): Unit = {
    // Inject the regular Spark rules directly.
    injector.injectOptimizerRule(CollectRewriteRule.apply)
    injector.injectOptimizerRule(HLLRewriteRule.apply)
    injector.injectOptimizerRule(CollapseGetJsonObjectExpressionRule.apply)
    injector.injectOptimizerRule(RewriteCastFromArray.apply)
    injector.injectOptimizerRule(RewriteUnboundedWindow.apply)
    injector.injectOptimizerRule(PushAggregateThroughJoinBatch.apply)
    injector.injectPlannerStrategy(ImplementJoinAggregate.apply)

    if (!BackendsApiManager.getSettings.enableJoinKeysRewrite()) {
      injector.injectPlannerStrategy(_ => org.apache.gluten.extension.GlutenJoinKeysCapture())
    }

    if (BackendsApiManager.getSettings.supportAppendDataExec()) {
      injector.injectPlannerStrategy(SparkShimLoader.getSparkShims.getRewriteCreateTableAsSelect(_))
    }

    if (VeloxConfig.nativeUDFBypassRegistration) {
      UDFResolver.getFunctionDescriptions.foreach(injector.injectFunction)
    }
  }

  /**
   * Registers Gluten's columnar rules. These rules will be executed by default in Gluten for
   * columnar query planning.
   */
  private def injectLegacy(injector: LegacyInjector): Unit = {
    // Registered at injectPre rather than injectPreTransform so the rewrite is baked into the
    // plan that ExpandFallbackPolicy reverts to when it promotes a stage fallback to a
    // whole-stage fallback (GLUTEN-12013). A rewrite applied at injectPreTransform is stripped
    // by that reversion, which can leave a vanilla-reverted stage producing Spark-format bloom
    // filter bytes while another stage still consumes them as Velox-format, crashing with
    // "Unsupported BloomFilter version".
    injector.injectPre(
      c =>
        BloomFilterMightContainJointRewriteRule.apply(
          c.session,
          c.caller.isBloomFilterStatFunction()))

    // Legacy: Pre-transform rules.
    injector.injectPreTransform(_ => RemoveTransitions)
    injector.injectPreTransform(_ => VeloxBroadcastNestedLoopJoinRewriteRule())
    injector.injectPreTransform(_ => PushDownInputFileExpression.PreOffload)
    injector.injectPreTransform(c => FallbackOnANSIMode.apply(c.session))
    injector.injectPreTransform(c => FallbackMultiCodegens.apply(c.session))
    injector.injectPreTransform(c => MergeTwoPhasesHashBaseAggregate(c.session))
    injector.injectPreTransform(
      c => RewriteTypedAggregatorStages(offloadDryRun(c.session), c.caller.isAqe()))
    injector.injectPreTransform(_ => RewriteSubqueryBroadcast())
    injector.injectPreTransform(_ => EliminateRedundantGetTimestamp)

    // Legacy: The legacy transform rule.
    injector.injectTransform(c => transformBuilder(new GlutenConfig(c.sqlConf)))

    // Legacy: Post-transform rules.
    injector.injectPostTransform(c => AppendBatchResizeForShuffleInputAndOutput(c.caller.isAqe()))
    injector.injectPostTransform(_ => UnionTransformerRule())
    injector.injectPostTransform(_ => PartialFallbackRules())
    injector.injectPostTransform(_ => RemoveNativeWriteFilesSortAndProject())
    injector.injectPostTransform(_ => PushDownFilterToScan)
    injector.injectPostTransform(_ => ScanMapKeyPruning)
    injector.injectPostTransform(_ => PushDownInputFileExpression.PostOffload)
    injector.injectPostTransform(_ => V2WritePostRule())
    // EliminateLocalSort removes two kinds of local sorts:
    // 1. A sort its parent doesn't need, such as the sort under an aggregate. This must run
    //    before EnsureLocalSortRequirements. A streaming aggregate reports its input order, so
    //    Ensure adds no sort for a sort merge join above it. If Eliminate then removed the
    //    aggregate's input sort, the aggregate would stop streaming and the join would read
    //    unsorted input.
    // 2. A sort made redundant by a newer local sort above it. Ensure can add that newer sort,
    //    such as for a window with a date type range frame, so this needs a pass after Ensure.
    injector.injectPostTransform(_ => EliminateLocalSort)
    injector.injectPostTransform(_ => EnsureLocalSortRequirements)
    injector.injectPostTransform(_ => EliminateLocalSort)
    injector.injectPostTransform(_ => CollapseProjectExecTransformer)
    injector.injectPostTransform(c => FlushableHashAggregateRule.apply(c.session))
    injector.injectPostTransform(_ => CollectLimitTransformerRule())
    injector.injectPostTransform(_ => CollectTailTransformerRule())
    injector.injectPostTransform(c => InsertTransitions.create(c.outputsColumnar, VeloxBatchType))

    // Gluten columnar: Fallback policies.
    injector.injectFallbackPolicy(c => p => ExpandFallbackPolicy(c.caller.isAqe(), p))

    // Gluten columnar: Post rules.
    injector.injectPost(c => RemoveTopmostColumnarToRow(c.session, c.caller.isAqe()))
    injector.injectPost(c => ColumnarCollapseTransformStages(new GlutenConfig(c.sqlConf)))
    injector.injectPost(_ => GenerateTransformStageId())
    injector.injectPost(c => CudfNodeValidationRule(new GlutenConfig(c.sqlConf)))

    injector.injectPost(c => GlutenNoopWriterRule(c.session))

    // Gluten columnar: Final rules.
    injector.injectFinal(c => RemoveGlutenTableCacheColumnarToRow(c.session))
    injector.injectFinal(
      c => PreventBatchTypeMismatchInTableCache(c.caller.isCache(), Set(VeloxBatchType)))
    injector.injectFinal(
      c => AdjustStageExecutionMode(new GlutenConfig(c.sqlConf), c.session, c.caller.isAqe()))
    injector.injectFinal(
      c => GlutenAutoAdjustStageResourceProfile(new GlutenConfig(c.sqlConf), c.session))
    injector.injectFinal(c => GlutenFallbackReporter(new GlutenConfig(c.sqlConf), c.session))
    injector.injectFinal(_ => RemoveFallbackTagRule())
  }
}
