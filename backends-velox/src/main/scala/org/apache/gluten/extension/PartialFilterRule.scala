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
package org.apache.gluten.extension

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ColumnarPartialProjectExec, ProjectExecTransformer, ValidationResult, WholeStageTransformer}
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.utils.PlanUtil

import org.apache.spark.sql.catalyst.expressions.{And, PredicateHelper}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{FilterExec, SparkPlan}

/**
 * Offloads a deterministic filter whose condition contains UDFs or blacklisted expressions:
 * {{{
 *   ProjectExecTransformer(filter.output)
 *   +- FilterExecTransformer(conjuncts with UDFs or unsupported built-ins, rewritten)
 *      +- ColumnarPartialProjectExec(non-offload-able subexpressions)
 *         +- FilterExecTransformer(natively supported conjuncts)
 *            +- child
 * }}}
 *
 * Only filters containing at least one UDF or blacklisted expression are candidates. Natively
 * supported conjuncts run first so the partial project only sees rows that pass them, as in vanilla
 * Spark. If a candidate filter also has non-UDF conjuncts that fail native validation, those
 * conjuncts are routed to the partial project as well.
 */
case class PartialFilterRule() extends Rule[SparkPlan] with PredicateHelper {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (!GlutenConfig.get.enableColumnarPartialFilter) {
      return plan
    }

    // Wrap a WholeStageTransformer to check if the top node supports partial fallback.
    // It will be removed afterward.
    val wrapped = WholeStageTransformer(plan)(-1)

    wrapped
      .transformUp {
        case parent: SparkPlan
            if parent.children.exists(_.isInstanceOf[FilterExec]) &&
              (PlanUtil.isGlutenColumnarOp(parent) || PartialFallback.supportPartialFallback(
                parent)) =>
          parent.mapChildren {
            case f: FilterExec
                if PlanUtil.isGlutenColumnarOp(f.child) && PartialFilterRule.isCandidate(f) =>
              tryAddColumnarPartialProjectExec(f)
            case other => other
          }
      }
      .children
      .head
  }

  private def tryAddColumnarPartialProjectExec(filter: FilterExec): SparkPlan = {
    val api = BackendsApiManager.getSparkPlanExecApiInstance
    val conditions = splitConjunctivePredicates(filter.condition)
    val nativeIndices = conditions.indices.filterNot(
      i => ColumnarPartialProjectExec.containsUDFOrBlacklistExpression(conditions(i)))

    def reject(step: String, result: ValidationResult): SparkPlan = {
      val reason = result.reason().trim.stripPrefix("- ")
      FallbackTags.add(filter, s"Partial filter rejected ($step): $reason")
      filter
    }

    def nativeFilter(indices: Seq[Int]) =
      api.genFilterExecTransformer(indices.map(conditions).reduce(And), filter.child)

    val (preFilter, preFilterIndices) = if (nativeIndices.isEmpty) {
      (filter.child, Seq.empty[Int])
    } else {
      val transformer = nativeFilter(nativeIndices)
      if (transformer.doValidate().ok()) {
        (transformer, nativeIndices)
      } else {
        val validIndices =
          if (nativeIndices.size == 1) Seq.empty[Int]
          else nativeIndices.filter(i => nativeFilter(Seq(i)).doValidate().ok())
        if (validIndices.isEmpty) {
          (filter.child, Seq.empty[Int])
        } else {
          val validTransformer = nativeFilter(validIndices)
          val result = validTransformer.doValidate()
          if (!result.ok()) {
            return reject("native conditions", result)
          }
          (validTransformer, validIndices)
        }
      }
    }

    // Keep the remaining conjuncts in their original order and evaluate them as one AND, so
    // ColumnarPartialProjectExec short-circuits them on the JVM like vanilla Spark does.
    val partialConditions = conditions.indices.filterNot(preFilterIndices.contains).map(conditions)

    ColumnarPartialProjectExec
      .createForExpressions(Seq(partialConditions.reduce(And)), preFilter) match {
      case Right((rewrittenConditions, partialProject)) =>
        val postFilter = api.genFilterExecTransformer(rewrittenConditions.head, partialProject)
        val postFilterResult = postFilter.doValidate()
        if (!postFilterResult.ok()) {
          return reject("rewritten conditions", postFilterResult)
        }
        val project = ProjectExecTransformer(filter.output, postFilter)
        val projectResult = project.doValidate()
        if (!projectResult.ok()) {
          return reject("output project", projectResult)
        }
        filter.logicalLink.foreach(project.setLogicalLink)
        project
      case Left(result) => reject("partial project", result)
    }
  }
}

object PartialFilterRule {
  // Skip non-deterministic conditions: moving native non-deterministic conjuncts (e.g. rand())
  // ahead of UDF conjuncts would evaluate them on rows Spark short-circuits, and
  // ColumnarPartialProjectExec rejects non-deterministic expressions as well.
  def isCandidate(filter: FilterExec): Boolean =
    filter.condition.deterministic &&
      ColumnarPartialProjectExec.containsUDFOrBlacklistExpression(filter.condition)
}
