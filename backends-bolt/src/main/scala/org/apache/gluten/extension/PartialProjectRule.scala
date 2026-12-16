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

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ColumnarPartialProjectExec, FilterExecTransformer, ProjectExecTransformer, WholeStageTransformer}
import org.apache.gluten.utils.PlanUtil

import org.apache.spark.sql.catalyst.expressions.{Alias, And, PredicateHelper}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{FilterExec, ProjectExec, SparkPlan}

case class PartialProjectRule() extends Rule[SparkPlan] with PredicateHelper {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (!GlutenConfig.get.enableColumnarPartialProject) {
      return plan
    }

    // Wrap a WholeStageTransformer to check if the top node supports partial fallback.
    // It will be removed afterward.
    val wrapped = WholeStageTransformer(plan)(-1)

    wrapped
      .transformUp {
        case parent: SparkPlan
            if parent.children.exists {
              case _: ProjectExec | _: FilterExec => true
              case _ => false
            } &&
              (PlanUtil.isGlutenColumnarOp(parent) || PartialFallback.supportPartialFallback(
                parent)) =>
          parent.mapChildren {
            case p: ProjectExec if PlanUtil.isGlutenColumnarOp(p.child) =>
              tryAddColumnarPartialProjectExec(p)
            case f: FilterExec
                if GlutenConfig.get.enableColumnarPartialFilter &&
                  PlanUtil.isGlutenColumnarOp(f.child) && f.condition.deterministic =>
              tryPartialFilter(f)
            case other => other
          }
      }
      .children
      .head
  }

  private def tryPartialFilter(filter: FilterExec): SparkPlan = {
    // Run leading native predicates first. Keep the rest together so Spark can
    // short-circuit UDFs and blacklisted expressions in their original order.
    val (native, remaining) = splitConjunctivePredicates(filter.condition)
      .span(e => !ColumnarPartialProjectExec.containsUDFOrBlacklistExpression(e))
    if (remaining.isEmpty) {
      return filter
    }

    val input = if (native.isEmpty) {
      filter.child
    } else {
      val preFilter = FilterExecTransformer(native.reduceLeft(And), filter.child)
      if (!preFilter.doValidate().ok()) {
        return filter
      }
      preFilter
    }

    val predicate = Alias(remaining.reduceLeft(And), "_SparkPartialFilter")()
    val partial = ColumnarPartialProjectExec(filter.output :+ predicate, input)(Seq(predicate))
    val postFilter = FilterExecTransformer(predicate.toAttribute, partial)
    val project = ProjectExecTransformer(filter.output, postFilter)
    if (partial.doValidate().ok() && postFilter.doValidate().ok() && project.doValidate().ok()) {
      filter.logicalLink.foreach(project.setLogicalLink)
      project
    } else filter
  }

  private def tryAddColumnarPartialProjectExec(plan: ProjectExec): SparkPlan = {
    val transformer = ColumnarPartialProjectExec.create(plan)
    if (
      transformer.doValidate().ok() &&
      transformer.child.asInstanceOf[ColumnarPartialProjectExec].doValidate().ok()
    ) {
      transformer
    } else plan
  }
}
