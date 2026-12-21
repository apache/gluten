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
import org.apache.gluten.execution.{BatchScanExecTransformer, ColumnarPartialProjectExec, FileSourceScanExecTransformer, FilterExecTransformer, ProjectExecTransformer, WholeStageTransformer}
import org.apache.gluten.execution.ColumnarPartialProjectExec.containsUDFOrBlacklistExpression
import org.apache.gluten.utils.PlanUtil

import org.apache.spark.sql.catalyst.expressions.{Alias, And, Expression, If, Literal, PredicateHelper}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{FilterExec, ProjectExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.orc.OrcScan
import org.apache.spark.sql.execution.datasources.v2.parquet.ParquetScan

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
    // Keep native predicates on their original side of the Spark evaluation.
    val (native, remaining) = splitConjunctivePredicates(filter.condition)
      .span(e => !containsUDFOrBlacklistExpression(e))
    if (remaining.isEmpty) {
      return filter
    }

    // Spark also copies predicates into the file scan. Bolt evaluates supported
    // data filters there, which would run a guarded expression before its UDF.
    def keepEarly(filters: Seq[Expression]): Seq[Expression] =
      filters.filterNot(f => remaining.exists(_.semanticEquals(f)))

    val child = filter.child match {
      case scan: FileSourceScanExecTransformer =>
        scan.copy(dataFilters = keepEarly(scan.dataFilters))
      case batch: BatchScanExecTransformer =>
        batch.scan match {
          case p: ParquetScan => batch.copy(scan = p.copy(dataFilters = keepEarly(p.dataFilters)))
          case o: OrcScan => batch.copy(scan = o.copy(dataFilters = keepEarly(o.dataFilters)))
          case _ => batch
        }
      case other => other
    }
    val input = if (native.isEmpty) {
      child
    } else {
      val preFilter = FilterExecTransformer(native.reduceLeft(And), child)
      if (!preFilter.doValidate().ok()) {
        return filter
      }
      preFilter
    }

    val (sparkPredicates, trailing) =
      remaining.splitAt(remaining.lastIndexWhere(containsUDFOrBlacklistExpression) + 1)
    // A filter rejects both false and null. A projected AND can still evaluate
    // its right side on null, including a UDF that the filter would skip.
    val guarded =
      sparkPredicates.reduceRight((left, right) => If(left, right, Literal.FalseLiteral))
    val predicate = Alias(guarded, "_SparkPartialFilter")()
    val partial = ColumnarPartialProjectExec(filter.output :+ predicate, input)(Seq(predicate))
    val condition = if (trailing.isEmpty) {
      predicate.toAttribute
    } else {
      If(predicate.toAttribute, trailing.reduceLeft(And), Literal.FalseLiteral)
    }
    val postFilter = FilterExecTransformer(condition, partial)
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
