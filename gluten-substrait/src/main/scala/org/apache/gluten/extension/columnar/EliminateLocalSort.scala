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
package org.apache.gluten.extension.columnar

import org.apache.gluten.execution.{HashAggregateExecBaseTransformer, ProjectExecTransformer, ShuffledHashJoinExecTransformerBase, SortExecTransformer, WindowGroupLimitExecTransformer}

import org.apache.spark.sql.catalyst.expressions.{ExpressionSet, SortOrder}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{OrderPreservingUnaryExecNode, ProjectExec, SortExec, SparkPlan, UnaryExecNode}

/**
 * This rule is used to eliminate unnecessary local sort.
 *
 * This could happen if:
 *   - Convert sort merge join to shuffled hash join
 *   - Offload SortAggregate to native hash aggregate
 *   - Offload WindowGroupLimit to native TopNRowNumber
 *   - Offload Window which has date type range frame
 */
object EliminateLocalSort extends Rule[SparkPlan] {
  private def canEliminateLocalSort(p: SparkPlan): Boolean = p match {
    case agg: HashAggregateExecBaseTransformer => agg.isFromSortAggregate
    case _: ShuffledHashJoinExecTransformerBase => true
    case _: WindowGroupLimitExecTransformer => true
    case s: SortExec if s.global == false => true
    case s: SortExecTransformer if s.global == false => true
    case _ => false
  }

  private def canThrough(p: SparkPlan): Boolean = p match {
    // A nondeterministic project, e.g. monotonically_increasing_id(), depends on its input order.
    case p: ProjectExec => p.projectList.forall(_.deterministic)
    case p: ProjectExecTransformer => p.projectList.forall(_.deterministic)
    // e.g. ColumnarPartialProjectExec, which sits between a pulled-out project and its sort.
    case p: OrderPreservingUnaryExecNode => p.requiredChildOrdering.forall(_.isEmpty)
    case _ => false
  }

  private def orderingSatisfies(gChild: SparkPlan, requiredOrdering: Seq[SortOrder]): Boolean = {
    SortOrder.orderingSatisfies(gChild.outputOrdering, requiredOrdering)
  }

  override def apply(plan: SparkPlan): SparkPlan = {
    plan.transformDown {
      case p if canEliminateLocalSort(p) =>
        val requiredChildOrdering = p.requiredChildOrdering
        assert(requiredChildOrdering.size == p.children.size)
        val newChildren = p.children.zip(requiredChildOrdering).map {
          case (child, ordering) => eliminateSort(child, ordering, maxSortKeys(p))
        }
        p.withNewChildren(newChildren)
    }
  }

  // A sort aggregate requires its input sorted by the grouping keys, so a local sort below it sorts
  // by the grouping keys first. A sort by more distinct keys also orders the rows within each
  // group, which order-sensitive functions such as collect_list observe, so it must be kept.
  private def maxSortKeys(p: SparkPlan): Int = p match {
    case agg: SortAggregateExecTransformer => agg.groupingExpressions.size
    case _ => Int.MaxValue
  }

  private def numSortKeys(plan: SparkPlan): Int = plan.collectFirst {
    case s: SortExec => ExpressionSet(s.sortOrder.map(_.child)).size
    case s: SortExecTransformer => ExpressionSet(s.sortOrder.map(_.child)).size
  }.get

  // There may be more than one project between target operator and sort, e.g., both hash
  // aggregate and sort pull out project, or a partial project is inserted.
  private def eliminateSort(
      plan: SparkPlan,
      requiredOrdering: Seq[SortOrder],
      maxSortKeys: Int): SparkPlan =
    plan match {
      case SortWithChild(gChild)
          if orderingSatisfies(gChild, requiredOrdering) && numSortKeys(plan) <= maxSortKeys =>
        gChild
      case p: UnaryExecNode if canThrough(p) =>
        p.withNewChildren(eliminateSort(p.child, requiredOrdering, maxSortKeys) :: Nil)
      case p => p
    }
}

object SortWithChild {
  def unapply(plan: SparkPlan): Option[SparkPlan] = {
    plan match {
      case p1 @ ProjectExec(_, SortExecTransformer(_, false, p2: ProjectExec, _))
          if p1.outputSet == p2.child.outputSet =>
        Some(p2.child)
      case p1 @ ProjectExecTransformer(
            _,
            SortExecTransformer(_, false, p2: ProjectExecTransformer, _))
          if p1.outputSet == p2.child.outputSet =>
        Some(p2.child)
      case SortExec(_, false, child, _) =>
        Some(child)
      case SortExecTransformer(_, false, child, _) =>
        Some(child)
      case _ => None
    }
  }
}
