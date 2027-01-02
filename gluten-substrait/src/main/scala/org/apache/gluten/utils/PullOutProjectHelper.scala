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
package org.apache.gluten.utils

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.exception.{GlutenException, GlutenNotSupportException}

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, Complete, Partial}
import org.apache.spark.sql.execution.aggregate._
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.types.{ByteType, DataType, DateType, IntegerType, LongType, ShortType}

import java.sql.Date
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable

/**
 * Builds the OR of many filters as a balanced tree, so the depth the OR adds grows logarithmically
 * with the number of filters.
 */
private object BalancedPredicate extends PredicateHelper {
  def or(predicates: Seq[Expression]): Expression = buildBalancedPredicate(predicates, Or)
}

trait PullOutProjectHelper {

  private val generatedNameIndex = new AtomicInteger(0)

  protected def generatePreAliasName: String = s"_pre_${generatedNameIndex.getAndIncrement()}"
  protected def generatePostAliasName: String = s"_post_${generatedNameIndex.getAndIncrement()}"

  /**
   * The majority of Expressions only support Attribute and BoundReference when converting them into
   * native plans.
   */
  protected def isNotAttribute(expression: Expression): Boolean = expression match {
    case _: Attribute | _: BoundReference => false
    case _ => true
  }

  /**
   * Some Expressions support Attribute, BoundReference and Literal when converting them into native
   * plans, such as the child of AggregateFunction.
   */
  protected def isNotAttributeAndLiteral(expression: Expression): Boolean = expression match {
    case _: Attribute | _: BoundReference | _: Literal => false
    case _ => true
  }

  protected def hasWindowExpression(e: Expression): Boolean = {
    e.find(_.isInstanceOf[WindowExpression]).isDefined
  }

  protected def replaceExpressionWithAttribute(
      expr: Expression,
      projectExprsMap: mutable.HashMap[Expression, NamedExpression],
      replaceBoundReference: Boolean = false,
      replaceLiteral: Boolean = true): Expression =
    expr match {
      case alias: Alias =>
        alias.child match {
          case _: Literal =>
            projectExprsMap.getOrElseUpdate(alias, alias).toAttribute
          case _ =>
            projectExprsMap.getOrElseUpdate(alias.child.canonicalized, alias).toAttribute
        }
      case attr: Attribute => attr
      case e: BoundReference if !replaceBoundReference => e
      case literal: Literal if !replaceLiteral => literal
      case other =>
        projectExprsMap
          .getOrElseUpdate(other.canonicalized, Alias(other, generatePreAliasName)())
          .toAttribute
    }

  /**
   * Append the pulled-out NamedExpressions after the child output and eliminate the duplicated
   * parts in the append.
   * @param childOutput
   *   the outputSet of the child
   * @param appendNamedExprs
   *   the pulled-out NamedExpressions that need to be append after child output
   * @return
   *   the eliminated project list for the pre-project
   */
  protected def eliminateProjectList(
      childOutput: AttributeSet,
      appendNamedExprs: Seq[NamedExpression]): Seq[NamedExpression] = {
    (childOutput -- appendNamedExprs).toIndexedSeq ++ appendNamedExprs
      .sortWith(_.exprId.id < _.exprId.id)
  }

  protected def supportedAggregate(agg: BaseAggregateExec): Boolean = agg match {
    case _: HashAggregateExec | _: SortAggregateExec | _: ObjectHashAggregateExec => true
    case _ => false
  }

  protected def copyBaseAggregateExec(agg: BaseAggregateExec)(
      newGroupingExpressions: Seq[NamedExpression] = agg.groupingExpressions,
      newAggregateExpressions: Seq[AggregateExpression] = agg.aggregateExpressions,
      newAggregateAttributes: Seq[Attribute] = agg.aggregateAttributes,
      newResultExpressions: Seq[NamedExpression] = agg.resultExpressions
  ): BaseAggregateExec = agg match {
    case hash: HashAggregateExec =>
      val newHash = hash.copy(
        groupingExpressions = newGroupingExpressions,
        aggregateExpressions = newAggregateExpressions,
        aggregateAttributes = newAggregateAttributes,
        resultExpressions = newResultExpressions
      )
      newHash.copyTagsFrom(hash)
      newHash
    case sort: SortAggregateExec =>
      val newSort = sort.copy(
        groupingExpressions = newGroupingExpressions,
        aggregateExpressions = newAggregateExpressions,
        aggregateAttributes = newAggregateAttributes,
        resultExpressions = newResultExpressions
      )
      newSort.copyTagsFrom(sort)
      newSort
    case objectHash: ObjectHashAggregateExec =>
      val newObjectHash = objectHash.copy(
        groupingExpressions = newGroupingExpressions,
        aggregateExpressions = newAggregateExpressions,
        aggregateAttributes = newAggregateAttributes,
        resultExpressions = newResultExpressions
      )
      newObjectHash.copyTagsFrom(objectHash)
      newObjectHash
    case _ =>
      throw new GlutenNotSupportException(s"Unsupported agg $agg")
  }

  /**
   * Spark evaluates the inputs of an aggregate with a FILTER clause only on the rows the filter
   * keeps, but the pre-project evaluates them on every row. An input that fails on a row the filter
   * drops (e.g. `1 / x` with x = 0 in ANSI mode) would fail the query.
   *
   * For every input that has to be pulled out, this returns the rows it is needed on:
   *   - `None` when an aggregate without a FILTER reads it, so it is needed on every row.
   *   - `Some(f1 OR f2 ...)` when only aggregates with a FILTER read it. The input is computed once
   *     on the rows at least one of them keeps, and each aggregate still reads it through its own
   *     filter mask, so the shared column is never read on a row where it was not computed.
   *
   * Keys are canonicalized inputs. Sharing an input is safe because Spark's analyzer rejects
   * non-deterministic aggregate function arguments
   * (AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION).
   */
  protected def collectAggregateInputGuards(
      aggregateExpressions: Seq[AggregateExpression]): Map[Expression, Option[Expression]] = {
    val filtersByInput =
      mutable.LinkedHashMap[Expression, mutable.LinkedHashMap[Expression, Expression]]()
    val neededOnAllRows = mutable.HashSet[Expression]()
    for {
      ae <- aggregateExpressions
      if ae.mode == Partial || ae.mode == Complete
      input <- ae.aggregateFunction.children
      if isNotAttributeAndLiteral(input)
    } {
      val key = input.canonicalized
      val filters = filtersByInput.getOrElseUpdate(
        key,
        mutable.LinkedHashMap.empty[Expression, Expression])
      ae.filter match {
        case Some(filter) => filters.put(filter.canonicalized, filter)
        case None => neededOnAllRows.add(key)
      }
    }
    filtersByInput.map {
      case (key, filters) =>
        val guard: Option[Expression] =
          if (neededOnAllRows.contains(key)) {
            None
          } else {
            Some(BalancedPredicate.or(filters.values.toSeq))
          }
        key -> guard
    }.toMap
  }

  protected def rewriteAggregateExpression(
      ae: AggregateExpression,
      expressionMap: mutable.HashMap[Expression, NamedExpression],
      inputGuards: Option[Map[Expression, Option[Expression]]] = None): AggregateExpression = {
    ae.mode match {
      case Partial | Complete =>
        val newAggFuncChildren = ae.aggregateFunction.children.map {
          case literal: Literal => literal
          case other =>
            val input = inputGuards.map(guardInput(other, _)).getOrElse(other)
            replaceExpressionWithAttribute(input, expressionMap)
        }
        val newAggFunc = ae.aggregateFunction
          .withNewChildren(newAggFuncChildren)
          .asInstanceOf[AggregateFunction]
        val newFilter =
          ae.filter.map(replaceExpressionWithAttribute(_, expressionMap))
        val newAe = ae.copy(aggregateFunction = newAggFunc, filter = newFilter)
        newAe.copyTagsFrom(ae)
        newAe
      case _ => ae
    }
  }

  /**
   * Evaluate a pulled-out aggregate input only on the rows it is needed on (see
   * [[collectAggregateInputGuards]]); the aggregate never reads the NULL of the other rows.
   * Backends that do not opt in through `BackendSettingsApi.guardFilteredAggregateInputs` keep the
   * input unguarded.
   *
   * `inputGuards` is collected from the same aggregate expressions, so it has an entry for every
   * input that reaches the guard.
   *
   * Only the Aggregate path guards inputs. Spark already computes window-aggregate inputs on every
   * row below the Window, so the window path passes no guards.
   */
  private def guardInput(
      input: Expression,
      inputGuards: Map[Expression, Option[Expression]]): Expression = {
    if (!BackendsApiManager.getSettings.guardFilteredAggregateInputs() || !isNotAttribute(input)) {
      input
    } else {
      val guard = inputGuards.getOrElse(
        input.canonicalized,
        throw new IllegalStateException(
          s"No FILTER guard was collected for aggregate input $input"))
      guard
        .map(If(_, input, Literal.create(null, input.dataType)))
        .getOrElse(input)
    }
  }

  private def needPreComputeRangeFrameBoundary(bound: Expression): Boolean = {
    bound match {
      case _: PreComputeRangeFrameBound => false
      case _ if !bound.foldable => false
      case _ => true
    }
  }

  private def resolvePreProjectExpr(
      expr: Expression,
      expressionMap: mutable.HashMap[Expression, NamedExpression]): Expression = {
    expressionMap
      .get(expr)
      .orElse(expressionMap.values.find(_.toAttribute == expr))
      .collect { case alias: Alias => alias.child }
      .getOrElse(expr)
  }

  private def preComputeRangeFrameBoundary(
      bound: Expression,
      orderSpec: SortOrder,
      expressionMap: mutable.HashMap[Expression, NamedExpression]): Expression = {
    bound match {
      case _: PreComputeRangeFrameBound => bound
      case _ if !bound.foldable => bound
      case _ if bound.foldable =>
        val orderExpr = resolvePreProjectExpr(orderSpec.child, expressionMap)
        val boundExpr = Add(orderExpr, bound)
        val a = expressionMap
          .getOrElseUpdate(
            boundExpr.canonicalized,
            Alias(boundExpr, generatePreAliasName)())
        PreComputeRangeFrameBound(a.asInstanceOf[Alias], bound)
    }
  }

  protected def windowNeedPreComputeRangeFrame(w: WindowExec): Boolean =
    w.windowExpression.exists(_.find {
      case we: WindowExpression =>
        we.windowSpec.frameSpecification match {
          case swf: SpecifiedWindowFrame =>
            canPreComputeRangeFrame(swf, we.windowSpec.orderSpec)
          case _ => false
        }
      case _ => false
    }.isDefined)

  protected def needPreComputeRangeFrame(swf: SpecifiedWindowFrame): Boolean = {
    BackendsApiManager.getSettings.needPreComputeRangeFrameBoundary &&
    swf.frameType == RangeFrame &&
    (needPreComputeRangeFrameBoundary(swf.lower) || needPreComputeRangeFrameBoundary(swf.upper))
  }

  // The pre-computed boundary is the order key plus the bound, so the bound has to be of an
  // integral type too. A date key with an interval bound, for one, stays as it is and falls back.
  private def canPreComputeRangeFrame(
      swf: SpecifiedWindowFrame,
      sortOrders: Seq[SortOrder]): Boolean = {
    def integralBound(bound: Expression): Boolean =
      !needPreComputeRangeFrameBoundary(bound) || isIntegralType(bound.dataType)
    needPreComputeRangeFrame(swf) && supportPreComputeRangeFrame(sortOrders) &&
    integralBound(swf.lower) && integralBound(swf.upper)
  }

  private def isIntegralType(dataType: DataType): Boolean = dataType match {
    case ByteType | ShortType | IntegerType | LongType => true
    case _ => false
  }

  // Only integral and date sort keys are supported for a range frame.
  protected def supportPreComputeRangeFrame(sortOrders: Seq[SortOrder]): Boolean =
    sortOrders.forall(o => isIntegralType(o.dataType) || o.dataType == DateType)

  /**
   * Convert DateType to IntType for orderSpec if needPreComputeRangeFrame, because spark's frame
   * type does not support DateType. It does not affect the correctness of sort.
   */
  protected def rewriteOrderSpecs(
      window: WindowExec,
      orderSpecs: Seq[SortOrder],
      partitionSpecs: Seq[Expression],
      expressionMap: mutable.HashMap[Expression, NamedExpression]): Seq[SortOrder] = {
    if (windowNeedPreComputeRangeFrame(window)) {
      // This is guaranteed by Spark, but we still check it here
      if (orderSpecs.size != 1) {
        throw new GlutenException(
          s"A range window frame with value boundaries expects one and only one " +
            s"order by expression: ${orderSpecs.mkString(",")}")
      }
      val orderSpec = orderSpecs.head
      val rewrittenOrderSpec = orderSpec.child.dataType match {
        case DateType =>
          val orderExpr = resolvePreProjectExpr(orderSpec.child, expressionMap)
          val dateDiff = DateDiff(orderExpr, Literal(Date.valueOf("1970-01-01")))
          val alias = expressionMap.getOrElseUpdate(
            dateDiff.canonicalized,
            Alias(dateDiff, generatePreAliasName)())
          orderSpec.copy(child = alias.toAttribute)
        case _ => orderSpec
      }
      // Native window operators exclude sorting keys that overlap with partition keys, which
      // would leave a RANGE PRECEDING/FOLLOWING frame without its required sorting key.
      if (partitionSpecs.exists(_.semanticEquals(rewrittenOrderSpec.child))) {
        val orderExpr = resolvePreProjectExpr(rewrittenOrderSpec.child, expressionMap)
        val alias = Alias(orderExpr, generatePreAliasName)()
        expressionMap.put(alias.toAttribute, alias)
        Seq(rewrittenOrderSpec.copy(child = alias.toAttribute))
      } else {
        Seq(rewrittenOrderSpec)
      }
    } else {
      orderSpecs
    }
  }

  protected def rewriteWindowExpression(
      we: WindowExpression,
      orderSpecs: Seq[SortOrder],
      expressionMap: mutable.HashMap[Expression, NamedExpression]): WindowExpression = {
    val newWindowFunc = we.windowFunction match {
      case windowFunc: WindowFunction =>
        val newWindowFuncChildren = windowFunc.children.map {
          case literal: Literal => literal
          case other => replaceExpressionWithAttribute(other, expressionMap)
        }
        windowFunc.withNewChildren(newWindowFuncChildren)
      case ae: AggregateExpression => rewriteAggregateExpression(ae, expressionMap)
      case other => other
    }

    val newWindowSpec = we.windowSpec.frameSpecification match {
      case swf: SpecifiedWindowFrame if canPreComputeRangeFrame(swf, orderSpecs) =>
        val orderSpec = orderSpecs.head
        val lowerFrameCol = preComputeRangeFrameBoundary(swf.lower, orderSpec, expressionMap)
        val upperFrameCol = preComputeRangeFrameBoundary(swf.upper, orderSpec, expressionMap)
        val newFrame = swf.copy(lower = lowerFrameCol, upper = upperFrameCol)
        we.windowSpec.copy(frameSpecification = newFrame)
      case _ => we.windowSpec
    }
    val newWe = we.copy(windowFunction = newWindowFunc, windowSpec = newWindowSpec)
    newWe.copyTagsFrom(we)
    newWe
  }
}
