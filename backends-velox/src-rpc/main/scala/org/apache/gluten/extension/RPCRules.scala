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

import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeReference, AttributeSet, Expression, LambdaFunction, Literal, NamedExpression, PredicateHelper}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LocalLimit, LogicalPlan, Project, Window}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.expression.{RPCFunctionCall, RPCFunctionResolver}

import scala.collection.mutable

object RPCRules {
  def containsRPC(e: Expression): Boolean = e.exists(_.isInstanceOf[RPCFunctionCall])

  /**
   * The calls of `e` that can run in an `RPCEval` below its operator: all but those inside a lambda
   * function, which read lambda variables. Those stay for the scalar path.
   */
  def extractable(e: Expression): Seq[RPCFunctionCall] = e match {
    case _: LambdaFunction => Nil
    case c: RPCFunctionCall => c.children.flatMap(extractable) :+ c
    case other => other.children.flatMap(extractable)
  }

  def hasExtractable(e: Expression): Boolean = extractable(e).nonEmpty

  def fail(message: String): Nothing = throw RPCFunctionResolver.analysisError(message)
}

/**
 * Post-hoc resolution rule: moves RPC calls out of the positions where Spark's `CheckAnalysis`
 * rejects a nondeterministic expression, so that [[ExtractRPCCalls]] can extract them later.
 *
 *   - An RPC call in an aggregate function's argument or filter moves into an aliased `Project`
 *     below the `Aggregate`. (Spark's `PullOutNondeterministic` already does this for grouping
 *     expressions.)
 *   - The RPC conjuncts of an inner or cross join condition move into a `Filter` above the join, as
 *     Presto's filter rewrite does; the join keeps the other conjuncts.
 *   - An RPC call in any other join condition fails here with a clear message.
 */
object NormalizeRPCPositions extends Rule[LogicalPlan] with PredicateHelper {
  import RPCRules._

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperatorsUp {
    case a: Aggregate if a.resolved && a.aggregateExpressions.exists(aggregateArgumentHasRPC) =>
      pullOutAggregateArguments(a)

    case j @ Join(_, _, Inner | Cross, Some(condition), _)
        if j.resolved && containsRPC(condition) =>
      val (rpcConjuncts, rest) = splitConjunctivePredicates(condition).partition(containsRPC)
      Filter(rpcConjuncts.reduce(And), j.copy(condition = rest.reduceOption(And)))

    case j @ Join(_, _, joinType, Some(condition), _) if j.resolved && containsRPC(condition) =>
      val call = condition.collectFirst { case c: RPCFunctionCall => c }.get
      fail(
        s"RPC function ${call.name} cannot be called in the condition of a " +
          s"${joinType.sql} join; only inner and cross join conditions can hold an RPC call.")
  }

  private def aggregateArgumentHasRPC(e: Expression): Boolean = e.exists {
    case ae: AggregateExpression =>
      ae.aggregateFunction.children.exists(hasExtractable) || ae.filter.exists(hasExtractable)
    case _ => false
  }

  private def pullOutAggregateArguments(a: Aggregate): Aggregate = {
    val pulled = mutable.ArrayBuffer[Alias]()
    // Replaces each outermost extractable call by a new column. Never deduplicated.
    def pullOut(e: Expression): Expression = e match {
      case _: LambdaFunction => e
      case c: RPCFunctionCall =>
        val alias = Alias(c, s"_rpc${pulled.size}")()
        pulled += alias
        alias.toAttribute
      case other => other.mapChildren(pullOut)
    }
    val newAggregateExpressions = a.aggregateExpressions.map {
      _.transformDown {
        case ae: AggregateExpression =>
          ae.copy(
            aggregateFunction = ae.aggregateFunction
              .mapChildren(pullOut)
              .asInstanceOf[AggregateFunction],
            filter = ae.filter.map(pullOut))
      }.asInstanceOf[NamedExpression]
    }
    a.copy(
      aggregateExpressions = newAggregateExpressions,
      child = Project(a.child.output ++ pulled, a.child))
  }
}

/**
 * Optimizer rule: pushes the deterministic conjuncts of a `Filter` that do not read an RPC result
 * below a `Project` that holds RPC calls. Spark's own push-down stops at a `Project` with a
 * nondeterministic field.
 */
object PushDownPastRPC extends Rule[LogicalPlan] with PredicateHelper {
  import RPCRules._

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case f @ Filter(condition, p @ Project(fields, grandChild))
        if fields.exists(containsRPC) && fields.forall(e => e.deterministic || containsRPC(e)) =>
      val rpcOutputs = AttributeSet(fields.filter(containsRPC).map(_.toAttribute))
      val (pushable, kept) = splitConjunctivePredicates(condition).partition {
        c => c.deterministic && !c.references.exists(rpcOutputs.contains)
      }
      if (pushable.isEmpty) {
        f
      } else {
        val aliasMap = getAliasMap(p)
        val project =
          p.copy(child = Filter(replaceAlias(pushable.reduce(And), aliasMap), grandChild))
        kept.reduceOption(And).map(Filter(_, project)).getOrElse(project)
      }

    // A call in the filter itself (WHERE rpc(...) AND k = 1): the other conjuncts go first, in a
    // filter below, so the call is not sent rows the filter drops anyway.
    case f @ Filter(condition, child) if containsRPC(condition) =>
      val (pushable, kept) = splitConjunctivePredicates(condition).partition {
        c => c.deterministic && !containsRPC(c)
      }
      if (pushable.isEmpty || kept.isEmpty) f
      else Filter(kept.reduce(And), Filter(pushable.reduce(And), child))
  }
}

/**
 * Pre-CBO rule: rewrites each `Project`, `Filter` or `Window` that holds RPC calls into
 *
 * {{{
 *   Project(original output)
 *   +- the operator, with each call replaced by its result attribute
 *      +- RPCEval(call n) ... +- RPCEval(call 1)
 *         +- Project(child output ++ aliased non-trivial arguments), where needed
 * }}}
 *
 * One `RPCEval` per call. A call nested in another's argument is extracted first; two equal calls
 * stay two calls. Calls in the result expressions of an `Aggregate` (over its grouping columns or
 * aggregate results) move into a `Project` above it first. Calls inside a lambda function stay for
 * the scalar path. Any other operator that holds a call fails with its name and the function's.
 */
object ExtractRPCCalls extends Rule[LogicalPlan] {
  import RPCRules._

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case e: RPCEval => e
    case p: Project if p.projectList.exists(hasExtractable) => extract(p)
    case f: Filter if hasExtractable(f.condition) => extract(f)
    case w: Window if w.expressions.exists(hasExtractable) => extract(w)
    case a: Aggregate if a.aggregateExpressions.exists(hasExtractable) =>
      extract(liftFromAggregate(a))
    case other if other.expressions.exists(hasExtractable) =>
      val call = other.expressions.flatMap(extractable).head
      fail(
        s"RPC function ${call.name} cannot be called in ${other.nodeName}; RPC calls are " +
          "supported in projections, filters, aggregates, windows and inner join conditions.")
  }

  /**
   * Splits each result expression that holds a call into the aggregate-side parts (aggregate
   * expressions and grouping attributes) and the rest, which a `Project` above evaluates.
   */
  private def liftFromAggregate(a: Aggregate): Project = {
    val parts = mutable.ArrayBuffer[NamedExpression]()
    def lower(e: Expression): Expression = e match {
      case ae: AggregateExpression =>
        val alias = Alias(ae, s"_agg${parts.size}")()
        parts += alias
        alias.toAttribute
      case attr: Attribute =>
        if (!parts.exists(_.exprId == attr.exprId)) parts += attr
        attr
      case other => other.mapChildren(lower)
    }
    val projectList = a.aggregateExpressions.map {
      case e if !hasExtractable(e) =>
        parts += e
        e.toAttribute
      case alias @ Alias(child, name) =>
        Alias(lower(child), name)(alias.exprId, alias.qualifier, alias.explicitMetadata)
      case other =>
        fail(s"Unexpected aggregate result with an RPC call: $other")
    }
    Project(projectList, a.copy(aggregateExpressions = parts.toSeq))
  }

  private def extract(plan: LogicalPlan): LogicalPlan = {
    var current: LogicalPlan = plan.children.head
    var rewritten = plan
    var argCount = 0

    // An extractable call none of whose arguments holds another one.
    def nextCall(): Option[RPCFunctionCall] =
      rewritten.expressions.flatMap(extractable).find(_.children.forall(!hasExtractable(_)))

    var next = nextCall()
    while (next.isDefined) {
      val call = next.get
      val missing = call.references.filterNot(current.outputSet.contains)
      if (missing.nonEmpty) {
        // A call that reads a column its operator's input does not have: in Spark 3.5 a call in a
        // correlated subquery (EXISTS, IN) whose decorrelated join keeps it with the other side.
        fail(
          s"RPC function ${call.name} cannot read ${missing.map(_.sql).mkString(", ")} here: a " +
            "call in a correlated subquery or in a semi/anti join condition is not supported.")
      }
      val argAliases = mutable.ArrayBuffer[Alias]()
      val newArgs = call.children.map {
        case a: Attribute => a
        case l: Literal => l
        case other =>
          val alias = Alias(other, s"__rpc_arg_$argCount")()
          argAliases += alias
          argCount += 1
          alias.toAttribute
      }
      val input =
        if (argAliases.isEmpty) current else Project(current.output ++ argAliases, current)
      val result = AttributeReference(s"__rpc_${call.name}", call.dataType, nullable = true)()
      current = RPCEval(call.copy(children = newArgs)(call.callId), result, input)
      rewritten = replaceCall(rewritten, call, result)
      next = nextCall()
    }

    val newPlan = rewritten.withNewChildren(current :: Nil)
    if (newPlan.output == plan.output) newPlan else Project(plan.output, newPlan)
  }

  /**
   * Replaces this call and the analyzer's copies of it, which share its `callId`, so that the call
   * is sent once. An equal call written elsewhere in the query has its own id and is kept.
   */
  private def replaceCall(
      plan: LogicalPlan,
      call: RPCFunctionCall,
      result: Attribute): LogicalPlan =
    plan.transformExpressionsDown {
      case c: RPCFunctionCall if c.callId == call.callId => result
    }
}

/**
 * Pushes a `LocalLimit` below the RPC calls of a projection, as Spark's `LimitPushDown` does for
 * Python UDFs (`BatchEvalPython`): an `RPCEval` returns one row per input row, so the calls need
 * only the rows the limit keeps. Without it, a native stage sends a whole input batch to the RPC
 * function before the limit above stops it.
 */
object PushLimitBelowRPC extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformDown {
    case limit @ LocalLimit(n, child) if hasRPCThroughOneToOne(child) =>
      limit.copy(child = pushInto(n, child))
  }

  private def hasRPCThroughOneToOne(plan: LogicalPlan): Boolean = plan match {
    case _: RPCEval => true
    case p: Project => hasRPCThroughOneToOne(p.child)
    case _ => false
  }

  /** Puts `LocalLimit(n)` under the lowest `RPCEval` of a chain of projections and calls. */
  private def pushInto(n: Expression, plan: LogicalPlan): LogicalPlan = plan match {
    case e: RPCEval if hasRPCThroughOneToOne(e.child) => e.copy(child = pushInto(n, e.child))
    case e: RPCEval if e.child.isInstanceOf[LocalLimit] => e
    case e: RPCEval => e.copy(child = LocalLimit(n, e.child))
    case p: Project if hasRPCThroughOneToOne(p.child) => p.copy(child = pushInto(n, p.child))
    case other => other
  }
}
