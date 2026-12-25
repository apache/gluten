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

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions.{Alias, ArrayTransform, Attribute, Concat, Expression, If, IsNull, KnownNotNull, LambdaFunction, Literal, NamedLambdaVariable, Upper}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Count}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.expression.RPCFunctionCall
import org.apache.spark.sql.types.{ArrayType, StringType}

/** Rule-level tests of the RPC planning rules, on hand-built logical plans. */
class RPCRulesSuite extends PlanTest {
  private val t = LocalRelation('a.string, 'b.string, 'c.string, 'k.int)
  private val u = LocalRelation('k2.int, 'd.string)

  private def rpc(args: Expression*): RPCFunctionCall = RPCFunctionCall("f", args, StringType)()

  private def col(plan: LogicalPlan, name: String): Attribute = plan.output.find(_.name == name).get

  private def evals(plan: LogicalPlan): Seq[RPCEval] = plan.collect { case e: RPCEval => e }

  private def calls(plan: LogicalPlan): Seq[RPCFunctionCall] =
    plan.flatMap(_.expressions.flatMap(_.collect { case c: RPCFunctionCall => c }))

  private def noCallOutsideRPCEval(plan: LogicalPlan): Unit = plan.foreach {
    case _: RPCEval =>
    case p =>
      assert(
        !p.expressions.exists(RPCRules.hasExtractable),
        s"call left in ${p.nodeName}:\n$plan")
  }

  // ExtractRPCCalls

  test("projection: arguments are pre-projected, then one RPCEval per call") {
    val plan = t.select(rpc(Concat(Seq('a, 'b))).as("r")).analyze
    val out = ExtractRPCCalls(plan)
    val e = evals(out)
    assert(e.size == 1)
    assert(e.head.call.children.forall(_.isInstanceOf[Attribute]))
    e.head.child match {
      case Project(list, _) => assert(list.exists(_.name == "__rpc_arg_0"))
      case other => fail(s"expected a pre-projection, got $other")
    }
    noCallOutsideRPCEval(out)
    assert(out.output.map(_.name) == Seq("r"))
    assert(out.output.map(_.exprId) == plan.output.map(_.exprId))
  }

  test("attribute and literal arguments need no pre-projection") {
    val out = ExtractRPCCalls(t.select(rpc('a, Literal("x")).as("r")).analyze)
    assert(evals(out).head.child == t)
    assert(evals(out).head.call.children(1) == Literal("x"))
  }

  test("filter: the call moves below the filter, the output is unchanged") {
    val plan = t.where(rpc('c) === "x").analyze
    val out = ExtractRPCCalls(plan)
    out match {
      case Project(list, Filter(cond, e: RPCEval)) =>
        assert(list.map(_.exprId) == t.output.map(_.exprId))
        assert(cond.references.contains(e.resultAttr))
      case other => fail(s"unexpected plan:\n$other")
    }
  }

  test("nested calls: the inner call is extracted first") {
    val inner = rpc('a)
    val outer = rpc(inner)
    val out = ExtractRPCCalls(t.select(outer.as("r")).analyze)
    val e = evals(out)
    assert(e.size == 2)
    // The top RPCEval is the outer call and reads the inner result.
    val top = e.head
    val below = e(1)
    assert(top.call.children == Seq(below.resultAttr))
    assert(below.call.children == Seq(t.output.head))
    noCallOutsideRPCEval(out)
  }

  test("a call nested in a built-in function") {
    val out = ExtractRPCCalls(t.select(Upper(rpc(Concat(Seq('a, 'b)))).as("r")).analyze)
    assert(evals(out).size == 1)
    noCallOutsideRPCEval(out)
  }

  test("equal calls are not deduplicated") {
    val out = ExtractRPCCalls(t.select(rpc('a).as("x"), rpc('a).as("y")).analyze)
    assert(evals(out).size == 2)
    assert(evals(out).map(_.resultAttr.exprId).distinct.size == 2)
  }

  test("copies of one call, as for a Scala UDF's primitive argument, are one call") {
    val call = rpc('a)
    val twice = If(IsNull(call), Literal(null, StringType), Upper(KnownNotNull(call)))
    val out = ExtractRPCCalls(t.select(twice.as("x")).analyze)
    assert(evals(out).size == 1)
    noCallOutsideRPCEval(out)
  }

  test("calls inside a lambda function are left for the scalar path") {
    val x = NamedLambdaVariable("x", StringType, nullable = true)
    val lambda = LambdaFunction(rpc(x), Seq(x))
    val arr = LocalRelation('arr.array(StringType))
    val out = ExtractRPCCalls(arr.select(ArrayTransform('arr, lambda).as("r")).analyze)
    assert(evals(out).isEmpty)
    assert(calls(out).size == 1)
  }

  test("an aggregate's result expression over its results gets a project above it") {
    val agg = t.groupBy('a)('a, rpc('a).as("r")).analyze
    val out = ExtractRPCCalls(agg)
    assert(evals(out).size == 1)
    assert(out.collect { case a: Aggregate => a }.head.aggregateExpressions.forall(!_.exists(_
      .isInstanceOf[RPCFunctionCall])))
    assert(out.output.map(_.exprId) == agg.output.map(_.exprId))
    noCallOutsideRPCEval(out)
  }

  test("other operators fail with the operator and the function") {
    val join = Join(
      t,
      u,
      LeftOuter,
      Some(rpc('d) === "x"),
      org.apache.spark.sql.catalyst.plans.logical.JoinHint.NONE)
    val e = intercept[AnalysisException](ExtractRPCCalls(join))
    assert(e.getMessage.contains("RPC function f"))
    assert(e.getMessage.contains("Join"))
  }

  // NormalizeRPCPositions

  test("an aggregate argument moves into a project below the aggregate") {
    val avg = Average(org.apache.spark.sql.catalyst.expressions.Length(rpc(col(t, "a"))))
      .toAggregateExpression()
    val out = NormalizeRPCPositions(Aggregate(Nil, Seq(avg.as("avg")), t))
    out match {
      // A type pattern: Spark 4's Aggregate has a fourth field.
      case agg: Aggregate if agg.groupingExpressions.isEmpty && agg.child.isInstanceOf[Project] =>
        assert(agg.child.asInstanceOf[Project].projectList.exists(_.isInstanceOf[Alias]))
        assert(!agg.aggregateExpressions.exists(_.exists(_.isInstanceOf[RPCFunctionCall])))
      case other => fail(s"unexpected plan:\n$other")
    }
    // Then extraction turns the pre-projection into an RPCEval.
    val extracted = ExtractRPCCalls(out)
    assert(evals(extracted).size == 1)
    noCallOutsideRPCEval(extracted)
  }

  test("an aggregate filter moves too") {
    val count = AggregateExpression(
      Count(Seq(Literal(1))),
      org.apache.spark.sql.catalyst.expressions.aggregate.Complete,
      isDistinct = false,
      filter = Some(rpc(col(t, "a")) === "x"))
    val out = NormalizeRPCPositions(Aggregate(Nil, Seq(count.as("n")), t))
    assert(calls(out).size == 1)
    assert(out.asInstanceOf[Aggregate].child.isInstanceOf[Project])
  }

  test("RPC conjuncts of an inner join condition move into a filter above it") {
    val tk = t.output.find(_.name == "k").get
    val uk = u.output.find(_.name == "k2").get
    val d = u.output.find(_.name == "d").get
    val cond = (tk === uk) && (rpc(d) === "x")
    val out = NormalizeRPCPositions(Join(
      t,
      u,
      Inner,
      Some(cond),
      org.apache.spark.sql.catalyst.plans.logical.JoinHint.NONE))
    out match {
      case Filter(f, j: Join) =>
        assert(RPCRules.containsRPC(f))
        assert(j.condition.contains(tk === uk))
      case other => fail(s"unexpected plan:\n$other")
    }
  }

  test("an RPC call in a left join condition fails clearly") {
    val d = u.output.find(_.name == "d").get
    val join = Join(
      t,
      u,
      LeftOuter,
      Some(rpc(d) === "x"),
      org.apache.spark.sql.catalyst.plans.logical.JoinHint.NONE)
    val e = intercept[AnalysisException](NormalizeRPCPositions(join))
    assert(e.getMessage.contains("LEFT OUTER join"))
  }

  // PushDownPastRPC

  private def containsCall(e: Expression): Boolean = e.exists(_.isInstanceOf[RPCFunctionCall])

  test("a deterministic conjunct that does not read an RPC result is pushed below") {
    val project = t.select('a, 'k, rpc('a).as("r")).analyze.asInstanceOf[Project]
    val r = project.output.find(_.name == "r").get
    val k = project.output.find(_.name == "k").get
    val plan = Filter((k > 1) && (r === "x"), project)
    PushDownPastRPC(plan) match {
      case Filter(kept, Project(_, Filter(pushed, _))) =>
        assert(kept.references.contains(r))
        assert(pushed.references.map(_.name).toSet == Set("k"))
      case other => fail(s"unexpected plan:\n$other")
    }
  }

  test("a call in a filter: the other conjuncts are evaluated first, in a filter below") {
    val analyzed = t.where(('k > 1) && (rpc('a) === "x")).analyze.asInstanceOf[Filter]
    PushDownPastRPC(analyzed) match {
      case Filter(kept, Filter(pushed, _)) =>
        assert(containsCall(kept) && !containsCall(pushed))
        assert(pushed.references.map(_.name).toSet == Set("k"))
      case other => fail(s"unexpected plan:\n$other")
    }
    // Only the call: unchanged.
    val only = t.where(rpc('a) === "x").analyze
    assert(PushDownPastRPC(only) eq only)
  }

  test("nothing moves when every conjunct reads an RPC result") {
    val project = t.select('a, rpc('a).as("r")).analyze.asInstanceOf[Project]
    val r = project.output.find(_.name == "r").get
    val plan = Filter(r === "x", project)
    assert(PushDownPastRPC(plan) eq plan)
  }

  test("a reserved name is not injected by the generic resolver") {
    import org.apache.spark.sql.expression.{RPCFunctionResolver, RPCFunctionSignature}
    val signature = RPCFunctionSignature(StringType, Seq(Some(StringType)), false, false)
    RPCFunctionResolver.registerRPCFunction("rules_suite_free", signature)
    RPCFunctionResolver.registerRPCFunction("rules_suite_taken", signature)
    RPCFunctionResolver.setCallBuilder((n, c, t) => RPCFunctionCall(n, c, t)())
    RPCFunctionResolver.reserveName("Rules_Suite_Taken")
    val injected = RPCFunctionResolver.getFunctionDescriptions.map(_._1.funcName).toSet
    assert(injected.contains("rules_suite_free"))
    assert(!injected.contains("rules_suite_taken"))
    val builder = RPCFunctionResolver.getFunctionDescriptions
      .find(_._1.funcName == "rules_suite_free")
      .get
      ._3
    assert(builder(Seq(Literal("x"))).isInstanceOf[RPCFunctionCall])
    intercept[AnalysisException](builder(Nil))
  }

  test("RPCEval output is the child's output plus the result") {
    val call = rpc('a)
    val result = Alias(call, "r")().toAttribute
    val e = RPCEval(call, result, t)
    assert(e.output == t.output :+ result)
    assert(!e.deterministic)
    assert(call.dataType == StringType && call.nullable && !call.deterministic && !call.foldable)
    assert(RPCFunctionCall("g", Nil, ArrayType(StringType))().streamingModeHint.isEmpty)
  }
}
