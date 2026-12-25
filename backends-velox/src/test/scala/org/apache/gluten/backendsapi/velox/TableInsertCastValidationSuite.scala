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

import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.expression.{ExpressionConverter, ExpressionNames}
import org.apache.gluten.substrait.SubstraitContext

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, PushFoldableIntoBranches, SimplifyCasts, SimplifyConditionals}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import io.substrait.proto.Expression.Cast.FailureBehavior
import org.scalatest.funsuite.AnyFunSuite

class TableInsertCastValidationSuite extends AnyFunSuite {
  private val api = new VeloxSparkPlanExecApi

  private def convert(from: DataType, to: DataType, mode: EvalMode.Value = EvalMode.ANSI) = {
    val attr = AttributeReference("value", from)()
    val cast = Cast(attr, to, Some("UTC"), mode)
    val insert = CheckOverflowInTableInsert(cast, "target")
    api.extraExpressionConverter(ExpressionNames.CHECK_OVERFLOW_IN_TABLE_INSERT, insert, Seq(attr))
  }

  test("scalar numeric table-insert casts retain per-expression ANSI mode") {
    val conf = new SQLConf
    conf.setConfString("spark.sql.ansi.enabled", "false")
    conf.setConfString("spark.sql.session.timeZone", "UTC")
    SQLConf.withExistingConf(conf) {
      val numeric = Seq(
        ByteType,
        ShortType,
        IntegerType,
        LongType,
        FloatType,
        DoubleType,
        DecimalType(20, 4))
      val targets = Seq(ByteType, ShortType, IntegerType, LongType, DecimalType(10, 2))
      for (from <- numeric; to <- targets) {
        val transformed = convert(from, to)
        assert(transformed.isDefined, s"$from -> $to")
        val expression = transformed.get.doTransform(new SubstraitContext).toProtobuf
        assert(expression.hasCast, s"$from -> $to")
        assert(
          expression.getCast.getFailureBehavior == FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION)
      }
    }
  }

  test("complex and non-numeric table-insert casts keep the existing fallback") {
    val unsupported = Seq(
      (ArrayType(LongType), ArrayType(IntegerType)),
      (MapType(StringType, LongType), MapType(StringType, IntegerType)),
      (StructType(Seq(StructField("v", LongType))), StructType(Seq(StructField("v", IntegerType)))),
      (StringType, IntegerType),
      (DoubleType, FloatType),
      (LongType, TimestampType)
    )
    unsupported.foreach {
      case (from, to) =>
        assert(convert(from, to).isEmpty)
        val input = AttributeReference("value", from)()
        val wrapper = CheckOverflowInTableInsert(
          Cast(input, to, Some("UTC"), EvalMode.ANSI),
          "target")
        val error = intercept[GlutenNotSupportException] {
          ExpressionConverter.replaceWithExpressionTransformer(wrapper, Seq(input))
        }
        assert(error.getMessage.contains("CheckOverflowInTableInsert"))
    }
  }

  test("legacy and TRY wrappers are not treated as ANSI casts") {
    Seq(EvalMode.LEGACY, EvalMode.TRY).foreach {
      mode => assert(convert(LongType, IntegerType, mode).isEmpty)
    }
  }

  private def optimizeInsert(child: Expression, attrs: Seq[Attribute]): Expression = {
    var plan: LogicalPlan = Project(
      Seq(Alias(CheckOverflowInTableInsert(child, "target"), "result")()),
      LocalRelation(attrs))
    for (_ <- 1 to 4) {
      plan = PushFoldableIntoBranches(plan)
      plan = ConstantFolding(plan)
      plan = SimplifyCasts(plan)
      plan = SimplifyConditionals(plan)
    }
    plan.asInstanceOf[Project].projectList.head.children.head
  }

  test("optimized IF and CASE insert casts preserve native checked decimal branches") {
    val conf = new SQLConf
    conf.setConfString("spark.sql.ansi.enabled", "false")
    SQLConf.withExistingConf(conf) {
      val predicate = AttributeReference("predicate", BooleanType)()
      val other = AttributeReference("other", BooleanType)()
      val value = AttributeReference("value", DoubleType)()
      val attrs = Seq(predicate, other, value)
      val conditionals = Seq(
        If(predicate, value, Literal(0.0)),
        If(predicate, value, Literal.create(null, DoubleType)),
        CaseWhen(Seq(predicate -> value, other -> Literal(0.0)), None),
        CaseWhen(Seq(predicate -> value), Some(Literal(0.0)))
      )
      conditionals.foreach {
        conditional =>
          val insert = optimizeInsert(
            Cast(conditional, DecimalType(20, 8), Some("UTC"), EvalMode.ANSI),
            attrs)
          assert(!insert.children.head.isInstanceOf[Cast], insert.treeString)
          val converted = api.extraExpressionConverter(
            ExpressionNames.CHECK_OVERFLOW_IN_TABLE_INSERT,
            insert,
            attrs)
          assert(converted.isDefined, insert.treeString)
          val native = converted.get.doTransform(new SubstraitContext).toProtobuf
          assert(native.hasIfThen)
          val branch = native.getIfThen.getIfs(0).getThen
          assert(branch.hasCast)
          assert(
            branch.getCast.getFailureBehavior == FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION)
      }
    }
  }

  test("optimized conditional insert casts accept folded integral and NULL branches") {
    val predicate = AttributeReference("predicate", BooleanType)()
    val attrs = Seq(predicate)
    Seq(
      If(predicate, Literal(1), Literal(0)),
      If(predicate, Literal(1), Literal.create(null, IntegerType)),
      CaseWhen(Seq(predicate -> Literal(1)), None)).foreach {
      conditional =>
        val insert = optimizeInsert(
          Cast(conditional, ByteType, Some("UTC"), EvalMode.ANSI),
          attrs)
        assert(insert.collect { case c: Cast => c }.isEmpty, insert.treeString)
        val converted = api.extraExpressionConverter(
          ExpressionNames.CHECK_OVERFLOW_IN_TABLE_INSERT,
          insert,
          attrs)
        assert(converted.isDefined, insert.treeString)
        assert(converted.get.doTransform(new SubstraitContext).toProtobuf.hasIfThen)
    }
  }

  test("nested conditional inserts validate every value branch") {
    val predicate = AttributeReference("predicate", BooleanType)()
    val value = AttributeReference("value", DoubleType)()
    val attrs = Seq(predicate, value)
    val checked = Cast(value, DecimalType(10, 2), Some("UTC"), EvalMode.ANSI)
    val zero = Literal.create(Decimal(0), DecimalType(10, 2))
    val nested = If(predicate, checked, CaseWhen(Seq(predicate -> checked), Some(zero)))
    assert(api.extraExpressionConverter(
      ExpressionNames.CHECK_OVERFLOW_IN_TABLE_INSERT,
      CheckOverflowInTableInsert(nested, "target"),
      attrs).isDefined)
    Seq(EvalMode.LEGACY, EvalMode.TRY).foreach {
      mode =>
        val unsafe = nested.copy(falseValue = nested.falseValue.transform {
          case cast: Cast => cast.copy(evalMode = mode)
        })
        assert(api.extraExpressionConverter(
          ExpressionNames.CHECK_OVERFLOW_IN_TABLE_INSERT,
          CheckOverflowInTableInsert(unsafe, "target"),
          attrs).isEmpty)
    }
  }

  test("conditional wrappers do not enable unsupported or unknown value branches") {
    val predicate = AttributeReference("predicate", BooleanType)()
    val text = AttributeReference("text", StringType)()
    val number = AttributeReference("number", IntegerType)()
    val attrs = Seq(predicate, text, number)
    val unsupported = Seq(
      If(predicate, Cast(text, IntegerType, Some("UTC"), EvalMode.ANSI), Literal(0)),
      CaseWhen(Seq(predicate -> Literal(0)), Some(number)),
      If(predicate, Literal("a"), Literal("b"))
    )
    unsupported.foreach {
      child =>
        assert(api.extraExpressionConverter(
          ExpressionNames.CHECK_OVERFLOW_IN_TABLE_INSERT,
          CheckOverflowInTableInsert(child, "target"),
          attrs).isEmpty)
    }
  }

  test("unknown wrapper children are not unwrapped") {
    val attr = AttributeReference("value", LongType)()
    val expression = CheckOverflowInTableInsert(attr, "target")
    assert(api.extraExpressionConverter(
      ExpressionNames.CHECK_OVERFLOW_IN_TABLE_INSERT,
      expression,
      Seq(attr)).isEmpty)
  }
}
