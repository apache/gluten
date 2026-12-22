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
package org.apache.gluten.expression

import org.apache.gluten.backendsapi.bolt.BoltSparkPlanExecApi
import org.apache.gluten.execution.{GenerateExecTransformer, PullOutGenerateProjectHelper}

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.execution.{GenerateExec, LeafExecNode, ProjectExec}
import org.apache.spark.sql.types.{ArrayType, StringType}

import org.scalatest.funsuite.AnyFunSuite

class BoltJsonTupleProjectSuite extends AnyFunSuite {
  private case class InputPlan(attrs: Seq[Attribute]) extends LeafExecNode {
    override def output: Seq[Attribute] = attrs
    override protected def doExecute(): RDD[InternalRow] =
      throw new UnsupportedOperationException("Plan-only regression")
  }

  for {
    keys <- Seq(Seq("test"), Seq("first", "second", "third"))
    outer <- Seq(false, true)
  } {
    test(s"json_tuple with ${keys.size} fields and outer=$outer stays native without pre/post") {
      val json = AttributeReference("json", StringType)()
      val output = keys.indices.map(i => AttributeReference(s"c$i", StringType)())
      val original = GenerateExec(
        JsonTuple(Seq(json) ++ keys.map(Literal(_))),
        Nil,
        outer,
        output,
        InputPlan(Seq(json)))
      val pre = PullOutGenerateProjectHelper.pullOutPreProject(original)
      assert(pre eq original)
      val gen = pre.asInstanceOf[GenerateExec]
      assert(gen.generator.isInstanceOf[JsonTuple])
      assert(!gen.generator.isInstanceOf[JsonTupleExplode])
      assert(gen.generator.find(_.isInstanceOf[GetJsonObject]).isEmpty)
      val post = new BoltSparkPlanExecApi().genPostProjectForGenerate(gen)
      assert(post eq pre)
    }
  }

  for (
    (desc, jsonExpr) <- Seq(
      "non-attribute expression" -> StringTrim(AttributeReference("json", StringType)()),
      "literal json" -> Literal("""{"a":"1","b":"2"}""")
    )
  ) {
    test(s"json_tuple with $desc pulls out only jsonObj into pre-project") {
      val jsonAttr = AttributeReference("json", StringType)()
      val expr = jsonExpr match {
        case StringTrim(_, None) => StringTrim(jsonAttr)
        case other => other
      }
      val keyLiterals = Seq(Literal("a"), Literal("b"))
      val output = keyLiterals.indices.map(i => AttributeReference(s"c$i", StringType)())
      val input = InputPlan(Seq(jsonAttr))
      val original = GenerateExec(JsonTuple(expr +: keyLiterals), Nil, false, output, input)

      val pre = PullOutGenerateProjectHelper.pullOutPreProject(original).asInstanceOf[GenerateExec]
      assert(pre.generator.isInstanceOf[JsonTuple])
      assert(!pre.generator.isInstanceOf[JsonTupleExplode])
      assert(pre.generator.find(_.isInstanceOf[GetJsonObject]).isEmpty)
      assert(pre.generator.children.head.isInstanceOf[AttributeReference])
      assert(pre.generator.children.tail == keyLiterals)
      assert(pre.child.isInstanceOf[ProjectExec])
      val project = pre.child.asInstanceOf[ProjectExec]
      assert(project.child eq input)
      assert(project.projectList.last.asInstanceOf[Alias].child == expr)
      assert(project.projectList.last.toAttribute.exprId ==
        pre.generator.children.head.asInstanceOf[AttributeReference].exprId)

      val post = new BoltSparkPlanExecApi().genPostProjectForGenerate(pre)
      assert(post eq pre)
    }
  }

  test("validateJsonTuple accepts distinct constant keys and multiple null keys") {
    val json = AttributeReference("json", StringType)()
    assert(GenerateExecTransformer.validateJsonTuple(
      JsonTuple(Seq(json, Literal("a"), Literal("b")))).ok())
    assert(GenerateExecTransformer.validateJsonTuple(
      JsonTuple(Seq(
        json,
        Literal(null, StringType),
        Literal("b"),
        Literal(null, StringType),
        Literal("a")))).ok())
  }

  test("validateJsonTuple rejects empty, duplicate, and non-literal keys") {
    val json = AttributeReference("json", StringType)()
    val keyCol = AttributeReference("key_col", StringType)()
    assert(!GenerateExecTransformer.validateJsonTuple(JsonTuple(Seq(json))).ok())
    assert(!GenerateExecTransformer.validateJsonTuple(
      JsonTuple(Seq(json, Literal("a"), Literal("a")))).ok())
    assert(!GenerateExecTransformer.validateJsonTuple(
      JsonTuple(Seq(json, keyCol))).ok())
    assert(!GenerateExecTransformer.validateJsonTuple(
      JsonTuple(Seq(json, Concat(Seq(Literal("k"), keyCol))))).ok())
  }

  test("ordinary explode retains existing native generator output order") {
    val array = AttributeReference("array", ArrayType(StringType))()
    val original = GenerateExec(
      Explode(array),
      Nil,
      false,
      Seq(AttributeReference("value", StringType)()),
      InputPlan(Seq(array)))
    assert(new BoltSparkPlanExecApi().genPostProjectForGenerate(original) eq original)
  }
}
