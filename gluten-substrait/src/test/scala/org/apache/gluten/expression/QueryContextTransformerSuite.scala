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

import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression.QueryContextNode

import org.apache.spark.QueryContext
import org.apache.spark.sql.catalyst.expressions.{Add, Literal}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.trees.{Origin, SQLQueryContext}
import org.apache.spark.sql.errors.NativeQueryContexts

import org.scalatest.funsuite.AnyFunSuite

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}
import java.nio.charset.StandardCharsets

class QueryContextTransformerSuite extends AnyFunSuite {

  // The query contexts of the additions in "SELECT c0 + c1 + ... + c<columns - 1> FROM t", as the
  // Spark parser sets them. The fragment of each addition spans from c0 to its right operand, so
  // the summaries of all of them have a total size quadratic in the number of columns.
  private def sumContexts(columns: Int): Seq[SQLQueryContext] = {
    val sql = (0 until columns).map(i => s"c$i").mkString("SELECT ", " + ", " FROM t")
    val contexts = CatalystSqlParser.parsePlan(sql).expressions.flatMap(_.collect {
      case a: Add => a.origin.context
    })
    contexts.map {
      case c: SQLQueryContext => c
      case c => fail(s"Expected a SQL query context, got $c")
    }
  }

  private def tagged(queryContext: QueryContext): QueryContextTransformer =
    QueryContextTransformer(
      GenericExpressionTransformer(
        "add",
        Seq(LiteralTransformer(1), LiteralTransformer(2)),
        Add(Literal(1), Literal(2))),
      queryContext)

  private def isSummaryRendered(context: SQLQueryContext): Boolean = {
    // The field of the lazy summary, which stays null until the summary is rendered.
    val field = classOf[SQLQueryContext].getDeclaredField("summary")
    field.setAccessible(true)
    field.get(context) != null
  }

  private def serialize(value: AnyRef): Array[Byte] = {
    val bytes = new ByteArrayOutputStream()
    val out = new ObjectOutputStream(bytes)
    out.writeObject(value)
    out.close()
    bytes.toByteArray
  }

  private def deserialize[T](bytes: Array[Byte]): T =
    new ObjectInputStream(new ByteArrayInputStream(bytes)).readObject().asInstanceOf[T]

  private def summaryOf(context: QueryContext): String = context match {
    case c: SQLQueryContext => c.summary
    case _ => ""
  }

  test("tags the expression without rendering the summary of its query context") {
    val queryContext = sumContexts(2).head
    assert(queryContext.sqlText.contains("SELECT c0 + c1 FROM t"))
    val context = new SubstraitContext
    val node = tagged(queryContext).doTransform(context)
    assert(node.isInstanceOf[QueryContextNode])
    assert(!isSummaryRendered(queryContext))
    assert(context.registeredQueryContexts.size == 1)
    assert(context.registeredQueryContexts.get(1).contains(queryContext))
    assert(!isSummaryRendered(queryContext))
  }

  test("ships each SQL text once and no summary for a sum of 500 columns") {
    val queryContexts = sumContexts(500)
    assert(queryContexts.size == 499)
    val sqlText = queryContexts.head.sqlText.get
    val context = new SubstraitContext
    queryContexts.foreach(c => tagged(c).doTransform(context))
    assert(queryContexts.forall(!isSummaryRendered(_)))

    val shipped = serialize(context).length - serialize(new SubstraitContext).length
    // The summaries of these contexts have about 1.7 MB in total.
    assert(shipped < 4 * sqlText.length + 32 * queryContexts.size, s"shipped $shipped bytes")
    val bytes = serialize(context.registeredQueryContexts)
    assert(!new String(bytes, StandardCharsets.ISO_8859_1).contains("== SQL"))

    val received = deserialize[NativeQueryContexts](bytes)
    assert(received.size == queryContexts.size)
    queryContexts.zipWithIndex.foreach {
      case (queryContext, i) =>
        val restored = received.get(i + 1).get
        assert(restored == queryContext)
        assert(summaryOf(restored) == queryContext.summary)
    }
  }

  test("gives equal query contexts one ID") {
    val contexts = new NativeQueryContexts
    val queryContext = sumContexts(3).head
    val other = sumContexts(3)(1)
    val viewContext = SQLQueryContext(
      Some(2),
      Some(0),
      Some(1),
      Some(3),
      Some("x\n a / b"),
      Some("VIEW"),
      Some("v"))
    val withoutText = Origin(line = Some(1), startPosition = Some(0)).context
    assert(contexts.register(queryContext) == 1)
    assert(contexts.register(other) == 2)
    assert(contexts.register(queryContext.copy()) == 1)
    assert(contexts.register(viewContext) == 3)
    assert(contexts.register(withoutText) == 4)

    // The IDs of the contexts registered before shipping are kept by the received registry.
    val received = deserialize[NativeQueryContexts](serialize(contexts))
    assert(received.register(other) == 2)
    assert(received.register(sumContexts(4).head) == 5)
    Seq(queryContext, other, viewContext, withoutText).zipWithIndex.foreach {
      case (c, i) => assert(received.get(i + 1).contains(c))
    }
    Seq(0, -1, 6, Int.MaxValue).foreach(id => assert(received.get(id).isEmpty, id))
  }
}
