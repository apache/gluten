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
package org.apache.spark.sql.errors

import org.apache.gluten.exception.{GlutenException, GlutenNativeException}
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.{QueryContext, SparkArithmeticException}
import org.apache.spark.sql.catalyst.trees.{Origin, SQLQueryContext}
import org.apache.spark.util.SparkVersionUtil

import org.scalatest.funsuite.AnyFunSuite

import java.util.function.{Function => JFunction}

class NativeErrorTranslatorSuite extends AnyFunSuite with NativeErrorTranslatorAssertions {

  override protected def translate(error: Throwable): RuntimeException =
    NativeErrorTranslator.translate(error)

  private val message = "Exception: VeloxUserError\nReason: (0 vs. 0) division by zero"

  private def nativeError(condition: String, diagnostic: String = message): GlutenNativeException =
    new GlutenNativeException("", "division by zero", diagnostic, condition)

  test("translates DIVIDE_BY_ZERO to SparkArithmeticException") {
    val native = nativeError(SparkErrorCodes.DivideByZero)
    val translated = NativeErrorTranslator.translate(native)
    assert(translated.isInstanceOf[SparkArithmeticException])
    val sparkError = translated.asInstanceOf[SparkArithmeticException]
    assert(sparkError.getMessage.startsWith("[DIVIDE_BY_ZERO]"), sparkError.getMessage)
    assert(sparkError.getSqlState == "22012")
    assert(sparkError.getMessageParameters.get("config") == "\"spark.sql.ansi.enabled\"")
    assert(sparkError.getCause eq native)
    // PySpark reads every query context entry, so a null entry fails the Python error conversion.
    assert(sparkError.getQueryContext.isEmpty)
  }

  test("translates REMAINDER_BY_ZERO to the condition of the Spark version") {
    // Spark 4.0 and earlier raise DIVIDE_BY_ZERO for a remainder by zero.
    val condition =
      if (SparkVersionUtil.gteSpark41) SparkErrorCodes.RemainderByZero
      else SparkErrorCodes.DivideByZero
    assertTranslated(
      nativeError(SparkErrorCodes.RemainderByZero),
      classOf[SparkArithmeticException],
      condition,
      Map("config" -> ansiConfig))
  }

  test("translates INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION on Spark 4.0+") {
    val native = nativeError(SparkErrorCodes.IntervalArithmeticOverflowWithoutSuggestion)
    if (SparkVersionUtil.gteSpark40) {
      assertTranslated(
        native,
        classOf[SparkArithmeticException],
        SparkErrorCodes.IntervalArithmeticOverflowWithoutSuggestion,
        Map.empty)
    } else {
      // Spark 3.x has no sub-conditions of INTERVAL_ARITHMETIC_OVERFLOW.
      assertNotTranslated(native)
    }
  }

  private val queryContext: QueryContext =
    Origin(
      line = Some(1),
      startPosition = Some(7),
      startIndex = Some(7),
      stopIndex = Some(11),
      sqlText = Some("SELECT a / b FROM t")).context
  private val otherQueryContext: QueryContext =
    Origin(
      line = Some(1),
      startPosition = Some(7),
      startIndex = Some(7),
      stopIndex = Some(7),
      sqlText = Some("SELECT a / b FROM t")).context
  private val queryContexts = {
    val contexts = new NativeQueryContexts
    contexts.register(otherQueryContext)
    contexts.register(queryContext)
    contexts
  }

  // Renders summaries as Gluten does, through the shim, and counts the rendered ones.
  private class Summaries extends JFunction[QueryContext, String] {
    var rendered = 0
    override def apply(context: QueryContext): String = {
      rendered += 1
      SparkShimLoader.getSparkShims.getQueryContextSummary(context)
    }
  }

  private def taggedError(tag: String): GlutenNativeException =
    new GlutenNativeException("", "division by zero", message, SparkErrorCodes.DivideByZero, tag)

  test("reports the query context that the expression tag identifies") {
    val native = taggedError("2")
    val summaries = new Summaries
    val sparkError = NativeErrorTranslator
      .translate(native, queryContexts, summaries)
      .asInstanceOf[SparkArithmeticException]
    assert(sparkError.getQueryContext.toSeq == Seq(queryContext))
    assert(sparkError.getQueryContext.head.fragment == "a / b")
    val header =
      if (SparkVersionUtil.gteSpark40) "== SQL (line 1, position 8) =="
      else "== SQL(line 1, position 8) =="
    assert(
      sparkError.getMessage.contains(s"$header\nSELECT a / b FROM t\n       ^^^^^"),
      sparkError.getMessage)
    assert(sparkError.getCause eq native)
    assert(summaries.rendered == 1)
  }

  test("renders no summary unless a native error with a query context is translated") {
    val summaries = new Summaries
    assert(NativeErrorTranslator.translate(
      new RuntimeException("failed"),
      queryContexts,
      summaries) == null)
    assert(NativeErrorTranslator.translate(
      nativeError("NOT_A_SUPPORTED_CONDITION"),
      queryContexts,
      summaries) == null)
    NativeErrorTranslator.translate(
      nativeError(SparkErrorCodes.DivideByZero),
      queryContexts,
      summaries)
    NativeErrorTranslator.translate(taggedError("3"), queryContexts, summaries)
    assert(summaries.rendered == 0)
  }

  test("translates to the message of vanilla Spark for SQL query contexts") {
    // The positions are 0-based; Spark prints the position plus 1.
    val sqlContexts: Seq[SQLQueryContext] = Seq(
      queryContext.asInstanceOf[SQLQueryContext],
      SQLQueryContext(
        Some(2),
        Some(4),
        Some(30),
        Some(37),
        Some("SELECT id\nFROM (SELECT 1 / 0 AS id) t\nWHERE id > 0"),
        None,
        None),
      SQLQueryContext(
        Some(1),
        Some(16),
        Some(16),
        Some(20),
        Some("SELECT a, b, c, a / b, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, t FROM t"),
        Some("VIEW"),
        Some("spark_catalog.default.v")
      )
    )
    val contexts = new NativeQueryContexts
    sqlContexts.foreach {
      sqlContext =>
        val id = contexts.register(sqlContext)
        val vanilla = QueryExecutionErrors.divideByZeroError(sqlContext)
        val sparkError = NativeErrorTranslator
          .translate(taggedError(id.toString), contexts, new Summaries)
          .asInstanceOf[SparkArithmeticException]
        assert(sparkError.getMessage == vanilla.getMessage)
        assert(sparkError.getQueryContext.toSeq == Seq(sqlContext))
        assert(sparkError.getQueryContext.toSeq == vanilla.asInstanceOf[
          SparkArithmeticException].getQueryContext.toSeq)
    }
  }

  test("translates to the message of vanilla Spark for DataFrame query contexts") {
    assume(SparkVersionUtil.gteSpark40, "Spark 3.x has no DataFrame query context")
    val stackTrace = Seq(
      new StackTraceElement("org.apache.spark.sql.Column", "divide", "Column.scala", 100),
      new StackTraceElement("com.example.App", "main", "App.scala", 42))
    // DataFrameQueryContext is only in Spark 4.0+, so it is created by reflection.
    val dataFrameContext = Class
      .forName("org.apache.spark.sql.catalyst.trees.DataFrameQueryContext")
      .getConstructor(classOf[Seq[_]], classOf[Option[_]])
      .newInstance(stackTrace, None)
      .asInstanceOf[QueryContext]
    val contexts = new NativeQueryContexts
    val id = contexts.register(dataFrameContext)
    val vanilla = QueryExecutionErrors.getClass
      .getMethod("divideByZeroError", classOf[QueryContext])
      .invoke(QueryExecutionErrors, dataFrameContext)
      .asInstanceOf[SparkArithmeticException]
    val summaries = new Summaries
    val sparkError = NativeErrorTranslator
      .translate(taggedError(id.toString), contexts, summaries)
      .asInstanceOf[SparkArithmeticException]
    assert(vanilla.getMessage.contains("== DataFrame =="), vanilla.getMessage)
    assert(sparkError.getMessage == vanilla.getMessage)
    assert(sparkError.getQueryContext.toSeq == Seq(dataFrameContext))
    assert(summaries.rendered == 1)
  }

  test("reports no query context for a tag that identifies none") {
    Seq("", "0", "-1", "3", "abc", " 1", "1.0", "99999999999").foreach {
      tag =>
        val sparkError = NativeErrorTranslator
          .translate(taggedError(tag), queryContexts, new Summaries)
          .asInstanceOf[SparkArithmeticException]
        assert(sparkError.getQueryContext.isEmpty, tag)
        assert(!sparkError.getMessage.contains("== SQL"), tag)
    }
    Seq(null, new NativeQueryContexts).foreach {
      contexts =>
        val sparkError =
          NativeErrorTranslator.translate(taggedError("1"), contexts, new Summaries)
        assert(sparkError.asInstanceOf[SparkArithmeticException].getQueryContext.isEmpty)
    }
    val sparkError = NativeErrorTranslator.translate(taggedError("1"), queryContexts, null)
    assert(sparkError.asInstanceOf[SparkArithmeticException].getQueryContext.isEmpty)
  }

  test("translates error condition only on the native error itself") {
    val native = nativeError(SparkErrorCodes.DivideByZero)
    assert(NativeErrorTranslator.translate(new IllegalStateException("failed", native)) == null)
    assert(NativeErrorTranslator.translate(new GlutenException("wrapped", native)) == null)
  }

  test("does not translate an error without an error condition") {
    val withCodeInMessage = s"Error Code: ${SparkErrorCodes.DivideByZero}\n$message"
    assert(NativeErrorTranslator.translate(new GlutenException(withCodeInMessage)) == null)
    assert(NativeErrorTranslator.translate(new RuntimeException(withCodeInMessage)) == null)
    assert(
      NativeErrorTranslator.translate(
        new GlutenNativeException("", "division by zero", message)) == null)
    assert(NativeErrorTranslator.translate(null) == null)
  }

  test("returns null for unsupported error conditions") {
    Seq("NOT_A_SUPPORTED_CONDITION", SparkErrorCodes.ArithmeticOverflow, "").foreach {
      condition =>
        val native = nativeError(condition)
        assert(NativeErrorTranslator.translate(native) == null, condition)
    }
  }

  test("does not translate by message") {
    val lengthMessage = "Reason: Exceeds allowed length limitation: 3"
    assert(NativeErrorTranslator.translate(new GlutenException(lengthMessage)) == null)
    assert(
      NativeErrorTranslator.translate(nativeError("NOT_A_SUPPORTED_CONDITION", lengthMessage)) ==
        null)
  }
}
