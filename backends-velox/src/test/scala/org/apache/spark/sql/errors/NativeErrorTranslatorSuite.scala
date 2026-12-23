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

import org.apache.spark.{QueryContext, SparkArithmeticException}
import org.apache.spark.sql.catalyst.trees.Origin
import org.apache.spark.util.SparkVersionUtil

import org.scalatest.funsuite.AnyFunSuite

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
  private val summary = "== SQL (line 1, position 8) ==\nSELECT a / b FROM t\n       ^^^^^"
  private val queryContexts =
    Array(NativeQueryContext(queryContext, "unused"), NativeQueryContext(queryContext, summary))

  private def taggedError(tag: String): GlutenNativeException =
    new GlutenNativeException("", "division by zero", message, SparkErrorCodes.DivideByZero, tag)

  test("reports the query context that the expression tag identifies") {
    val native = taggedError("2")
    val sparkError =
      NativeErrorTranslator.translate(native, queryContexts).asInstanceOf[SparkArithmeticException]
    assert(sparkError.getQueryContext.toSeq == Seq(queryContext))
    assert(sparkError.getQueryContext.head.fragment == "a / b")
    assert(sparkError.getMessage.endsWith(summary), sparkError.getMessage)
    assert(sparkError.getCause eq native)
  }

  test("reports no query context for a tag that identifies none") {
    Seq("", "0", "-1", "3", "abc", " 1", "1.0", "99999999999").foreach {
      tag =>
        val sparkError = NativeErrorTranslator
          .translate(taggedError(tag), queryContexts)
          .asInstanceOf[SparkArithmeticException]
        assert(sparkError.getQueryContext.isEmpty, tag)
        assert(!sparkError.getMessage.contains("== SQL"), tag)
    }
    Seq(null, Array.empty[NativeQueryContext]).foreach {
      contexts =>
        val sparkError =
          NativeErrorTranslator.translate(taggedError("1"), contexts)
        assert(sparkError.asInstanceOf[SparkArithmeticException].getQueryContext.isEmpty)
    }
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
