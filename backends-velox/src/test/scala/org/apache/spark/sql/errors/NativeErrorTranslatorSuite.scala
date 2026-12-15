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

import org.apache.spark.SparkArithmeticException
import org.apache.spark.util.SparkVersionUtil

import org.scalatest.funsuite.AnyFunSuite

class NativeErrorTranslatorSuite extends AnyFunSuite {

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
    val native = nativeError(SparkErrorCodes.RemainderByZero)
    val translated = NativeErrorTranslator.translate(native)
    assert(translated.isInstanceOf[SparkArithmeticException])
    val sparkError = translated.asInstanceOf[SparkArithmeticException]
    // Spark 4.0 and earlier raise DIVIDE_BY_ZERO for a remainder by zero.
    val condition =
      if (SparkVersionUtil.gteSpark41) SparkErrorCodes.RemainderByZero
      else SparkErrorCodes.DivideByZero
    assert(sparkError.getMessage.startsWith(s"[$condition]"), sparkError.getMessage)
    assert(sparkError.getMessageParameters.get("config") == "\"spark.sql.ansi.enabled\"")
    assert(sparkError.getCause eq native)
    assert(sparkError.getQueryContext.isEmpty)
  }

  test("translates INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION on Spark 4.0+") {
    val native = nativeError(SparkErrorCodes.IntervalArithmeticOverflowWithoutSuggestion)
    val translated = NativeErrorTranslator.translate(native)
    if (SparkVersionUtil.gteSpark40) {
      assert(translated.isInstanceOf[SparkArithmeticException])
      val sparkError = translated.asInstanceOf[SparkArithmeticException]
      assert(
        sparkError.getMessage.startsWith("[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION]"),
        sparkError.getMessage)
      assert(sparkError.getMessageParameters.isEmpty)
      assert(sparkError.getCause eq native)
      assert(sparkError.getQueryContext.isEmpty)
    } else {
      // Spark 3.x has no sub-conditions of INTERVAL_ARITHMETIC_OVERFLOW.
      assert(translated == null)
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
