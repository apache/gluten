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

import org.apache.spark.{SparkArithmeticException, SparkRuntimeException}
import org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException
import org.apache.spark.util.SparkVersionUtil

import org.scalatest.funsuite.AnyFunSuite

class NativeErrorTranslatorSuite extends AnyFunSuite {

  private val message = "Exception: VeloxUserError\nReason: (0 vs. 0) division by zero"
  private val lengthMessage = "Reason: Exceeds allowed length limitation: 3"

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

  test("translates error condition only on the native error itself") {
    val native = nativeError(SparkErrorCodes.DivideByZero)
    assert(NativeErrorTranslator.translate(new IllegalStateException("failed", native)) == null)
    assert(NativeErrorTranslator.translate(new GlutenException("wrapped", native)) == null)
  }

  test("does not translate an error without an error condition or a known message") {
    val withCodeInMessage = s"Error Code: ${SparkErrorCodes.DivideByZero}\n$message"
    assert(NativeErrorTranslator.translate(new GlutenException(withCodeInMessage)) == null)
    assert(NativeErrorTranslator.translate(new RuntimeException(withCodeInMessage)) == null)
    assert(
      NativeErrorTranslator.translate(
        new GlutenNativeException("", "division by zero", message)) == null)
  }

  test("returns null for unsupported error conditions without a known message") {
    Seq("NOT_A_SUPPORTED_CONDITION", "").foreach {
      condition =>
        val native = nativeError(condition)
        assert(NativeErrorTranslator.translate(native) == null, condition)
    }
  }

  test("falls back to the message for errors without a supported error condition") {
    Seq(
      new GlutenException(lengthMessage),
      nativeError("NOT_A_SUPPORTED_CONDITION", lengthMessage),
      new IllegalStateException(null, new GlutenException(lengthMessage))
    ).foreach {
      native =>
        val translated = NativeErrorTranslator.translate(native)
        if (SparkVersionUtil.gteSpark35) {
          assert(translated.isInstanceOf[SparkRuntimeException], native)
          assert(translated.getMessage.startsWith("[EXCEED_LIMIT_LENGTH]"), translated.getMessage)
        } else {
          assert(translated.getMessage == "Exceeds char/varchar type length limitation: 3")
        }
        assert(translated.getCause eq native)
    }
  }

  test("translates a type conversion error") {
    Seq("not allowed for requested type", "Not a valid type for INTEGER").foreach {
      reason =>
        val native = new GlutenException(s"Reason: $reason")
        val translated = NativeErrorTranslator.translate(native)
        assert(translated.isInstanceOf[SchemaColumnConvertNotSupportedException], reason)
        assert(translated.getCause eq native)
    }
  }

  test("translates a char/varchar length error") {
    val native = new GlutenException("Reason: Exceeds allowed length limitation: 3")
    val translated = NativeErrorTranslator.translate(native)
    if (SparkVersionUtil.gteSpark35) {
      assert(translated.isInstanceOf[SparkRuntimeException])
      assert(translated.getMessage.startsWith("[EXCEED_LIMIT_LENGTH]"), translated.getMessage)
    } else {
      assert(translated.getMessage == "Exceeds char/varchar type length limitation: 3")
    }
    assert(translated.getCause eq native)
  }

  test("translates a duplicate map key error") {
    Seq("Duplicate map key was found: 1", "Duplicate map key 1 was found.").foreach {
      reason =>
        val native = new GlutenException(s"Exception: VeloxUserError\nReason: $reason\n")
        val translated = NativeErrorTranslator.translate(native)
        assert(translated.isInstanceOf[SparkRuntimeException], reason)
        val sparkError = translated.asInstanceOf[SparkRuntimeException]
        assert(sparkError.getMessage.startsWith("[DUPLICATED_MAP_KEY]"), sparkError.getMessage)
        assert(sparkError.getMessageParameters.get("key") == "1", reason)
        assert(translated.getCause eq native)
    }
  }

  test("translates a getbit position error on Spark 3.x only") {
    Seq(
      "(-1 vs. 0) The value of 'pos' argument must be greater than or equal to zero." ->
        "Invalid bit position: -1 is less than zero",
      "(64 vs. 63) The value of 'pos' argument must not exceed the number of bits in 'x' - 1." ->
        "Invalid bit position: 64 exceeds the bit upper limit"
    ).foreach {
      case (reason, expected) =>
        val native = new GlutenException(s"Reason: $reason")
        val translated = NativeErrorTranslator.translate(native)
        if (SparkVersionUtil.gteSpark40) {
          assert(translated == null, reason)
        } else {
          assert(translated.isInstanceOf[IllegalArgumentException], reason)
          assert(translated.getMessage == expected)
          assert(translated.getCause eq native)
        }
    }
  }

  test("translates an assert_not_null error on Spark 4.x only") {
    val reason = "Reason: Null value appeared in non-nullable field"
    val native = new GlutenException(s"Exception: VeloxUserError\n$reason\nRetriable: False")
    val translated = NativeErrorTranslator.translate(native)
    if (SparkVersionUtil.gteSpark40) {
      assert(translated.isInstanceOf[SparkRuntimeException])
      assert(
        translated.getMessage.startsWith("[NOT_NULL_ASSERT_VIOLATION]"),
        translated.getMessage)
      assert(translated.getCause eq native)
    } else {
      assert(translated == null)
    }
  }

  test("reads the first non-null message in the cause chain") {
    val native = new GlutenException("Reason: Not a valid type for INTEGER")
    val wrapper = new RuntimeException(null, native)
    val translated = NativeErrorTranslator.translate(wrapper)
    assert(translated.isInstanceOf[SchemaColumnConvertNotSupportedException])
    assert(translated.getCause eq wrapper)

    // Only the first non-null message is read, so a known message deeper in the chain is ignored.
    assert(NativeErrorTranslator.translate(new RuntimeException("failed", native)) == null)
  }

  test("returns null for an error it does not recognize") {
    assert(NativeErrorTranslator.translate(new GlutenException("Reason: division by zero")) == null)
    assert(NativeErrorTranslator.translate(new RuntimeException(null: String)) == null)
    assert(NativeErrorTranslator.translate(null) == null)
  }
}
