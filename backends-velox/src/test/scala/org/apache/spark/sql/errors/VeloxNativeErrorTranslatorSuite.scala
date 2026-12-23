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

import org.apache.spark.{SparkArithmeticException, SparkArrayIndexOutOfBoundsException, SparkRuntimeException}
import org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException
import org.apache.spark.util.SparkVersionUtil

import org.scalatest.funsuite.AnyFunSuite

import java.util.concurrent.{CompletionException, ExecutionException}

class VeloxNativeErrorTranslatorSuite extends AnyFunSuite {

  private val lengthMessage = "Reason: Exceeds allowed length limitation: 3"

  test("only cast failures are translated through future wrappers") {
    val reason = "Cannot cast INTEGER '128' to TINYINT. Overflow during arithmetic conversion: "
    val diagnostic = "Reason: Duplicate map key was found: 1"
    Seq("", "CAST_OVERFLOW").foreach {
      condition =>
        val native = new GlutenNativeException("cast", reason, diagnostic, condition)
        val wrapped = new ExecutionException(new CompletionException(native))
        val translated = VeloxNativeErrorTranslator.translate(wrapped)
        assert(translated.isInstanceOf[SparkArithmeticException])
        assert(translated.getCause eq native)
        val outer = new CompletionException(translated)
        assert(VeloxNativeErrorTranslator.translate(outer) eq translated)
    }
    val native = new GlutenNativeException("cast", reason, diagnostic)
    val other = new GlutenNativeException("cast", reason, diagnostic, "OTHER_CONDITION")
    assert(VeloxNativeErrorTranslator.translate(other) eq other)
    Seq(
      new GlutenException(reason),
      new GlutenNativeException("other", reason, "native trace"),
      new IllegalStateException("unrelated failure", native)
    ).foreach(e => assert(VeloxNativeErrorTranslator.translate(e) == null))
  }

  test("a wrapped cast diagnostic is not reinterpreted as a duplicate map key") {
    val diagnostic = "Exception: VeloxUserError\nReason: Duplicate map key was found: 1\n"
    val reason = "Cannot cast VARCHAR 'bad' to BOOLEAN. Invalid input"
    Seq("", "CAST_INVALID_INPUT", "CAST_OVERFLOW").foreach {
      condition =>
        val native = new GlutenNativeException("cast", reason, diagnostic, condition)
        Seq(native, new ExecutionException(native), new RuntimeException(null, native)).foreach {
          e => assert(VeloxNativeErrorTranslator.translate(e) eq native)
        }
    }

    val genuine = new ExecutionException(new GlutenException(diagnostic))
    val duplicate =
      VeloxNativeErrorTranslator.translate(genuine).asInstanceOf[SparkRuntimeException]
    assert(duplicate.getErrorClass == "DUPLICATED_MAP_KEY")
    assert(duplicate.getCause eq genuine)
  }

  test("translates by message regardless of the error condition") {
    Seq(
      new GlutenException(lengthMessage),
      new GlutenNativeException("", "length", lengthMessage, "NOT_A_SUPPORTED_CONDITION"),
      new IllegalStateException(null, new GlutenException(lengthMessage))
    ).foreach {
      native =>
        val translated = VeloxNativeErrorTranslator.translate(native)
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
        val translated = VeloxNativeErrorTranslator.translate(native)
        assert(translated.isInstanceOf[SchemaColumnConvertNotSupportedException], reason)
        assert(translated.getCause eq native)
    }
  }

  test("translates a char/varchar length error") {
    val native = new GlutenException("Reason: Exceeds allowed length limitation: 3")
    val translated = VeloxNativeErrorTranslator.translate(native)
    if (SparkVersionUtil.gteSpark35) {
      assert(translated.isInstanceOf[SparkRuntimeException])
      assert(translated.getMessage.startsWith("[EXCEED_LIMIT_LENGTH]"), translated.getMessage)
    } else {
      assert(translated.getMessage == "Exceeds char/varchar type length limitation: 3")
    }
    assert(translated.getCause eq native)
  }

  test("translates a raise_error error") {
    Seq(("Reason: hello\n", "hello", "hello"), ("", null, "null")).foreach {
      case (reasonLine, spark3Message, spark4ErrorMessage) =>
        val native = new GlutenException(
          "Exception: VeloxUserError\nError Source: USER\nError Code: INVALID_ARGUMENT\n" +
            s"${reasonLine}Retriable: False\nContext: raise_error(s)\n")
        val translated = VeloxNativeErrorTranslator.translate(native)
        if (SparkVersionUtil.gteSpark40) {
          assert(translated.isInstanceOf[SparkRuntimeException], native.getMessage)
          val sparkError = translated.asInstanceOf[SparkRuntimeException]
          assert(sparkError.getMessage.startsWith("[USER_RAISED_EXCEPTION]"), sparkError.getMessage)
          assert(sparkError.getMessageParameters.get("errorMessage") == spark4ErrorMessage)
        } else {
          assert(translated.getClass == classOf[RuntimeException], native.getMessage)
          assert(translated.getMessage == spark3Message)
        }
        assert(translated.getCause eq native)
    }
  }

  test("translates a duplicate map key error") {
    Seq("Duplicate map key was found: 1", "Duplicate map key 1 was found.").foreach {
      reason =>
        val native = new GlutenException(s"Exception: VeloxUserError\nReason: $reason\n")
        val translated = VeloxNativeErrorTranslator.translate(native)
        assert(translated.isInstanceOf[SparkRuntimeException], reason)
        val sparkError = translated.asInstanceOf[SparkRuntimeException]
        assert(sparkError.getMessage.startsWith("[DUPLICATED_MAP_KEY]"), sparkError.getMessage)
        assert(sparkError.getMessageParameters.get("key") == "1", reason)
        assert(translated.getCause eq native)
    }
  }

  test("translates a null map key error") {
    val reason = "Reason: Cannot use null as map key!"
    val native = new GlutenException(s"Exception: VeloxUserError\n$reason\nRetriable: False")
    val translated = VeloxNativeErrorTranslator.translate(native)
    assert(translated.isInstanceOf[SparkRuntimeException])
    assert(translated.getMessage.startsWith("[NULL_MAP_KEY]"), translated.getMessage)
    assert(translated.getCause eq native)
  }

  test("translates an array index of zero error") {
    val reason = "Reason: SQL array indices start at 1. Got 0."
    val native = new GlutenException(s"Exception: VeloxUserError\n$reason\nRetriable: False")
    val translated = VeloxNativeErrorTranslator.translate(native)
    assert(translated.isInstanceOf[SparkRuntimeException])
    assert(translated.getMessage.startsWith("[INVALID_INDEX_OF_ZERO]"), translated.getMessage)
    assert(translated.getCause eq native)

    val sliceError = new GlutenException("Reason: SQL array indices start at 1\nRetriable: False")
    assert(VeloxNativeErrorTranslator.translate(sliceError) == null)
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
        val translated = VeloxNativeErrorTranslator.translate(native)
        if (SparkVersionUtil.gteSpark40) {
          assert(translated == null, reason)
        } else {
          assert(translated.isInstanceOf[IllegalArgumentException], reason)
          assert(translated.getMessage == expected)
          assert(translated.getCause eq native)
        }
    }
  }

  test("translates a bitmap position error on Spark 3.5 and later") {
    Seq("32768 vs. 32768" -> "32768", "-1 vs. 0" -> "-1").foreach {
      case (operands, position) =>
        val native = new GlutenException(s"Reason: ($operands) Bitmap position out of bounds")
        val translated = VeloxNativeErrorTranslator.translate(native)
        if (SparkVersionUtil.gteSpark35) {
          assert(translated.isInstanceOf[SparkArrayIndexOutOfBoundsException], operands)
          val sparkError = translated.asInstanceOf[SparkArrayIndexOutOfBoundsException]
          assert(
            sparkError.getMessage.startsWith("[INVALID_BITMAP_POSITION]"),
            sparkError.getMessage)
          assert(sparkError.getMessageParameters.get("bitPosition") == position)
          assert(translated.getCause eq native)
        } else {
          assert(translated == null, operands)
        }
    }
  }

  test("translates an assert_not_null error on Spark 4.x only") {
    val reason = "Reason: Null value appeared in non-nullable field"
    val native = new GlutenException(s"Exception: VeloxUserError\n$reason\nRetriable: False")
    val translated = VeloxNativeErrorTranslator.translate(native)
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

  test("translates a long overflow error") {
    val reason = "Reason: long overflow"
    val native = new GlutenException(s"Exception: VeloxUserError\n$reason\nRetriable: False")
    val translated = VeloxNativeErrorTranslator.translate(native)
    assert(translated.getClass == classOf[ArithmeticException])
    assert(translated.getMessage == "long overflow")
    assert(translated.getCause eq native)
  }

  test("reads the first non-null message in the cause chain") {
    val native = new GlutenException("Reason: Not a valid type for INTEGER")
    val wrapper = new RuntimeException(null, native)
    val translated = VeloxNativeErrorTranslator.translate(wrapper)
    assert(translated.isInstanceOf[SchemaColumnConvertNotSupportedException])
    assert(translated.getCause eq wrapper)

    // Only the first non-null message is read, so a known message deeper in the chain is ignored.
    assert(VeloxNativeErrorTranslator.translate(new RuntimeException("failed", native)) == null)
  }

  test("returns null for an error it does not recognize") {
    assert(
      VeloxNativeErrorTranslator.translate(new GlutenException("Reason: division by zero")) == null)
    assert(VeloxNativeErrorTranslator.translate(new RuntimeException(null: String)) == null)
    assert(VeloxNativeErrorTranslator.translate(null) == null)
  }
}
