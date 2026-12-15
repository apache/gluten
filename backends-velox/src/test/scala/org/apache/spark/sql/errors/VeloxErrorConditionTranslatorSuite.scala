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

import org.apache.gluten.exception.GlutenNativeException

import org.apache.spark.{SparkArithmeticException, SparkDateTimeException, SparkIllegalArgumentException, SparkThrowable}
import org.apache.spark.util.SparkVersionUtil

import org.scalatest.funsuite.AnyFunSuite

class VeloxErrorConditionTranslatorSuite extends AnyFunSuite {

  private val ansiConfig = "\"spark.sql.ansi.enabled\""

  private def nativeError(
      condition: String,
      reason: String,
      functionName: String = ""): GlutenNativeException =
    new GlutenNativeException(
      functionName,
      reason,
      s"Exception: VeloxUserError\nReason: $reason\nRetriable: False",
      condition)

  // Asserts that the native error is translated into `sparkErrorClass` with the condition and
  // message parameters that Spark raises, and keeps the native error as its cause.
  private def assertTranslated(
      native: GlutenNativeException,
      sparkErrorClass: Class[_],
      condition: String,
      parameters: Map[String, String]): Unit = {
    val translated = VeloxNativeErrorTranslator.translate(native)
    assert(translated != null, native.getReason)
    assert(translated.getClass == sparkErrorClass, native.getReason)
    assert(translated.getMessage.startsWith(s"[$condition]"), translated.getMessage)
    val sparkError = translated.asInstanceOf[SparkThrowable]
    val actualParameters = sparkError.getMessageParameters
    assert(actualParameters.size == parameters.size, actualParameters)
    parameters.foreach {
      case (name, value) => assert(actualParameters.get(name) == value, actualParameters)
    }
    assert(translated.getCause eq native)
    assert(sparkError.getQueryContext.isEmpty)
  }

  private def assertNotTranslated(native: GlutenNativeException): Unit =
    assert(VeloxNativeErrorTranslator.translate(native) == null, native.getReason)

  // Spark 4.2+ reports a JDK overflow message such as "integer overflow" as "overflow".
  private def overflowMessage(message: String): String =
    if (SparkVersionUtil.gteSpark42 && message.endsWith(" overflow")) "overflow" else message

  test("translates ARITHMETIC_OVERFLOW") {
    Seq(
      ("abs", "Arithmetic overflow: abs(-2147483648)", "integer overflow"),
      ("unaryminus", "Arithmetic overflow: -(-9223372036854775808)", "long overflow"),
      ("round", "Arithmetic overflow: round(2147483647, -1)", "Overflow"),
      ("ceil", "Arithmetic overflow: ceil(1e+19)", "long overflow"),
      ("floor", "Arithmetic overflow: floor(-1e+19)", "long overflow")
    ).foreach {
      case (function, reason, message) =>
        assertTranslated(
          nativeError(SparkErrorCodes.ArithmeticOverflow, reason, function),
          classOf[SparkArithmeticException],
          SparkErrorCodes.ArithmeticOverflow,
          Map("message" -> overflowMessage(message), "alternative" -> "", "config" -> ansiConfig)
        )
    }
  }

  test("translates ARITHMETIC_OVERFLOW of a TINYINT or SMALLINT on Spark 4.0+") {
    Seq(
      ("Arithmetic overflow: abs(-128)", "byte overflow"),
      ("Arithmetic overflow: -(-32768)", "short overflow")
    ).foreach {
      case (reason, message) =>
        val native = nativeError(SparkErrorCodes.ArithmeticOverflow, reason)
        if (SparkVersionUtil.gteSpark40) {
          assertTranslated(
            native,
            classOf[SparkArithmeticException],
            SparkErrorCodes.ArithmeticOverflow,
            Map("message" -> overflowMessage(message), "alternative" -> "", "config" -> ansiConfig)
          )
        } else {
          // Spark 3.x raises an error without the ARITHMETIC_OVERFLOW condition.
          assertNotTranslated(native)
        }
    }
  }

  test("does not translate ARITHMETIC_OVERFLOW with an unrecognized reason") {
    Seq(
      "Arithmetic overflow: abs(5)",
      "Arithmetic overflow: sqrt(-1)",
      "overflow",
      ""
    ).foreach {
      reason => assertNotTranslated(nativeError(SparkErrorCodes.ArithmeticOverflow, reason))
    }
  }

  test("translates CANNOT_PARSE_TIMESTAMP of unix_timestamp and to_unix_timestamp on Spark 4.0+") {
    val reason = "Invalid date format: '2020-13-01'"
    Seq("unix_timestamp", "to_unix_timestamp").foreach {
      function =>
        val native = nativeError(SparkErrorCodes.CannotParseTimestamp, reason, function)
        if (SparkVersionUtil.gteSpark40) {
          assertTranslated(
            native,
            classOf[SparkDateTimeException],
            SparkErrorCodes.CannotParseTimestamp,
            Map("message" -> reason, "func" -> "`try_to_timestamp`"))
        } else {
          // Spark 3.x reports the ANSI config instead of a function to try.
          assertNotTranslated(native)
        }
    }
    // The function to try depends on the Spark function, which is unknown here.
    assertNotTranslated(nativeError(SparkErrorCodes.CannotParseTimestamp, reason, "to_timestamp"))
    assertNotTranslated(nativeError(SparkErrorCodes.CannotParseTimestamp, reason))
  }

  test("translates DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION to the Spark version's") {
    val reason = "Invalid value for hour, must be in [0, 24): 25"
    val native = nativeError(SparkErrorCodes.DatetimeFieldOutOfBoundsWithoutSuggestion, reason)
    if (SparkVersionUtil.gteSpark43) {
      assertTranslated(
        native,
        classOf[SparkDateTimeException],
        SparkErrorCodes.DatetimeFieldOutOfBoundsWithoutSuggestion,
        Map("rangeMessage" -> reason))
    } else if (SparkVersionUtil.gteSpark41) {
      assertTranslated(
        native,
        classOf[SparkDateTimeException],
        "DATETIME_FIELD_OUT_OF_BOUNDS.WITH_SUGGESTION",
        Map("rangeMessage" -> reason, "ansiConfig" -> ansiConfig))
    } else if (SparkVersionUtil.gteSpark40) {
      assertTranslated(
        native,
        classOf[SparkDateTimeException],
        "DATETIME_FIELD_OUT_OF_BOUNDS",
        Map("rangeMessage" -> reason, "ansiConfig" -> ansiConfig))
    } else {
      assertNotTranslated(native)
    }
  }

  test("translates ILLEGAL_DAY_OF_WEEK on Spark 4.0+") {
    val native =
      nativeError(SparkErrorCodes.IllegalDayOfWeek, "Illegal input for day of week: xx", "next_day")
    if (SparkVersionUtil.gteSpark40) {
      assertTranslated(
        native,
        classOf[SparkIllegalArgumentException],
        SparkErrorCodes.IllegalDayOfWeek,
        Map("string" -> "xx"))
    } else {
      assertNotTranslated(native)
    }
    assertNotTranslated(nativeError(SparkErrorCodes.IllegalDayOfWeek, "xx"))
  }

  test("translates INVALID_FRACTION_OF_SECOND on Spark 4.0+") {
    val native = nativeError(
      SparkErrorCodes.InvalidFractionOfSecond,
      "Invalid value for second, must be in [0, 60] with 0 microseconds at 60: 60.007000")
    if (SparkVersionUtil.gteSpark40) {
      // Spark reports the seconds as a double.
      assertTranslated(
        native,
        classOf[SparkDateTimeException],
        SparkErrorCodes.InvalidFractionOfSecond,
        Map("secAndMicros" -> "60.007"))
    } else {
      assertNotTranslated(native)
    }
    assertNotTranslated(nativeError(SparkErrorCodes.InvalidFractionOfSecond, "60"))
  }

  test("translates INVALID_TIMEZONE on Spark 4.0+") {
    val native = nativeError(SparkErrorCodes.InvalidTimezone, "Unknown time zone: 'Mars/Base'")
    if (SparkVersionUtil.gteSpark40) {
      assertTranslated(
        native,
        classOf[SparkDateTimeException],
        SparkErrorCodes.InvalidTimezone,
        Map("timeZone" -> "Mars/Base"))
    } else {
      assertNotTranslated(native)
    }
    assertNotTranslated(nativeError(SparkErrorCodes.InvalidTimezone, "Mars/Base"))
  }

  test("translates by message an error with an unsupported or untranslated error condition") {
    Seq("NOT_A_SUPPORTED_CONDITION", SparkErrorCodes.ArithmeticOverflow).foreach {
      condition =>
        val native = nativeError(condition, "long overflow")
        val translated = VeloxNativeErrorTranslator.translate(native)
        assert(translated.getClass == classOf[ArithmeticException], condition)
        assert(translated.getMessage == "long overflow")
        assert(translated.getCause eq native)
    }
  }

  test("leaves the conditions of NativeErrorTranslator to it") {
    Seq(
      SparkErrorCodes.DivideByZero,
      SparkErrorCodes.RemainderByZero,
      SparkErrorCodes.IntervalArithmeticOverflowWithoutSuggestion).foreach {
      condition =>
        assertNotTranslated(nativeError(condition, "Arithmetic overflow: -(-2147483648)"))
    }
  }
}
