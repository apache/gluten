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

import org.apache.spark.{QueryContext, SparkIllegalArgumentException}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.errors.NativeErrorTranslator.{ansiConfig, dateTimeError, Translator}
import org.apache.spark.util.SparkVersionUtil

/**
 * Translates Velox errors into the matching Spark exceptions by their Spark error conditions, for
 * the conditions whose Spark message parameters are read from the Velox reason or function name.
 * NativeErrorTranslator translates the conditions that need neither.
 *
 * Velox attaches the condition that the latest Spark raises. An earlier Spark version may raise
 * another condition for the same error, in which case the exception of that version is built, or
 * may raise no exception with a condition, in which case the error is not translated.
 */
private[errors] object VeloxErrorConditionTranslator extends Logging {

  // Velox's reasons for an overflow of abs and unary minus, whose input is the minimum value of its
  // integral type, e.g. "Arithmetic overflow: abs(-128)" and "Arithmetic overflow: -(-128)".
  private val NegateOverflow = """Arithmetic overflow: (?:abs|-)\((-?\d+)\)""".r
  // Velox's reason for an overflow of round on an integral value, e.g.
  // "Arithmetic overflow: round(127, -1)".
  private val RoundOverflow = """Arithmetic overflow: round\(.*""".r
  // Velox's reason for an overflow of ceil and floor on a double, e.g.
  // "Arithmetic overflow: ceil(1e+19)".
  private val DoubleToLongOverflow = """Arithmetic overflow: (?:ceil|floor)\(.*""".r
  private val IllegalDayOfWeek = """(?s)Illegal input for day of week: (.*)""".r
  private val UnknownTimeZone = """(?s)Unknown time zone: '(.*)'""".r
  // Velox's reason for a second of 60 with a fraction, e.g.
  // "Invalid value for second, must be in [0, 60] with 0 microseconds at 60: 60.007000".
  private val FractionOfSecond = """(?s).*: (\d+\.\d+)""".r

  private val translators: PartialFunction[String, Translator] = {
    case SparkErrorCodes.ArithmeticOverflow => arithmeticOverflow
    case SparkErrorCodes.CannotParseTimestamp => cannotParseTimestamp
    case condition if VeloxCastErrors.supports(condition) => VeloxCastErrors.translate
    case SparkErrorCodes.DatetimeFieldOutOfBoundsWithoutSuggestion => datetimeFieldOutOfBounds
    case SparkErrorCodes.IllegalDayOfWeek => illegalDayOfWeek
    case SparkErrorCodes.InvalidFractionOfSecond => invalidFractionOfSecond
    case SparkErrorCodes.InvalidTimezone => invalidTimezone
  }

  /**
   * Returns the Spark exception for a Velox error with a supported error condition, with the error
   * as its cause. Returns None for any other error, and logs a warning for an error condition that
   * neither this translator nor NativeErrorTranslator supports.
   */
  def translate(error: Throwable): Option[RuntimeException] = error match {
    // NativeErrorTranslator has already tried to translate an error with a condition it supports.
    case e: GlutenNativeException
        if !e.getErrorCondition.isEmpty && !NativeErrorTranslator.supports(e.getErrorCondition) =>
      translators.lift(e.getErrorCondition) match {
        case Some(toSparkException) =>
          Option(NativeErrorTranslator.translateWith(e)(toSparkException))
        case None =>
          logWarning(
            s"Native error has error condition ${e.getErrorCondition} from function " +
              s"'${e.getFunctionName}', which is not supported yet.")
          None
      }
    case _ => None
  }

  private def reason(e: GlutenNativeException): String = Option(e.getReason).getOrElse("")

  // Builds the exception of ExecutionErrors.arithmeticOverflowError(message), with the message of
  // the ArithmeticException that Spark's function catches. Spark 4.2+ reports a JDK message such
  // as "integer overflow" as "overflow", which QueryExecutionErrors.arithmeticOverflowError does.
  private def arithmeticOverflow(e: GlutenNativeException): Option[RuntimeException] = {
    val message = reason(e) match {
      case NegateOverflow(value) => negateOverflowMessage(value)
      // Spark's round on an integral value reports the overflow of java.math.BigDecimal.
      case RoundOverflow() => Some("Overflow")
      // Spark 4.3+'s ceil and floor on a double report MathUtils.doubleToLong's overflow. Spark
      // 4.2 and earlier saturate the result instead.
      case DoubleToLongOverflow() if SparkVersionUtil.gteSpark43 => Some("long overflow")
      case _ => None
    }
    message.map {
      m =>
        val sparkError = QueryExecutionErrors.arithmeticOverflowError(m)
        sparkError.initCause(e)
        sparkError
    }
  }

  // The overflow message of Spark's MathUtils.negateExact for the minimum value of a type. Spark
  // 3.x raises an error without the ARITHMETIC_OVERFLOW condition for a TINYINT or SMALLINT.
  private def negateOverflowMessage(value: String): Option[String] = value match {
    case "-128" if SparkVersionUtil.gteSpark40 => Some("byte overflow")
    case "-32768" if SparkVersionUtil.gteSpark40 => Some("short overflow")
    case "-2147483648" => Some("integer overflow")
    case "-9223372036854775808" => Some("long overflow")
    case _ => None
  }

  // Builds the exception of QueryExecutionErrors.ansiDateTimeParseError for Spark's
  // unix_timestamp and to_unix_timestamp, which suggest try_to_timestamp. Velox's reason is the
  // message of the parse error.
  private def cannotParseTimestamp(e: GlutenNativeException): Option[RuntimeException] =
    e.getFunctionName match {
      case "unix_timestamp" | "to_unix_timestamp" if SparkVersionUtil.gteSpark40 =>
        Some(
          dateTimeError(
            e,
            SparkErrorCodes.CannotParseTimestamp,
            Map(
              "message" -> reason(e),
              "func" -> QueryExecutionErrors.toSQLId("try_to_timestamp"))))
      case _ => None
    }

  // Builds the exception of QueryExecutionErrors.ansiDateTimeArgumentOutOfRange for Spark's
  // make_timestamp and make_timestamp_ntz. Velox's reason is the range message.
  private def datetimeFieldOutOfBounds(e: GlutenNativeException): Option[RuntimeException] = {
    val rangeMessage = "rangeMessage" -> reason(e)
    val conditionAndParameters = if (SparkVersionUtil.gteSpark43) {
      Some((SparkErrorCodes.DatetimeFieldOutOfBoundsWithoutSuggestion, Map(rangeMessage)))
    } else if (SparkVersionUtil.gteSpark41) {
      Some(
        (
          "DATETIME_FIELD_OUT_OF_BOUNDS.WITH_SUGGESTION",
          Map(rangeMessage, "ansiConfig" -> ansiConfig)))
    } else if (SparkVersionUtil.gteSpark40) {
      Some(("DATETIME_FIELD_OUT_OF_BOUNDS", Map(rangeMessage, "ansiConfig" -> ansiConfig)))
    } else {
      None
    }
    conditionAndParameters.map {
      case (condition, parameters) => dateTimeError(e, condition, parameters)
    }
  }

  // Builds the exception of DateTimeUtils.getDayOfWeekFromString for Spark's next_day.
  private def illegalDayOfWeek(e: GlutenNativeException): Option[RuntimeException] =
    reason(e) match {
      case IllegalDayOfWeek(dayOfWeek) if SparkVersionUtil.gteSpark40 =>
        Some(
          new SparkIllegalArgumentException(
            SparkErrorCodes.IllegalDayOfWeek,
            Map("string" -> dayOfWeek),
            Array.empty[QueryContext],
            "",
            e))
      case _ => None
    }

  // Builds the exception of QueryExecutionErrors.invalidFractionOfSecondError for Spark's
  // make_timestamp and make_timestamp_ntz, which reports the seconds as a double.
  private def invalidFractionOfSecond(e: GlutenNativeException): Option[RuntimeException] =
    reason(e) match {
      case FractionOfSecond(secAndMicros) if SparkVersionUtil.gteSpark40 =>
        Some(
          dateTimeError(
            e,
            SparkErrorCodes.InvalidFractionOfSecond,
            Map("secAndMicros" -> s"${secAndMicros.toDouble}")))
      case _ => None
    }

  // Builds the exception of ExecutionErrors.zoneOffsetError for Spark's make_timestamp.
  private def invalidTimezone(e: GlutenNativeException): Option[RuntimeException] =
    reason(e) match {
      case UnknownTimeZone(timeZone) if SparkVersionUtil.gteSpark40 =>
        Some(dateTimeError(e, SparkErrorCodes.InvalidTimezone, Map("timeZone" -> timeZone)))
      case _ => None
    }
}
