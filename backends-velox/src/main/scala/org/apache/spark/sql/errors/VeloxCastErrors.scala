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

import org.apache.spark.{SparkArithmeticException, SparkNumberFormatException, SparkThrowable}
import org.apache.spark.sql.catalyst.util.UTF8StringUtils
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import java.util.concurrent.{CompletionException, ExecutionException}

import scala.annotation.tailrec

private[errors] object VeloxCastErrors {
  private val integralTypes: Map[String, DataType] = Map(
    "TINYINT" -> ByteType,
    "SMALLINT" -> ShortType,
    "INTEGER" -> IntegerType,
    "BIGINT" -> LongType)

  private val integralOverflow =
    ("""Cannot cast (TINYINT|SMALLINT|INTEGER|BIGINT) '(-?[0-9]{1,19})' to """ +
      """(TINYINT|SMALLINT|INTEGER|BIGINT)\. (?:Overflow|Negative overflow) """ +
      """during arithmetic conversion: """).r
  private val floatingMagnitude = """[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?"""
  private val floatingOverflow =
    (s"Cannot cast (REAL|DOUBLE) '(-?(?:$floatingMagnitude|inf|Infinity)|NaN)' to " +
      """(TINYINT|SMALLINT|INTEGER|BIGINT)\. """ +
      """Cannot cast floating-point value to an integral value due to overflow\.""").r
  private val nanToIntegral =
    ("""Cannot cast (REAL|DOUBLE) 'NaN' to (TINYINT|SMALLINT|INTEGER|BIGINT)\. """ +
      """Cannot cast NaN to an integral value\.""").r
  private val decimalShape = """DECIMAL\(([0-9]{1,2}), ([0-9]{1,2})\)"""
  private val decimalValue = """(-?[0-9]{1,38}(?:\.[0-9]{1,38})?)"""
  private val decimalOverflow =
    s"Cannot cast (TINYINT|SMALLINT|INTEGER|BIGINT|DECIMAL) '$decimalValue' to $decimalShape".r
  private val decimalToIntegralOverflow =
    (s"Cannot cast $decimalShape '$decimalValue' to " +
      """(TINYINT|SMALLINT|INTEGER|BIGINT)\. Out of bounds\.""").r
  private val doubleToDecimal =
    (s"Cannot cast DOUBLE '(-?$floatingMagnitude)' to $decimalShape" + """\. (.+)""").r
  private val stringToIntegral =
    """(?s)Cannot cast VARCHAR '(.*)' to (TINYINT|SMALLINT|INTEGER|BIGINT)\. (.+)""".r
  // CastExpr handles empty strings directly. For other failures Velox passes "" to
  // folly::makeConversionError because the cast message already includes the input.
  private val stringToIntegralDetails = Set(
    "Empty string",
    "Invalid leading character: \"\"",
    "No digits found in input string: \"\"",
    "Non-digit character found: \"\"",
    "Non-whitespace character found after end of conversion: \"\"",
    "Overflow during conversion: \"\"",
    "Negative overflow during conversion: \"\""
  )
  private val castTargetDelimiter = """' to [A-Z][A-Z0-9_ ]*(?:\([^'\r\n]*\)|<[^'\r\n]*>)?\. """.r

  private def integralValue(number: BigInt, from: DataType): Option[Any] = {
    from match {
      case ByteType if number.isValidByte => Some(number.toByte)
      case ShortType if number.isValidShort => Some(number.toShort)
      case IntegerType if number.isValidInt => Some(number.toInt)
      case LongType if number.isValidLong => Some(number.toLong)
      case _ => None
    }
  }

  private def decimalType(precision: String, scale: String): Option[DecimalType] = {
    val p = precision.toInt
    val s = scale.toInt
    if (p > 0 && p <= DecimalType.MAX_PRECISION && s <= p) Some(DecimalType(p, s)) else None
  }

  private def decimalPrecisionError(
      value: Decimal,
      to: DecimalType): Option[SparkArithmeticException] = {
    // Use Spark's own rounding and error factory, which moved out of QueryExecutionErrors in 4.3.
    try {
      value.toPrecision(to.precision, to.scale, nullOnOverflow = false)
      None
    } catch {
      case e: SparkArithmeticException => Some(e)
    }
  }

  private def floatingOverflowError(
      from: String,
      value: String,
      to: String): ArithmeticException = {
    val normalized = value match {
      case "inf" => "Infinity"
      case "-inf" => "-Infinity"
      case _ => value
    }
    val (number, fromType): (Any, DataType) = if (from == "REAL") {
      (normalized.toFloat, FloatType)
    } else {
      (normalized.toDouble, DoubleType)
    }
    QueryExecutionErrors.castingCauseOverflowError(number, fromType, integralTypes(to))
  }

  private def stringToIntegralError(
      value: String,
      to: String): Option[SparkNumberFormatException] = {
    val input = UTF8String.fromString(value)
    try {
      to match {
        case "TINYINT" => UTF8StringUtils.toByteExact(input, null)
        case "SMALLINT" => UTF8StringUtils.toShortExact(input, null)
        case "INTEGER" => UTF8StringUtils.toIntExact(input, null)
        case "BIGINT" => UTF8StringUtils.toLongExact(input, null)
      }
      // Spark accepts some strings Velox rejects. Keep the native failure in that case.
      None
    } catch {
      case e: SparkNumberFormatException => Some(e)
    }
  }

  /** An unrecognized cast stays native: its diagnostic can contain arbitrary user input. */
  @tailrec
  def translate(causes: Iterator[Throwable]): Option[RuntimeException] = {
    if (!causes.hasNext) {
      return None
    }
    causes.next() match {
      case native: GlutenNativeException if isUntaggedCast(native) =>
        Some(translateReason(native))
      case spark: RuntimeException with SparkThrowable if isUntaggedCast(spark.getCause) =>
        Some(spark)
      // Futures can copy a cast's diagnostic into the wrapper message.
      case _: ExecutionException | _: CompletionException => translate(causes)
      case wrapper if wrapper.getMessage == null => translate(causes)
      case _ => None
    }
  }

  private def isUntaggedCast(error: Throwable): Boolean = error match {
    case e: GlutenNativeException => e.getFunctionName == "cast" && e.getErrorCondition.isEmpty
    case _ => false
  }

  private def translateReason(native: GlutenNativeException): RuntimeException = {
    val reason = native.getReason
    if (reason == null) {
      return native
    }

    val translated: Option[RuntimeException] = reason match {
      case integralOverflow(from, value, to) =>
        integralValue(BigInt(value), integralTypes(from)).map {
          v =>
            QueryExecutionErrors.castingCauseOverflowError(
              v,
              integralTypes(from),
              integralTypes(to))
        }

      case floatingOverflow(from, value, to) =>
        Some(floatingOverflowError(from, value, to))

      case nanToIntegral(from, to) =>
        Some(floatingOverflowError(from, "NaN", to))

      case decimalOverflow(from, value, precision, scale) =>
        val decimal = new java.math.BigDecimal(value)
        val validSource = from == "DECIMAL" ||
          (!value.contains(".") && integralValue(BigInt(value), integralTypes(from)).isDefined)
        for {
          to <- decimalType(precision, scale)
          if validSource && decimal.precision <= DecimalType.MAX_PRECISION
          error <- decimalPrecisionError(Decimal(decimal), to)
        } yield error

      case decimalToIntegralOverflow(precision, scale, value, target) =>
        val decimal = new java.math.BigDecimal(value)
        val to = integralTypes(target)
        for {
          from <- decimalType(precision, scale)
          if decimal.scale == from.scale && decimal.precision <= from.precision
          if integralValue(BigInt(decimal.toBigInteger), to).isEmpty
        } yield QueryExecutionErrors.castingCauseOverflowError(
          Decimal(decimal, from.precision, from.scale),
          from,
          to)

      case doubleToDecimal(value, precision, scale, detail)
          if detail == "Result overflows." ||
            detail == s"Result cannot fit in the given precision $precision." =>
        val number = value.toDouble
        for {
          to <- decimalType(precision, scale)
          if java.lang.Double.isFinite(number)
          error <- decimalPrecisionError(Decimal(number), to)
        } yield error

      // Velox doesn't escape the value, so a second target delimiter makes the cast ambiguous.
      case stringToIntegral(value, to, details)
          if stringToIntegralDetails.contains(details) &&
            castTargetDelimiter.findFirstIn(value).isEmpty =>
        stringToIntegralError(value, to)

      case _ => None
    }
    translated.foreach(_.initCause(native))
    translated.getOrElse(native)
  }
}
