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

  // makeErrorMessage appends an optional conversion detail after the target. Do not let that
  // detail consume another quoted value or a second cast target.
  private val integralType = "(TINYINT|SMALLINT|INTEGER|BIGINT)"
  private val integralTarget = integralType + """\.(?: ([^'\r\n]+))?"""
  private val integralToIntegral =
    s"Cannot cast $integralType '(-?[0-9]{1,19})' to $integralTarget".r
  private val floatingMagnitude = """[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?"""
  private val floatingToIntegral =
    s"Cannot cast (REAL|DOUBLE) '(-?(?:$floatingMagnitude|inf|Infinity)|NaN)' to $integralTarget".r
  private val decimalShape = """DECIMAL\(([0-9]{1,2}), ([0-9]{1,2})\)"""
  private val decimalValue = """(-?[0-9]{1,38}(?:\.[0-9]{1,38})?)"""
  private val decimalOverflow =
    s"Cannot cast (TINYINT|SMALLINT|INTEGER|BIGINT|DECIMAL) '$decimalValue' to $decimalShape".r
  private val decimalToIntegral = s"Cannot cast $decimalShape '$decimalValue' to $integralTarget".r
  private val doubleToDecimal =
    (s"Cannot cast DOUBLE '(-?$floatingMagnitude)' to $decimalShape" + """\. (.+)""").r
  private val stringToIntegral = s"(?s)Cannot cast VARCHAR '(.*)' to $integralTarget".r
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
      to: String): Option[ArithmeticException] = {
    val normalized = value match {
      case "inf" => "Infinity"
      case "-inf" => "-Infinity"
      case _ => value
    }
    val (number, fromType): (Number, DataType) = if (from == "REAL") {
      (java.lang.Float.valueOf(normalized), FloatType)
    } else {
      (java.lang.Double.valueOf(normalized), DoubleType)
    }
    val d = number.doubleValue()
    val target = integralTypes(to)
    // Spark truncates before checking the target range. toLong itself saturates outside BIGINT.
    if (d.isInfinity && !normalized.endsWith("Infinity")) {
      None
    } else if (
      d >= Long.MinValue.toDouble && d <= Long.MaxValue.toDouble &&
      integralValue(BigInt(d.toLong), target).isDefined
    ) {
      None
    } else {
      Some(QueryExecutionErrors.castingCauseOverflowError(number, fromType, target))
    }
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

  def supports(condition: String): Boolean =
    condition == SparkErrorCodes.CastInvalidInput || condition == SparkErrorCodes.CastOverflow

  /** Unwrap only casts, including those already translated by a nested iterator. */
  @tailrec
  def find(causes: Iterator[Throwable]): Option[RuntimeException] = {
    if (!causes.hasNext) {
      return None
    }
    causes.next() match {
      case native: GlutenNativeException => if (isCast(native)) Some(native) else None
      case spark: RuntimeException with SparkThrowable if isCast(spark.getCause) => Some(spark)
      // Futures can copy a cast's diagnostic into the wrapper message.
      case _: ExecutionException | _: CompletionException => find(causes)
      case wrapper if wrapper.getMessage == null => find(causes)
      case _ => None
    }
  }

  private def isCast(error: Throwable): Boolean = error match {
    case e: GlutenNativeException => e.getFunctionName == "cast" || supports(e.getErrorCondition)
    case _ => false
  }

  def translate(native: GlutenNativeException): Option[RuntimeException] = {
    val reason = native.getReason
    val condition = native.getErrorCondition
    val unknownFunction = native.getFunctionName == "" && supports(condition)
    if (reason == null || (native.getFunctionName != "cast" && !unknownFunction)) {
      return None
    }

    // A tag identifies the condition, not the Spark exception class or its parameters. Only
    // untagged failures depend on the exact wording of the conversion detail.
    def matches(expected: String, untagged: => Boolean): Boolean =
      if (condition.isEmpty) untagged else condition == expected

    val translated: Option[RuntimeException] = reason match {
      case integralToIntegral(from, value, to, detail)
          if matches(
            SparkErrorCodes.CastOverflow,
            detail == "Overflow during arithmetic conversion: " ||
              detail == "Negative overflow during arithmetic conversion: ") =>
        val number = BigInt(value)
        val source = integralTypes(from)
        val target = integralTypes(to)
        for {
          v <- integralValue(number, source)
          if integralValue(number, target).isEmpty
        } yield QueryExecutionErrors.castingCauseOverflowError(v, source, target)

      case floatingToIntegral(from, value, to, detail)
          if matches(
            SparkErrorCodes.CastOverflow,
            detail == "Cannot cast floating-point value to an integral value due to overflow." ||
              (value == "NaN" && detail == "Cannot cast NaN to an integral value.")
          ) =>
        floatingOverflowError(from, value, to)

      case decimalOverflow(from, value, precision, scale) if condition.isEmpty =>
        val decimal = new java.math.BigDecimal(value)
        val validSource = from == "DECIMAL" ||
          (!value.contains(".") && integralValue(BigInt(value), integralTypes(from)).isDefined)
        for {
          to <- decimalType(precision, scale)
          if validSource && decimal.precision <= DecimalType.MAX_PRECISION
          error <- decimalPrecisionError(Decimal(decimal), to)
        } yield error

      case decimalToIntegral(precision, scale, value, target, detail)
          if matches(SparkErrorCodes.CastOverflow, detail == "Out of bounds.") =>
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
          if condition.isEmpty && (detail == "Result overflows." ||
            detail == s"Result cannot fit in the given precision $precision.") =>
        val number = value.toDouble
        for {
          to <- decimalType(precision, scale)
          if java.lang.Double.isFinite(number)
          error <- decimalPrecisionError(Decimal(number), to)
        } yield error

      // Velox doesn't escape the value, so a second target delimiter makes the cast ambiguous.
      case stringToIntegral(value, to, details)
          if matches(SparkErrorCodes.CastInvalidInput, stringToIntegralDetails.contains(details)) &&
            castTargetDelimiter.findFirstIn(value).isEmpty =>
        stringToIntegralError(value, to)

      case _ => None
    }
    translated.foreach(_.initCause(native))
    translated
  }
}
