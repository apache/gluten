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

import org.apache.spark.{SparkArithmeticException, SparkFunSuite, SparkNumberFormatException, SparkThrowable}
import org.apache.spark.sql.catalyst.expressions.{Cast, Literal}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

class VeloxCastErrorsSuite extends SparkFunSuite {
  private def castError(reason: String, condition: String = ""): GlutenNativeException =
    new GlutenNativeException("cast", reason, "Native stack trace", condition)

  private def decimalCastError(value: Any, to: DecimalType): SparkArithmeticException =
    intercept[SparkArithmeticException] {
      Cast(Literal(value), to, ansiEnabled = true).eval()
    }

  private def checkError(reason: String, expected: RuntimeException): Unit = {
    checkError(castError(reason), expected)
    expected match {
      case e: SparkThrowable if Set("CAST_OVERFLOW", "CAST_INVALID_INPUT")(e.getErrorClass) =>
        checkError(castError(reason, e.getErrorClass), expected)
      case _ => // Velox leaves decimal precision failures untagged.
    }
  }

  private def checkError(original: GlutenNativeException, expected: RuntimeException): Unit = {
    val actual = VeloxNativeErrorTranslator.translate(original)
    assert(actual != null, original.getReason)
    assert(actual.getClass == expected.getClass)
    (actual, expected) match {
      case (a: SparkThrowable, e: SparkThrowable) =>
        assert(a.getErrorClass == e.getErrorClass)
        assert(a.getMessageParameters == e.getMessageParameters)
        assert(a.getSqlState == e.getSqlState)
        assert(a.getQueryContext.isEmpty)
      case _ => fail("Expected Spark exceptions")
    }
    assert(actual.getCause eq original)
    assert(actual.getCause.getMessage.contains("Native stack trace"))
  }

  test("an explicit cast condition needs unambiguous parameters but not the conversion wording") {
    val overflow = "Cannot cast INTEGER '128' to TINYINT."
    val invalid = "Cannot cast VARCHAR 'bad' to INTEGER. Invalid input"
    checkError(
      castError(overflow, "CAST_OVERFLOW"),
      QueryExecutionErrors.castingCauseOverflowError(128, IntegerType, ByteType))
    checkError(
      new GlutenNativeException("", invalid, "Native stack trace", "CAST_INVALID_INPUT"),
      QueryExecutionErrors.invalidInputInCastToNumberError(
        IntegerType,
        UTF8String.fromString("bad"),
        null)
    )
    Seq(overflow, invalid).foreach {
      reason =>
        val native = castError(reason)
        assert(VeloxNativeErrorTranslator.translate(native) eq native)
    }
  }

  test("conflicting, unsupported and ambiguous cast conditions stay native") {
    val overflow = "Cannot cast INTEGER '128' to TINYINT. Overflow during arithmetic conversion: "
    val invalid = """Cannot cast VARCHAR 'bad' to INTEGER. Invalid leading character: """""
    val decimal = "Cannot cast DECIMAL '12.3' to DECIMAL(3, 2)"
    Seq(
      castError(overflow, "CAST_INVALID_INPUT"),
      castError(invalid, "CAST_OVERFLOW"),
      castError(decimal, "CAST_OVERFLOW"),
      castError(decimal, "CAST_INVALID_INPUT"),
      castError("Cannot cast INTEGER '1' to TINYINT.", "CAST_OVERFLOW"),
      castError("Cannot cast DOUBLE '1' to BIGINT.", "CAST_OVERFLOW"),
      castError("Cannot cast DOUBLE '127.99' to TINYINT.", "CAST_OVERFLOW"),
      castError("Cannot cast DOUBLE '1e309' to BIGINT.", "CAST_OVERFLOW"),
      castError("Cannot cast VARCHAR '42' to INTEGER.", "CAST_INVALID_INPUT"),
      castError("Cannot cast VARCHAR 'bad' to BOOLEAN.", "CAST_INVALID_INPUT"),
      castError("Cannot cast VARCHAR 'bad' to DECIMAL(3, 2).", "CAST_INVALID_INPUT"),
      castError("Cannot cast VARCHAR '1234' to DECIMAL(3, 0). Result overflows."),
      castError("Cannot cast DOUBLE 'Infinity' to TIMESTAMP.", "CAST_INVALID_INPUT"),
      castError("Cannot cast VARCHAR 'bad' to DATE. x' to INTEGER.", "CAST_INVALID_INPUT"),
      castError("Cannot cast VARCHAR 'bad' to INTEGER. x' to DATE.", "CAST_INVALID_INPUT"),
      castError(null, "CAST_OVERFLOW"),
      new GlutenNativeException("try_cast", overflow, "Native stack trace", "CAST_OVERFLOW")
    ).foreach {
      native =>
        val clue = s"${native.getErrorCondition}: ${native.getReason}"
        assert(VeloxNativeErrorTranslator.translate(native) eq native, clue)
    }
  }

  private val integralCases: Seq[(String, String, Any, DataType, String, DataType)] = Seq(
    ("INT to TINYINT", "INTEGER", Int.MaxValue, IntegerType, "TINYINT", ByteType),
    ("INT to SMALLINT", "INTEGER", Int.MaxValue, IntegerType, "SMALLINT", ShortType),
    ("BIGINT to INT", "BIGINT", Long.MaxValue, LongType, "INTEGER", IntegerType)
  )

  integralCases.foreach {
    case (name, fromName, value, fromType, toName, toType) =>
      test(s"native $name overflow uses Spark's cast exception") {
        checkError(
          s"Cannot cast $fromName '$value' to $toName. Overflow during arithmetic conversion: ",
          QueryExecutionErrors.castingCauseOverflowError(value, fromType, toType)
        )
      }
  }

  test("native negative BIGINT to INT overflow uses Spark's cast exception") {
    checkError(
      s"Cannot cast BIGINT '${Long.MinValue}' to INTEGER. " +
        "Negative overflow during arithmetic conversion: ",
      QueryExecutionErrors.castingCauseOverflowError(Long.MinValue, LongType, IntegerType)
    )
  }

  test("native REAL and DOUBLE NaN to integral casts use Spark's overflow exception") {
    checkError(
      "Cannot cast REAL 'NaN' to INTEGER. Cannot cast NaN to an integral value.",
      QueryExecutionErrors.castingCauseOverflowError(Float.NaN, FloatType, IntegerType)
    )
    checkError(
      "Cannot cast DOUBLE 'NaN' to BIGINT. Cannot cast NaN to an integral value.",
      QueryExecutionErrors.castingCauseOverflowError(Double.NaN, DoubleType, LongType)
    )
  }

  test("native DOUBLE to BIGINT overflow preserves the typed SQL value") {
    checkError(
      "Cannot cast DOUBLE '12345678901234567000' to BIGINT. " +
        "Cannot cast floating-point value to an integral value due to overflow.",
      QueryExecutionErrors.castingCauseOverflowError(
        1.2345678901234567e19,
        DoubleType,
        LongType)
    )
  }

  test("native REAL overflow retains the Spark FLOAT source type") {
    checkError(
      "Cannot cast REAL '1e+30' to INTEGER. " +
        "Cannot cast floating-point value to an integral value due to overflow.",
      QueryExecutionErrors.castingCauseOverflowError(1e30f, FloatType, IntegerType)
    )
  }

  test("native DOUBLE overflow accepts the scientific notation emitted by Velox") {
    checkError(
      "Cannot cast DOUBLE '1.2345678901234567e+19' to BIGINT. " +
        "Cannot cast floating-point value to an integral value due to overflow.",
      QueryExecutionErrors.castingCauseOverflowError(
        1.2345678901234567e19,
        DoubleType,
        LongType)
    )
  }

  test("native BIGINT to DECIMAL uses the Spark-version-specific decimal error") {
    checkError(
      "Cannot cast BIGINT '9223372036854775807' to DECIMAL(7, 2)",
      decimalCastError(Long.MaxValue, DecimalType(7, 2)))
  }

  test("native DECIMAL to DECIMAL preserves the original decimal value") {
    checkError(
      "Cannot cast DECIMAL '12.3' to DECIMAL(3, 2)",
      decimalCastError(Decimal("12.3"), DecimalType(3, 2)))
  }

  test("a native rejection stays native when Spark's rounded decimal value fits") {
    val native = castError("Cannot cast DECIMAL '9.994' to DECIMAL(3, 2)")
    assert(VeloxNativeErrorTranslator.translate(native) eq native)
    checkError(
      "Cannot cast DECIMAL '9.995' to DECIMAL(3, 2)",
      decimalCastError(Decimal("9.995"), DecimalType(3, 2)))
  }

  test("native DECIMAL to integral overflow preserves source precision and scale") {
    val value = new java.math.BigDecimal("1234567.89")
    checkError(
      "Cannot cast DECIMAL(10, 2) '1234567.89' to TINYINT. Out of bounds.",
      QueryExecutionErrors.castingCauseOverflowError(
        Decimal(value, 10, 2),
        DecimalType(10, 2),
        ByteType)
    )
  }

  test("finite DOUBLE to DECIMAL overflow uses Spark's decimal value") {
    for (
      (value, detail) <- Seq(
        12345.678 -> "Result cannot fit in the given precision 5.",
        1e20 -> "Result overflows.")
    ) {
      checkError(
        s"Cannot cast DOUBLE '$value' to DECIMAL(5, 2). $detail",
        decimalCastError(value, DecimalType(5, 2)))
    }
  }

  test("native STRING to INT overflow is a number-format error, not an arithmetic error") {
    val reason =
      """Cannot cast VARCHAR '9223372036854775807' to INTEGER. Overflow during conversion: """""
    val actual = VeloxNativeErrorTranslator.translate(castError(reason))
    assert(actual.isInstanceOf[SparkNumberFormatException])
    assert(!actual.isInstanceOf[SparkArithmeticException])
    checkError(
      reason,
      QueryExecutionErrors.invalidInputInCastToNumberError(
        IntegerType,
        UTF8String.fromString("9223372036854775807"),
        null))
  }

  test("native string metadata preserves quotes, backslashes, newlines, NUL and Unicode") {
    // scalastyle:off nonascii
    val value = "bad'\"\\\n\r\t\u0000\u00e9\uD83D\uDE00"
    // scalastyle:on nonascii
    val reason = s"""Cannot cast VARCHAR '$value' to INTEGER. Invalid leading character: """""
    checkError(
      reason,
      QueryExecutionErrors.invalidInputInCastToNumberError(
        IntegerType,
        UTF8String.fromString(value),
        null))
  }

  test("an incomplete target delimiter is part of the invalid string") {
    Seq("bad' to sleep", "bad' to INTEGER", " to BIGINT. text").foreach {
      value =>
        val reason = s"""Cannot cast VARCHAR '$value' to INTEGER. Invalid leading character: """""
        checkError(
          reason,
          QueryExecutionErrors.invalidInputInCastToNumberError(
            IntegerType,
            UTF8String.fromString(value),
            null))
    }
  }

  test("a native string rejection is not a Spark error if the exact target parser accepts it") {
    for {
      target <- Seq("TINYINT", "SMALLINT", "INTEGER", "BIGINT")
      value <- Seq("\u000042", "42\u0000", "\u007f42", "42\u007f")
    } {
      val reason = s"""Cannot cast VARCHAR '$value' to $target. Invalid leading character: """""
      val native = castError(reason)
      assert(VeloxNativeErrorTranslator.translate(native) eq native)
    }
  }

  test("unknown string conversion details stay native even when Spark rejects the value") {
    Seq(
      "Invalid input",
      "Invalid leading character",
      "Invalid leading character: \"bad\"",
      "Invalid leading character: \"\"\nReason: Duplicate map key was found: 1"
    ).foreach {
      detail =>
        val native = castError(s"Cannot cast VARCHAR 'bad' to INTEGER. $detail")
        assert(VeloxNativeErrorTranslator.translate(native) eq native, detail)
    }
  }

  test("unknown, malformed and ambiguous cast reasons retain the native error") {
    val reasons = Seq(
      "integer overflow",
      "division by zero",
      "Cannot cast ARRAY<INTEGER> '[1]' to INTEGER.",
      "Cannot cast TIMESTAMP '2025-01-01' to INTEGER. Overflow during arithmetic conversion: ",
      "Cannot cast INTEGER '2147483648' to TINYINT. Overflow during arithmetic conversion: ",
      "Cannot cast INTEGER 'not a number' to TINYINT. Overflow during arithmetic conversion: ",
      "Cannot cast INTEGER '2147483647' to TINYINT. An unrecognized error",
      "Cannot cast DOUBLE '1' to BIGINT. Cannot cast NaN to an integral value.",
      "Cannot cast DECIMAL '12.3' to DECIMAL(39, 2)",
      "Cannot cast DECIMAL '12.3' to DECIMAL(0, 0)",
      "Cannot cast DECIMAL '12.3' to DECIMAL(3, 4)",
      "Cannot cast BIGINT '12.3' to DECIMAL(3, 2)",
      "Cannot cast DECIMAL(5, 2) '127.99' to TINYINT. Out of bounds.",
      "Cannot cast DECIMAL(2, 1) '128.0' to TINYINT. Out of bounds.",
      "Cannot cast DECIMAL(5, 2) '128.0' to TINYINT. Out of bounds.",
      "Cannot cast DECIMAL(5, 2) '128.00' to TINYINT. Unknown error",
      "Cannot cast DOUBLE '99.99499999999998' to DECIMAL(4, 2). " +
        "Result cannot fit in the given precision 4.",
      "Cannot cast DOUBLE '12345.678' to DECIMAL(5, 2). " +
        "Result cannot fit in the given precision 3.",
      "Cannot cast DOUBLE '12345.678' to DECIMAL(5, 2). Unknown error",
      "Cannot cast DOUBLE 'NaN' to DECIMAL(5, 2). The input value should be finite.",
      "Cannot cast DOUBLE 'Infinity' to DECIMAL(5, 2). The input value should be finite.",
      "Cannot cast DOUBLE '1e309' to DECIMAL(5, 2). Result overflows.",
      "Cannot cast VARCHAR 'bad' to INTEGER. text' to INTEGER. Invalid leading character: \"\"",
      "Cannot cast VARCHAR 'bad' to TINYINT. text' to BIGINT. Invalid leading character: \"\"",
      "Cannot cast VARCHAR 'bad' to INTEGER. text' to DATE. Invalid date",
      "Cannot cast VARCHAR 'bad' to DATE. text' to INTEGER. Invalid leading character: \"\"",
      "Context: Cannot cast INTEGER '2147483647' to TINYINT. " +
        "Overflow during arithmetic conversion: "
    )
    (reasons :+ null).foreach {
      reason =>
        val original = castError(reason)
        assert(VeloxNativeErrorTranslator.translate(original) eq original)
    }
  }

  test("diagnostic text is not used to classify a native error") {
    val original = new GlutenNativeException(
      "cast",
      "unknown native error",
      "Cannot cast INTEGER '2147483647' to TINYINT. Overflow during arithmetic conversion: ")
    assert(VeloxNativeErrorTranslator.translate(original) eq original)
  }
}
