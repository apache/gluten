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

import org.apache.spark.{QueryContext, SparkArrayIndexOutOfBoundsException, SparkRuntimeException}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException
import org.apache.spark.util.SparkVersionUtil

import scala.collection.mutable

/**
 * Translates Velox errors into the matching Spark exceptions that NativeErrorTranslator does not
 * translate.
 *
 * Use the Spark condition when present. Only a cast without a condition needs to infer it from the
 * reason. Never match a cast's diagnostic by message: it can contain arbitrary user input.
 */
object VeloxNativeErrorTranslator extends Logging {

  // Velox's message when a char or varchar value is longer than its declared length.
  private val CharVarcharLengthExceeded = "Exceeds allowed length limitation: (\\d+)".r

  // Velox's message when raise_error fails, which assert_true also calls. The Context line names
  // the expression that failed, and the Reason line, absent for an empty message, is the message.
  private val RaiseErrorFailed =
    ("(?m)^Error Code: INVALID_ARGUMENT\n(?:Reason: ([\\s\\S]*?)\n)?Retriable: False\n" +
      "Context: (?:Top-level Expression: )?raise_error\\(").r

  // Velox's messages when a map has a duplicate key: "Duplicate map key was found: <key>", and
  // "Duplicate map key <key> was found." from map_concat.
  private val DuplicatedMapKey =
    "(?m)^Reason: Duplicate map key (?:was found: (.*)|(.*) was found\\.)$".r

  // Velox's message when a map is built with a null key.
  private val NullMapKey = "(?m)^Reason: Cannot use null as map key!$".r

  // Velox's message when element_at or try_element_at is given an array index of 0. Velox's slice
  // reports a start of 0 as "SQL array indices start at 1" alone, which Spark reports differently.
  private val InvalidIndexOfZero = "(?m)^Reason: SQL array indices start at 1\\. Got 0\\.$".r

  // Velox's messages when getbit's position is negative or not below the bit width of its input,
  // e.g. "(-1 vs. 0) The value of 'pos' argument must be greater than or equal to zero.".
  private val InvalidBitPosition =
    ("\\((-?\\d+) vs\\. -?\\d+\\) The value of 'pos' argument must " +
      "(be greater than or equal to zero|not exceed the number of bits in 'x' - 1)\\.").r

  // Velox's bitmap_construct_agg uses a fixed 4096-byte bitmap, same as Spark's implementation.
  private val BitmapNumBytes = 4096L

  // Velox's check failure message for an invalid bitmap_construct_agg position, e.g.
  // "(-1 vs. 0) Bitmap position out of bounds". The first operand is the failing position.
  private val InvalidBitmapPosition =
    "\\((-?\\d+) vs\\. -?\\d+\\)[^\\n]*Bitmap position out of bounds".r

  // Velox's message when assert_not_null finds a null in a non-nullable field.
  private val NotNullAssertViolated = "(?m)^Reason: Null value appeared in non-nullable field$".r

  // Velox's message when a result overflows a long, which is also the message of the
  // ArithmeticException Java's Math.*Exact methods throw for Spark.
  private val LongOverflow = "(?m)^Reason: long overflow$".r

  /** Returns null if none of the translators recognizes the error. */
  def translate(error: Throwable): RuntimeException = {
    val cast = VeloxCastErrors.find(causes(error))
    val translated = cast match {
      case Some(native: GlutenNativeException) if native.getErrorCondition.isEmpty =>
        VeloxCastErrors.translate(native)
      case _ => VeloxErrorConditionTranslator.translate(cast.getOrElse(error))
    }
    translated.orElse(cast).orElse(translateByMessage(error)).orNull
  }

  private def translateByMessage(error: Throwable): Option[RuntimeException] = {
    val translated = causes(error).map(_.getMessage).find(_ != null).flatMap {
      message =>
        toSchemaException(message, error)
          .orElse(toCharVarcharLengthException(message, error))
          .orElse(toUserRaisedException(message, error))
          .orElse(toDuplicatedMapKeyException(message, error))
          .orElse(toNullMapKeyException(message, error))
          .orElse(toInvalidIndexOfZeroException(message, error))
          .orElse(toInvalidBitPositionException(message, error))
          .orElse(toInvalidBitmapPositionException(message, error))
          .orElse(toNotNullAssertViolation(message, error))
          .orElse(toLongOverflowException(message, error))
    }
    translated.foreach {
      e => logInfo(s"Translated native error by its message to ${e.getClass.getName}.")
    }
    translated
  }

  // Translates a Velox type conversion error into a SchemaColumnConvertNotSupportedException.
  private def toSchemaException(message: String, error: Throwable): Option[RuntimeException] = {
    if (
      message.contains("not allowed for requested type") || message.contains("Not a valid type for")
    ) {
      val schemaError = new SchemaColumnConvertNotSupportedException("unknown", message, "unknown")
      schemaError.initCause(error)
      Some(schemaError)
    } else {
      None
    }
  }

  // Translates a Velox char/varchar length check failure into the exception Spark throws for a
  // value longer than its declared length.
  private def toCharVarcharLengthException(
      message: String,
      error: Throwable): Option[RuntimeException] = {
    CharVarcharLengthExceeded.findFirstMatchIn(message).map {
      m =>
        val limit = m.group(1)
        if (!SparkVersionUtil.gteSpark35) {
          // Spark 3.4 has no EXCEED_LIMIT_LENGTH error class and throws a plain RuntimeException.
          new RuntimeException(s"Exceeds char/varchar type length limitation: $limit", error)
        } else {
          // Builds the exception QueryExecutionErrors.exceedMaxLimit builds, with the native error
          // as its cause. SparkRuntimeException's cause can only be set through its constructor.
          new SparkRuntimeException(
            "EXCEED_LIMIT_LENGTH",
            Map("limit" -> limit),
            error,
            Array.empty[QueryContext],
            "")
        }
    }
  }

  // Translates a Velox raise_error failure into the exception Spark's raise_error throws.
  private def toUserRaisedException(
      message: String,
      error: Throwable): Option[RuntimeException] = {
    RaiseErrorFailed.findFirstMatchIn(message).map {
      m =>
        // raise_error(NULL) gives Velox an empty message, so no Reason line means a null message.
        val errorMessage = m.group(1)
        if (!SparkVersionUtil.gteSpark40) {
          // Spark 3.x has no USER_RAISED_EXCEPTION error class and throws a plain RuntimeException.
          new RuntimeException(errorMessage, error)
        } else {
          // Builds the exception QueryExecutionErrors.raiseError builds for USER_RAISED_EXCEPTION.
          new SparkRuntimeException(
            "USER_RAISED_EXCEPTION",
            Map("errorMessage" -> Option(errorMessage).getOrElse("null")),
            error,
            Array.empty[QueryContext],
            "")
        }
    }
  }

  // Translates a Velox duplicate map key error into the exception Spark throws for a duplicate map
  // key.
  private def toDuplicatedMapKeyException(
      message: String,
      error: Throwable): Option[RuntimeException] = {
    DuplicatedMapKey.findFirstMatchIn(message).map {
      m =>
        val key = Option(m.group(1)).getOrElse(m.group(2))
        // Builds the exception QueryExecutionErrors.duplicateMapKeyFoundError builds.
        new SparkRuntimeException(
          "DUPLICATED_MAP_KEY",
          Map("key" -> key, "mapKeyDedupPolicy" -> "\"spark.sql.mapKeyDedupPolicy\""),
          error,
          Array.empty[QueryContext],
          "")
    }
  }

  // Translates a Velox null map key error into the exception Spark throws for a null map key.
  private def toNullMapKeyException(
      message: String,
      error: Throwable): Option[RuntimeException] = {
    NullMapKey.findFirstIn(message).map {
      _ =>
        // Builds the exception QueryExecutionErrors.nullAsMapKeyNotAllowedError builds.
        new SparkRuntimeException(
          "NULL_MAP_KEY",
          Map.empty[String, String],
          error,
          Array.empty[QueryContext],
          "")
    }
  }

  // Translates a Velox array index of 0 into the exception Spark's element_at throws for one.
  private def toInvalidIndexOfZeroException(
      message: String,
      error: Throwable): Option[RuntimeException] = {
    InvalidIndexOfZero.findFirstIn(message).map {
      _ =>
        // Builds the exception QueryExecutionErrors.invalidIndexOfZeroError builds.
        new SparkRuntimeException(
          "INVALID_INDEX_OF_ZERO",
          Map.empty[String, String],
          error,
          Array.empty[QueryContext],
          "")
    }
  }

  // Translates a Velox getbit position check failure into the exception Spark 3.x throws for a
  // position outside the bits of its input.
  private def toInvalidBitPositionException(
      message: String,
      error: Throwable): Option[RuntimeException] = {
    // Spark 4.x names the function, getbit or bit_get, in this error, and Velox's message does not.
    if (SparkVersionUtil.gteSpark40) {
      None
    } else {
      InvalidBitPosition.findFirstMatchIn(message).map {
        m =>
          val reason =
            if (m.group(2).startsWith("be")) "is less than zero" else "exceeds the bit upper limit"
          new IllegalArgumentException(s"Invalid bit position: ${m.group(1)} $reason", error)
      }
    }
  }

  // Translates a Velox bitmap_construct_agg position check failure into the exception Spark throws
  // for a position outside the bitmap.
  private def toInvalidBitmapPositionException(
      message: String,
      error: Throwable): Option[RuntimeException] = {
    // Spark 3.4 has no bitmap functions and no INVALID_BITMAP_POSITION error class.
    if (!SparkVersionUtil.gteSpark35) {
      None
    } else {
      InvalidBitmapPosition.findFirstMatchIn(message).map {
        m =>
          // Builds the exception QueryExecutionErrors.invalidBitmapPositionError builds.
          val bitmapError = new SparkArrayIndexOutOfBoundsException(
            "INVALID_BITMAP_POSITION",
            Map(
              "bitPosition" -> m.group(1),
              "bitmapNumBytes" -> BitmapNumBytes.toString,
              "bitmapNumBits" -> (BitmapNumBytes * 8).toString),
            Array.empty[QueryContext],
            ""
          )
          bitmapError.initCause(error)
          bitmapError
      }
    }
  }

  // Translates a Velox assert_not_null failure into the exception Spark throws for a null in a
  // non-nullable field.
  private def toNotNullAssertViolation(
      message: String,
      error: Throwable): Option[RuntimeException] = {
    // Spark 3.x throws a NullPointerException whose message names the field instead.
    if (!SparkVersionUtil.gteSpark40 || NotNullAssertViolated.findFirstIn(message).isEmpty) {
      None
    } else {
      // Builds the exception QueryExecutionErrors.notNullAssertViolation builds. Velox's message
      // does not name the field, so the path is "\n\n", the value Spark uses when it has none.
      Some(
        new SparkRuntimeException(
          "NOT_NULL_ASSERT_VIOLATION",
          Map("walkedTypePath" -> "\n\n"),
          error,
          Array.empty[QueryContext],
          ""))
    }
  }

  // Translates a Velox long overflow error into the ArithmeticException Spark throws for one.
  private def toLongOverflowException(
      message: String,
      error: Throwable): Option[RuntimeException] = {
    LongOverflow.findFirstIn(message).map {
      _ =>
        val overflowError = new ArithmeticException("long overflow")
        overflowError.initCause(error)
        overflowError
    }
  }

  private def causes(error: Throwable): Iterator[Throwable] = {
    val seen = mutable.Set.empty[Throwable]
    Iterator.iterate(error)(_.getCause).takeWhile(e => e != null && seen.add(e))
  }
}
