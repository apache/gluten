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

import org.apache.spark.{QueryContext, SparkArithmeticException, SparkRuntimeException}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.SparkVersionUtil

/**
 * Translates native errors into the matching Spark exceptions.
 *
 * The JNI boundary raises a GlutenNativeException for a native error that its backend describes.
 * Its error condition is the Spark error condition of the error, for example "DIVIDE_BY_ZERO".
 * Errors whose condition is not supported yet, or that have none, fall back to translation based on
 * the error message. The message-based translation can be removed for an error once native code
 * attaches its condition.
 *
 * This is for the Velox backend only: the messages it recognizes are Velox's error messages.
 */
object NativeErrorTranslator extends Logging {

  // Velox's message when a char or varchar value is longer than its declared length.
  private val CharVarcharLengthExceeded = "Exceeds allowed length limitation: (\\d+)".r

  // Velox's messages when a map has a duplicate key: "Duplicate map key was found: <key>", and
  // "Duplicate map key <key> was found." from map_concat.
  private val DuplicatedMapKey =
    "(?m)^Reason: Duplicate map key (?:was found: (.*)|(.*) was found\\.)$".r

  // Velox's messages when getbit's position is negative or not below the bit width of its input,
  // e.g. "(-1 vs. 0) The value of 'pos' argument must be greater than or equal to zero.".
  private val InvalidBitPosition =
    ("\\((-?\\d+) vs\\. -?\\d+\\) The value of 'pos' argument must " +
      "(be greater than or equal to zero|not exceed the number of bits in 'x' - 1)\\.").r

  // Velox's message when assert_not_null finds a null in a non-nullable field.
  private val NotNullAssertViolated = "(?m)^Reason: Null value appeared in non-nullable field$".r

  /**
   * Returns the Spark exception for a native error, with the native error as its cause. Returns
   * null if the error cannot be translated.
   */
  def translate(error: Throwable): RuntimeException =
    Option(error).flatMap(e => translateByErrorCondition(e).orElse(translateByMessage(e))).orNull

  // Only the GlutenNativeException raised at the JNI boundary carries the error condition. Any
  // other exception, including one with a native error as its cause, is translated by its message.
  private def translateByErrorCondition(error: Throwable): Option[RuntimeException] =
    error match {
      case e: GlutenNativeException if !e.getErrorCondition.isEmpty =>
        val condition = e.getErrorCondition
        val translated = toSparkException(condition)
        translated match {
          case Some(sparkError) =>
            sparkError.initCause(e)
            logInfo(
              s"Translated native error with error condition $condition to " +
                s"${sparkError.getClass.getName}.")
          case None =>
            logWarning(
              s"Native error has error condition $condition, which is not supported yet. " +
                "Translating it by its message.")
        }
        translated
      case _ => None
    }

  // The native error has no Spark query context. QueryExecutionErrors.divideByZeroError(null)
  // would report a null context entry, which PySpark fails to read, so the context is left empty.
  private def toSparkException(condition: String): Option[RuntimeException] = condition match {
    case SparkErrorCodes.DivideByZero =>
      Some(
        new SparkArithmeticException(
          SparkErrorCodes.DivideByZero,
          Map("config" -> QueryExecutionErrors.toSQLConf(SQLConf.ANSI_ENABLED.key)),
          Array.empty[QueryContext],
          ""))
    case _ => None
  }

  private def translateByMessage(error: Throwable): Option[RuntimeException] = {
    val translated = firstNonNullMessage(error).flatMap {
      message =>
        toSchemaException(message, error)
          .orElse(toCharVarcharLengthException(message, error))
          .orElse(toDuplicatedMapKeyException(message, error))
          .orElse(toInvalidBitPositionException(message, error))
          .orElse(toNotNullAssertViolation(message, error))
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

  private def firstNonNullMessage(error: Throwable): Option[String] =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(_.getMessage).find(_ != null)
}
