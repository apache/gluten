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

import org.apache.spark.{QueryContext, SparkArithmeticException, SparkDateTimeException}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.SparkVersionUtil

import java.util.function.{Function => JFunction}

import scala.util.Try
import scala.util.control.NonFatal

/**
 * Translates native errors into the matching Spark exceptions by their Spark error conditions.
 *
 * The JNI boundary raises a GlutenNativeException for a native error that its backend describes.
 * Its error condition is the Spark error condition of the error, for example "DIVIDE_BY_ZERO". This
 * translator supports the conditions whose Spark message parameters do not depend on the backend. A
 * condition whose parameters are read from the backend's reason or function name is left to the
 * backend, see IteratorApi.translateNativeError.
 *
 * The native error can carry the tag of the failing expression. Gluten sets it to the 1-based ID of
 * the Spark query context that SubstraitContext registered for the expression, so the Spark
 * exception can report the SQL fragment that failed. As in Spark, the summary of the context, which
 * the exception appends to its message, is rendered only here, when the error is translated.
 * Without a query context, the exceptions are built with an empty context, as Spark's builders such
 * as QueryExecutionErrors.divideByZeroError(null) would report a null context entry, which PySpark
 * fails to read.
 */
object NativeErrorTranslator extends Logging {

  /** Builds the Spark exception for a native error, or returns None if it cannot. */
  private[errors] type Translator = GlutenNativeException => Option[RuntimeException]

  /** A query context with its rendered summary. */
  private[errors] case class QueryContextWithSummary(context: QueryContext, summary: String)

  // Builds the Spark exception for a native error with the query context of its expression.
  private type ContextualTranslator =
    (GlutenNativeException, Option[QueryContextWithSummary]) => Option[RuntimeException]

  private val translators: PartialFunction[String, ContextualTranslator] = {
    case SparkErrorCodes.DivideByZero => divideByZero
    case SparkErrorCodes.RemainderByZero => remainderByZero
    case SparkErrorCodes.IntervalArithmeticOverflowWithoutSuggestion => intervalArithmeticOverflow
  }

  /** Whether this translator translates native errors with the given error condition. */
  private[errors] def supports(condition: String): Boolean = translators.isDefinedAt(condition)

  /**
   * Returns the Spark exception for a native error with a supported error condition, with the
   * native error as its cause. Returns null for any other error.
   */
  def translate(error: Throwable): RuntimeException = translate(error, null, null)

  /**
   * Same as translate(error), and reports the query context of the failing expression: the
   * expression tag of the native error is resolved against the query contexts registered for the
   * plan that raised it, and `summary` renders the summary of the context, as its API differs
   * between Spark versions (see SparkShims.getQueryContextSummary). Either can be null if the plan
   * has no contexts.
   */
  def translate(
      error: Throwable,
      queryContexts: NativeQueryContexts,
      summary: JFunction[QueryContext, String]): RuntimeException =
    error match {
      case e: GlutenNativeException =>
        translators
          .lift(e.getErrorCondition)
          .map {
            toSparkException =>
              translateWith(e)(
                native => toSparkException(native, queryContextOf(native, queryContexts, summary)))
          }
          .orNull
      case _ => null
    }

  private def queryContextOf(
      error: GlutenNativeException,
      queryContexts: NativeQueryContexts,
      summary: JFunction[QueryContext, String]): Option[QueryContextWithSummary] = {
    val count = if (queryContexts == null || summary == null) 0 else queryContexts.size
    Option(error.getExpressionTag).filter(_.nonEmpty).flatMap {
      tag =>
        Try(tag.toInt).toOption.filter(id => id >= 1 && id <= count) match {
          case Some(id) =>
            queryContexts.get(id).map(c => QueryContextWithSummary(c, summary.apply(c)))
          case None =>
            logWarning(
              s"Native error has expression tag '$tag', which matches none of the " +
                s"$count query contexts of the plan. Reporting no query context.")
            None
        }
    }
  }

  /**
   * Builds the Spark exception for a native error with `toSparkException`. Returns null if
   * `toSparkException` returns None, as the Spark version has no matching exception or the
   * parameters of the condition cannot be read from the native error, or if it fails.
   */
  private[errors] def translateWith(e: GlutenNativeException)(
      toSparkException: Translator): RuntimeException = {
    val condition = e.getErrorCondition
    val function = e.getFunctionName
    try {
      toSparkException(e) match {
        case Some(sparkError) =>
          logInfo(
            s"Translated native error with error condition $condition from function " +
              s"'$function' to ${sparkError.getClass.getName}.")
          sparkError
        case None =>
          logWarning(
            s"Native error with error condition $condition from function '$function' is not " +
              "translated, as this Spark version has no matching exception or its parameters " +
              "cannot be read from the error.")
          null
      }
    } catch {
      case NonFatal(t) =>
        logWarning(
          s"Failed to translate native error with error condition $condition from function " +
            s"'$function'.",
          t)
        null
    }
  }

  private[errors] def ansiConfig: String = QueryExecutionErrors.toSQLConf(SQLConf.ANSI_ENABLED.key)

  private[errors] def arithmeticError(
      e: GlutenNativeException,
      condition: String,
      parameters: Map[String, String],
      queryContext: Option[QueryContextWithSummary]): RuntimeException = {
    val context = queryContext.map(c => Array(c.context)).getOrElse(Array.empty[QueryContext])
    val summary = queryContext.map(_.summary).getOrElse("")
    val sparkError = new SparkArithmeticException(condition, parameters, context, summary)
    sparkError.initCause(e)
    sparkError
  }

  /**
   * Builds a SparkDateTimeException with the native error as its cause. Only for Spark 4.0+, whose
   * SparkDateTimeException takes its cause through a constructor that Spark 3.x does not have.
   */
  private[errors] def dateTimeError(
      e: GlutenNativeException,
      condition: String,
      parameters: Map[String, String]): RuntimeException =
    dateTimeExceptionWithCause.newInstance(
      condition,
      parameters,
      Array.empty[QueryContext],
      "",
      Some(e))

  private lazy val dateTimeExceptionWithCause =
    classOf[SparkDateTimeException].getConstructor(
      classOf[String],
      classOf[Map[_, _]],
      classOf[Array[QueryContext]],
      classOf[String],
      classOf[Option[_]])

  private def divideByZero(
      e: GlutenNativeException,
      queryContext: Option[QueryContextWithSummary]): Option[RuntimeException] =
    Some(
      arithmeticError(e, SparkErrorCodes.DivideByZero, Map("config" -> ansiConfig), queryContext))

  // Spark 4.0 and earlier raise DIVIDE_BY_ZERO for a remainder by zero.
  private def remainderByZero(
      e: GlutenNativeException,
      queryContext: Option[QueryContextWithSummary]): Option[RuntimeException] = {
    val condition =
      if (SparkVersionUtil.gteSpark41) SparkErrorCodes.RemainderByZero
      else SparkErrorCodes.DivideByZero
    Some(arithmeticError(e, condition, Map("config" -> ansiConfig), queryContext))
  }

  // Spark 3.x has no sub-conditions of INTERVAL_ARITHMETIC_OVERFLOW.
  private def intervalArithmeticOverflow(
      e: GlutenNativeException,
      queryContext: Option[QueryContextWithSummary]): Option[RuntimeException] =
    if (SparkVersionUtil.gteSpark40) {
      Some(
        arithmeticError(
          e,
          SparkErrorCodes.IntervalArithmeticOverflowWithoutSuggestion,
          Map.empty,
          queryContext))
    } else {
      None
    }
}
