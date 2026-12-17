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

import org.apache.spark.{QueryContext, SparkArithmeticException}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.internal.SQLConf

import scala.util.Try

/**
 * Translates native errors into the matching Spark exceptions by their Spark error conditions.
 *
 * The JNI boundary raises a GlutenNativeException for a native error that its backend describes.
 * Its error condition is the Spark error condition of the error, for example "DIVIDE_BY_ZERO". The
 * mapping does not depend on the backend. Errors without a supported condition are left to the
 * backend, see IteratorApi.translateNativeError.
 *
 * The native error can carry the tag of the failing expression. Gluten sets it to the 1-based ID of
 * the Spark query context that SubstraitContext registered for the expression, so the Spark
 * exception can report the SQL fragment that failed.
 */
object NativeErrorTranslator extends Logging {

  /**
   * Returns the Spark exception for a native error with a supported error condition, with the
   * native error as its cause. Returns null for any other error.
   */
  def translate(error: Throwable): RuntimeException =
    translate(error, Array.empty[NativeQueryContext])

  /**
   * Same as translate(error), and resolves the expression tag of the native error against the query
   * contexts registered for the plan that raised it.
   */
  def translate(error: Throwable, queryContexts: Array[NativeQueryContext]): RuntimeException =
    error match {
      case e: GlutenNativeException if !e.getErrorCondition.isEmpty =>
        val condition = e.getErrorCondition
        val queryContext = queryContextOf(e, queryContexts)
        toSparkException(condition, queryContext) match {
          case Some(sparkError) =>
            sparkError.initCause(e)
            logInfo(
              s"Translated native error with error condition $condition to " +
                s"${sparkError.getClass.getName}, expression tag '${e.getExpressionTag}', " +
                s"query context found: ${queryContext.isDefined}.")
            sparkError
          case None =>
            logWarning(
              s"Native error has error condition $condition, which is not supported yet.")
            null
        }
      case _ => null
    }

  private def queryContextOf(
      error: GlutenNativeException,
      queryContexts: Array[NativeQueryContext]): Option[NativeQueryContext] = {
    val contexts = Option(queryContexts).getOrElse(Array.empty[NativeQueryContext])
    Option(error.getExpressionTag).filter(_.nonEmpty).flatMap {
      tag =>
        Try(tag.toInt).toOption.filter(id => id >= 1 && id <= contexts.length) match {
          case Some(id) => Some(contexts(id - 1))
          case None =>
            logWarning(
              s"Native error has expression tag '$tag', which matches none of the " +
                s"${contexts.length} query contexts of the plan. Reporting no query context.")
            None
        }
    }
  }

  // Without a query context, the context is left empty rather than null:
  // QueryExecutionErrors.divideByZeroError(null) reports a null context entry, which PySpark fails
  // to read.
  private def toSparkException(
      condition: String,
      queryContext: Option[NativeQueryContext]): Option[RuntimeException] = {
    val context = queryContext.map(c => Array(c.context)).getOrElse(Array.empty[QueryContext])
    val summary = queryContext.map(_.summary).getOrElse("")
    condition match {
      case SparkErrorCodes.DivideByZero =>
        Some(
          new SparkArithmeticException(
            SparkErrorCodes.DivideByZero,
            Map("config" -> QueryExecutionErrors.toSQLConf(SQLConf.ANSI_ENABLED.key)),
            context,
            summary))
      case _ => None
    }
  }
}
