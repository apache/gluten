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

/**
 * Translates native errors into the matching Spark exceptions by their Spark error conditions.
 *
 * The JNI boundary raises a GlutenNativeException for a native error that its backend describes.
 * Its error condition is the Spark error condition of the error, for example "DIVIDE_BY_ZERO". The
 * mapping does not depend on the backend. Errors without a supported condition are left to the
 * backend, see IteratorApi.translateNativeError.
 */
object NativeErrorTranslator extends Logging {

  /**
   * Returns the Spark exception for a native error with a supported error condition, with the
   * native error as its cause. Returns null for any other error.
   */
  def translate(error: Throwable): RuntimeException = error match {
    case e: GlutenNativeException if !e.getErrorCondition.isEmpty =>
      val condition = e.getErrorCondition
      toSparkException(condition) match {
        case Some(sparkError) =>
          sparkError.initCause(e)
          logInfo(
            s"Translated native error with error condition $condition to " +
              s"${sparkError.getClass.getName}.")
          sparkError
        case None =>
          logWarning(s"Native error has error condition $condition, which is not supported yet.")
          null
      }
    case _ => null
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
}
