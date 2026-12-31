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

import org.apache.spark.SparkThrowable

import org.scalatest.Assertions

/** Assertions on the Spark exceptions that a translator raises for native errors. */
trait NativeErrorTranslatorAssertions extends Assertions {

  protected val ansiConfig = "\"spark.sql.ansi.enabled\""

  /** The translator under test. */
  protected def translate(error: Throwable): RuntimeException

  // Asserts that the native error is translated into `sparkErrorClass` with the condition and
  // message parameters that Spark raises, and keeps the native error as its cause.
  protected def assertTranslated(
      native: GlutenNativeException,
      sparkErrorClass: Class[_],
      condition: String,
      parameters: Map[String, String]): Unit = {
    val translated = translate(native)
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
    // PySpark reads every query context entry, so a null entry fails the Python error conversion.
    assert(sparkError.getQueryContext.isEmpty)
  }

  protected def assertNotTranslated(native: GlutenNativeException): Unit =
    assert(translate(native) == null, native.getReason)
}
