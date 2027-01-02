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

/**
 * Spark error conditions that native code can attach to an error, as defined in Spark's
 * common/utils/src/main/resources/error/error-conditions.json. The JNI boundary passes the
 * condition of a native error to Java as the error condition of a GlutenNativeException, for
 * example "DIVIDE_BY_ZERO".
 */
object SparkErrorCodes {

  val ArithmeticOverflow = "ARITHMETIC_OVERFLOW"
  val CannotParseTimestamp = "CANNOT_PARSE_TIMESTAMP"
  val CastInvalidInput = "CAST_INVALID_INPUT"
  val CastOverflow = "CAST_OVERFLOW"
  val DatetimeFieldOutOfBoundsWithoutSuggestion = "DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION"
  val DivideByZero = "DIVIDE_BY_ZERO"
  val IllegalDayOfWeek = "ILLEGAL_DAY_OF_WEEK"
  val IntervalArithmeticOverflowWithoutSuggestion =
    "INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION"
  val InvalidFractionOfSecond = "INVALID_FRACTION_OF_SECOND"
  val InvalidTimezone = "INVALID_TIMEZONE"
  val RemainderByZero = "REMAINDER_BY_ZERO"
}
