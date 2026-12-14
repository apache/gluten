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
package org.apache.gluten.expression

import org.apache.spark.sql.internal.SQLConf

trait ExpressionRestrictions {
  val functionName: String
  val restrictionMessages: Array[String]
}

object FromJsonRestrictions extends ExpressionRestrictions {
  val MUST_ENABLE_PARTIAL_RESULTS: String =
    s"${ExpressionNames.FROM_JSON} with 'spark.sql.json.enablePartialResults = false' " +
      s"is not supported in Velox"
  val NOT_SUPPORT_WITH_OPTIONS: String =
    s"${ExpressionNames.FROM_JSON} with options is not supported in Velox"
  val NOT_SUPPORT_CASE_SENSITIVE: String =
    s"${ExpressionNames.FROM_JSON} with " +
      s"'${SQLConf.CASE_SENSITIVE.key} = true' is not supported in Velox"
  val NOT_SUPPORT_DUPLICATE_KEYS: String =
    s"${ExpressionNames.FROM_JSON} with duplicate keys is not supported in Velox"
  val NOT_SUPPORT_COLUMN_CORRUPT_RECORD: String =
    s"${ExpressionNames.FROM_JSON} with column corrupt record is not supported in Velox"

  override val functionName: String = ExpressionNames.FROM_JSON

  override val restrictionMessages: Array[String] = Array(
    MUST_ENABLE_PARTIAL_RESULTS,
    NOT_SUPPORT_WITH_OPTIONS,
    NOT_SUPPORT_CASE_SENSITIVE,
    NOT_SUPPORT_DUPLICATE_KEYS,
    NOT_SUPPORT_COLUMN_CORRUPT_RECORD
  )
}

object ToJsonRestrictions extends ExpressionRestrictions {
  val NOT_SUPPORT_WITH_OPTIONS: String =
    s"${ExpressionNames.TO_JSON} with options is not supported in Velox"

  val NOT_SUPPORT_ESCAPED_FIELD_NAMES: String =
    s"${ExpressionNames.TO_JSON} with struct field names requiring JSON escaping is not supported"

  val NOT_SUPPORT_RENAME_WITH_NAME_BASED_CAST: String =
    s"${ExpressionNames.TO_JSON} needs positional struct casts to restore struct field names"

  val NOT_SUPPORT_RENAME_WITH_DIFFERENT_NULL_HANDLING: String =
    s"${ExpressionNames.TO_JSON} needs the same ignoreNullFields setting in Spark and Velox" +
      " to restore struct field names"

  val NOT_SUPPORT_RENAME_FOR_SCHEMA: String =
    s"${ExpressionNames.TO_JSON} restores struct field names only for schemas with boolean," +
      " integral or null values, boolean or integral map keys, and no existence defaults"

  override val functionName: String = ExpressionNames.TO_JSON

  override val restrictionMessages: Array[String] =
    Array(
      NOT_SUPPORT_WITH_OPTIONS,
      NOT_SUPPORT_ESCAPED_FIELD_NAMES,
      NOT_SUPPORT_RENAME_WITH_NAME_BASED_CAST,
      NOT_SUPPORT_RENAME_WITH_DIFFERENT_NULL_HANDLING,
      NOT_SUPPORT_RENAME_FOR_SCHEMA
    )
}

object Unbase64Restrictions extends ExpressionRestrictions {
  val NOT_SUPPORT_FAIL_ON_ERROR: String =
    s"${ExpressionNames.UNBASE64} with failOnError is not supported"

  override val functionName: String = ExpressionNames.UNBASE64

  override val restrictionMessages: Array[String] = Array(NOT_SUPPORT_FAIL_ON_ERROR)
}

object Base64Restrictions extends ExpressionRestrictions {
  val NOT_SUPPORT_DISABLE_CHUNK_BASE64_STRING: String =
    s"${ExpressionNames.BASE64} with chunkBase64String disabled is not supported"

  override val functionName: String = ExpressionNames.BASE64

  override val restrictionMessages: Array[String] = Array(NOT_SUPPORT_DISABLE_CHUNK_BASE64_STRING)
}

object RaiseErrorRestrictions extends ExpressionRestrictions {
  val ONLY_SUPPORT_ERROR_MESSAGE: String =
    s"Only 'errorMessage' is supported as the second argument in ${ExpressionNames.RAISE_ERROR}"

  override val functionName: String = ExpressionNames.RAISE_ERROR

  override val restrictionMessages: Array[String] = Array(ONLY_SUPPORT_ERROR_MESSAGE)
}

object FormatNumberRestrictions extends ExpressionRestrictions {
  val NOT_SUPPORT_DECIMAL_INPUT: String =
    s"${ExpressionNames.FORMAT_NUMBER} only supports tinyint, smallint, integer, bigint, " +
      s"float and double input; DecimalType input is not supported in Velox"

  val NOT_SUPPORT_STRING_FORMAT: String =
    s"${ExpressionNames.FORMAT_NUMBER} with a string format argument (e.g. '#,###.##') is not " +
      s"supported in Velox; only an integer number of decimal places is supported"

  override val functionName: String = ExpressionNames.FORMAT_NUMBER

  override val restrictionMessages: Array[String] =
    Array(NOT_SUPPORT_DECIMAL_INPUT, NOT_SUPPORT_STRING_FORMAT)
}

object ExpressionRestrictions {
  // Called by gen-function-support-docs.py to get all restrictions.
  def listAllRestrictions(): Array[ExpressionRestrictions] = {
    Array(
      FromJsonRestrictions,
      ToJsonRestrictions,
      Unbase64Restrictions,
      Base64Restrictions,
      FormatNumberRestrictions
    )
  }
}
