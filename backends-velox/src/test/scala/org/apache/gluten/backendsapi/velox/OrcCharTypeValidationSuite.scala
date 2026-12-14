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
package org.apache.gluten.backendsapi.velox

import org.apache.gluten.config.{GlutenConfig, VeloxConfig}
import org.apache.gluten.execution.ValidationResult
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import org.apache.hadoop.conf.Configuration
import org.scalatest.funsuite.AnyFunSuite

class OrcCharTypeValidationSuite extends AnyFunSuite {
  private def validate(
      types: Seq[DataType],
      projectStrings: Boolean = true,
      charFallback: Boolean = true): ValidationResult = {
    val conf = new SQLConf
    conf.setConfString(VeloxConfig.VELOX_ORC_SCAN_ENABLED.key, "true")
    conf.setConfString(
      GlutenConfig.VELOX_FORCE_ORC_CHAR_TYPE_SCAN_FALLBACK.key,
      charFallback.toString)
    SQLConf.withExistingConf(conf) {
      val rawSchema = StructType(StructField("id", IntegerType) +:
        types.zipWithIndex.map { case (dataType, i) => StructField(s"s$i", dataType) })
      val schema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(rawSchema)
      val projected = if (projectStrings) schema.fields else schema.fields.take(1)
      VeloxBackendSettings.validateScanExec(
        ReadFileFormat.OrcReadFormat,
        projected,
        schema,
        Nil,
        Map.empty,
        new Configuration(false),
        Set.empty)
    }
  }

  test("ORC VARCHAR metadata does not trigger the CHAR guard") {
    for (length <- Seq(1, 32, 64); projectStrings <- Seq(false, true)) {
      val result = validate(Seq(VarcharType(length)), projectStrings)
      assert(result.ok())
    }
  }

  test("ORC CHAR still falls back even when it is not projected") {
    for (
      types <- Seq(Seq(CharType(10)), Seq(VarcharType(32), CharType(10)));
      projectStrings <- Seq(false, true)
    ) {
      val result = validate(types, projectStrings)
      assert(!result.ok())
      assert(result.reason().contains("Some(char(10))(force fallback)"), result.reason())
      assert(!result.reason().contains("varchar"), result.reason())
    }
  }

  test("plain ORC STRING and the CHAR fallback switch retain their behavior") {
    assert(validate(Seq(StringType)).ok())
    assert(validate(Seq(CharType(10)), charFallback = false).ok())
  }
}
