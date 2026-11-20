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
package org.apache.gluten.utils

import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.utils.{SparkArrowUtil, SparkSchemaUtil}
import org.apache.spark.util.SparkVersionUtil

import org.apache.arrow.vector.types.{TimeUnit => ArrowTimeUnit}
import org.apache.arrow.vector.types.pojo.ArrowType
import org.scalatest.funsuite.AnyFunSuite

class SparkArrowUtilSuite extends AnyFunSuite {
  test("file schemas preserve nested field names and NTZ tags with either Arrow offset width") {
    val schema = StructType.fromDDL(
      "items array<struct<EventTime:timestamp_ntz,Instant:timestamp,Labels:map<string,binary>>>")
    for (enabled <- Seq(false, true)) {
      val conf = new SQLConf
      conf.setConf(SQLConf.CASE_SENSITIVE, false)
      conf.setConfString("spark.sql.execution.arrow.useLargeVarTypes", enabled.toString)
      val fileSchema = SQLConf.withExistingConf(conf) {
        SparkSchemaUtil.toArrowSchemaForWrite(schema)
      }
      assert(SparkArrowUtil.fromArrowSchema(fileSchema) == schema)
      val fields = fileSchema.getFields.get(0).getChildren.get(0).getChildren
      val tag = SparkArrowUtil.VeloxTimestampTypeMetadataKey
      assert(fields.get(0).getType == new ArrowType.Timestamp(ArrowTimeUnit.MICROSECOND, null))
      assert(fields.get(0).getMetadata.get(tag) == SparkArrowUtil.VeloxTimestampUtcMetadataValue)
      assert(fields.get(1).getType == new ArrowType.Timestamp(ArrowTimeUnit.MICROSECOND, "UTC"))
      assert(!fields.get(1).getMetadata.containsKey(tag))
      val entries = fields.get(2).getChildren.get(0).getChildren
      val large = enabled && SparkVersionUtil.gteSpark35
      assert(entries.get(0).getType == (if (large) ArrowType.LargeUtf8.INSTANCE
                                        else ArrowType.Utf8.INSTANCE))
      assert(entries.get(1).getType == (if (large) ArrowType.LargeBinary.INSTANCE
                                        else ArrowType.Binary.INSTANCE))
    }
  }
}
