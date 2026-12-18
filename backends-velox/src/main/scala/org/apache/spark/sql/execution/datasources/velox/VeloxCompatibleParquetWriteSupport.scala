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
package org.apache.spark.sql.execution.datasources.velox

import org.apache.spark.sql.execution.datasources.parquet.{ParquetReadSupport, ParquetWriteSupport}
import org.apache.spark.sql.internal.SQLConf

import org.apache.hadoop.conf.Configuration
import org.apache.parquet.hadoop.ParquetOutputFormat
import org.apache.parquet.hadoop.api.WriteSupport.WriteContext

import java.util.{HashMap => JHashMap}

/**
 * Spark's Parquet write support, writing a file that readers see as one the Velox writer wrote. The
 * Velox writer stores no Spark schema in the footer, so readers infer the schema from the Parquet
 * types, and it writes timestamps as INT64 microseconds.
 */
class VeloxCompatibleParquetWriteSupport extends ParquetWriteSupport {
  override def init(configuration: Configuration): WriteContext = {
    val context = super.init(configuration)
    val metadata = new JHashMap[String, String](context.getExtraMetaData)
    metadata.remove(ParquetReadSupport.SPARK_METADATA_KEY)
    new WriteContext(context.getSchema, metadata)
  }
}

object VeloxCompatibleParquetWriteSupport {

  /** Sets up a Hadoop conf prepared by Spark's ParquetFileFormat to write with this class. */
  def configure(conf: Configuration): Unit = {
    conf.set(
      ParquetOutputFormat.WRITE_SUPPORT_CLASS,
      classOf[VeloxCompatibleParquetWriteSupport].getName)
    conf.set(
      SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key,
      SQLConf.ParquetOutputTimestampType.TIMESTAMP_MICROS.toString)
  }
}
