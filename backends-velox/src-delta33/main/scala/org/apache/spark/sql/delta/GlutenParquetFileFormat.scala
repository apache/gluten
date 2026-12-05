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
package org.apache.spark.sql.delta

import org.apache.gluten.execution.datasource.GlutenFormatFactory

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.datasources.{OutputWriter, OutputWriterFactory}
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFileFormat, ParquetOptions}
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.types.StructType

import org.apache.hadoop.fs.FileStatus
import org.apache.hadoop.mapreduce.{Job, TaskAttemptContext}
import org.apache.parquet.hadoop.ParquetOutputFormat
import org.apache.parquet.hadoop.codec.CodecConfig
import org.apache.parquet.hadoop.util.ContextUtil
class GlutenParquetFileFormat
  extends ParquetFileFormat
  with DataSourceRegister
  with Logging
  with Serializable {

  override def shortName(): String = "gluten-parquet"

  override def toString: String = "GlutenParquet"

  override def hashCode(): Int = getClass.hashCode()

  override def equals(other: Any): Boolean = other.isInstanceOf[GlutenParquetFileFormat]

  override def inferSchema(
      sparkSession: SparkSession,
      options: Map[String, String],
      files: Seq[FileStatus]): Option[StructType] = {
    super.inferSchema(sparkSession, options, files)
  }

  override def prepareWrite(
      sparkSession: SparkSession,
      job: Job,
      options: Map[String, String],
      dataSchema: StructType): OutputWriterFactory = {
    val emptyWriterFactory = super.prepareWrite(sparkSession, job, options, dataSchema)
    // Pass compression to job conf so that the file extension can be aware of it.
    val conf = ContextUtil.getConfiguration(job)
    val parquetOptions = new ParquetOptions(options, sparkSession.sessionState.conf)
    conf.set(ParquetOutputFormat.COMPRESSION, parquetOptions.compressionCodecClassName)
    val nativeConf =
      GlutenFormatFactory("parquet")
        .nativeConf(options, parquetOptions.compressionCodecClassName)

    new OutputWriterFactory {
      override def getFileExtension(context: TaskAttemptContext): String = {
        CodecConfig.from(context).getCodec.getExtension + ".parquet"
      }

      override def newInstance(
          filePath: String,
          dataSchema: StructType,
          context: TaskAttemptContext): OutputWriter = {
        new OutputWriter {
          private var nativeWriter: OutputWriter = _
          private var hasInput = false

          override def write(row: InternalRow): Unit = {
            // Do not create an empty file during abort if native initialization fails.
            hasInput = true
            if (nativeWriter == null) {
              nativeWriter = GlutenFormatFactory("parquet")
                .createOutputWriter(filePath, dataSchema, context, nativeConf)
            }
            nativeWriter.write(row)
          }

          override def close(): Unit = {
            if (nativeWriter != null) {
              nativeWriter.close()
            } else if (!hasInput) {
              // Velox leaves a zero-byte file when no rows arrive. Spark writes the empty footer.
              emptyWriterFactory.newInstance(filePath, dataSchema, context).close()
            }
          }

          override def path(): String = filePath
        }
      }
    }
  }
}
