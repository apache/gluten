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
package org.apache.gluten.execution

import org.apache.gluten.config.GlutenLanceConfig
import org.apache.gluten.connector.write.{ColumnarBatchDataWriterFactory, LanceColumnarBatchDataWriter, LanceColumnarBatchDataWriterFactory}

import org.apache.spark.sql.types.StructType

/** A Lance write offloaded to Velox, whose tasks export their Velox batches to Lance. */
trait VeloxLanceWriteExec extends LanceWriteExec {
  override protected def createBatchWriterFactory(
      schema: StructType): ColumnarBatchDataWriterFactory = {
    val conf = GlutenLanceConfig.get
    LanceColumnarBatchDataWriterFactory(
      lanceBatchWrite.getFragmentWriteSpec,
      lanceBatchWrite.getCommitSchema.toJson,
      conf.writeQueueCapacity,
      conf.writeStopTimeoutMs,
      conf.writePollIntervalMs
    )
  }

  override protected def unsupportedColumn: Option[String] =
    LanceColumnarBatchDataWriter.unexportableColumn(lanceBatchWrite.getCommitSchema)
}
