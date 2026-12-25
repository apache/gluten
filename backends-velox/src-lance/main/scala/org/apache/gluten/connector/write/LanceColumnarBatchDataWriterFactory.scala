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
package org.apache.gluten.connector.write

import org.apache.spark.sql.connector.write.DataWriter
import org.apache.spark.sql.vectorized.ColumnarBatch

import org.apache.arrow.vector.types.pojo.Schema
import org.lance.spark.LanceRuntime
import org.lance.spark.write.FragmentWriteSpec

/** Arrow's Schema isn't serializable, so the commit schema is shipped as JSON. */
case class LanceColumnarBatchDataWriterFactory(
    spec: FragmentWriteSpec,
    commitSchemaJson: String,
    queueCapacity: Int,
    stopTimeoutMs: Long,
    pollIntervalMs: Long)
  extends ColumnarBatchDataWriterFactory {
  override def createWriter(partitionId: Int, taskId: Long): DataWriter[ColumnarBatch] = {
    // lance-spark's writer factory does this too.
    LanceRuntime.enableOpenTelemetry()
    new LanceColumnarBatchDataWriter(
      spec,
      Schema.fromJSON(commitSchemaJson),
      queueCapacity,
      stopTimeoutMs,
      pollIntervalMs)
  }
}
