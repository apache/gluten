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

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.connector.write.ColumnarStreamingDataWriterFactory

import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.connector.distributions.UnspecifiedDistribution
import org.apache.spark.sql.connector.write.{BatchWrite, RequiresDistributionAndOrdering, Write}
import org.apache.spark.sql.execution.datasources.v2.V2ExistingTableWriteExec
import org.apache.spark.sql.types.StructType

import org.lance.spark.write.{LanceBatchWrite, SparkWrite}

/**
 * A Lance batch write offloaded to a native backend. Tasks write fragments from native batches, and
 * lance-spark's [[LanceBatchWrite]] commits them on the driver. The backend gives the writer
 * factory and the columns it can't write.
 */
trait LanceWriteExec extends ColumnarV2TableWriteExec {

  protected def lanceBatchWrite: LanceBatchWrite = batchWrite.asInstanceOf[LanceBatchWrite]

  override protected def createStreamingWriterFactory(
      schema: StructType): ColumnarStreamingDataWriterFactory =
    throw new UnsupportedOperationException("Streaming writes to Lance are not offloaded")

  override def doValidateInternal(): ValidationResult = {
    if (!LanceWriteExec.supportsWrite(write)) {
      return ValidationResult.failed(s"Not a Lance write: ${write.getClass.getName}")
    }
    write match {
      case r: RequiresDistributionAndOrdering
          if !r.requiredDistribution().isInstanceOf[UnspecifiedDistribution] =>
        return ValidationResult.failed("Lance table requires a write distribution (sharded)")
      case _ =>
    }
    BackendsApiManager.getValidatorApiInstance.doSchemaValidate(query.schema) match {
      case Some(reason) => return ValidationResult.failed(reason)
      case None =>
    }
    unsupportedColumn match {
      case Some(reason) => ValidationResult.failed(reason)
      case None => ValidationResult.succeeded
    }
  }

  /** The reason the backend can't write one of the columns, if there is one. */
  protected def unsupportedColumn: Option[String]
}

object LanceWriteExec {
  private val BATCH_WRITE_TAG: TreeNodeTag[BatchWrite] =
    TreeNodeTag[BatchWrite]("org.apache.gluten.LanceBatchWriteTag")

  def supportsWrite(write: Write): Boolean = write.isInstanceOf[SparkWrite]

  /**
   * Builds the batch write once per vanilla node and caches it in a tag. SparkWrite.toBatch opens
   * the table on every call, and the planner offloads a node twice (validate, then replace). The
   * offloaded node takes the batch write as a constructor argument, so its copies keep it too. That
   * builds it before validation, though only the column check needs it (for the commit schema). So
   * if the offloaded node fails validation, the table is opened again when AppendDataExec calls
   * SparkWrite.toBatch to run the write.
   */
  def batchWriteOf(original: V2ExistingTableWriteExec): BatchWrite =
    original.getTagValue(BATCH_WRITE_TAG).getOrElse {
      val batchWrite = original.write.toBatch
      original.setTagValue(BATCH_WRITE_TAG, batchWrite)
      batchWrite
    }
}
