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
package org.apache.spark.sql.execution

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.columnarbatch.ColumnarBatches
import org.apache.gluten.config.VeloxConfig
import org.apache.gluten.expression.ExpressionUtils
import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators
import org.apache.gluten.runtime.Runtimes
import org.apache.gluten.vectorized.{ColumnarBatchSerializeResult, ColumnarBatchSerializerJniWrapper}

import org.apache.spark.SparkContext
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeRow
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastMode, BroadcastPartitioning, IdentityBroadcastMode, Partitioning}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.joins.{BuildSideRelation, EmptyHashedRelation, HashedRelation, HashedRelationBroadcastMode, LongHashedRelation}
import org.apache.spark.sql.execution.unsafe.{JniUnsafeByteBuffer, UnsafeColumnarBuildSideRelation}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.task.TaskResources

import org.apache.arrow.util.AutoCloseables

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

// Utility methods to convert Vanilla broadcast relations from/to Velox broadcast relations.
// FIXME: Truncate output with batch size.
object BroadcastUtils {
  def veloxToSparkUnsafe[F, T](
      context: SparkContext,
      mode: BroadcastMode,
      from: Broadcast[F],
      fn: Iterator[ColumnarBatch] => Iterator[InternalRow]): Broadcast[T] = {
    mode match {
      case HashedRelationBroadcastMode(_, _) =>
        // ColumnarBuildSideRelation to HashedRelation.
        val fromBroadcast = from.asInstanceOf[Broadcast[BuildSideRelation]]
        val fromRelation = fromBroadcast.value.asReadOnlyCopy()
        var rowCount: Long = 0
        val toRelation = TaskResources.runUnsafe {
          val rowIterator = fn(fromRelation.deserialized.flatMap {
            cb =>
              rowCount += cb.numRows()
              Iterator(cb)
          })
          mode.transform(rowIterator, Some(rowCount))
        }
        // Rebroadcast Spark relation.
        context.broadcast(toRelation).asInstanceOf[Broadcast[T]]
      case IdentityBroadcastMode =>
        // ColumnarBuildSideRelation to HashedRelation.
        val fromBroadcast = from.asInstanceOf[Broadcast[BuildSideRelation]]
        val fromRelation = fromBroadcast.value.asReadOnlyCopy()
        val toRelation = TaskResources.runUnsafe {
          val rowIterator = fn(fromRelation.deserialized)
          val rowArray = new ArrayBuffer[InternalRow]

          /**
           * [[org.apache.gluten.execution.VeloxColumnarToRowExec.toRowIterator()]] creates a single
           * UnsafeRow. The iterator uses this same unsafe row and keep on changing the pointer to
           * point to new value. If we directly call rowIterator.toArray() then all the elements in
           * array points to same UnsafeRow object resulting in wrong output. here we need to create
           * a array having individual UnsafeRow object.
           */
          while (rowIterator.hasNext) {
            val unsafeRow = rowIterator.next().asInstanceOf[UnsafeRow]
            rowArray.append(unsafeRow.copy())
          }
          rowArray.toArray
        }
        // Rebroadcast Spark relation.
        context.broadcast(toRelation).asInstanceOf[Broadcast[T]]
      case _ => throw new IllegalStateException("Unexpected broadcast mode: " + mode)
    }
  }

  def sparkToVeloxUnsafe[F, T](
      context: SparkContext,
      mode: BroadcastMode,
      schema: StructType,
      from: Broadcast[F],
      fn: Iterator[InternalRow] => Iterator[ColumnarBatch]): Broadcast[T] = {

    def batchIterationToRelation(batchItr: () => Iterator[ColumnarBatch]): BuildSideRelation = {
      TaskResources.runUnsafe {
        serializeStream(batchItr()) match {
          case ColumnarBatchSerializeResult.EMPTY =>
            ColumnarBuildSideRelation(
              ExpressionUtils.attributesFromStruct(schema),
              Array[Array[Byte]](),
              mode)
          case result: ColumnarBatchSerializeResult =>
            if (result.isOffHeap) {
              UnsafeColumnarBuildSideRelation(
                ExpressionUtils.attributesFromStruct(schema),
                result.offHeapData().asScala.toSeq,
                mode,
                Seq.empty,
                result.isOffHeap)
            } else {
              ColumnarBuildSideRelation(
                ExpressionUtils.attributesFromStruct(schema),
                result.onHeapData().asScala.toArray,
                mode)
            }
        }
      }
    }

    mode match {
      case HashedRelationBroadcastMode(_, _) =>
        // HashedRelation to ColumnarBuildSideRelation.
        val fromBroadcast = from.asInstanceOf[Broadcast[HashedRelation]]
        val fromRelation = fromBroadcast.value.asReadOnlyCopy()
        val toRelation = batchIterationToRelation(() => fn(reconstructRows(fromRelation)))
        // Rebroadcast Velox relation.
        context.broadcast(toRelation).asInstanceOf[Broadcast[T]]
      case IdentityBroadcastMode =>
        // Array[InternalRow] to ColumnarBuildSideRelation.
        val fromBroadcast = from.asInstanceOf[Broadcast[Array[InternalRow]]]
        val fromRelation = fromBroadcast.value
        val toRelation = batchIterationToRelation(() => fn(fromRelation.iterator))
        // Rebroadcast Velox relation.
        context.broadcast(toRelation).asInstanceOf[Broadcast[T]]
      case _ => throw new IllegalStateException("Unexpected broadcast mode: " + mode)
    }
  }

  /**
   * Returns the error vanilla Spark's BroadcastExchangeExec throws when the broadcast table is too
   * large, so that it has the same error condition.
   */
  def cannotBroadcastTableOverMaxTableBytesError(
      maxBroadcastTableBytes: Long,
      dataSize: Long): Throwable = {
    QueryExecutionErrors.cannotBroadcastTableOverMaxTableBytesError(
      maxBroadcastTableBytes,
      dataSize)
  }

  def getBroadcastMode(partitioning: Partitioning): BroadcastMode = {
    partitioning match {
      case BroadcastPartitioning(mode) =>
        mode
      case _ =>
        throw new IllegalArgumentException("Unexpected partitioning: " + partitioning.toString)
    }
  }

  def serializeStream(batches: Iterator[ColumnarBatch]): ColumnarBatchSerializeResult = {
    val mergeBatches = VeloxConfig.get.broadcastBuildMergeBatches
    val filtered = batches
      .filter(_.numRows() != 0)
      .map(
        b => {
          ColumnarBatches.retain(b)
          b
        })

    if (mergeBatches) {
      serializeStreamMerged(filtered)
    } else {
      serializeStreamPerBatch(filtered)
    }
  }

  private def serializeStreamMerged(
      filtered: Iterator[ColumnarBatch]): ColumnarBatchSerializeResult = {
    var numRows: Long = 0
    val handles = new ArrayBuffer[Long]()
    val retainedBatches = new ArrayBuffer[ColumnarBatch]()
    filtered.foreach {
      b =>
        numRows += b.numRows()
        handles += ColumnarBatches.getNativeHandle(BackendsApiManager.getBackendName, b)
        retainedBatches += b
    }
    if (handles.nonEmpty) {
      try {
        val jniWrapper = ColumnarBatchSerializerJniWrapper
          .create(
            Runtimes
              .contextInstance(BackendsApiManager.getBackendName, "BroadcastUtils#serializeStream"))
        val merged =
          jniWrapper.serializeAll(handles.toArray, ArrowBufferAllocators.broadcastInstance())

        // Merging produces a single payload. Spark/Gluten broadcast serialization cannot handle
        // a single buffer larger than 2GB, so fall back to per-batch serialization in that case.
        if (merged.size() > Integer.MAX_VALUE) {
          merged.toUnsafeByteArray.release()
          val batchesToSerialize = retainedBatches.toArray
          retainedBatches.clear()
          return serializeStreamPerBatch(batchesToSerialize.iterator)
        }

        val useOffheapBroadcastBuildRelation =
          VeloxConfig.get.enableBroadcastBuildRelationInOffheap
        new ColumnarBatchSerializeResult(
          useOffheapBroadcastBuildRelation,
          numRows,
          java.util.Collections.singletonList(merged))
      } finally {
        retainedBatches.foreach(ColumnarBatches.release)
      }
    } else {
      ColumnarBatchSerializeResult.EMPTY
    }
  }

  private def serializeStreamPerBatch(
      filtered: Iterator[ColumnarBatch]): ColumnarBatchSerializeResult = {
    var numRows: Long = 0
    val values = new ArrayBuffer[JniUnsafeByteBuffer]()
    try {
      filtered.foreach {
        b =>
          try {
            val handle = ColumnarBatches.getNativeHandle(BackendsApiManager.getBackendName, b)
            numRows += b.numRows()
            val buffer = ColumnarBatchSerializerJniWrapper
              .create(
                Runtimes
                  .contextInstance(
                    BackendsApiManager.getBackendName,
                    "BroadcastUtils#serializeStream"))
              .serialize(handle, ArrowBufferAllocators.broadcastInstance())
            values += buffer
          } finally {
            ColumnarBatches.release(b)
          }
      }
      if (values.nonEmpty) {
        val useOffheapBroadcastBuildRelation =
          VeloxConfig.get.enableBroadcastBuildRelationInOffheap
        new ColumnarBatchSerializeResult(useOffheapBroadcastBuildRelation, numRows, values.asJava)
      } else {
        ColumnarBatchSerializeResult.EMPTY
      }
    } catch {
      case failure: Throwable =>
        AutoCloseables.close(failure, values.asJava)
        throw failure
    }
  }

  private def reconstructRows(relation: HashedRelation): Iterator[InternalRow] = {
    // It seems that LongHashedRelation and UnsafeHashedRelation don't follow the same
    //  criteria while getting values from them.
    // Should review the internals of this part of code.
    relation match {
      case relation: LongHashedRelation if relation.keyIsUnique =>
        relation.keys().map(k => relation.getValue(k))
      case relation: LongHashedRelation if !relation.keyIsUnique =>
        relation.keys().flatMap(k => relation.get(k))
      case EmptyHashedRelation => Iterator.empty
      case other => other.valuesWithKeyIndex().map(_.getValue)
    }
  }
}
