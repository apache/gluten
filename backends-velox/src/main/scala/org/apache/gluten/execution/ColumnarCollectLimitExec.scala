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

import org.apache.gluten.columnarbatch.{ColumnarBatches, VeloxColumnarBatches}
import org.apache.gluten.iterator.Iterators

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.vectorized.ColumnarBatch

case class ColumnarCollectLimitExec(
    limit: Int,
    child: SparkPlan,
    offset: Int = 0
) extends ColumnarCollectLimitBaseExec(limit, child, offset) {

  override protected def limitCollector(
      offset: Int,
      limit: Int): Iterator[ColumnarBatch] => Iterator[ColumnarBatch] =
    input => ColumnarCollectLimitExec.collectWithOffsetAndLimit(input, offset, limit)

  override def executeCollect(): Array[InternalRow] = {
    val rowsRdd = child.executeColumnar().mapPartitions {
      it =>
        val rows = VeloxColumnarToRowExec.toRowIterator(it)
        rows.map(_.copy())
    }

    if (limit >= 0) {
      if (offset > 0) {
        rowsRdd.take(limit).drop(offset)
      } else {
        rowsRdd.take(limit)
      }
    } else {
      rowsRdd.collect().drop(offset)
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)
}

object ColumnarCollectLimitExec {

  /**
   * Returns an iterator that gives offset to limit rows in total from the input partitionIter.
   * Either retain the entire batch if it fits within the remaining limit, or prune it if it
   * partially exceeds the remaining limit/offset.
   */
  private def collectWithOffsetAndLimit(
      inputIter: Iterator[ColumnarBatch],
      offset: Int,
      limit: Int): Iterator[ColumnarBatch] = {

    val unlimited = limit < 0
    var rowsToSkip = math.max(offset, 0)
    var rowsToCollect = if (unlimited) Int.MaxValue else limit

    val iter = new Iterator[ColumnarBatch] with AutoCloseable {
      private var nextBatch: Option[ColumnarBatch] = None

      override def hasNext: Boolean = {
        nextBatch.isDefined || fetchNextBatch()
      }

      override def next(): ColumnarBatch = {
        if (!hasNext) throw new NoSuchElementException("No more batches available.")
        val batch = nextBatch.get
        nextBatch = None
        batch
      }

      override def close(): Unit = {
        nextBatch.foreach(_.close())
        nextBatch = None
      }

      /**
       * Advance the iterator until we find a batch (possibly sliced) that we can return, or exhaust
       * the input.
       */
      private def fetchNextBatch(): Boolean = {

        if (rowsToCollect <= 0) return false

        while (inputIter.hasNext) {
          val batch = inputIter.next()
          val batchSize = batch.numRows()

          if (rowsToSkip >= batchSize) {
            rowsToSkip -= batchSize
            batch.close()
          } else {
            val startIndex = rowsToSkip
            val leftoverAfterSkip = batchSize - startIndex
            rowsToSkip = 0

            val needed = math.min(rowsToCollect, leftoverAfterSkip)

            val prunedBatch =
              if (startIndex == 0 && needed == batchSize) {
                ColumnarBatches.retain(batch)
                batch
              } else {
                VeloxColumnarBatches.slice(batch, startIndex, needed)
              }

            rowsToCollect -= needed
            nextBatch = Some(prunedBatch)
            return true
          }
        }
        false
      }
    }

    Iterators
      .wrap(iter)
      .recyclePayload(_.close())
      .recycleIterator(iter.close())
      .protectInvocationFlow()
      .create()
  }
}
