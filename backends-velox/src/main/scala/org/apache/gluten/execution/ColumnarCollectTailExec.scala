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

import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.vectorized.ColumnarBatch

import scala.collection.mutable
import scala.util.control.Breaks._
import scala.util.control.NonFatal

case class ColumnarCollectTailExec(
    limit: Int,
    child: SparkPlan
) extends ColumnarCollectTailBaseExec(limit, child) {

  override protected def tailCollector(
      limit: Int): Iterator[ColumnarBatch] => Iterator[ColumnarBatch] =
    ColumnarCollectTailExec.collectTailRows(_, limit)

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)
}

object ColumnarCollectTailExec {
  private def closeAllBatches(
      batches: mutable.ListBuffer[ColumnarBatch],
      primary: Throwable = null): Unit = {
    var firstError: Throwable = primary
    while (batches.nonEmpty) {
      val batch = batches.remove(0)
      try {
        batch.close()
      } catch {
        case NonFatal(e) =>
          if (firstError == null) {
            firstError = e
          } else if (e ne firstError) {
            firstError.addSuppressed(e)
          }
      }
    }
    if (primary == null && firstError != null) {
      throw firstError
    }
  }

  private[execution] def collectTailRows(
      partitionIter: Iterator[ColumnarBatch],
      limit: Int
  ): Iterator[ColumnarBatch] = {
    if (!partitionIter.hasNext || limit <= 0) {
      return Iterator.empty
    }

    val tailQueue = new mutable.ListBuffer[ColumnarBatch]()
    var totalRowsInTail = 0L

    try {
      while (partitionIter.hasNext) {
        val batch = partitionIter.next()
        val batchRows = batch.numRows()
        ColumnarBatches.retain(batch)
        tailQueue += batch
        totalRowsInTail += batchRows

        breakable {
          while (tailQueue.nonEmpty) {
            val front = tailQueue.head
            val frontRows = front.numRows()

            if (totalRowsInTail - frontRows >= limit) {
              val dropped = tailQueue.remove(0)
              dropped.close()
              totalRowsInTail -= frontRows
            } else {
              break
            }
          }
        }
      }

      val overflow = totalRowsInTail - limit
      if (overflow > 0) {
        val first = tailQueue.remove(0)
        val keep = first.numRows() - overflow
        val sliced =
          try {
            VeloxColumnarBatches.slice(first, overflow.toInt, keep.toInt)
          } catch {
            case t: Throwable =>
              try {
                first.close()
              } catch {
                case NonFatal(e) if e ne t =>
                  t.addSuppressed(e)
              }
              throw t
          }
        tailQueue.prepend(sliced)
        first.close()
      }

      val iter = new Iterator[ColumnarBatch] {
        override def hasNext: Boolean = tailQueue.nonEmpty

        override def next(): ColumnarBatch = {
          if (!hasNext) {
            throw new NoSuchElementException("No more batches available.")
          }
          tailQueue.remove(0)
        }
      }

      Iterators
        .wrap(iter)
        .recyclePayload(_.close())
        .recycleIterator(closeAllBatches(tailQueue))
        .protectInvocationFlow()
        .create()
    } catch {
      case t: Throwable =>
        closeAllBatches(tailQueue, t)
        throw t
    }
  }

}
