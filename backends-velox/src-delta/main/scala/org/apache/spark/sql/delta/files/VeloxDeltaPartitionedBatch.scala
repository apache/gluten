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
package org.apache.spark.sql.delta.files

import org.apache.gluten.columnarbatch.VeloxColumnarBatches
import org.apache.gluten.execution.datasource.GlutenFormatFactory

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.Utils

private[sql] object VeloxDeltaPartitionedBatch {
  // A slice cannot have more distinct keys than rows. Keep this in sync with the limit passed to
  // makePartitionIdGenerator in splitBlockByPartitionAndBucket (cpp/velox/jni/VeloxJniWrapper.cc).
  private val MaxSliceRows = 65536

  def foreachStripe(
      batch: ColumnarBatch,
      partitionColumnIndices: Array[Int],
      isBucketed: Boolean,
      writePartitionColumns: Boolean = false)(
      write: (InternalRow, ColumnarBatch) => Unit): Unit = {
    val numRows = batch.numRows()
    var offset = 0
    while (offset < numRows) {
      val length = math.min(numRows - offset, MaxSliceRows)
      val slice = VeloxColumnarBatches.slice(batch, offset, length)
      Utils.tryWithSafeFinally {
        val stripes = GlutenFormatFactory.rowSplitter.splitBlockByPartitionAndBucket(
          slice,
          partitionColumnIndices,
          isBucketed,
          writePartitionColumns)
        val iter = stripes.iterator()
        Utils.tryWithSafeFinally {
          while (iter.hasNext) {
            val stripe = iter.next()
            val stripeBatch = stripe.getColumnarBatch
            Utils.tryWithSafeFinally {
              write(stripe.getHeadingRow, stripeBatch)
            } {
              stripeBatch.close()
            }
          }
        } {
          // The Velox splitter allocates the remaining stripes eagerly, and release is a no-op.
          while (iter.hasNext) {
            Utils.tryLogNonFatalError(iter.next().getColumnarBatch.close())
          }
          stripes.release()
        }
      } {
        if (slice ne batch) {
          slice.close()
        }
      }
      offset += length
    }
  }
}
