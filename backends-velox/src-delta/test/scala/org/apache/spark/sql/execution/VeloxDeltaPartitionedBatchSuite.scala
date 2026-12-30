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
import org.apache.gluten.columnarbatch.{ColumnarBatches, ColumnarBatchJniWrapper, VeloxColumnarBatches}
import org.apache.gluten.exception.GlutenException
import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators
import org.apache.gluten.vectorized.RefCountedArrowColumnVector

import org.apache.spark.SparkConf
import org.apache.spark.sql.GlutenQueryTest
import org.apache.spark.sql.delta.files.VeloxDeltaPartitionedBatch
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.task.TaskResources
import org.apache.spark.util.Utils

import org.apache.arrow.vector.IntVector

class VeloxDeltaPartitionedBatchSuite extends GlutenQueryTest with SharedSparkSession {
  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "1g")
      .set("spark.unsafe.exceptionOnMemoryLeak", "true")

  private def withBatch(numRows: Int, key: Int => Int)(test: ColumnarBatch => Unit): Unit = {
    TaskResources.runUnsafe {
      val allocator = ArrowBufferAllocators.contextInstance()
      val ids = new IntVector("id", allocator)
      val keys = new IntVector("key", allocator)
      val batch = new ColumnarBatch(
        Array(new RefCountedArrowColumnVector(ids), new RefCountedArrowColumnVector(keys)),
        numRows)
      Utils.tryWithSafeFinally {
        ids.allocateNew(numRows)
        keys.allocateNew(numRows)
        (0 until numRows).foreach {
          i =>
            ids.set(i, i)
            keys.set(i, key(i))
        }
        ids.setValueCount(numRows)
        keys.setValueCount(numRows)
        test(VeloxColumnarBatches.ensureVeloxBatch(batch))
      } {
        batch.close()
      }
    }
  }

  for (numRows <- Seq(65536, 65537)) {
    testWithMinSparkVersion(s"split a single batch with $numRows distinct partition keys", "3.5") {
      withBatch(numRows, i => i) {
        batch =>
          var next = 0
          VeloxDeltaPartitionedBatch.foreachStripe(batch, Array(1), isBucketed = false) {
            (heading, stripe) =>
              assert(heading.getInt(0) == next && heading.getInt(1) == next)
              assert(stripe.numRows() == 1 && stripe.numCols() == 1)
              next += 1
          }
          assert(next == numRows)
      }
    }
  }

  testWithMinSparkVersion(
    "a failed stripe write leaves ownership of the original input with the caller",
    "3.5") {
    withBatch(65537, i => if (i == 0) 0 else 1) {
      batch =>
        val failure = new IllegalStateException("aborted stripe write")
        var activeStripeHandle = -1L
        val thrown = intercept[IllegalStateException] {
          VeloxDeltaPartitionedBatch.foreachStripe(batch, Array(1), isBucketed = false) {
            (_, stripe) =>
              activeStripeHandle =
                ColumnarBatches.getNativeHandle(BackendsApiManager.getBackendName, stripe)
              throw failure
          }
        }
        assert(thrown eq failure)
        assert(activeStripeHandle != -1L)
        intercept[GlutenException] {
          ColumnarBatchJniWrapper.numRows(activeStripeHandle)
        }

        val stripes = Seq.newBuilder[(Int, Int)]
        VeloxDeltaPartitionedBatch.foreachStripe(batch, Array(1), isBucketed = false) {
          (heading, stripe) => stripes += ((heading.getInt(1), stripe.numRows()))
        }
        assert(stripes.result() == Seq(0 -> 1, 1 -> 65535, 1 -> 1))
    }
  }
}
