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

import org.apache.gluten.columnarbatch.IndicatorVectorPool
import org.apache.gluten.config.GlutenConfig

import org.apache.spark.SparkConf
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.task.TaskResources
import org.apache.spark.util.LongAccumulator

object ColumnarCollectBatchReleaseSuite {
  private val uniqueInstancesField = {
    val field = classOf[IndicatorVectorPool].getDeclaredField("uniqueInstances")
    field.setAccessible(true)
    field
  }

  private def indicatorVectorMap(): java.util.Map[_, _] = {
    val pool =
      TaskResources.getResource[IndicatorVectorPool](classOf[IndicatorVectorPool].getName)
    uniqueInstancesField.get(pool).asInstanceOf[java.util.Map[_, _]]
  }

  def liveIndicatorVectorCount(): Int = {
    if (!TaskResources.isResourceRegistered(classOf[IndicatorVectorPool].getName)) {
      0
    } else {
      indicatorVectorMap().size()
    }
  }

  // Runs after priority-100 Iterators recyclers and before priority-30 Runtime / priority-20
  // IndicatorVectorPool teardown. Captures the map before releaseAll() acquires exclusiveLock.
  def registerLiveCountCheckBeforePoolRelease(acc: LongAccumulator): Unit = {
    if (TaskResources.isResourceRegistered(classOf[IndicatorVectorPool].getName)) {
      val liveMap = indicatorVectorMap()
      TaskResources.addRecycler("ColumnarCollectBatchReleaseSuite#check", 50) {
        acc.add(liveMap.size().toLong)
      }
    }
  }
}

class ColumnarCollectBatchReleaseSuite extends WholeStageTransformerSuite {
  override protected val resourcePath: String = "N/A"
  override protected val fileFormat: String = "N/A"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set(GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key, "500")
  }

  test("ColumnarCollectLimitExec releases yielded batches during iteration") {
    val df = spark
      .range(0, 20000, 1, 1)
      .selectExpr("id", "concat(cast(id as string), repeat('a', 256)) as s")
      .limit(15000)
    val limitExec = df.queryExecution.executedPlan.collectFirst {
      case e: ColumnarCollectLimitExec => e
    }
    assert(limitExec.isDefined, s"Expected ColumnarCollectLimitExec in ${df.queryExecution}")

    val leakedAtTaskEnd = spark.sparkContext.longAccumulator("collectLimitLeaked")
    val stats = limitExec.get
      .executeColumnar()
      .mapPartitions {
        iter =>
          var batches = 0
          var rows = 0L
          var peakLive = 0
          while (iter.hasNext) {
            val cb = iter.next()
            batches += 1
            rows += cb.numRows()
            val live = ColumnarCollectBatchReleaseSuite.liveIndicatorVectorCount()
            if (live > peakLive) peakLive = live
          }
          ColumnarCollectBatchReleaseSuite.registerLiveCountCheckBeforePoolRelease(leakedAtTaskEnd)
          Iterator.single((batches, rows, peakLive))
      }
      .collect()

    val (batches, rows, peakLive) = stats.head
    assert(rows == 15000L)
    assert(batches >= 10)
    assert(
      peakLive <= 3,
      s"Expected O(1) live batches during iteration, got peakLive=$peakLive over $batches batches")
    assert(
      leakedAtTaskEnd.value == 0L,
      s"Expected 0 unreleased batches at task end, got ${leakedAtTaskEnd.value}")
  }

  test("ColumnarCollectLimitExec releases sliced and retained batches with offset and limit") {
    val df = spark.sql(
      "SELECT id, concat(cast(id as string), repeat('a', 256)) as s " +
        "FROM range(0, 20000, 1, 1) LIMIT 14700 OFFSET 250")
    val limitExec = df.queryExecution.executedPlan.collectFirst {
      case e: ColumnarCollectLimitExec => e
    }
    assert(limitExec.isDefined, s"Expected ColumnarCollectLimitExec in ${df.queryExecution}")

    val leakedAtTaskEnd = spark.sparkContext.longAccumulator("collectLimitOffsetLeaked")
    val stats = limitExec.get
      .executeColumnar()
      .mapPartitions {
        iter =>
          var batches = 0
          var rows = 0L
          var peakLive = 0
          while (iter.hasNext) {
            val cb = iter.next()
            batches += 1
            rows += cb.numRows()
            val live = ColumnarCollectBatchReleaseSuite.liveIndicatorVectorCount()
            if (live > peakLive) peakLive = live
          }
          ColumnarCollectBatchReleaseSuite.registerLiveCountCheckBeforePoolRelease(leakedAtTaskEnd)
          Iterator.single((batches, rows, peakLive))
      }
      .collect()

    val (batches, rows, peakLive) = stats.head
    assert(rows == 14700L)
    assert(batches >= 10)
    assert(
      peakLive <= 3,
      s"Expected O(1) live batches with offset+limit, got peakLive=$peakLive over $batches batches")
    assert(
      leakedAtTaskEnd.value == 0L,
      s"Expected 0 unreleased batches at task end, got ${leakedAtTaskEnd.value}")
  }

  test("ColumnarCollectLimitExec releases prefetched batch on early stop") {
    val df = spark
      .range(0, 20000, 1, 1)
      .selectExpr("id", "concat(cast(id as string), repeat('a', 256)) as s")
      .limit(15000)
    val limitExec = df.queryExecution.executedPlan.collectFirst {
      case e: ColumnarCollectLimitExec => e
    }.get

    val leakedAtTaskEnd = spark.sparkContext.longAccumulator("collectLimitEarlyStopLeaked")
    val sawHasNext = limitExec
      .executeColumnar()
      .mapPartitions {
        iter =>
          // Prefetch one batch via hasNext without consuming it via next().
          val hasFirst = iter.hasNext
          ColumnarCollectBatchReleaseSuite.registerLiveCountCheckBeforePoolRelease(leakedAtTaskEnd)
          Iterator.single(hasFirst)
      }
      .collect()
      .head

    assert(sawHasNext)
    assert(
      leakedAtTaskEnd.value == 0L,
      s"Expected prefetched batch to be released at task end, got ${leakedAtTaskEnd.value}")
  }

  test("ColumnarCollectTailExec releases yielded batches during iteration") {
    val df = spark
      .range(0, 20000, 1, 1)
      .selectExpr("id", "concat(cast(id as string), repeat('a', 256)) as s")
    val childPlan: SparkPlan = df.queryExecution.executedPlan.collectFirst {
      case w: WholeStageTransformer => w
    }.get
    val tailExec = ColumnarCollectTailExec(14750, childPlan)

    val leakedAtTaskEnd = spark.sparkContext.longAccumulator("collectTailLeaked")
    val stats = tailExec
      .executeColumnar()
      .mapPartitions {
        iter =>
          var batches = 0
          var rows = 0L
          var firstBatchRows = 0
          var secondBatchRows = 0
          var liveAfterFirst = 0
          var liveAfterTenth = 0
          while (iter.hasNext) {
            val cb = iter.next()
            batches += 1
            rows += cb.numRows()
            if (batches == 1) firstBatchRows = cb.numRows()
            if (batches == 2) secondBatchRows = cb.numRows()
            val live = ColumnarCollectBatchReleaseSuite.liveIndicatorVectorCount()
            if (batches == 1) liveAfterFirst = live
            if (batches == 10) liveAfterTenth = live
          }
          val liveAfterLoop = ColumnarCollectBatchReleaseSuite.liveIndicatorVectorCount()
          ColumnarCollectBatchReleaseSuite.registerLiveCountCheckBeforePoolRelease(leakedAtTaskEnd)
          Iterator.single(
            (
              batches,
              rows,
              firstBatchRows,
              secondBatchRows,
              liveAfterFirst,
              liveAfterTenth,
              liveAfterLoop))
      }
      .collect()

    val (
      batches,
      rows,
      firstBatchRows,
      secondBatchRows,
      liveAfterFirst,
      liveAfterTenth,
      liveAfterLoop) = stats.head
    assert(rows == 14750L)
    assert(batches >= 10)
    assert(
      firstBatchRows > 0 && firstBatchRows < secondBatchRows,
      s"Expected sliced leading batch (overflow > 0), got first=$firstBatchRows, " +
        s"second=$secondBatchRows"
    )
    assert(
      liveAfterTenth < liveAfterFirst,
      s"Expected live count to decrease during consumption: " +
        s"first=$liveAfterFirst, tenth=$liveAfterTenth")
    assert(liveAfterLoop == 0, s"Expected 0 live batches after loop, got $liveAfterLoop")
    assert(
      leakedAtTaskEnd.value == 0L,
      s"Expected 0 unreleased batches at task end, got ${leakedAtTaskEnd.value}")
  }

  test("ColumnarCollectTailExec releases unconsumed batches on early stop") {
    val df = spark
      .range(0, 20000, 1, 1)
      .selectExpr("id", "concat(cast(id as string), repeat('a', 256)) as s")
    val childPlan: SparkPlan = df.queryExecution.executedPlan.collectFirst {
      case w: WholeStageTransformer => w
    }.get
    val tailExec = ColumnarCollectTailExec(14750, childPlan)

    val leakedAtTaskEnd = spark.sparkContext.longAccumulator("collectTailEarlyStopLeaked")
    val taken = tailExec
      .executeColumnar()
      .mapPartitions {
        iter =>
          var count = 0
          while (iter.hasNext && count < 2) {
            iter.next()
            count += 1
          }
          ColumnarCollectBatchReleaseSuite.registerLiveCountCheckBeforePoolRelease(leakedAtTaskEnd)
          Iterator.single(count)
      }
      .collect()
      .head

    assert(taken == 2)
    assert(
      leakedAtTaskEnd.value == 0L,
      s"Expected 0 unreleased batches after early stop, got ${leakedAtTaskEnd.value}")
  }

  test("ColumnarCollectLimitExec and ColumnarCollectTailExec return exact rows end-to-end") {
    val df = spark.range(0, 10000, 1, 1).selectExpr("id", "id * 2 as v")

    val limitIter = df.limit(2350).toLocalIterator()
    val limitRows = scala.collection.mutable.ArrayBuffer.empty[Long]
    while (limitIter.hasNext) {
      limitRows += limitIter.next().getLong(0)
    }
    assert(limitRows.length == 2350)
    assert(limitRows.head == 0L && limitRows.last == 2349L)

    val tailRows = df.tail(2350)
    assert(tailRows.length == 2350)
    assert(tailRows.head.getLong(0) == 7650L && tailRows.last.getLong(0) == 9999L)
  }

  test("ColumnarCollectTailExec closes all buffered batches on failure without masking errors") {
    class TrackingBatch(rows: Int, failOnClose: Option[RuntimeException] = None)
      extends ColumnarBatch(Array.empty, rows) {
      var closeCount = 0
      override def close(): Unit = {
        closeCount += 1
        failOnClose.foreach(throw _)
      }
    }

    // 1. Upstream next() fails while closing buffered batches also throws.
    val primaryErr = new RuntimeException("upstream failure")
    val closeErr0 = new RuntimeException("close-b0")
    val closeErr2 = new RuntimeException("close-b2")
    val b0 = new TrackingBatch(10, Some(closeErr0))
    val b1 = new TrackingBatch(10)
    val b2 = new TrackingBatch(10, Some(closeErr2))
    val failingInput = new Iterator[ColumnarBatch] {
      private val items = Seq(b0, b1, b2).iterator
      private var failed = false
      override def hasNext: Boolean = items.hasNext || !failed
      override def next(): ColumnarBatch = {
        if (items.hasNext) {
          items.next()
        } else {
          failed = true
          throw primaryErr
        }
      }
    }
    val thrown1 = intercept[RuntimeException] {
      ColumnarCollectTailExec.collectTailRows(failingInput, limit = 50)
    }
    assert(thrown1 eq primaryErr)
    assert(b0.closeCount == 1 && b1.closeCount == 1 && b2.closeCount == 1)
    assert(thrown1.getSuppressed.toSeq == Seq(closeErr0, closeErr2))

    // 2. Iterators.wrap(...).create() fails outside a Spark task context (overflow == 0).
    val r0 = new TrackingBatch(10)
    val r1 = new TrackingBatch(10)
    intercept[UnsupportedOperationException] {
      ColumnarCollectTailExec.collectTailRows(Iterator(r0, r1), limit = 20)
    }
    assert(r0.closeCount == 1 && r1.closeCount == 1)

    // 3. VeloxColumnarBatches.slice fails on a non-heavy batch while first.close() also throws.
    val sliceCloseErr = new RuntimeException("close-first")
    val s0 = new TrackingBatch(10, Some(sliceCloseErr))
    val s1 = new TrackingBatch(10)
    val thrown3 = intercept[IllegalStateException] {
      ColumnarCollectTailExec.collectTailRows(Iterator(s0, s1), limit = 15)
    }
    assert(s0.closeCount == 1 && s1.closeCount == 1)
    assert(thrown3.getSuppressed.contains(sliceCloseErr))

    // 4. recycleIterator closes all remaining batches even when an earlier close() throws.
    val recErr1 = new RuntimeException("recycle-b1")
    val recErr3 = new RuntimeException("recycle-b3")
    val t0 = new TrackingBatch(10)
    val t1 = new TrackingBatch(10, Some(recErr1))
    val t2 = new TrackingBatch(10)
    val t3 = new TrackingBatch(10, Some(recErr3))
    val thrown4 = intercept[Exception] {
      TaskResources.runUnsafe {
        val it = ColumnarCollectTailExec.collectTailRows(Iterator(t0, t1, t2, t3), limit = 40)
        assert(it.hasNext)
        assert(it.next() eq t0)
      }
    }
    assert(t0.closeCount == 1 && t1.closeCount == 1 && t2.closeCount == 1 && t3.closeCount == 1)
    assert(thrown4.getMessage.contains("recycle-b1"))
    assert(recErr1.getSuppressed.toSeq == Seq(recErr3))
  }
}
