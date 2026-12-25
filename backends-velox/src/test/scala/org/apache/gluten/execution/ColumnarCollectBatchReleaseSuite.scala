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
    val tailExec = ColumnarCollectTailExec(15000, childPlan)

    val leakedAtTaskEnd = spark.sparkContext.longAccumulator("collectTailLeaked")
    val stats = tailExec
      .executeColumnar()
      .mapPartitions {
        iter =>
          var batches = 0
          var rows = 0L
          var liveAfterFirst = 0
          var liveAfterTenth = 0
          while (iter.hasNext) {
            val cb = iter.next()
            batches += 1
            rows += cb.numRows()
            val live = ColumnarCollectBatchReleaseSuite.liveIndicatorVectorCount()
            if (batches == 1) liveAfterFirst = live
            if (batches == 10) liveAfterTenth = live
          }
          val liveAfterLoop = ColumnarCollectBatchReleaseSuite.liveIndicatorVectorCount()
          ColumnarCollectBatchReleaseSuite.registerLiveCountCheckBeforePoolRelease(leakedAtTaskEnd)
          Iterator.single((batches, rows, liveAfterFirst, liveAfterTenth, liveAfterLoop))
      }
      .collect()

    val (batches, rows, liveAfterFirst, liveAfterTenth, liveAfterLoop) = stats.head
    assert(rows == 15000L)
    assert(batches >= 10)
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
    val tailExec = ColumnarCollectTailExec(15000, childPlan)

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

    val limitIter = df.limit(2500).toLocalIterator()
    val limitRows = scala.collection.mutable.ArrayBuffer.empty[Long]
    while (limitIter.hasNext) {
      limitRows += limitIter.next().getLong(0)
    }
    assert(limitRows.length == 2500)
    assert(limitRows.head == 0L && limitRows.last == 2499L)

    val tailRows = df.tail(2500)
    assert(tailRows.length == 2500)
    assert(tailRows.head.getLong(0) == 7500L && tailRows.last.getLong(0) == 9999L)
  }
}
