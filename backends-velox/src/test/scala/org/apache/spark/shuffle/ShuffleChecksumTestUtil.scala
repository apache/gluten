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
package org.apache.spark.shuffle

import org.apache.spark.{MapOutputTrackerMaster, ShuffleDependency, SparkContext, SparkEnv, TaskContext}

import java.util.concurrent.TimeUnit

object ShuffleChecksumTestUtil {

  /** The row-based checksums of the map outputs of the latest registered shuffle. */
  def latestShuffleChecksums(sc: SparkContext): Array[Long] = {
    val tracker = sc.env.mapOutputTracker.asInstanceOf[MapOutputTrackerMaster]
    tracker
      .shuffleStatuses(tracker.shuffleStatuses.keys.max)
      .mapStatuses
      .map(GlutenMapStatusUtil.checksumValue)
  }

  /**
   * Reflection keeps this compiling against Spark versions without the flag.
   */
  def dependencyFlag(dep: ShuffleDependency[_, _, _], name: String): Boolean =
    classOf[ShuffleDependency[_, _, _]].getMethod(name).invoke(dep).asInstanceOf[Boolean]

  /**
   * Fails the calling reduce task as if every map output of `shuffleId` were lost, after another
   * task of the same stage attempt has finished, so that the job holds a result that a rollback
   * cannot undo. The scheduler then re-runs the whole map stage. Local mode only: it changes the
   * driver's map output tracker and waits on the driver's stage status.
   */
  def failAllMapOutputsAfterAnotherTaskFinished(shuffleId: Int): Nothing = {
    val context = TaskContext.get()
    val statusTracker = SparkContext.getActive.get.statusTracker
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
    while (statusTracker.getStageInfo(context.stageId()).forall(_.numCompletedTasks() == 0)) {
      assert(System.nanoTime() < deadline, "no other task of the stage finished")
      Thread.sleep(10)
    }
    // Drops the outputs without naming an executor: a fetch failure from this executor would make
    // the scheduler remove it, and in local mode that is the driver.
    SparkEnv.get.mapOutputTracker
      .asInstanceOf[MapOutputTrackerMaster]
      .unregisterAllMapAndMergeOutput(shuffleId)
    throw new MetadataFetchFailedException(
      shuffleId,
      context.partitionId(),
      "injected loss of map outputs")
  }
}
