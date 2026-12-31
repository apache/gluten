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

import org.apache.spark.{Aggregator, Partitioner, ShuffleDependency}
import org.apache.spark.rdd.RDD
import org.apache.spark.serializer.Serializer
import org.apache.spark.sql.internal.SQLConf

import scala.reflect.ClassTag

/**
 * The base class of Gluten's shuffle dependencies. It reads Spark's shuffle checksum settings on
 * the driver, as `ShuffleExchangeExec` does. Spark's checksum-mismatch retry flags are passed only
 * when the shuffle writer supports the row-based checksum (`rowBasedChecksumSupported`): with the
 * full-retry flag on, the scheduler no longer rolls back statically indeterminate stages and relies
 * on a change of the map output checksum instead.
 */
abstract class AbstractShuffleDependency[K: ClassTag, V: ClassTag, C: ClassTag](
    rdd: RDD[_ <: Product2[K, V]],
    partitioner: Partitioner,
    serializer: Serializer,
    keyOrdering: Option[Ordering[K]],
    aggregator: Option[Aggregator[K, V, C]],
    mapSideCombine: Boolean,
    shuffleWriterProcessor: ShuffleWriteProcessor,
    rowBasedChecksumSupported: Boolean)
  extends ShuffleDependency[K, V, C](
    rdd,
    partitioner,
    serializer,
    keyOrdering,
    aggregator,
    mapSideCombine,
    shuffleWriterProcessor,
    _checksumMismatchFullRetryEnabled =
      rowBasedChecksumSupported && SQLConf.get.shuffleChecksumMismatchFullRetryEnabled,
    checksumMismatchQueryLevelRollbackEnabled =
      rowBasedChecksumSupported && SQLConf.get.shuffleChecksumMismatchQueryLevelRollbackEnabled
  ) {

  /**
   * Whether the shuffle writer computes the row-based checksum. Decided on the driver because map
   * tasks outside SQL execution do not see the session's settings; always on when the scheduler
   * relies on the checksum.
   */
  val rowBasedChecksumEnabled: Boolean = checksumMismatchFullRetryEnabled || {
    val conf = SQLConf.get
    conf.shuffleOrderIndependentChecksumEnabled || conf.shuffleChecksumMismatchFullRetryEnabled
  }
}
