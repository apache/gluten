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

import org.apache.gluten.config.{GlutenConfig, SortShuffleWriterType}

import org.apache.spark.SparkConf
import org.apache.spark.shuffle.ShuffleChecksumTestUtil
import org.apache.spark.sql.execution.ColumnarShuffleExchangeExec
import org.apache.spark.sql.functions.col

class RowBasedChecksumSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.shuffle.orderIndependentChecksum.enabled", "true")
      // ANSI mode is on by default since Spark 4.0, and Gluten falls back to vanilla Spark under it
      // (spark.gluten.sql.ansiFallback.enabled), so the plan would have no columnar shuffle.
      .set("spark.sql.ansi.enabled", "false")
      // Shuffle file cleanup at the end of a query also unregisters the shuffle from the
      // MapOutputTracker in local mode, which drops the checksums that the test reads.
      .set("spark.sql.classic.shuffleDependency.fileCleanup.enabled", "false")
      // The test finds the shuffle exchange in the executed plan.
      .set("spark.sql.adaptive.enabled", "false")
      // Use the sort shuffle writer for any number of partitions.
      .set(GlutenConfig.COLUMNAR_SHUFFLE_SORT_PARTITIONS_THRESHOLD.key, "1")
  }

  private def shuffleChecksums(start: Long): Array[Long] = {
    val df = spark.range(start, start + 500, 1, 5).repartition(5, col("id"))
    df.collect()
    val exchanges = df.queryExecution.executedPlan.collect {
      case e: ColumnarShuffleExchangeExec => e
    }
    assert(exchanges.nonEmpty)
    assert(exchanges.forall(_.getShuffleWriterType == SortShuffleWriterType))
    ShuffleChecksumTestUtil.latestShuffleChecksums(spark.sparkContext)
  }

  testWithMinSparkVersion("row-based checksum with the sort shuffle writer", "4.1") {
    val checksums1 = shuffleChecksums(0)
    assert(checksums1.forall(_ != 0L), s"Checksums should be set: ${checksums1.toSeq}")
    val checksums2 = shuffleChecksums(0)
    assert(
      checksums1.sameElements(checksums2),
      s"Checksums not deterministic: ${checksums1.toSeq} vs ${checksums2.toSeq}")
    val checksums3 = shuffleChecksums(500)
    assert(
      checksums1.zip(checksums3).exists { case (a, b) => a != b },
      s"Checksums should differ for different data: ${checksums1.toSeq} vs ${checksums3.toSeq}")
  }
}
