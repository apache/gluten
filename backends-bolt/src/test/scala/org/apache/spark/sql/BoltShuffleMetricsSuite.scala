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
package org.apache.spark.sql

import org.apache.gluten.backendsapi.bolt.BoltMetricsApi
import org.apache.gluten.config.{HashShuffleWriterType, RssSortShuffleWriterType, SortShuffleWriterType}
import org.apache.gluten.proto.ShuffleWriterInfo
import org.apache.gluten.vectorized.NativePartitioning

import org.apache.spark.{HashPartitioner, LocalSparkContext, SparkConf, SparkContext, SparkEnv, SparkFunSuite, TaskContext}
import org.apache.spark.shuffle.{BaseShuffleHandle, ColumnarShuffleDependency, ColumnarShuffleWriter, IndexShuffleBlockResolver}
import org.apache.spark.sql.vectorized.ColumnarBatch

import org.scalatest.PrivateMethodTester._

class BoltShuffleMetricsSuite extends SparkFunSuite with LocalSparkContext {
  test("Bolt RSS writers have timing metrics for hash and sort shuffle") {
    sc = new SparkContext(new SparkConf().setMaster("local[1]").setAppName("bolt-rss-metrics")
      .set("spark.ui.enabled", "false"))
    val api = new BoltMetricsApi
    Seq(HashShuffleWriterType, RssSortShuffleWriterType, SortShuffleWriterType).foreach {
      writerType =>
        val metrics = api.genColumnarShuffleExchangeMetrics(sc, writerType)
        Seq("splitTime", "rssWriteTime", "rssPushTime", "rssCloseWaitTime").foreach {
          key =>
            assert(metrics(key).metricType == "nsTiming")
            metrics(key).add(1000L)
            assert(metrics(key).value == 1000L)
        }
    }
  }

  for (
    (compress, codec, expected) <- Seq(
      (false, "lz4", "uncompressed"),
      (true, "lz4", "lz4"),
      (true, "zstd", "zstd"))
  ) {
    test(s"local shuffle writer serializes $expected when compression is $compress") {
      sc = new SparkContext(new SparkConf()
        .setMaster("local[1]")
        .setAppName("bolt-local-shuffle-writer")
        .set("spark.ui.enabled", "false")
        .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
        .set("spark.memory.offHeap.enabled", "true")
        .set("spark.memory.offHeap.size", "1g")
        .set("spark.gluten.sql.columnar.backend.lib", "bolt")
        .set("spark.shuffle.compress", compress.toString)
        .set("spark.io.compression.codec", codec))

      val dependency = new ColumnarShuffleDependency[Int, ColumnarBatch, ColumnarBatch](
        sc.emptyRDD[(Int, ColumnarBatch)],
        new HashPartitioner(2),
        nativePartitioning = new NativePartitioning("hash", 2),
        metrics = Map.empty)
      val handle = new BaseShuffleHandle(dependency.shuffleId, dependency)
      val bytes = sc.parallelize(Seq(1), 1).map {
        _ =>
          val context = TaskContext.get()
          val resolver = SparkEnv.get.shuffleManager.shuffleBlockResolver
            .asInstanceOf[IndexShuffleBlockResolver]
          val writer = new ColumnarShuffleWriter(
            resolver,
            handle,
            context.taskAttemptId(),
            context.taskMetrics().shuffleWriteMetrics)
          try {
            val getInfo = PrivateMethod[ShuffleWriterInfo](Symbol("getShuffleWriterInfo"))
            writer.invokePrivate(getInfo()).toByteArray
          } finally {
            writer.stop(success = false)
          }
      }.collect().head

      val info = ShuffleWriterInfo.parseFrom(bytes)
      assert(info.getWriterType == "local")
      assert(info.getCompressionCodec == expected)
    }
  }
}
