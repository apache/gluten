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

import org.apache.gluten.vectorized.{ColumnarBatchSerializerInstance, NativePartitioning}

import org.apache.spark.{HashPartitioner, SparkConf, SparkFunSuite, TaskContext}
import org.apache.spark.network.buffer.NioManagedBuffer
import org.apache.spark.serializer.{DeserializationStream, JavaSerializer, Serializer, SerializerInstance}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.storage.{BlockId, BlockManager, RDDBlockId}

import org.mockito.Mockito.{mock, when}

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, FilterInputStream, InputStream}
import java.nio.ByteBuffer

/**
 * Regression test for the Celeborn-to-local shuffle fallback ClassCastException in Bolt.
 *
 * Celeborn's columnar serializer extends the standard Spark SerializerInstance for its
 * executor-side instance. The dependency remains a ColumnarShuffleDependency when Celeborn falls
 * back to the local ColumnarShuffleManager, so the reader must select its deserialization path from
 * the serializer instance rather than from the dependency type.
 */
class ColumnarShuffleReaderSuite extends SparkFunSuite with SharedSparkSession {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.gluten.useBoltMemoryManager", "false")

  private def newColumnarDep(
      serializer: Serializer): ColumnarShuffleDependency[Int, Int, Int] = {
    val rdd = spark.sparkContext.parallelize(Seq((0, 0)), 1)
    new ColumnarShuffleDependency[Int, Int, Int](
      rdd,
      new HashPartitioner(1),
      serializer = serializer,
      nativePartitioning = new NativePartitioning("hash", 1),
      metrics = Map.empty[String, SQLMetric]
    )
  }

  private def readWith(
      serializer: Serializer,
      blocks: Seq[(BlockId, Long, Int)] = Seq.empty,
      blockManager: BlockManager = spark.sparkContext.env.blockManager): Seq[Product2[Int, Int]] = {
    val dep = newColumnarDep(serializer)
    val handle = new BaseShuffleHandle(dep.shuffleId, dep)
    val context: TaskContext = TaskContext.empty()
    val metrics = context.taskMetrics().createTempShuffleReadMetrics()
    val env = spark.sparkContext.env
    val reader = new ColumnarShuffleReader[Int, Int](
      handle,
      Iterator((env.blockManager.blockManagerId, blocks)),
      context,
      metrics,
      blockManager = blockManager
    )
    val rows = reader.read().toList
    assert(metrics.recordsRead == rows.size)
    assert(context.taskMetrics().shuffleReadMetrics.recordsRead == rows.size)
    rows
  }

  test("read() handles a plain serializer on a ColumnarShuffleDependency") {
    // JavaSerializer stands in for CelebornColumnarBatchSerializerInstance, which is a plain
    // SerializerInstance and not a ColumnarBatchSerializerInstance.
    val serializer = new JavaSerializer(spark.sparkContext.getConf)
    assert(!serializer.newInstance().isInstanceOf[ColumnarBatchSerializerInstance])

    // The empty input avoids requiring a Celeborn service or shuffle blocks while exercising the
    // serializer dispatch that used to throw ClassCastException before reading any block.
    assert(readWith(serializer).isEmpty)
  }

  test("read() deserializes multiple streams with a plain serializer") {
    val serializer = new JavaSerializer(spark.sparkContext.getConf)
    val realBlockManager = spark.sparkContext.env.blockManager
    val blockManager = mock(classOf[BlockManager])
    when(blockManager.blockManagerId).thenReturn(realBlockManager.blockManagerId)
    when(blockManager.blockStoreClient).thenReturn(realBlockManager.blockStoreClient)
    when(blockManager.hostLocalDirManager).thenReturn(None)
    val expected = Seq(Seq((1, 10), (2, 20)), Seq((3, 30)))
    val blockIds = expected.indices.map(i => RDDBlockId(12345, i))
    val closed = scala.collection.mutable.Set.empty[BlockId]
    val blocks = expected.zip(blockIds).zipWithIndex.map {
      case ((rows, blockId), index) =>
        val bytes = new ByteArrayOutputStream()
        val stream = serializer.newInstance().serializeStream(bytes)
        rows.foreach {
          case (key, value) =>
            stream.writeKey(key)
            stream.writeValue(value)
        }
        stream.close()
        val data = bytes.toByteArray
        val buffer = new NioManagedBuffer(ByteBuffer.wrap(data)) {
          override def createInputStream(): InputStream =
            new FilterInputStream(super.createInputStream()) {
              override def close(): Unit = {
                closed += blockId
                super.close()
              }
            }
        }
        when(blockManager.getLocalBlockData(blockId)).thenReturn(buffer)
        (blockId: BlockId, data.length.toLong, index)
    }
    assert(readWith(serializer, blocks, blockManager) == expected.flatten)
    assert(closed.toSet == blockIds.toSet)
  }

  test("read() preserves the batched columnar serializer path") {
    var batchReads = 0
    val serializer = new Serializer {
      override def newInstance(): SerializerInstance = new ColumnarBatchSerializerInstance {
        override def deserializeStreams(
            streams: Iterator[(BlockId, InputStream)]): DeserializationStream = {
          batchReads += 1
          assert(!streams.hasNext)
          val bytes = new ByteArrayOutputStream()
          val instance = new JavaSerializer(spark.sparkContext.getConf).newInstance()
          instance.serializeStream(bytes).close()
          instance.deserializeStream(new ByteArrayInputStream(bytes.toByteArray))
        }

        override def deserializeStream(in: InputStream): DeserializationStream =
          throw new AssertionError("Columnar serializer must use deserializeStreams")
      }
    }
    assert(readWith(serializer).isEmpty)
    assert(batchReads == 1)
  }
}
