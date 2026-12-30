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

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.backendsapi.bolt.WholeStageIteratorWrapper
import org.apache.gluten.columnarbatch.ColumnarBatches
import org.apache.gluten.config.BoltConfig
import org.apache.gluten.memory.memtarget.{MemoryTarget, Spiller}
import org.apache.gluten.proto.{ShuffleWriterInfo, ShuffleWriterResult}
import org.apache.gluten.runtime.Runtimes
import org.apache.gluten.shuffle.{BoltShuffleWriterJniWrapper, BoltSplitResult}
import org.apache.gluten.vectorized.BoltShuffleConfig

import org.apache.spark._
import org.apache.spark.memory.SparkMemoryUtil
import org.apache.spark.scheduler.MapStatus
import org.apache.spark.shuffle.celeborn.CelebornShuffleHandle
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.SparkResourceUtil

import org.apache.celeborn.client.ShuffleClient
import org.apache.celeborn.common.CelebornConf

import java.io.IOException

import scala.collection.JavaConverters._

class BoltCelebornColumnarShuffleWriter[K, V](
    shuffleId: Int,
    handle: CelebornShuffleHandle[K, V, V],
    context: TaskContext,
    celebornConf: CelebornConf,
    client: ShuffleClient,
    writeMetrics: ShuffleWriteMetricsReporter)
  extends CelebornColumnarShuffleWriter[K, V](
    shuffleId,
    handle,
    context,
    celebornConf,
    client,
    writeMetrics) {
  private val runtime =
    Runtimes.contextInstance(BackendsApiManager.getBackendName, "CelebornShuffleWriter")

  private val shuffleConfig = BoltShuffleConfig.fromSerializer(dep.serializer)

  private val useV2PreAllocSizeThreshold =
    BoltConfig.get.useV2PreallocSizeThreshold

  private val rowVectorModeCompressionMinColumns =
    BoltConfig.get.rowVectorModeCompressionMinColumns

  private val rowVectorModeCompressionMaxBufferSize =
    BoltConfig.get.rowvectorModeCompressionMaxBufferSize

  private val accumulateBatchMaxColumns =
    BoltConfig.get.accumulateBatchMaxColumns

  private val accumulateBatchMaxBatches =
    BoltConfig.get.accumulateBatchMaxBatches

  private val recommendedColumn2RowSize =
    BoltConfig.get.recommendedColumn2RowSize

  private val shuffleCheckRatio =
    BoltConfig.get.shuffleCheckRatio

  private val enableVectorCombination =
    BoltConfig.get.enableVectorCombination

  private val shuffleWriterJniWrapper = BoltShuffleWriterJniWrapper.create(runtime)

  private var splitResult: BoltSplitResult = _

  private def availableOffHeapPerTask(): Long = {
    SparkMemoryUtil.getCurrentAvailableOffHeapMemory / SparkResourceUtil.getTaskSlots(conf)
  }

  private def addMetric(key: String, v: Long, skipZero: Boolean = false): Unit = {
    if (!skipZero || v != 0L) {
      dep.metrics.get(key).foreach(_.add(v))
    }
  }

  private def getShuffleWriterInfo(): ShuffleWriterInfo = {
    val builder = ShuffleWriterInfo.newBuilder()
    builder.setPartitioningName(dep.nativePartitioning.getShortName)
    builder.setNumPartitions(dep.nativePartitioning.getNumPartitions)
    builder.setStartPartitionId(
      GlutenShuffleUtils.getStartPartitionId(dep.nativePartitioning, context.partitionId))
    builder.setTaskAttemptId(context.taskAttemptId())
    builder.setBufferSize(nativeBufferSize)
    builder.setMergeBufferSize(0)
    builder.setMergeThreshold(0)
    builder.setCompressionCodec(
      compressionCodec.getOrElse(BoltShuffleWriterJniWrapper.UNCOMPRESSED_CODEC))
    builder.setCompressionBackend("none")
    builder.setCompressionLevel(compressionLevel)
    builder.setCompressionThreshold(BoltConfig.get.columnarShuffleCompressionThreshold)
    builder.setCompressionMode(BoltConfig.get.columnarShuffleCompressionMode)

    builder.setDataFile("")
    builder.setNumSubDirs(0)
    builder.setLocalDirs("")
    builder.setReallocThreshold(BoltConfig.get.columnarShuffleReallocThreshold)
    builder.setMemLimit(availableOffHeapPerTask())
    builder.setPushBufferMaxSize(clientPushBufferMaxSize)
    builder.setShuffleBatchByteSize(BoltConfig.get.maxShuffleBatchByteSize)
    builder.setWriterType(BoltShuffleWriterJniWrapper.RSS_PARTITION_WRITER_TYPE)
    builder.setForcedWriterType(shuffleConfig.forceShuffleWriterType)
    builder.setPreferCellShuffle(shuffleConfig.preferCellShuffle)
    builder.setCell(shuffleConfig.cell)
    builder.setUseV2PreallocThreshold(useV2PreAllocSizeThreshold)
    builder.setRowCompressionMinCols(rowVectorModeCompressionMinColumns)
    builder.setRowCompressionMaxBuffer(rowVectorModeCompressionMaxBufferSize)
    builder.setEnableVectorCombination(enableVectorCombination)
    builder.setAccumulateBatchMaxColumns(accumulateBatchMaxColumns)
    builder.setAccumulateBatchMaxBatches(accumulateBatchMaxBatches)
    builder.setRecommendedC2RSize(recommendedColumn2RowSize)
    builder.setShuffleCheckRatio(shuffleCheckRatio)
    builder.setRowFormat(shuffleConfig.rowFormat)
    builder.setRowBasedShuffleThreshold(shuffleConfig.rowBasedShuffleThreshold)

    builder.build()
  }

  @throws[IOException]
  def combinedWrite(wholeStageIteratorWrapper: WholeStageIteratorWrapper[Product2[K, V]]): Unit = {
    val itrHandle = wholeStageIteratorWrapper.inner.itrHandle()
    shuffleWriterJniWrapper.addShuffleWriter(
      itrHandle,
      getShuffleWriterInfo().toByteArray,
      celebornPartitionPusher)
    if (wholeStageIteratorWrapper.hasNext) {
      wholeStageIteratorWrapper.next()
      assert(wholeStageIteratorWrapper.hasNext)
    }
    val result =
      ShuffleWriterResult.parseFrom(shuffleWriterJniWrapper.getShuffleWriterResult)
    val metrics = result.getMetrics
    if (metrics.getInputRowNumber == 0) {
      handleEmptyIterator()
      return
    }
    writeMetrics.incRecordsWritten(metrics.getInputRowNumber)
    writeMetrics.incBytesWritten(metrics.getTotalBytesWritten)
    writeMetrics.incWriteTime(metrics.getTotalWriteTime + metrics.getTotalPushTime)
    addMetric("shuffleTotalWriteTime", metrics.getShuffleWriteTime)
    addMetric("numInputRows", metrics.getInputRowNumber)
    addMetric("peakBytes", metrics.getPeakBytes, skipZero = true)
    addMetric("dataSize", metrics.getDataSize)
    addMetric("compressTime", metrics.getCompressTime, skipZero = true)
    addMetric("rssWriteTime", metrics.getTotalWriteTime, skipZero = true)
    addMetric("rssPushTime", metrics.getTotalPushTime, skipZero = true)
    partitionLengths = result.getPartitionLengthsList.asScala.toArray.map(l => l.toLong)
    val startNs = System.nanoTime
    pushMergedDataToCeleborn()
    addMetric("rssCloseWaitTime", System.nanoTime() - startNs, skipZero = true)
    mapStatus = MapStatus(blockManager.shuffleServerId, partitionLengths, mapId)
  }

  @throws[IOException]
  override def internalWrite(records: Iterator[Product2[K, V]]): Unit = {
    records match {
      case wrapper: WholeStageIteratorWrapper[Product2[K, V]] =>
        // offload writer into WholeStageIterator and run as a Bolt operator
        combinedWrite(wrapper)
        return
      case _ => ()
    }
    if (!records.hasNext) {
      handleEmptyIterator()
      return
    }
    var totalWriteNanos = 0L
    while (records.hasNext) {
      val cb = records.next()._2.asInstanceOf[ColumnarBatch]
      if (cb.numRows == 0 || cb.numCols == 0) {
        logInfo(s"Skip ColumnarBatch of ${cb.numRows} rows, ${cb.numCols} cols")
      } else {
        val columnarBatchHandle =
          ColumnarBatches.getNativeHandle(BackendsApiManager.getBackendName, cb)
        if (nativeShuffleWriter == -1L) {
          createShuffleWriter(columnarBatchHandle)
        }
        val startTime = System.nanoTime()
        shuffleWriterJniWrapper.write(
          nativeShuffleWriter,
          cb.numRows,
          columnarBatchHandle,
          availableOffHeapPerTask())
        val writeNanos = System.nanoTime() - startTime
        totalWriteNanos += writeNanos
        addMetric("shuffleTotalWriteTime", writeNanos)
        addMetric("numInputRows", cb.numRows)
        addMetric("inputBatches", 1L)
        // This metric is important, AQE use it to decide if EliminateLimit
        writeMetrics.incRecordsWritten(cb.numRows())
      }
    }

    // If all of the ColumnarBatch have empty rows, the nativeShuffleWriter still equals -1
    if (nativeShuffleWriter == -1L) {
      handleEmptyIterator()
      return
    }

    val startTime = System.nanoTime()
    splitResult = shuffleWriterJniWrapper.stop(nativeShuffleWriter)
    val stopNanos = System.nanoTime() - startTime
    totalWriteNanos += stopNanos

    addMetric("shuffleTotalWriteTime", stopNanos)
    addMetric(
      "splitTime",
      math.max(
        0L,
        totalWriteNanos - splitResult.getTotalPushTime -
          splitResult.getTotalWriteTime -
          splitResult.getTotalCompressTime))
    addMetric("dataSize", splitResult.getRawPartitionLengths.sum)
    addMetric("peakBytes", splitResult.getPeakBytes, skipZero = true)
    addMetric("compressTime", splitResult.getTotalCompressTime, skipZero = true)
    addMetric("rssWriteTime", splitResult.getTotalWriteTime, skipZero = true)
    addMetric("rssPushTime", splitResult.getTotalPushTime, skipZero = true)
    writeMetrics.incBytesWritten(splitResult.getTotalBytesWritten)
    writeMetrics.incWriteTime(splitResult.getTotalWriteTime + splitResult.getTotalPushTime)

    partitionLengths = splitResult.getPartitionLengths

    val closeStartNs = System.nanoTime()
    pushMergedDataToCeleborn()
    addMetric("rssCloseWaitTime", System.nanoTime() - closeStartNs, skipZero = true)
    mapStatus = MapStatus(blockManager.shuffleServerId, partitionLengths, mapId)

  }

  def createShuffleWriter(columnarBatchHandler: Long): Unit = {
    nativeShuffleWriter = shuffleWriterJniWrapper.createShuffleWriter(
      getShuffleWriterInfo().toByteArray,
      columnarBatchHandler,
      celebornPartitionPusher
    )
    runtime
      .memoryManager()
      .addSpiller(new Spiller() {
        override def spill(self: MemoryTarget, phase: Spiller.Phase, size: Long): Long =
          phase match {
            case Spiller.Phase.SPILL =>
              logInfo(s"Gluten shuffle writer: Trying to spill $size bytes of data")
              val spilled = shuffleWriterJniWrapper.reclaim(nativeShuffleWriter, size)
              logInfo(s"Gluten shuffle writer: Spilled $spilled / $size bytes of data")
              spilled
            case _ => 0L
          }
      })
  }

  override def closeShuffleWriter(): Unit = {
    shuffleWriterJniWrapper.close(nativeShuffleWriter)
  }
}
