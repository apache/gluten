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
package org.apache.spark.sql.execution.utils

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.columnarbatch.{ColumnarBatches, VeloxColumnarBatches}
import org.apache.gluten.config.{HashShuffleWriterType, ShuffleWriterType}
import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.execution.VeloxColumnarToRowExec
import org.apache.gluten.iterator.Iterators
import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators
import org.apache.gluten.runtime.Runtimes
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.vectorized.{ArrowColumnVectors, NativeColumnarToRowInfo, NativeColumnarToRowJniWrapper, NativePartitioning}

import org.apache.spark.{Partitioner, RangePartitioner, ShuffleDependency, SparkEnv}
import org.apache.spark.rdd.RDD
import org.apache.spark.serializer.Serializer
import org.apache.spark.shuffle.{ColumnarShuffleDependency, GlutenShuffleUtils}
import org.apache.spark.shuffle.sort.ColumnarShuffleManager
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BindReferences, BoundReference, GenericInternalRow, RowOrdering, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.LazilyGeneratedOrdering
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.catalyst.util.InternalRowComparableWrapper
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DataType, IntegerType, MapType, StructType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.{MutablePair, Utils}

import org.apache.arrow.vector.IntVector

import scala.collection.immutable.TreeMap

object ExecUtil {

  private[spark] def keyGroupedFallbackHash(values: Seq[Any]): Int = {
    values
      .map {
        case bytes: Array[Byte] => java.util.Arrays.hashCode(bytes)
        case value => value
      }
      .hashCode()
  }

  def convertColumnarToRow(batch: ColumnarBatch): Iterator[InternalRow] = {
    val runtime =
      Runtimes.contextInstance(BackendsApiManager.getBackendName, "ExecUtil#ColumnarToRow")
    val jniWrapper = NativeColumnarToRowJniWrapper.create(runtime)
    var info: NativeColumnarToRowInfo = null
    val batchHandle = ColumnarBatches.getNativeHandle(BackendsApiManager.getBackendName, batch)
    val c2rHandle = jniWrapper.nativeColumnarToRowInit()
    info = jniWrapper.nativeColumnarToRowConvert(c2rHandle, batchHandle, 0)

    Iterators
      .wrap(new Iterator[InternalRow] {
        var rowId = 0
        var baseLength = 0
        val row = new UnsafeRow(batch.numCols())

        override def hasNext: Boolean = {
          rowId < batch.numRows()
        }

        override def next: UnsafeRow = {
          if (rowId >= batch.numRows()) throw new NoSuchElementException
          if (rowId == baseLength + info.lengths.length) {
            baseLength += info.lengths.length
            info = jniWrapper.nativeColumnarToRowConvert(c2rHandle, batchHandle, rowId)
          }
          val (offset, length) =
            (info.offsets(rowId - baseLength), info.lengths(rowId - baseLength))
          row.pointTo(null, info.memoryAddress + offset, length.toInt)
          rowId += 1
          row
        }
      })
      .protectInvocationFlow()
      .recycleIterator {
        jniWrapper.nativeClose(c2rHandle)
      }
      .create()
  }

  private[spark] def computeAndAddPartitionId(
      cbIter: Iterator[ColumnarBatch],
      partitioner: Partitioner,
      partitionKeyExtractor: InternalRow => Any,
      converter: VeloxColumnarToRowExec.Converter): Iterator[(Int, ColumnarBatch)] = {
    // Per-batch iterator recyclers would retain completed C2R arrays until task completion.
    Iterators
      .wrap(
        cbIter
          .filter(cb => cb.numRows != 0 && cb.numCols != 0)
          .map {
            cb =>
              val pidRoot =
                ArrowColumnVectors.allocateRoot(new StructType().add("pid", IntegerType))
              val pidBatch =
                try {
                  val pidVec = pidRoot.getVector(0).asInstanceOf[IntVector]
                  pidVec.allocateNew(cb.numRows)
                  converter.toRowIterator(cb).zipWithIndex.foreach {
                    case (row, i) =>
                      val pid = partitioner.getPartition(partitionKeyExtractor(row))
                      pidVec.set(i, pid)
                  }
                  pidRoot.setRowCount(cb.numRows)
                  ArrowColumnVectors.toBatch(pidRoot)
                } catch {
                  case t: Throwable =>
                    pidRoot.close()
                    throw t
                }
              Utils.tryWithSafeFinally {
                val veloxPidBatch = VeloxColumnarBatches.toVeloxBatch(
                  ColumnarBatches.offload(ArrowBufferAllocators.contextInstance(), pidBatch))
                (0, VeloxColumnarBatches.compose(veloxPidBatch, cb))
              } {
                // Both conversions update pidBatch in place; compose retains its shared vectors.
                ColumnarBatches.forceClose(pidBatch)
              }
          })
      .recyclePayload(p => ColumnarBatches.forceClose(p._2)) // FIXME why force close?
      .recycleIterator {
        converter.close()
      }
      .create()
  }

  // scalastyle:off argcount
  def genShuffleDependency(
      rdd: RDD[ColumnarBatch],
      outputAttributes: Seq[Attribute],
      newPartitioning: Partitioning,
      serializer: Serializer,
      writeMetrics: Map[String, SQLMetric],
      metrics: Map[String, SQLMetric],
      shuffleWriterType: ShuffleWriterType)
      : ShuffleDependency[Int, ColumnarBatch, ColumnarBatch] = {
    val keyGroupedShuffleInfo =
      SparkShimLoader.getSparkShims.getKeyGroupedShuffleInfo(newPartitioning)
    val keyGroupedPartitionValueBytes = keyGroupedShuffleInfo.map {
      info =>
        val partitionValueProjection = UnsafeProjection.create(
          info.expressions.zipWithIndex.map {
            case (expression, index) =>
              BoundReference(index, expression.dataType.asNullable, nullable = true)
          })
        val comparablePartitionValues = info.partitionValues.map {
          partition => InternalRowComparableWrapper(partition, info.expressions)
        }
        if (comparablePartitionValues.distinct.size != info.partitioning.numPartitions) {
          throw new GlutenNotSupportException(
            "Key grouped partition values do not map one-to-one to shuffle partitions")
        }
        info.partitionValues.zipWithIndex.map {
          case (partition, index) =>
            (partitionValueProjection(partition).copy().getBytes, index)
        }
    }
    val keyGroupedUnknownKeyUsesComparableHash = keyGroupedShuffleInfo.exists(
      _ => SparkShimLoader.getSparkShims.keyGroupedUnknownKeyUsesComparableHash)
    // scalastyle:on argcount
    // Range partition IDs are computed on the JVM using this driver-built partitioner.
    val rangePartitioner: Option[Partitioner] = newPartitioning match {
      case RangePartitioning(sortingExpressions, numPartitions) =>
        // Extract only fields used for sorting to avoid collecting large fields that does not
        // affect sorting result when deciding partition bounds in RangePartitioner
        val rddForSampling = rdd.mapPartitionsInternal {
          iter =>
            // Internally, RangePartitioner runs a job on the RDD that samples keys to compute
            // partition bounds. To get accurate samples, we need to copy the mutable keys.
            iter.flatMap(
              batch => {
                val rows = convertColumnarToRow(batch)
                val projection =
                  UnsafeProjection.create(sortingExpressions.map(_.child), outputAttributes)
                val mutablePair = new MutablePair[InternalRow, Null]()
                rows.map(row => mutablePair.update(projection(row).copy(), null))
              })
        }
        // Construct ordering on extracted sort key.
        val orderingAttributes = sortingExpressions.zipWithIndex.map {
          case (ord, i) =>
            ord.copy(child = BoundReference(i, ord.dataType, ord.nullable))
        }
        implicit val ordering = new LazilyGeneratedOrdering(orderingAttributes)
        val part = new RangePartitioner(
          numPartitions,
          rddForSampling,
          ascending = true,
          samplePointsPerPartitionHint = SQLConf.get.rangeExchangeSampleSizePerPartition)
        Some(part)
      case _ => None
    }

    val numPartitions = rangePartitioner.fold(newPartitioning.numPartitions)(_.numPartitions)
    metrics("numPartitions").set(numPartitions)
    val executionId = rdd.sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    SQLMetrics.postDriverMetricUpdates(
      rdd.sparkContext,
      executionId,
      metrics("numPartitions") :: Nil)

    val nativePartitioning: NativePartitioning = newPartitioning match {
      case SinglePartition =>
        new NativePartitioning(GlutenShuffleUtils.SinglePartitioningShortName, 1)
      case RoundRobinPartitioning(n) =>
        new NativePartitioning(GlutenShuffleUtils.RoundRobinPartitioningShortName, n)
      case HashPartitioning(exprs, n) =>
        new NativePartitioning(GlutenShuffleUtils.HashPartitioningShortName, n)
      // range partitioning fall back to row-based partition id computation
      case _: RangePartitioning =>
        new NativePartitioning(GlutenShuffleUtils.RangePartitioningShortName, numPartitions)
      case _ if keyGroupedShuffleInfo.nonEmpty =>
        new NativePartitioning(GlutenShuffleUtils.RangePartitioningShortName, numPartitions)
      case other =>
        throw new GlutenNotSupportException(
          s"Partitioning $other is not supported by native shuffle")
    }

    val isRoundRobin = newPartitioning.isInstanceOf[RoundRobinPartitioning] &&
      newPartitioning.numPartitions > 1

    // RDD passed to ShuffleDependency should be the form of key-value pairs.
    // ColumnarShuffleWriter will compute ids from ColumnarBatch on native side
    // other than read the "key" part.
    // Thus in Columnar Shuffle we never use the "key" part.
    val isOrderSensitive = isRoundRobin && !SQLConf.get.sortBeforeRepartition

    val rddWithDummyKey: RDD[Product2[Int, ColumnarBatch]] = newPartitioning match {
      case RangePartitioning(sortingExpressions, _) =>
        rdd.mapPartitionsWithIndexInternal(
          (_, cbIter) => {
            val partitionKeyExtractor: InternalRow => Any = {
              val projection =
                UnsafeProjection.create(sortingExpressions.map(_.child), outputAttributes)
              row => projection(row)
            }
            computeAndAddPartitionId(
              cbIter,
              rangePartitioner.get,
              partitionKeyExtractor,
              new VeloxColumnarToRowExec.Converter(new SQLMetric("convertTime")))
          },
          isOrderSensitive = isOrderSensitive
        )
      case _ if keyGroupedShuffleInfo.nonEmpty =>
        val expressions = keyGroupedShuffleInfo.get.expressions
        val partitionValueBytes = keyGroupedPartitionValueBytes.get
        rdd.mapPartitionsWithIndexInternal(
          (_, cbIter) => {
            val dataTypes = expressions.map(_.dataType)
            val ordering = RowOrdering.createNaturalAscendingOrdering(dataTypes)
            val partitionIds = partitionValueBytes.foldLeft(
              TreeMap.empty[InternalRow, Int](ordering)) {
              case (ids, (bytes, index)) =>
                val partitionValue = new UnsafeRow(expressions.size)
                partitionValue.pointTo(bytes, bytes.length)
                ids.updated(partitionValue, index)
            }
            val boundExpressions =
              BindReferences.bindReferences(expressions, outputAttributes).toArray
            val partitionKey = new GenericInternalRow(boundExpressions.length)
            val comparableUnknownKey = if (keyGroupedUnknownKeyUsesComparableHash) {
              Some(InternalRowComparableWrapper(partitionKey, expressions))
            } else {
              None
            }
            val partitioner =
              new KeyGroupedPartitionIdPartitioner(
                partitionIds,
                dataTypes,
                comparableUnknownKey)
            val partitionKeyExtractor: InternalRow => Any = {
              row =>
                var index = 0
                while (index < boundExpressions.length) {
                  partitionKey.update(index, boundExpressions(index).eval(row))
                  index += 1
                }
                partitionKey
            }
            computeAndAddPartitionId(
              cbIter,
              partitioner,
              partitionKeyExtractor,
              new VeloxColumnarToRowExec.Converter(new SQLMetric("convertTime")))
          },
          isOrderSensitive = isOrderSensitive
        )
      case _ =>
        rdd.mapPartitionsWithIndexInternal(
          (_, cbIter) => cbIter.map(cb => (0, cb)),
          isOrderSensitive = isOrderSensitive)
    }

    val dependency =
      new ColumnarShuffleDependency[Int, ColumnarBatch, ColumnarBatch](
        rddWithDummyKey,
        new PartitionIdPassThrough(numPartitions),
        serializer,
        shuffleWriterProcessor = ShuffleExchangeExec.createShuffleWriteProcessor(writeMetrics),
        nativePartitioning = nativePartitioning,
        metrics = metrics,
        shuffleWriterType = shuffleWriterType,
        // Only the local columnar shuffle writer computes the row-based checksum, and its hash
        // writer does not for a single partition. The hash writer hashes row values; the sort
        // writer hashes row bytes, and for an array or a map those cover the bytes under NULL
        // elements, which can change between two runs of the same task. The hash writer hashes
        // the entries of a map in any order, so it misses a retry that only reorders them.
        rowBasedChecksumSupported =
          SparkEnv.get.shuffleManager.isInstanceOf[ColumnarShuffleManager] &&
            newPartitioning != SinglePartition &&
            !outputAttributes.exists(_.dataType.existsRecursively {
              case _: MapType => true
              case _: ArrayType => shuffleWriterType != HashShuffleWriterType
              case _ => false
            })
      )

    dependency
  }
}
private[spark] class PartitionIdPassThrough(override val numPartitions: Int) extends Partitioner {
  override def getPartition(key: Any): Int = key.asInstanceOf[Int]
}

private[spark] class KeyGroupedPartitionIdPartitioner(
    partitionIds: TreeMap[InternalRow, Int],
    dataTypes: Seq[DataType],
    comparableUnknownKey: Option[InternalRowComparableWrapper]) extends Partitioner {
  override val numPartitions: Int = partitionIds.size

  override def getPartition(key: Any): Int = {
    partitionIds.getOrElse(
      key.asInstanceOf[InternalRow], {
        val fallbackHash = comparableUnknownKey
          .map(_.hashCode())
          .getOrElse(
            ExecUtil.keyGroupedFallbackHash(key.asInstanceOf[InternalRow].toSeq(dataTypes)))
        Utils.nonNegativeMod(fallbackHash, numPartitions)
      }
    )
  }
}
