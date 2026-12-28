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
package org.apache.gluten.expression.aggregate

import org.apache.gluten.utils.VeloxHllJniWrapper

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal, XXH64}
import org.apache.spark.sql.catalyst.expressions.aggregate.{HyperLogLogPlusPlus, TypedImperativeAggregate}
import org.apache.spark.sql.catalyst.trees.BinaryLike
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String

import java.util.Arrays

/** Uses Velox's HLL buffer in both row and columnar aggregation stages. */
case class VeloxHLLAdapter(
    child: Expression,
    relativeSDExpr: Expression,
    mutableAggBufferOffset: Int,
    inputAggBufferOffset: Int)
  extends TypedImperativeAggregate[VeloxHLLAdapter.Buffer]
  with BinaryLike[Expression] {
  import VeloxHLLAdapter.Buffer

  private lazy val relativeSD = HyperLogLogPlusPlus.validateDoubleLiteral(relativeSDExpr)
  private lazy val hash = VeloxHLLAdapter.hasher(child.dataType)

  override def prettyName: String = "velox_approx_count_distinct"
  override def nullable: Boolean = false
  override def dataType: DataType = LongType
  override def defaultResult: Option[Literal] = Some(Literal(0L))

  override def createAggregationBuffer(): Buffer = new Buffer(relativeSD, null)

  override def update(buffer: Buffer, input: InternalRow): Buffer = {
    val value = child.eval(input)
    if (value != null) {
      buffer.append(hash(value))
    }
    buffer
  }

  override def merge(buffer: Buffer, other: Buffer): Buffer = {
    buffer.merge(other.serialized())
    buffer
  }

  override def eval(buffer: Buffer): Any = VeloxHllJniWrapper.cardinality(buffer.serialized())
  override def serialize(buffer: Buffer): Array[Byte] = buffer.serialized()
  override def deserialize(bytes: Array[Byte]): Buffer = new Buffer(relativeSD, bytes)

  override def withNewMutableAggBufferOffset(offset: Int): VeloxHLLAdapter =
    copy(mutableAggBufferOffset = offset)

  override def withNewInputAggBufferOffset(offset: Int): VeloxHLLAdapter =
    copy(inputAggBufferOffset = offset)

  override def left: Expression = child
  override def right: Expression = relativeSDExpr

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): VeloxHLLAdapter =
    copy(child = newLeft, relativeSDExpr = newRight)
}

object VeloxHLLAdapter {
  // Limits used by Velox's approx_distinct aggregate (HllUtils.h).
  def supportsRelativeSD(relativeSD: Double): Boolean =
    relativeSD >= 0.0040625 && relativeSD <= 0.26

  final class Buffer private[aggregate] (relativeSD: Double, private var state: Array[Byte]) {
    // Keep the buffer on the JVM heap so that Spark can reclaim it after a spill. Batch updates
    // to avoid a JNI call and a decode of the Velox buffer for every input value.
    private var hashes: Array[Long] = null
    private var size = 0

    private[aggregate] def append(hash: Long): Unit = {
      if (hashes == null) {
        hashes = new Array[Long](batchSize)
      }
      hashes(size) = hash
      size += 1
      if (size == hashes.length) {
        merge(null)
      }
    }

    private[aggregate] def merge(other: Array[Byte]): Unit = {
      if (size != 0 || (state != null && other != null)) {
        state =
          VeloxHllJniWrapper.merge(relativeSD, state, other, if (size == 0) null else hashes, size)
        size = 0
        if (hashes != null && hashes.length < batchSize) {
          hashes = null
        }
      } else if (state == null) {
        state = other
      }
    }

    private def batchSize: Int = {
      val stateSize = if (state == null) 0 else state.length
      math.max(64, stateSize / java.lang.Long.BYTES)
    }

    private[aggregate] def serialized(): Array[Byte] = {
      merge(null)
      if (state == null) {
        state = VeloxHllJniWrapper.merge(relativeSD, null, null, null, 0)
      }
      state
    }
  }

  private def hashBytes(bytes: Array[Byte]): Long =
    XXH64.hashUnsafeBytes(bytes, Platform.BYTE_ARRAY_OFFSET, bytes.length, 0L)

  private def hasher(dataType: DataType): Any => Long = dataType match {
    // Match Velox's seed and physical width in HllAccumulator.h.
    case ByteType => value => hashBytes(Array(value.asInstanceOf[Byte]))
    case ShortType =>
      value =>
        val short = value.asInstanceOf[Short]
        hashBytes(Array(short.toByte, (short >> 8).toByte))
    case IntegerType | DateType => value => XXH64.hashInt(value.asInstanceOf[Int], 0L)
    case LongType => value => XXH64.hashLong(value.asInstanceOf[Long], 0L)
    case FloatType =>
      value => XXH64.hashInt(java.lang.Float.floatToRawIntBits(value.asInstanceOf[Float]), 0L)
    case DoubleType =>
      value => XXH64.hashLong(java.lang.Double.doubleToRawLongBits(value.asInstanceOf[Double]), 0L)
    case StringType | _: CharType =>
      value =>
        XXH64.hashUTF8String(value.asInstanceOf[UTF8String], 0L)
    case BinaryType => value => hashBytes(value.asInstanceOf[Array[Byte]])
    case decimal: DecimalType if DecimalType.is64BitDecimalType(decimal) =>
      value => XXH64.hashLong(value.asInstanceOf[Decimal].toUnscaledLong, 0L)
    case _: DecimalType =>
      value =>
        val unscaled = value.asInstanceOf[Decimal].toJavaBigDecimal.unscaledValue()
        val bigEndian = unscaled.toByteArray
        val littleEndian = new Array[Byte](16)
        Arrays.fill(littleEndian, if (unscaled.signum() < 0) (-1).toByte else 0.toByte)
        for (index <- bigEndian.indices) {
          littleEndian(index) = bigEndian(bigEndian.length - 1 - index)
        }
        hashBytes(littleEndian)
    case other => throw new IllegalArgumentException(s"Unsupported Velox HLL input type: $other")
  }
}
