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
package org.apache.gluten.connector.write

import org.apache.arrow.memory.{ArrowBuf, BufferAllocator}
import org.apache.arrow.vector.{BaseFixedWidthVector, BitVector, BitVectorHelper, VectorSchemaRoot}
import org.apache.arrow.vector.ipc.message.ArrowFieldNode

import scala.collection.JavaConverters._

/**
 * Zeroes the values under nulls before Lance writes a batch.
 *
 * Arrow leaves the value under a null undefined. Velox exports whatever its buffers hold there, and
 * for some types, such as timestamps, it fills a new buffer only at the non-null rows. Lance stores
 * those values, so the files would keep stale or uninitialized bytes that no reader returns. They
 * also defeat Lance's bit-packing and dictionaries, so the files grow. lance-spark's writer, a copy
 * of Spark's ArrowWriter, leaves zeros there.
 *
 * The exported buffers belong to Velox and may be shared, so we never write to them. A column with
 * a non-zero value under a null is copied, and the copy is zeroed.
 */
object LanceNullSlots {

  /** Zeroes the values under nulls in the top-level fixed-width columns of `root`. */
  def zero(root: VectorSchemaRoot, allocator: BufferAllocator): Unit =
    root.getFieldVectors.asScala.foreach {
      case v: BaseFixedWidthVector if v.getNullCount > 0 && hasNonZeroNullSlot(v) =>
        replaceWithZeroedCopy(v, allocator)
      case _ =>
    }

  /**
   * Bytes in a validity bitmap of `bits` bits. Arrow 19 renamed BitVectorHelper's method for this,
   * so no one name works on every Arrow version Gluten builds with.
   */
  private[write] def validityBytes(bits: Int): Int = ((bits + 7L) / 8).toInt

  private def hasNonZeroNullSlot(vector: BaseFixedWidthVector): Boolean = {
    val data = vector.getDataBuffer
    val width = vector.getTypeWidth
    var found = false
    foreachNull(vector.getValidityBuffer, vector.getValueCount) {
      row =>
        found = vector match {
          // Booleans are one bit per row.
          case _: BitVector => BitVectorHelper.get(data, row) != 0
          case _ => !isZero(data, row.toLong * width, width)
        }
        !found
    }
    found
  }

  private def isZero(buffer: ArrowBuf, offset: Long, width: Int): Boolean = {
    var i = 0
    while (i + 8 <= width) {
      if (buffer.getLong(offset + i) != 0) {
        return false
      }
      i += 8
    }
    while (i < width) {
      if (buffer.getByte(offset + i) != 0) {
        return false
      }
      i += 1
    }
    true
  }

  /** Replaces `vector`'s buffers with a copy that has zeros under its nulls. */
  private def replaceWithZeroedCopy(
      vector: BaseFixedWidthVector,
      allocator: BufferAllocator): Unit = {
    val rows = vector.getValueCount
    val width = vector.getTypeWidth.toLong
    val bitmapBytes = validityBytes(rows)
    val dataBytes = vector match {
      case _: BitVector => bitmapBytes.toLong
      case _ => rows * width
    }
    val copy = vector.getField.createVector(allocator).asInstanceOf[BaseFixedWidthVector]
    // Raw buffers, since allocateNew() would zero data we're about to overwrite.
    val validity = allocator.buffer(bitmapBytes)
    val data =
      try allocator.buffer(dataBytes)
      catch {
        case t: Throwable =>
          validity.close()
          throw t
      }
    try {
      validity.setBytes(0, vector.getValidityBuffer, 0, bitmapBytes)
      data.setBytes(0, vector.getDataBuffer, 0, dataBytes)
      vector match {
        case _: BitVector =>
          foreachNull(validity, rows) {
            row =>
              BitVectorHelper.unsetBit(data, row)
              true
          }
        case _ =>
          // Zeroes each run of consecutive nulls at once.
          var runStart = -1
          var runEnd = -1
          foreachNull(validity, rows) {
            row =>
              if (row != runEnd) {
                if (runStart >= 0) {
                  data.setZero(runStart * width, (runEnd - runStart) * width)
                }
                runStart = row
              }
              runEnd = row + 1
              true
          }
          if (runStart >= 0) {
            data.setZero(runStart * width, (runEnd - runStart) * width)
          }
      }
      copy.loadFieldBuffers(
        new ArrowFieldNode(rows, vector.getNullCount),
        List(validity, data).asJava)
      // Drops the exported buffers and takes the copy's.
      copy.makeTransferPair(vector).transfer()
    } finally {
      // loadFieldBuffers() took its own references.
      validity.close()
      data.close()
      copy.close()
    }
  }

  /**
   * Calls `f` with each of the first `rows` rows that `validity` marks null, in order, until it
   * returns false. The bitmap is read a word at a time, so 64 rows without nulls cost one read.
   */
  private def foreachNull(validity: ArrowBuf, rows: Int)(f: Int => Boolean): Unit = {
    val bytes = validityBytes(rows)
    var word = 0
    while (word * 64 < rows) {
      val first = word * 64
      var nulls = ~readWord(validity, word * 8L, bytes)
      if (rows - first < 64) {
        nulls &= (1L << (rows - first)) - 1
      }
      while (nulls != 0) {
        if (!f(first + java.lang.Long.numberOfTrailingZeros(nulls))) {
          return
        }
        nulls &= nulls - 1
      }
      word += 1
    }
  }

  /** The 8 bitmap bytes at `offset`, little endian, reading none past the bitmap's `bytes`. */
  private def readWord(bitmap: ArrowBuf, offset: Long, bytes: Int): Long = {
    if (offset + 8 <= bytes) {
      bitmap.getLong(offset)
    } else {
      var value = 0L
      var i = 0
      while (offset + i < bytes) {
        value |= (bitmap.getByte(offset + i) & 0xffL) << (8 * i)
        i += 1
      }
      value
    }
  }
}
