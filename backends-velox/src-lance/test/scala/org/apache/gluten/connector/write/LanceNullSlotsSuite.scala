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

import org.apache.arrow.memory.{BufferAllocator, OutOfMemoryException, RootAllocator}
import org.apache.arrow.vector.{BaseFixedWidthVector, BigIntVector, BitVector, BitVectorHelper, DecimalVector, IntVector, TimeStampMicroTZVector, VectorSchemaRoot}
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, Schema}
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

class LanceNullSlotsSuite extends AnyFunSuite {
  private def field(name: String, arrowType: ArrowType): Field = Field.nullable(name, arrowType)

  private def withRoot(fields: Field*)(f: (VectorSchemaRoot, BufferAllocator) => Unit): Unit = {
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val root = VectorSchemaRoot.create(new Schema(fields.asJava), allocator)
      try f(root, allocator)
      finally root.close()
    } finally {
      allocator.close()
    }
  }

  /** Fills `vector` with `rows` non-zero values, then nulls `nulls`, which keep their values. */
  private def fill(vector: BaseFixedWidthVector, rows: Int, nulls: Set[Int]): Unit = {
    vector.allocateNew(rows)
    (0 until rows).foreach {
      i =>
        vector match {
          case v: IntVector => v.set(i, i + 1)
          case v: BigIntVector => v.set(i, (i + 1) * 1000000007L)
          case v: TimeStampMicroTZVector => v.set(i, (i + 1) * 1000000007L)
          case v: DecimalVector => v.set(i, (i + 1) * 1000000007L)
          case v: BitVector => v.set(i, 1)
        }
    }
    nulls.foreach(vector.setNull)
    vector.setValueCount(rows)
  }

  /** Reads the value buffer directly, since the validity bitmap hides it from getObject(). */
  private def slotIsZero(vector: BaseFixedWidthVector, row: Int): Boolean = vector match {
    case _: BitVector => BitVectorHelper.get(vector.getDataBuffer, row) == 0
    case _ =>
      val width = vector.getTypeWidth
      (0 until width).forall(i => vector.getDataBuffer.getByte(row.toLong * width + i) == 0)
  }

  test("zeroes the values under nulls across bitmap words and keeps every other value") {
    // Nulls at both ends of each 64-bit word, and runs that cross a word boundary.
    val rows = 131
    val nulls = Set(0, 1, 2, 63, 64, 65, 100, 127, 128, 129, 130)
    withRoot(
      field("i", new ArrowType.Int(32, true)),
      field("l", new ArrowType.Int(64, true)),
      field("ts", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")),
      field("b", ArrowType.Bool.INSTANCE)
    ) {
      (root, allocator) =>
        root.getFieldVectors.asScala.foreach {
          case v: BaseFixedWidthVector => fill(v, rows, nulls)
        }
        root.setRowCount(rows)
        val before = (0 until rows).map(i => root.getFieldVectors.asScala.map(_.getObject(i)))

        LanceNullSlots.zero(root, allocator)

        assert((0 until rows).map(i => root.getFieldVectors.asScala.map(_.getObject(i))) == before)
        root.getFieldVectors.asScala.foreach {
          case v: BaseFixedWidthVector =>
            assert(v.getValueCount == rows)
            assert((0 until rows).filter(slotIsZero(v, _)) == nulls.toSeq.sorted, v.getName)
        }
    }
  }

  test("copies a column before zeroing it, so the exported buffers stay as they were") {
    withRoot(field("dec", new ArrowType.Decimal(38, 0, 128))) {
      (root, allocator) =>
        val vector = root.getVector(0).asInstanceOf[DecimalVector]
        fill(vector, 10, Set(3, 4))
        root.setRowCount(10)
        // Another holder of the original buffer, as Velox may be.
        val original = vector.getDataBuffer
        original.getReferenceManager.retain()
        try {
          val leftover = original.getLong(3 * 16L)
          assert(leftover != 0)

          LanceNullSlots.zero(root, allocator)

          assert(vector.getDataBuffer.memoryAddress() != original.memoryAddress())
          assert(slotIsZero(vector, 3) && slotIsZero(vector, 4))
          assert(original.getLong(3 * 16L) == leftover)
        } finally {
          original.getReferenceManager.release()
        }
    }
  }

  test("frees the buffers of a copy that cannot be allocated") {
    withRoot(field("a", new ArrowType.Int(64, true))) {
      (root, allocator) =>
        val vector = root.getVector(0).asInstanceOf[BigIntVector]
        fill(vector, 1000, Set(3))
        root.setRowCount(1000)
        // Room for the validity bitmap of the copy, but not for its 8,000 bytes of values.
        val limited = allocator.newChildAllocator("limited", 0, 1024)
        try intercept[OutOfMemoryException](LanceNullSlots.zero(root, limited))
        // Closing an allocator fails if one of its buffers is still allocated.
        finally limited.close()
        assert(!slotIsZero(vector, 3))
    }
  }

  test("leaves columns without nulls or with zeros under their nulls as they are") {
    withRoot(
      field("full", new ArrowType.Int(32, true)),
      field("zeroed", new ArrowType.Int(32, true)),
      field("bools", ArrowType.Bool.INSTANCE),
      field("s", ArrowType.Utf8.INSTANCE)
    ) {
      (root, allocator) =>
        fill(root.getVector(0).asInstanceOf[IntVector], 70, Set.empty)
        val zeroed = root.getVector(1).asInstanceOf[IntVector]
        fill(zeroed, 70, Set.empty)
        Seq(5, 69).foreach(i => zeroed.set(i, 0))
        Seq(5, 69).foreach(zeroed.setNull)
        val bools = root.getVector(2).asInstanceOf[BitVector]
        fill(bools, 70, Set.empty)
        bools.set(5, 0)
        bools.setNull(5)
        root.getVector(3).setValueCount(70)
        root.setRowCount(70)
        val addresses = root.getFieldVectors.asScala.map(_.getDataBuffer.memoryAddress())

        LanceNullSlots.zero(root, allocator)

        assert(root.getFieldVectors.asScala.map(_.getDataBuffer.memoryAddress()) == addresses)
    }
  }
}
