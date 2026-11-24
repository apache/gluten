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

import org.apache.arrow.c.{ArrowArray, Data}
import org.apache.arrow.memory.{AllocationListener, BufferAllocator, OutOfMemoryException, RootAllocator}
import org.apache.arrow.vector.{IntVector, VectorSchemaRoot}
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType, Schema}
import org.scalatest.funsuite.AnyFunSuite

import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._

class LanceColumnarBatchDataWriterSuite extends AnyFunSuite {
  private val int32 = new ArrowType.Int(32, true)
  private val int64 = new ArrowType.Int(64, true)
  private val utf8 = ArrowType.Utf8.INSTANCE

  private def field(name: String, arrowType: ArrowType): Field =
    Field.nullable(name, arrowType)

  private def schema(fields: Field*): Schema = new Schema(fields.asJava)

  private def mismatch(expected: Schema, exported: Schema): Option[String] =
    LanceColumnarBatchDataWriter.layoutMismatch(expected, exported)

  /** Stands in for a batch exported by Velox. */
  private def exportInts(source: BufferAllocator, rows: Int): ArrowArray = {
    val ints = new IntVector("i", source)
    ints.allocateNew(rows)
    (0 until rows).foreach(i => ints.set(i, i))
    ints.setValueCount(rows)
    val root = VectorSchemaRoot.of(ints)
    val array = ArrowArray.allocateNew(source)
    try Data.exportVectorSchemaRoot(source, root, null, array)
    finally root.close()
    array
  }

  /** Grants the first `granted` reservations and refuses the rest. */
  private class Reservations(granted: Int) extends AllocationListener {
    val held = new AtomicLong()
    private var calls = 0

    override def onPreAllocation(size: Long): Unit = {
      calls += 1
      if (calls > granted) {
        throw new OutOfMemoryException(s"refused $size bytes")
      }
      held.addAndGet(size)
    }

    override def onRelease(size: Long): Unit = held.addAndGet(-size)
  }

  private def ints(allocator: BufferAllocator): VectorSchemaRoot =
    VectorSchemaRoot.create(schema(field("i", int32)), allocator)

  test("refused import still releases the batch") {
    // The import reserves the struct copy first, then the validity and data buffers.
    Seq(0, 1, 2).foreach {
      granted =>
        val source = new RootAllocator()
        val reservations = new Reservations(granted)
        val parent = new RootAllocator(reservations, Long.MaxValue)
        val imports = LanceFragmentWriter.importAllocator(parent)
        val root = ints(parent)
        val batch = new LanceFragmentWriter.ExportedBatch(exportInts(source, 1000))
        val refused = intercept[RuntimeException](batch.importInto(imports, root))
        assert(refused.getMessage.contains("refused"), refused)
        // The source allocator plays Velox: the batch is freed when its release callback runs.
        assert(source.getAllocatedMemory == 0, s"with $granted reservations granted")
        root.close()
        source.close()
        // Arrow leaks a refused struct copy, so only check the allocators in the other cases.
        if (granted > 0) {
          imports.close()
          parent.close()
          assert(reservations.held.get == 0, s"with $granted reservations granted")
        }
    }
  }

  test("imported batch is reserved once and released with its vectors") {
    val source = new RootAllocator()
    val reservations = new Reservations(Int.MaxValue)
    val parent = new RootAllocator(reservations, Long.MaxValue)
    try {
      val imports = LanceFragmentWriter.importAllocator(parent)
      val root = ints(parent)
      new LanceFragmentWriter.ExportedBatch(exportInts(source, 1000))
        .importInto(imports, root)
      // The buffers moved to the vectors' allocator, which releases through the same listener.
      assert(reservations.held.get == parent.getAllocatedMemory)
      assert(root.getVector(0).asInstanceOf[IntVector].get(999) == 999)
      root.close()
      assert(reservations.held.get == 0)
      assert(source.getAllocatedMemory == 0)
      imports.close()
    } finally {
      parent.close()
      source.close()
    }
  }

  test("names, nullability and metadata are not compared") {
    val expected = schema(
      new Field("id", new FieldType(true, int32, null, Map("k" -> "v").asJava), null),
      field("s", utf8))
    val exported =
      schema(new Field("n0_0", FieldType.notNullable(int32), null), field("n0_1", utf8))
    assert(mismatch(expected, exported).isEmpty)
  }

  test("timestamps differ by unit, not by time zone") {
    val expected = schema(field("t", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")))
    val noZone = schema(field("t", new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)))
    val nanos = schema(field("t", new ArrowType.Timestamp(TimeUnit.NANOSECOND, "UTC")))
    assert(mismatch(expected, noZone).isEmpty)
    assert(mismatch(expected, nanos).exists(_.startsWith("column t has Arrow type Timestamp")))
  }

  test("mismatched column type is named") {
    val expected = schema(field("id", int32), field("v", int64))
    val exported = schema(field("id", int32), field("v", int32))
    assert(
      mismatch(expected, exported).contains(
        "column v has Arrow type Int(32, true) where Lance expects Int(64, true)"))
  }

  test("unsigned integers are refused") {
    val refusal = LanceColumnarBatchDataWriter.unexportableColumn(
      schema(field("id", int32), field("u", new ArrowType.Int(32, false))))
    assert(refusal.exists(_.contains("Int(32, false)")))
  }

  test("different column count") {
    val expected = schema(field("id", int32), field("v", int32))
    assert(
      mismatch(expected, schema(field("id", int32)))
        .contains("the batch has 1 columns where Lance expects 2"))
  }
}
