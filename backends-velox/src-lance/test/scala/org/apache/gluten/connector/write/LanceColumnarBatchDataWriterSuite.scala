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

import org.apache.gluten.config.GlutenLanceConfig

import org.apache.spark.sql.internal.SQLConf

import org.apache.arrow.c.{ArrowArray, ArrowArrayStream, Data}
import org.apache.arrow.memory.{AllocationListener, BufferAllocator, OutOfMemoryException, RootAllocator}
import org.apache.arrow.vector.{IntVector, ValueVector, VectorSchemaRoot}
import org.apache.arrow.vector.types.{DateUnit, TimeUnit}
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType, Schema}
import org.lance.FragmentMetadata
import org.lance.spark.utils.BlobUtils
import org.scalatest.funsuite.AnyFunSuite

import java.io.IOException
import java.util.{Collections, List => JList}
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch}

import scala.collection.JavaConverters._

class LanceColumnarBatchDataWriterSuite extends AnyFunSuite {
  private val int32 = new ArrowType.Int(32, true)
  private val int64 = new ArrowType.Int(64, true)
  private val utf8 = ArrowType.Utf8.INSTANCE

  private def field(name: String, arrowType: ArrowType): Field =
    Field.nullable(name, arrowType)

  private def schema(fields: Field*): Schema = new Schema(fields.asJava)

  // The defaults of writeQueueCapacity, writeStopTimeout and writePollInterval.
  private val queueCapacity = 4
  private val stopTimeoutMs = 5 * 60 * 1000L
  private val pollIntervalMs = 100L

  private def mismatch(expected: Schema, exported: Schema): Option[String] =
    LanceColumnarBatchDataWriter.layoutMismatch(expected, exported)

  /** Stands in for a batch exported by Velox, in a struct from `struct`. */
  private def exportInts(
      source: BufferAllocator,
      rows: Int,
      struct: BufferAllocator): ArrowArray = {
    val ints = new IntVector("i", source)
    ints.allocateNew(rows)
    (0 until rows).foreach(i => ints.set(i, i))
    ints.setValueCount(rows)
    val root = VectorSchemaRoot.of(ints)
    val array = ArrowArray.allocateNew(struct)
    try Data.exportVectorSchemaRoot(source, root, null, array)
    finally root.close()
    array
  }

  /**
   * Fails like a page write in Lance: frees the stream and throws while an encode task still holds
   * a column of the last batch.
   */
  private class FailedWrite(
      allocator: BufferAllocator,
      lance: BufferAllocator,
      stopTimeoutMs: Long = stopTimeoutMs,
      pollIntervalMs: Long = pollIntervalMs)
    extends LanceFragmentWriter(
      null,
      schema(field("i", int32)),
      allocator,
      queueCapacity,
      stopTimeoutMs,
      pollIntervalMs) {
    @volatile var held: ValueVector = _

    override protected def writeFragments(stream: ArrowArrayStream): JList[FragmentMetadata] = {
      // A view, since Lance takes the stream by address and leaves our struct to us.
      val reader = Data.importArrayStream(lance, ArrowArrayStream.wrap(stream.memoryAddress()))
      try {
        assert(reader.loadNextBatch())
        val column = reader.getVectorSchemaRoot.getVector(0).getTransferPair(lance)
        column.transfer()
        held = column.getTo
      } finally {
        reader.close()
      }
      throw new IOException("page write failed")
    }
  }

  test("close waits for Lance to release a batch after a failed write") {
    val source = new RootAllocator()
    val allocator = new RootAllocator()
    val lance = new RootAllocator()
    val writer = new FailedWrite(allocator, lance)
    writer.ensureRunning()
    writer.write(new LanceFragmentWriter.ExportedBatch(exportInts(source, 1000, source)))
    val failed = intercept[IOException](writer.finish())
    assert(failed.getCause.getMessage == "page write failed")
    // Lance still holds the batch, so Velox can't free it yet.
    assert(source.getAllocatedMemory > 0)
    val closing = new Thread(
      () => {
        // A killed task is still interrupted here.
        Thread.currentThread().interrupt()
        writer.close()
      })
    closing.setDaemon(true)
    closing.start()
    closing.join(500)
    assert(closing.isAlive, "close() returned while Lance still held the batch")
    // The encode task finishes and lets go of the batch.
    writer.held.close()
    closing.join(10000)
    assert(!closing.isAlive, "close() still waiting after Lance let go of the batch")
    // The source allocator plays Velox: the task frees its memory once close() returns.
    assert(source.getAllocatedMemory == 0)
    assert(allocator.getAllocatedMemory == 0)
    Seq(lance, allocator, source).foreach(_.close())
  }

  test("close stops waiting for Lance after writeStopTimeout") {
    val source = new RootAllocator()
    val allocator = new RootAllocator()
    val lance = new RootAllocator()
    // A poll interval longer than the timeout doesn't stretch the wait.
    val writer =
      new FailedWrite(allocator, lance, stopTimeoutMs = 200, pollIntervalMs = 60 * 1000L)
    writer.ensureRunning()
    writer.write(new LanceFragmentWriter.ExportedBatch(exportInts(source, 1000, source)))
    intercept[IOException](writer.finish())
    val startNs = System.nanoTime()
    writer.close()
    val waitedMs = (System.nanoTime() - startNs) / 1000000
    assert(waitedMs >= 200 && waitedMs < 10000, waitedMs)
    // close() gave up while Lance still held the batch, so the batch stays allocated.
    assert(source.getAllocatedMemory > 0)
    writer.held.close()
    assert(source.getAllocatedMemory == 0)
    writer.lanceAllocator.close()
    Seq(lance, allocator, source).foreach(_.close())
  }

  /** Waits up to 10 s for `thread` to be in a timed wait or sleep inside `method`. */
  private def awaitTimedWait(thread: => Thread, method: String): Boolean = {
    val deadlineNs = System.nanoTime() + 10L * 1000 * 1000 * 1000
    def waiting: Boolean = {
      val t = thread
      t != null && t.getState == Thread.State.TIMED_WAITING &&
      t.getStackTrace.exists(_.getMethodName.contains(method))
    }
    while (!waiting && System.nanoTime() < deadlineNs) {
      Thread.sleep(10)
    }
    waiting
  }

  test("close rechecks a failed write every writePollInterval") {
    val source = new RootAllocator()
    val allocator = new RootAllocator()
    val lance = new RootAllocator()
    val writer = new FailedWrite(allocator, lance, pollIntervalMs = 2000)
    writer.ensureRunning()
    writer.write(new LanceFragmentWriter.ExportedBatch(exportInts(source, 1000, source)))
    intercept[IOException](writer.finish())
    // Lance lets go of the batch once close() is waiting, but close() only sees that at its next
    // check.
    val closing = Thread.currentThread()
    val releasing = new Thread(
      () => {
        awaitTimedWait(closing, "awaitLanceRelease")
        writer.held.close()
      })
    releasing.setDaemon(true)
    releasing.start()
    val startNs = System.nanoTime()
    writer.close()
    val waitedMs = (System.nanoTime() - startNs) / 1000000
    assert(waitedMs >= 2000 && waitedMs < 10000, waitedMs)
    releasing.join()
    assert(source.getAllocatedMemory == 0)
    assert(allocator.getAllocatedMemory == 0)
    Seq(lance, allocator, source).foreach(_.close())
  }

  /** Reads the stream like Lance until it ends or fails. */
  private class ReadingWrite(
      allocator: BufferAllocator,
      lance: BufferAllocator,
      pollIntervalMs: Long)
    extends LanceFragmentWriter(
      null,
      schema(field("i", int32)),
      allocator,
      queueCapacity,
      stopTimeoutMs,
      pollIntervalMs) {
    @volatile var lanceThread: Thread = _

    override protected def writeFragments(stream: ArrowArrayStream): JList[FragmentMetadata] = {
      lanceThread = Thread.currentThread()
      val reader = Data.importArrayStream(lance, ArrowArrayStream.wrap(stream.memoryAddress()))
      try {
        while (reader.loadNextBatch()) {}
      } finally {
        reader.close()
      }
      Collections.emptyList()
    }
  }

  test("stop wakes Lance while it waits for the next batch") {
    val allocator = new RootAllocator()
    val lance = new RootAllocator()
    val writer = new ReadingWrite(allocator, lance, pollIntervalMs = 60 * 1000L)
    writer.ensureRunning()
    assert(awaitTimedWait(writer.lanceThread, "poll"), "Lance never waited for a batch")
    val startNs = System.nanoTime()
    writer.stop()
    val waitedMs = (System.nanoTime() - startNs) / 1000000
    // Lance stops now, not at its next check a minute later.
    assert(waitedMs < 10000, waitedMs)
    writer.close()
    assert(allocator.getAllocatedMemory == 0)
    Seq(lance, allocator).foreach(_.close())
  }

  /** Lance stalls without reading the stream until `resume` is counted down, then fails. */
  private class StalledWrite(
      allocator: BufferAllocator,
      queueCapacity: Int,
      stopTimeoutMs: Long = stopTimeoutMs)
    extends LanceFragmentWriter(
      null,
      schema(field("i", int32)),
      allocator,
      queueCapacity,
      stopTimeoutMs,
      pollIntervalMs) {
    val resume = new CountDownLatch(1)

    override protected def writeFragments(stream: ArrowArrayStream): JList[FragmentMetadata] = {
      resume.await()
      throw new IOException("stalled")
    }
  }

  test("a write waits while writeQueueCapacity batches are queued") {
    val source = new RootAllocator()
    val allocator = new RootAllocator()
    val writer = new StalledWrite(allocator, queueCapacity = 2)
    writer.ensureRunning()
    // Two batches fit in the queue.
    (0 until 2).foreach {
      _ => writer.write(new LanceFragmentWriter.ExportedBatch(exportInts(source, 10, source)))
    }
    @volatile var thirdFailure: Throwable = null
    val third = new Thread(
      () =>
        try writer.write(new LanceFragmentWriter.ExportedBatch(exportInts(source, 10, source)))
        catch { case t: Throwable => thirdFailure = t })
    third.setDaemon(true)
    third.start()
    third.join(500)
    assert(third.isAlive, "the third batch was queued past writeQueueCapacity")
    // Once Lance fails, the waiting write fails too instead of blocking.
    writer.resume.countDown()
    third.join(10000)
    assert(!third.isAlive)
    assert(thirdFailure.isInstanceOf[IOException], thirdFailure)
    writer.close()
    assert(source.getAllocatedMemory == 0)
    Seq(allocator, source).foreach(_.close())
  }

  test("stop gives up on a stalled Lance after writeStopTimeout") {
    val source = new RootAllocator()
    val allocator = new RootAllocator()
    val writer = new StalledWrite(allocator, queueCapacity, stopTimeoutMs = 200)
    writer.ensureRunning()
    writer.write(new LanceFragmentWriter.ExportedBatch(exportInts(source, 10, source)))
    // What abort() does when the task is stopped.
    val startNs = System.nanoTime()
    writer.stop()
    val waitedMs = (System.nanoTime() - startNs) / 1000000
    assert(waitedMs >= 200 && waitedMs < 10000, waitedMs)
    // The queued batch is freed, but Lance is still running, so close() leaves it the stream.
    assert(source.getAllocatedMemory == 0)
    writer.close()
    assert(writer.lanceAllocator.getAllocatedMemory > 0)
    // Once Lance stops, close() frees the rest.
    writer.resume.countDown()
    intercept[IOException](writer.finish())
    writer.close()
    assert(allocator.getAllocatedMemory == 0)
    Seq(allocator, source).foreach(_.close())
  }

  test("write configs") {
    val conf = new SQLConf
    assert(new GlutenLanceConfig(conf).writeQueueCapacity == queueCapacity)
    assert(new GlutenLanceConfig(conf).writeStopTimeoutMs == stopTimeoutMs)
    assert(new GlutenLanceConfig(conf).writePollIntervalMs == pollIntervalMs)
    conf.setConfString(GlutenLanceConfig.WRITE_QUEUE_CAPACITY.key, "16")
    conf.setConfString(GlutenLanceConfig.WRITE_STOP_TIMEOUT.key, "30s")
    conf.setConfString(GlutenLanceConfig.WRITE_POLL_INTERVAL.key, "50ms")
    assert(new GlutenLanceConfig(conf).writeQueueCapacity == 16)
    assert(new GlutenLanceConfig(conf).writeStopTimeoutMs == 30000)
    assert(new GlutenLanceConfig(conf).writePollIntervalMs == 50)
    Seq(
      GlutenLanceConfig.WRITE_QUEUE_CAPACITY,
      GlutenLanceConfig.WRITE_STOP_TIMEOUT,
      GlutenLanceConfig.WRITE_POLL_INTERVAL).foreach {
      entry => intercept[IllegalArgumentException](conf.setConfString(entry.key, "0"))
    }
  }

  /** Records every reservation and release, and its thread. */
  private class Reservations extends AllocationListener {
    val calls = new ConcurrentLinkedQueue[String]()

    override def onPreAllocation(size: Long): Unit =
      calls.add(s"reserved $size on ${Thread.currentThread().getName}")

    override def onRelease(size: Long): Unit =
      calls.add(s"released $size on ${Thread.currentThread().getName}")
  }

  test("the fragment writer doesn't reserve task memory") {
    val source = new RootAllocator()
    val reservations = new Reservations
    val task = new RootAllocator(reservations, Long.MaxValue)
    val lance = new RootAllocator()
    val writer = new FailedWrite(task, lance)
    writer.ensureRunning()
    // The struct comes from the writer's allocator, as in LanceColumnarBatchDataWriter.
    val struct = writer.lanceAllocator
    writer.write(new LanceFragmentWriter.ExportedBatch(exportInts(source, 1000, struct)))
    intercept[IOException](writer.finish())
    // Lance still holds part of the batch, so Velox can't free it yet.
    assert(source.getAllocatedMemory > 0)
    writer.held.close()
    writer.close()
    assert(task.getAllocatedMemory == 0)
    assert(source.getAllocatedMemory == 0)
    // Neither Lance's thread nor this one reserved or released task memory.
    assert(reservations.calls.isEmpty, reservations.calls)
    Seq(lance, task, source).foreach(_.close())
  }

  test("failed import still releases the batch") {
    val source = new RootAllocator()
    // Too small for the import's copy of the struct, so the import fails before taking the batch.
    val imports = new RootAllocator(64)
    val root = VectorSchemaRoot.create(schema(field("i", int32)), imports)
    val batch = new LanceFragmentWriter.ExportedBatch(exportInts(source, 1000, source))
    intercept[OutOfMemoryException](batch.importInto(imports, root))
    // The source allocator plays Velox: the batch is freed when its release callback runs.
    assert(source.getAllocatedMemory == 0)
    Seq(root, imports, source).foreach(_.close())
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

  test("columns Velox can't export are refused") {
    // The rows of the write fallback table in VeloxLance.md that unexportableColumn decides.
    val fallbacks = Seq(
      "Nested columns (structs, arrays, maps), vector columns" -> Seq(
        ArrowType.Struct.INSTANCE,
        ArrowType.List.INSTANCE,
        ArrowType.LargeList.INSTANCE,
        new ArrowType.Map(false),
        new ArrowType.FixedSizeList(4)),
      "Timestamps not in microseconds, dates in milliseconds" -> Seq(
        new ArrowType.Timestamp(TimeUnit.SECOND, "UTC"),
        new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC"),
        new ArrowType.Timestamp(TimeUnit.NANOSECOND, "UTC"),
        new ArrowType.Date(DateUnit.MILLISECOND)
      ),
      "Large strings or binaries, fixed-size binaries, unsigned integers" -> Seq(
        ArrowType.LargeUtf8.INSTANCE,
        ArrowType.LargeBinary.INSTANCE,
        new ArrowType.FixedSizeBinary(16),
        new ArrowType.Int(32, false)),
      "`TimestampNTZ` columns" -> Seq(new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)),
      "`void` (`NullType`) columns" -> Seq(ArrowType.Null.INSTANCE)
    )
    for ((row, arrowTypes) <- fallbacks; arrowType <- arrowTypes) {
      val refusal = LanceColumnarBatchDataWriter.unexportableColumn(schema(field("c", arrowType)))
      assert(refusal.isDefined, s"$row: $arrowType is not refused")
    }
    // Blob columns: v1 is committed as LargeBinary and v2 as a struct, each marked in its metadata.
    val blobs = Seq(
      ArrowType.LargeBinary.INSTANCE ->
        (BlobUtils.LANCE_ENCODING_BLOB_KEY -> BlobUtils.LANCE_ENCODING_BLOB_VALUE),
      ArrowType.Struct.INSTANCE ->
        (BlobUtils.ARROW_EXTENSION_NAME_KEY -> BlobUtils.ARROW_EXTENSION_BLOB_V2)
    )
    for ((arrowType, marker) <- blobs) {
      val blob = new Field("c", new FieldType(true, arrowType, null, Map(marker).asJava), null)
      val refusal = LanceColumnarBatchDataWriter.unexportableColumn(schema(blob))
      assert(
        refusal.exists(_.startsWith("Blob column c")),
        s"Blob columns: $arrowType gives $refusal")
    }
    // lance-spark commits TimestampType in microseconds with a time zone.
    val timestamps = schema(field("t", new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")))
    assert(LanceColumnarBatchDataWriter.unexportableColumn(timestamps).isEmpty)
  }

  test("different column count") {
    val expected = schema(field("id", int32), field("v", int32))
    assert(
      mismatch(expected, schema(field("id", int32)))
        .contains("the batch has 1 columns where Lance expects 2"))
  }
}
