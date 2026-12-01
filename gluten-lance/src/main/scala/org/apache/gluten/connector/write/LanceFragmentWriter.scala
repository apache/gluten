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

import org.apache.spark.internal.Logging

import com.google.common.util.concurrent.Uninterruptibles
import org.apache.arrow.c.{ArrowArray, ArrowArrayStream, Data}
import org.apache.arrow.memory.{AllocationListener, BufferAllocator}
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.pojo.Schema
import org.lance.{Fragment, FragmentMetadata}
import org.lance.spark.write.FragmentWriteSpec

import java.io.IOException
import java.util.{List => JList}
import java.util.concurrent.{ArrayBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

/**
 * Writes a task's batches into uncommitted Lance fragments. Not tied to a backend.
 *
 * Spark pushes batches but Lance pulls them from an Arrow C stream, so Lance runs on a background
 * thread and reads from a small queue, like lance-spark's own writer. The stream uses the commit
 * schema, so the fragments match what LanceBatchWrite commits. Lance imports the batches on its own
 * threads, under the task's allocator, so they count as task memory while Lance holds them. Gluten
 * allows reserving task memory off the task thread.
 */
private[write] class LanceFragmentWriter(
    spec: FragmentWriteSpec,
    commitSchema: Schema,
    allocator: BufferAllocator)
  extends Logging {
  import LanceFragmentWriter._

  private val imports = importAllocator(allocator)
  private val queue = new ArrayBlockingQueue[Item](QueueCapacity)

  private var stream: ArrowArrayStream = _
  private var thread: Thread = _
  @volatile private var fragments: JList[FragmentMetadata] = _
  @volatile private var failure: Throwable = _
  @volatile private var wallNs = 0L
  // Time Lance spent waiting on the queue rather than writing.
  private val queueWaitNs = new AtomicLong()
  @volatile private var streamEnded = false
  // Makes the stream fail, which stops Lance.
  @volatile private var stopRequested = false

  def started: Boolean = thread != null

  /** Write time, not counting the time spent waiting for batches. */
  def writeWallNs: Long = wallNs

  /** Starts the writer on the first batch; after that, fails fast if Lance has died. */
  def ensureRunning(): Unit = if (started) checkWriter() else start()

  def write(batch: ExportedBatch): Unit = enqueue(batch)

  /** Ends the stream, waits for Lance and returns the fragments it wrote. */
  def finish(): JList[FragmentMetadata] = {
    enqueue(End)
    thread.join()
    throwIfFailed()
    if (!streamEnded) {
      throw new IllegalStateException("Lance stopped reading before the end of the stream")
    }
    fragments
  }

  /**
   * Fails the stream so Lance stops and deletes its files, then waits for the thread. abort() and
   * close() both call this, and only the first call does anything. A killed task is still
   * interrupted here, and a plain join() would return at once and let the task free memory the
   * thread still uses. So the wait ignores interrupts, and Guava sets the flag again after.
   */
  def stop(): Unit = {
    if (!stopRequested) {
      stopRequested = true
      drain()
      if (started) {
        Uninterruptibles.joinUninterruptibly(thread, StopTimeoutMs, TimeUnit.MILLISECONDS)
        if (thread.isAlive) {
          logError(
            s"Lance write thread still running ${StopTimeoutMs / 1000}s after stop. Its batches " +
              "stay allocated, which can abort the executor when the task ends.")
        }
      }
    }
  }

  def close(): Unit = {
    stop()
    // If the thread outlived stop() it may still read the stream, so don't free the stream or the
    // import allocator under it.
    if (!started || !thread.isAlive) {
      if (stream != null) {
        // Only does something if Lance never took the stream.
        stream.release()
        stream.close()
        stream = null
      }
      if (failure != null) {
        awaitLanceRelease()
      }
      // Anything left here is a refused buffer Arrow leaked, or part of a batch still held when the
      // wait gave up. close() would throw on it, so leave it for the task's leak check.
      if (imports.getAllocatedMemory == 0) {
        imports.close()
      }
    }
  }

  /**
   * When a page write fails, Lance returns without waiting for the encode tasks it started, and
   * they can still hold our last batch. allocator is this writer's own. Imported buffers move to
   * it, and imports keeps only each import's struct copy and what refused imports leaked, so
   * anything else in allocator is a batch that is still held.
   */
  private def awaitLanceRelease(): Unit = {
    // Reads allocator first. imports can only shrink by now, so this never ends too early.
    def held = allocator.getAllocatedMemory - imports.getAllocatedMemory
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(StopTimeoutMs)
    while (held > 0 && System.nanoTime() < deadline) {
      // A killed task is still interrupted here, as in stop().
      Uninterruptibles.sleepUninterruptibly(PollIntervalMs, TimeUnit.MILLISECONDS)
    }
    val left = held
    if (left > 0) {
      logError(
        s"$left bytes of this task's batches still held ${StopTimeoutMs / 1000}s after the Lance " +
          "write failed. They stay allocated, which can abort the executor when the task ends.")
    }
  }

  private def start(): Unit = {
    stream = ArrowArrayStream.allocateNew(allocator)
    Data.exportArrayStream(allocator, new QueueReader, stream)
    thread = new Thread(() => runWriter(), "gluten-lance-write")
    thread.setDaemon(true)
    thread.start()
  }

  private def runWriter(): Unit = {
    val startNs = System.nanoTime()
    try {
      fragments = writeFragments(stream)
    } catch {
      case t: Throwable => failure = t
    } finally {
      wallNs = System.nanoTime() - startNs - queueWaitNs.get()
    }
  }

  /** Lance's write call. Tests override it. */
  protected def writeFragments(stream: ArrowArrayStream): JList[FragmentMetadata] =
    Fragment
      .write()
      .datasetUri(spec.getDatasetUri)
      .data(stream)
      .writeParams(spec.toWriteParams())
      .execute()

  /** Fails fast if Lance has died, instead of blocking on a full queue. */
  private def enqueue(item: Item): Unit = {
    try {
      while (!queue.offer(item, PollIntervalMs, TimeUnit.MILLISECONDS)) {
        checkWriter()
      }
    } catch {
      case t: Throwable =>
        item.close()
        throw t
    }
  }

  private def drain(): Unit = {
    var item = queue.poll()
    while (item != null) {
      item.close()
      item = queue.poll()
    }
  }

  private def throwIfFailed(): Unit = {
    if (failure != null) {
      throw new IOException("Lance native write failed", failure)
    }
  }

  private def checkWriter(): Unit = {
    // Read isAlive first. If the thread has exited, failure is already set, so we throw Lance's
    // error and not the generic one below.
    val exited = !thread.isAlive
    throwIfFailed()
    if (exited) {
      throw new IllegalStateException("Lance write thread exited before the stream ended")
    }
  }

  /** Feeds the queued batches to Lance. */
  private class QueueReader extends ArrowReader(allocator) {
    override protected def readSchema(): Schema = commitSchema

    override def loadNextBatch(): Boolean = {
      if (streamEnded) {
        return false
      }
      prepareLoadNextBatch()
      val waitStartNs = System.nanoTime()
      var item: Item = null
      while (item == null) {
        // Checked between polls so a stop gets through even if the queue stays empty.
        if (stopRequested) {
          throw new IOException("Lance write aborted")
        }
        item = queue.poll(PollIntervalMs, TimeUnit.MILLISECONDS)
      }
      queueWaitNs.addAndGet(System.nanoTime() - waitStartNs)
      item match {
        case End =>
          streamEnded = true
          false
        case batch: ExportedBatch =>
          batch.importInto(imports, getVectorSchemaRoot)
          true
      }
    }

    override def bytesRead(): Long = 0

    override protected def closeReadSource(): Unit = drain()
  }
}

private[write] object LanceFragmentWriter {
  // Lets Lance encode while the task exports the next batch. Queued batches are still native
  // memory and count against the task.
  private val QueueCapacity = 4
  private val PollIntervalMs = 100L
  // lance-spark's writer waits this long in abort() too.
  private val StopTimeoutMs = TimeUnit.MINUTES.toMillis(5)

  /**
   * Child allocator for imported batches. It reserves in onAllocation, not onPreAllocation. When
   * onPreAllocation refuses a foreign buffer, Arrow (up to 19) never releases it, so the batch's
   * memory stays reserved after the task (apache/arrow-java#1240). Reserve and release both go to
   * the parent's listener, because Arrow releases a buffer through whichever allocator owns it last
   * and tells no listener when it moves.
   */
  def importAllocator(parent: BufferAllocator): BufferAllocator = {
    val reservations = parent.getListener
    parent.newChildAllocator(
      "LanceImports",
      new AllocationListener {
        override def onAllocation(size: Long): Unit = reservations.onPreAllocation(size)
        override def onRelease(size: Long): Unit = reservations.onRelease(size)
      },
      0,
      Long.MaxValue
    )
  }

  sealed trait Item {
    def close(): Unit = {}
  }

  /** An exported batch. close() releases it unless an import took it. */
  final class ExportedBatch(val array: ArrowArray) extends Item {

    /**
     * Imports through a view of the struct, because Arrow 15 and 18 close the struct they are given
     * and close() still needs ours. Once the import owns the batch it marks the struct released and
     * close() does nothing. If it fails before that, close() releases the batch.
     */
    def importInto(allocator: BufferAllocator, root: VectorSchemaRoot): Unit =
      try {
        Data.importIntoVectorSchemaRoot(
          allocator,
          ArrowArray.wrap(array.memoryAddress()),
          root,
          null)
      } finally {
        close()
      }

    override def close(): Unit = {
      array.release()
      array.close()
    }
  }

  case object End extends Item
}
