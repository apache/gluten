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
 * schema, so the fragments match what LanceBatchWrite commits.
 *
 * Lance uses the stream and the batches on its own threads, so they live in [[lanceAllocator]],
 * which doesn't reserve task memory. A reservation there could make Spark spill the task's native
 * operators from a thread that isn't the task's. The exported batches are still the backend's
 * memory, so the backend counts them until Lance releases them. Only Arrow's own buffers aren't
 * counted: the validity bitmaps it adds for columns without nulls, and the copies
 * [[LanceNullSlots]] makes of columns with values under their nulls.
 */
private[write] class LanceFragmentWriter(
    spec: FragmentWriteSpec,
    commitSchema: Schema,
    taskAllocator: BufferAllocator,
    queueCapacity: Int,
    stopTimeoutMs: Long,
    pollIntervalMs: Long)
  extends Logging {
  import LanceFragmentWriter._

  /**
   * Holds the stream and the batches, so allocate the batches passed to write() from it. A child of
   * the task's allocator, so the task's leak check still covers it.
   */
  val lanceAllocator: BufferAllocator =
    taskAllocator.newChildAllocator("LanceWrite", AllocationListener.NOOP, 0, Long.MaxValue)
  private val queue = new ArrayBlockingQueue[Item](queueCapacity)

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
      // Wakes Lance if it is waiting for a batch, so it doesn't stop only at its next check.
      queue.offer(Stop)
      if (started) {
        Uninterruptibles.joinUninterruptibly(thread, stopTimeoutMs, TimeUnit.MILLISECONDS)
        if (thread.isAlive) {
          logError(
            s"Lance write thread still running $stopTimeoutMs ms after stop. Its batches " +
              "stay allocated, which can abort the executor when the task ends.")
        }
      }
    }
  }

  def close(): Unit = {
    stop()
    // If the thread outlived stop() it may still read the stream, so don't free the stream or its
    // allocator under it.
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
      // Anything left here is part of a batch still held when the wait gave up. close() would
      // throw on it, so leave it for the task's leak check.
      if (lanceAllocator.getAllocatedMemory == 0) {
        lanceAllocator.close()
      }
    }
  }

  /**
   * When a page write fails, Lance returns without waiting for the encode tasks it started, and
   * they can still hold our last batch. By now the queue is drained and the stream released (by
   * Lance, or above if Lance never took it), so anything left in lanceAllocator is a batch that is
   * still held.
   */
  private def awaitLanceRelease(): Unit = {
    def held = lanceAllocator.getAllocatedMemory
    // Elapsed time rather than a deadline, which a very large timeout would overflow.
    val startNs = System.nanoTime()
    val timeoutNs = TimeUnit.MILLISECONDS.toNanos(stopTimeoutMs)
    val pollNs = TimeUnit.MILLISECONDS.toNanos(pollIntervalMs)
    var waitedNs = 0L
    while (held > 0 && waitedNs < timeoutNs) {
      // A killed task is still interrupted here, as in stop(). Never sleeps past the timeout.
      Uninterruptibles.sleepUninterruptibly(
        math.min(pollNs, timeoutNs - waitedNs),
        TimeUnit.NANOSECONDS)
      waitedNs = System.nanoTime() - startNs
    }
    val left = held
    if (left > 0) {
      logError(
        s"$left bytes of this task's batches still held $stopTimeoutMs ms after the Lance " +
          "write failed. They stay allocated, which can abort the executor when the task ends.")
    }
  }

  private def start(): Unit = {
    stream = ArrowArrayStream.allocateNew(lanceAllocator)
    Data.exportArrayStream(lanceAllocator, new QueueReader, stream)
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
      while (!queue.offer(item, pollIntervalMs, TimeUnit.MILLISECONDS)) {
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
  private class QueueReader extends ArrowReader(lanceAllocator) {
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
        item = queue.poll(pollIntervalMs, TimeUnit.MILLISECONDS)
      }
      queueWaitNs.addAndGet(System.nanoTime() - waitStartNs)
      item match {
        case End =>
          streamEnded = true
          false
        case Stop =>
          throw new IOException("Lance write aborted")
        case batch: ExportedBatch =>
          batch.importInto(lanceAllocator, getVectorSchemaRoot)
          LanceNullSlots.zero(getVectorSchemaRoot, lanceAllocator)
          true
      }
    }

    override def bytesRead(): Long = 0

    override protected def closeReadSource(): Unit = drain()
  }
}

private[write] object LanceFragmentWriter {
  sealed trait Item {
    def close(): Unit = {}
  }

  /** An exported batch. close() releases it unless an import took it. */
  final class ExportedBatch(val array: ArrowArray) extends Item {

    /**
     * Imports through a view of the struct, because Arrow closes the struct it is given and close()
     * still needs ours. Once the import owns the batch it marks the struct released, so close()
     * only frees our struct. If it fails before that, close() releases the batch.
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

  /** Put on the queue by stop(). */
  case object Stop extends Item
}
