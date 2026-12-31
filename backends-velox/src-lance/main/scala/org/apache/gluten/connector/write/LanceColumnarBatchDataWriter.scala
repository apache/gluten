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

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.columnarbatch.{ColumnarBatches, ColumnarBatchJniWrapper}
import org.apache.gluten.connector.write.LanceFragmentWriter.ExportedBatch
import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators
import org.apache.gluten.utils.ArrowAbiUtil

import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.write.{DataWriter, WriterCommitMessage}
import org.apache.spark.sql.execution.metric.CustomMetrics
import org.apache.spark.sql.vectorized.ColumnarBatch

import org.apache.arrow.c.{ArrowArray, ArrowSchema}
import org.apache.arrow.vector.types.{DateUnit, FloatingPointPrecision, TimeUnit}
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, Schema}
import org.lance.FragmentMetadata
import org.lance.spark.utils.BlobUtils
import org.lance.spark.write.{FragmentWriteSpec, LanceBatchWrite}
import org.lance.spark.write.metric.LanceWriteMetrics

import java.util.Collections

import scala.collection.JavaConverters._

/**
 * Writes one task's Velox batches to Lance. Each batch is exported to Arrow, checked against the
 * commit schema (a mismatch fails the task rather than corrupting the table) and handed to a
 * [[LanceFragmentWriter]].
 */
class LanceColumnarBatchDataWriter(
    spec: FragmentWriteSpec,
    commitSchema: Schema,
    queueCapacity: Int,
    stopTimeoutMs: Long,
    pollIntervalMs: Long)
  extends DataWriter[ColumnarBatch] {
  import LanceColumnarBatchDataWriter._

  private val fragmentWriter = new LanceFragmentWriter(
    spec,
    commitSchema,
    ArrowBufferAllocators.contextInstance(classOf[LanceColumnarBatchDataWriter].getSimpleName),
    queueCapacity,
    stopTimeoutMs,
    pollIntervalMs
  )
  // Lance frees the exported batches on its own threads, so their Arrow structs come from the
  // fragment writer's allocator, which doesn't reserve task memory.
  private def allocator = fragmentWriter.lanceAllocator

  private var recordsWritten = 0L
  private var bytesWritten = 0L
  private var filesWritten = 0L

  // The first two are lance-spark's writer metrics, which Spark also adds to the task's output
  // metrics. The rest feed the write node. File sizes are only known in commit().
  private val taskMetrics: Array[CustomTaskMetric] = Array(
    taskMetric(LanceWriteMetrics.RECORDS_WRITTEN, recordsWritten),
    taskMetric(LanceWriteMetrics.BYTES_WRITTEN, bytesWritten),
    taskMetric("numWrittenBytes", bytesWritten),
    taskMetric("numWrittenFiles", filesWritten),
    taskMetric("writeWallNs", fragmentWriter.writeWallNs)
  )

  override def write(batch: ColumnarBatch): Unit = {
    val numRows = batch.numRows()
    if (numRows > 0) {
      // Check before exporting: once Lance has failed it won't read any more batches.
      fragmentWriter.ensureRunning()
      fragmentWriter.write(exportBatch(batch))
      recordsWritten += numRows
    }
  }

  override def commit(): WriterCommitMessage = {
    // The writer starts on the first row, so a task with no rows has no fragments.
    val fragments =
      if (fragmentWriter.started) fragmentWriter.finish()
      else Collections.emptyList[FragmentMetadata]()
    fragments.asScala.flatMap(_.getFiles.asScala).foreach {
      file =>
        filesWritten += 1
        Option(file.getFileSizeBytes).foreach(size => bytesWritten += size)
    }
    LanceBatchWrite.taskCommit(fragments)
  }

  override def currentMetricsValues(): Array[CustomTaskMetric] = taskMetrics

  override def abort(): Unit = {
    // Failing the stream makes Lance delete this task's files.
    fragmentWriter.stop()
    // Spark adds a failed attempt's output metrics to the stage, so reset them or a retry counts
    // these rows twice.
    recordsWritten = 0
    bytesWritten = 0
    CustomMetrics.updateMetrics(taskMetrics.toSeq, Map.empty)
  }

  override def close(): Unit = fragmentWriter.close()

  private def exportBatch(batch: ColumnarBatch): ExportedBatch = {
    val handle = ColumnarBatches.getNativeHandle(BackendsApiManager.getBackendName, batch)
    val exported = new ExportedBatch(ArrowArray.allocateNew(allocator))
    // The exported batch holds Velox memory, so release it on every path.
    try {
      val cSchema = ArrowSchema.allocateNew(allocator)
      try {
        // Plain Utf8/Binary; commit schemas with large types aren't offloaded.
        ColumnarBatchJniWrapper.exportToArrow(
          handle,
          cSchema.memoryAddress(),
          exported.array.memoryAddress(),
          false)
        // importToSchema releases the struct, even on failure.
        layoutMismatch(commitSchema, ArrowAbiUtil.importToSchema(allocator, cSchema)).foreach {
          mismatch =>
            throw new IllegalStateException(
              s"Velox exported a batch that does not fit the Lance commit schema: $mismatch")
        }
      } finally {
        cSchema.close()
      }
      exported
    } catch {
      case t: Throwable =>
        exported.close()
        throw t
    }
  }
}

object LanceColumnarBatchDataWriter {

  /**
   * First column Velox can't export in the commit schema's layout. Checked at planning time; each
   * batch is checked again by [[layoutMismatch]].
   */
  def unexportableColumn(commitSchema: Schema): Option[String] =
    commitSchema.getFields.asScala.flatMap(unexportable).headOption

  private def unexportable(field: Field): Option[String] = {
    val name = field.getName
    field.getType match {
      case _ if isBlob(field) => Some(s"Blob column $name is not written natively yet")
      case i: ArrowType.Int if i.getIsSigned => None
      case f: ArrowType.FloatingPoint if f.getPrecision != FloatingPointPrecision.HALF => None
      case _: ArrowType.Bool | _: ArrowType.Utf8 | _: ArrowType.Binary => None
      case d: ArrowType.Decimal if d.getBitWidth == 128 => None
      case d: ArrowType.Date if d.getUnit == DateUnit.DAY => None
      // lance-spark commits TimestampNTZType without a time zone. Gluten already keeps NTZ writes on
      // Spark, and no native NTZ write is tested, so refuse them here too.
      case t: ArrowType.Timestamp if t.getTimezone == null =>
        Some(s"TimestampNTZ column $name is not written natively yet")
      case t: ArrowType.Timestamp if t.getUnit == TimeUnit.MICROSECOND => None
      case _: ArrowType.List | _: ArrowType.LargeList | _: ArrowType.FixedSizeList |
          _: ArrowType.Struct | _: ArrowType.Map =>
        Some(s"Nested column $name is not written natively yet")
      case other =>
        Some(s"Column $name has Arrow type $other, which Velox cannot export for Lance")
    }
  }

  // Blob v1 columns are LargeBinary and blob v2 columns are structs, each marked in its metadata.
  private def isBlob(field: Field): Boolean =
    BlobUtils.isBlobArrowField(field) || Option(field.getMetadata).exists(
      m => BlobUtils.ARROW_EXTENSION_BLOB_V2 == m.get(BlobUtils.ARROW_EXTENSION_NAME_KEY))

  /**
   * First difference between the commit schema and an exported batch. Batches are imported by
   * position, so only the column count and types matter.
   */
  private[write] def layoutMismatch(expected: Schema, exported: Schema): Option[String] = {
    val expectedFields = expected.getFields.asScala
    val exportedFields = exported.getFields.asScala
    if (expectedFields.size != exportedFields.size) {
      Some(
        s"the batch has ${exportedFields.size} columns where Lance expects ${expectedFields.size}")
    } else {
      expectedFields.zip(exportedFields).collectFirst {
        case (e, a) if !sameLayout(e.getType, a.getType) =>
          s"column ${e.getName} has Arrow type ${a.getType} where Lance expects ${e.getType}"
      }
    }
  }

  private def sameLayout(expected: ArrowType, exported: ArrowType): Boolean =
    (expected, exported) match {
      // Velox drops the time zone, which doesn't change the layout.
      case (e: ArrowType.Timestamp, a: ArrowType.Timestamp) => e.getUnit == a.getUnit
      case _ => expected == exported
    }

  private def taskMetric(metricName: String, read: => Long): CustomTaskMetric =
    new CustomTaskMetric {
      override def name(): String = metricName
      override def value(): Long = read
    }
}
