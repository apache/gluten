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
package org.apache.spark.sql.execution.python

import org.apache.gluten.backendsapi.arrow.ArrowBatchTypes.ArrowJavaBatchType
import org.apache.gluten.execution.{ValidatablePlan, ValidationResult}
import org.apache.gluten.extension.columnar.transition.{Convention, ConventionReq}
import org.apache.gluten.iterator.Iterators
import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators
import org.apache.gluten.vectorized.ArrowColumnVectors

import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, Expression, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{DataType, NullType, StringType, StructField, StructType, UserDefinedType}
import org.apache.spark.sql.utils.SparkArrowUtil
import org.apache.spark.sql.vectorized.{ArrowColumnVector, ColumnarBatch, ColumnVector}
import org.apache.spark.util.Utils

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.FieldVector
import org.apache.arrow.vector.complex.StructVector
import org.apache.arrow.vector.util.VectorAppender

import java.io.File
import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * Columnar counterpart of Spark's ArrowEvalPythonUDTFExec, for Arrow-optimized Python UDTFs
 * (`SQL_ARROW_TABLE_UDF`). The output is Gluten's Arrow Java batches, so Velox imports it through
 * the Arrow C data interface instead of converting rows.
 *
 * As in Spark, the Python worker returns one batch per input row (plus the batches of the
 * `terminate` call), and each batch is joined with its input row. Here, the results of many input
 * rows are coalesced into batches of up to `spark.gluten.sql.columnar.maxBatchSize` rows in
 * Gluten's Arrow memory, and larger results are split across batches. Each input row's
 * `requiredChildOutput` values are written once and repeated for each of its output rows.
 *
 * @param udtf
 *   the Python UDTF, typed as [[Expression]] since PythonUDTF only exists since Spark 3.5.
 * @param requiredChildOutput
 *   the required output of the child plan.
 * @param resultAttrs
 *   the output schema of the Python UDTF.
 * @param child
 *   the child plan.
 * @param evalType
 *   the Python eval type.
 */
case class ColumnarArrowEvalPythonUDTFExec(
    udtf: Expression,
    requiredChildOutput: Seq[Attribute],
    resultAttrs: Seq[Attribute],
    child: SparkPlan,
    evalType: Int)
  extends UnaryExecNode
  with PythonSQLMetrics
  with ValidatablePlan {

  override def output: Seq[Attribute] = requiredChildOutput ++ resultAttrs

  override def producedAttributes: AttributeSet = AttributeSet(resultAttrs)

  override def batchType(): Convention.BatchType = ArrowJavaBatchType

  override def rowType(): Convention.RowType = Convention.RowType.None

  override def requiredChildConvention(): Seq[ConventionReq] = Seq(ConventionReq.vanillaRow)

  override lazy val metrics: Map[String, SQLMetric] = pythonMetrics ++ Map(
    "numInputRows" -> SQLMetrics.createMetric(sparkContext, "number of input rows"),
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "numOutputBatches" -> SQLMetrics.createMetric(sparkContext, "number of output batches")
  )

  override protected def doValidateInternal(): ValidationResult = {
    // Read by key, as SQLConf.arrowUseLargeVarTypes doesn't exist in Spark 3.4. Its default is
    // false in all supported Spark versions.
    if (conf.getConfString(ColumnarArrowEvalPythonUDTFExec.LargeVarTypesKey, "false").toBoolean) {
      // Large var types are not verified yet for the whole path: the Python output, the child
      // columns written with Gluten's Arrow schema, and the import into Velox.
      return ValidationResult.failed(
        s"${ColumnarArrowEvalPythonUDTFExec.LargeVarTypesKey} is not supported")
    }
    if (output.exists(_.dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]]))) {
      return ValidationResult.failed("User-defined types are not supported")
    }
    // Arrow's NullVector doesn't support copyFromSafe, which repeats the child columns and splits
    // results across batches.
    if (output.exists(_.dataType.existsRecursively(_.isInstanceOf[NullType]))) {
      return ValidationResult.failed("Void (NullType) columns are not supported")
    }
    // The output batches are allocated with Gluten's Arrow schema, which doesn't support all
    // Spark types (for example, day-time intervals).
    if (
      !SparkArrowUtil.checkSchema(
        StructType(output.map(a => StructField(a.name, a.dataType, a.nullable))))
    ) {
      return ValidationResult.failed(
        s"Output types not supported by Gluten's Arrow conversion: " +
          output.map(_.dataType.catalogString).mkString(", "))
    }
    ValidationResult.succeeded
  }

  override protected def doExecute(): RDD[InternalRow] = {
    throw new UnsupportedOperationException(s"$nodeName does not support row-based execution")
  }

  override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
    val evaluator =
      ArrowEvalPythonUDTFShim.createEvaluator(this, udtf, evalType, child.output, pythonMetrics)
    val numInputRows = longMetric("numInputRows")
    val numOutputRows = longMetric("numOutputRows")
    val numOutputBatches = longMetric("numOutputBatches")
    val childOutput = child.output
    val requiredOutput = requiredChildOutput
    val pruneChild = child.outputSet != AttributeSet(requiredOutput)
    val parentSchema = StructType(requiredOutput.map {
      a => StructField(a.name, a.dataType, a.nullable)
    })
    val resultTypes = resultAttrs.map(_.dataType)
    val maxBatchRows = glutenConf.maxBatchSize

    child.execute().map(_.copy()).mapPartitions {
      iter =>
        val context = TaskContext.get()

        // The queue used to buffer input rows so we can drain it to
        // combine input with output from Python.
        val queue = HybridRowQueue(
          context.taskMemoryManager(),
          new File(Utils.getLocalDir(SparkEnv.get.conf)),
          childOutput.length)
        context.addTaskCompletionListener[Unit](_ => queue.close())

        // Number of input rows still in the queue. Batches arriving when it is zero are from the
        // `terminate` call. The input iterator may be consumed by a separate writer thread.
        val queuedRows = new AtomicLong(0L)
        val inputIter = iter.map {
          row =>
            queue.add(row.asInstanceOf[UnsafeRow])
            queuedRows.incrementAndGet()
            numInputRows += 1
            row
        }

        val pruneChildForResult: InternalRow => InternalRow =
          if (pruneChild) UnsafeProjection.create(requiredOutput, childOutput) else identity
        val results = evaluator.evaluate(inputIter, context)
        val builder =
          new UDTFOutputBuilder(parentSchema, ArrowBufferAllocators.contextInstance())

        class OutputIterator extends Iterator[ColumnarBatch] {
          // As in Spark, `terminate` results are joined with the last input row. Null until the
          // first input row is dequeued.
          private var left: InternalRow = _
          // Index of `left` in the batch being built, or -1 if it isn't written there yet.
          private var leftIndex = -1
          // The Python result being appended, joined with `left`, and its rows not appended yet.
          // It is owned by the runner and only valid until the next one is requested, so the next
          // one is only requested once all of its rows are appended.
          private var pending: StructVector = _
          private var pendingOffset = 0
          private var pendingRows = 0
          // A batch built by hasNext() and not returned by next() yet.
          private var unclaimed: ColumnarBatch = _

          override def hasNext: Boolean = {
            if (unclaimed == null) {
              unclaimed = fill()
            }
            unclaimed != null
          }

          override def next(): ColumnarBatch = {
            if (!hasNext) {
              throw new NoSuchElementException
            }
            val batch = unclaimed
            unclaimed = null
            numOutputBatches += 1
            numOutputRows += batch.numRows()
            batch
          }

          def close(): Unit = {
            if (unclaimed != null) {
              unclaimed.close()
              unclaimed = null
            }
            builder.close()
          }

          private def fill(): ColumnarBatch = {
            // A result with more rows than fit in this batch is split across batches.
            while (builder.numRows < maxBatchRows && (pendingRows > 0 || nextResult())) {
              if (leftIndex < 0) {
                leftIndex = builder.addParent(left)
              }
              val numRows = math.min(pendingRows, maxBatchRows - builder.numRows)
              builder.append(leftIndex, pending, pendingOffset, numRows)
              pendingOffset += numRows
              pendingRows -= numRows
              if (pendingRows == 0) {
                pending = null
              }
            }
            if (builder.numRows == 0) {
              null
            } else {
              // The next batch writes `left` again if more of its results follow.
              leftIndex = -1
              builder.build()
            }
          }

          /**
           * Makes the next non-empty Python result `pending`, and its input row `left`. Returns
           * false if there are no more results.
           */
          private def nextResult(): Boolean = {
            while (results.hasNext) {
              val raw = results.next()
              if (queuedRows.get() > 0) {
                left = pruneChildForResult(queue.remove()).copy()
                queuedRows.decrementAndGet()
                leftIndex = -1
              }
              val numRows = raw.numRows()
              if (numRows > 0) {
                // UDTF returns a StructType column in ColumnarBatch.
                val result = raw.column(0).asInstanceOf[ArrowColumnVector]
                val struct = result.getValueVector.asInstanceOf[StructVector]
                // Checked for every result, as Spark does, since the vectors of later results are
                // appended to ones created from the first.
                val actualTypes = (0 until struct.size()).map(i => result.getChild(i).dataType())
                if (!ColumnarArrowEvalPythonUDTFExec.sameTypes(resultTypes, actualTypes)) {
                  throw new IllegalStateException(
                    "Invalid schema from arrow-enabled Python UDTF: expected " +
                      s"${resultTypes.mkString(", ")}, got ${actualTypes.mkString(", ")}")
                }
                if (left == null) {
                  // Results of `terminate` for a partition without input rows have no input row to
                  // be joined with. Spark (3.5 to 4.2) fails on them too.
                  throw new IllegalStateException(
                    "Arrow-enabled Python UDTF returned `terminate` results for a partition " +
                      "without input rows")
                }
                pending = struct
                pendingOffset = 0
                pendingRows = numRows
                return true
              }
            }
            false
          }
        }

        val outputIter = new OutputIterator
        Iterators
          .wrap(outputIter)
          .recycleIterator(outputIter.close())
          .recyclePayload(_.close())
          .create()
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)
}

object ColumnarArrowEvalPythonUDTFExec {
  private val LargeVarTypesKey = "spark.sql.execution.arrow.useLargeVarTypes"

  /**
   * Whether the Python output types match the expected ones, ignoring string collations as Spark
   * 4.x does. Spark's own helpers for this differ between patch releases, so they aren't used.
   */
  private[python] def sameTypes(expected: Seq[DataType], actual: Seq[DataType]): Boolean = {
    expected.length == actual.length && expected.zip(actual).forall {
      case (_: StringType, _: StringType) => true
      case (e, a) => e == a
    }
  }
}

/**
 * Builds output batches from UDTF results and their parent (input) rows, in `allocator`. Each
 * parent row is written once, and its values are repeated for its output rows when the batch is
 * built.
 */
private class UDTFOutputBuilder(parentSchema: StructType, allocator: BufferAllocator) {
  private val parentRoot = ArrowColumnVectors.allocateRoot(parentSchema, allocator)
  private val parentWriter = ArrowWriter.create(parentRoot)
  private var numParents = 0
  // For each output row, the index of its parent row in parentRoot.
  private val parentIndices = new mutable.ArrayBuilder.ofInt
  // Created from the fields of the first result, so that the Python output can be appended as is.
  private var resultVectors: Array[FieldVector] = _
  private var closed = false

  var numRows = 0

  /** Writes a parent row and returns its index in the batch being built. */
  def addParent(row: InternalRow): Int = {
    parentWriter.write(row)
    numParents += 1
    numParents - 1
  }

  /**
   * Appends rows `offset` to `offset + numRows - 1` of `result`, all joined with the parent row
   * `parent`.
   */
  def append(parent: Int, result: StructVector, offset: Int, numRows: Int): Unit = {
    val sources = result.getChildrenFromFields.asScala
    if (resultVectors == null) {
      // Each vector is tracked as soon as it is created, so that close() releases it even if a
      // later one can't be allocated.
      resultVectors = new Array[FieldVector](sources.size)
      sources.indices.foreach {
        i =>
          resultVectors(i) = sources(i).getField.createVector(allocator)
          resultVectors(i).allocateNew()
      }
    }
    if (offset == 0 && numRows == result.getValueCount) {
      sources.zip(resultVectors).foreach {
        case (source, target) => source.accept(new VectorAppender(target), null)
      }
    } else {
      // Only part of the result fits in the batch.
      sources.zip(resultVectors).foreach {
        case (source, target) =>
          val start = target.getValueCount
          var i = 0
          while (i < numRows) {
            target.copyFromSafe(offset + i, start + i, source)
            i += 1
          }
          target.setValueCount(start + numRows)
      }
    }
    var i = 0
    while (i < numRows) {
      parentIndices += parent
      i += 1
    }
    this.numRows += numRows
  }

  /** Builds a batch of the rows appended so far, which owns its vectors, and resets the builder. */
  def build(): ColumnarBatch = {
    parentWriter.finish()
    val indices = parentIndices.result()
    // Not tracked by the builder, so they are released here if the batch can't be built.
    val parents = mutable.ArrayBuffer[FieldVector]()
    val batch =
      try {
        parentRoot.getFieldVectors.asScala.foreach(v => parents += repeat(v, indices))
        val vectors = (parents ++ resultVectors).asJava
        new ColumnarBatch(ArrowColumnVectors.wrap(vectors).toArray[ColumnVector], numRows)
      } catch {
        case t: Throwable =>
          parents.foreach(_.close())
          throw t
      }
    resultVectors = null
    parentWriter.reset()
    numParents = 0
    parentIndices.clear()
    numRows = 0
    batch
  }

  def close(): Unit = {
    if (!closed) {
      closed = true
      parentRoot.close()
      if (resultVectors != null) {
        // May be partly allocated.
        resultVectors.filter(_ != null).foreach(_.close())
        resultVectors = null
      }
    }
  }

  private def repeat(source: FieldVector, indices: Array[Int]): FieldVector = {
    val target = source.getField.createVector(allocator)
    try {
      target.setInitialCapacity(indices.length)
      target.allocateNew()
      var i = 0
      while (i < indices.length) {
        target.copyFromSafe(indices(i), i, source)
        i += 1
      }
      target.setValueCount(indices.length)
      target
    } catch {
      case t: Throwable =>
        target.close()
        throw t
    }
  }
}
