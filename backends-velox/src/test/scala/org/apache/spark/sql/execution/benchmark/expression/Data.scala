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
package org.apache.spark.sql.execution.benchmark.expression

import org.apache.gluten.columnarbatch.ColumnarBatches
import org.apache.gluten.execution.RowToVeloxColumnarExec

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{UnsafeProjection, UnsafeRow, XXH64}
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.apache.spark.task.TaskResources
import org.apache.spark.unsafe.types.UTF8String

import com.sun.management.HotSpotDiagnosticMXBean

import java.lang.management.ManagementFactory
import java.util.Locale

import scala.collection.mutable

/**
 * Deterministic input generators.
 *
 * Every value depends only on the seed, the binding's position and the row ID, so the JVM rows and
 * native batches describe the same logical input, and a case can be reproduced from its options.
 * Numeric values are bounded so that ANSI arithmetic in the catalog cases cannot overflow.
 */
private[expression] object Data {
  import Catalog._

  private[expression] val MaxRetainedBatches = 4096

  final case class Context(rows: Int, seed: Long) {
    require(rows >= 0, "Row count must not be negative")
  }

  final case class Plan(
      schema: StructType,
      row: (Context, Long) => InternalRow,
      unsafeRowBytes: Long)

  /** Native batches are released by the enclosing task-resource scope. */
  final case class Inputs(rows: Array[UnsafeRow], batches: Seq[ColumnarBatch])

  private val EpochDay2020 = 18262L
  private val MaxStringLength = 4096
  private lazy val objectAlignment = Option(
    ManagementFactory.getPlatformMXBean(classOf[HotSpotDiagnosticMXBean]))
    .map(_.getVMOption("ObjectAlignmentInBytes").getValue.toLong)
    .getOrElse(8L)

  private val arguments: Map[String, Set[String]] = Map(
    "long" -> Set("nullPercent"),
    "int" -> Set("nullPercent"),
    "double" -> Set("nullPercent"),
    "date" -> Set("nullPercent"),
    "string" -> Set("length", "trailingSpaces", "nullPercent")
  )

  private def argument(binding: Binding, name: String): Option[Argument] =
    binding.arguments.collectFirst { case (`name`, value) => value }

  private def integer(binding: Binding, name: String, default: Int): Int =
    argument(binding, name) match {
      case None => default
      case Some(LongArgument(value)) if value.isValidInt => value.toInt
      case Some(other) =>
        throw new IllegalArgumentException(s"${binding.generator}.$name must be an int: $other")
    }

  def validate(bindings: Seq[Binding]): Unit = {
    val names = mutable.HashSet.empty[String]
    bindings.foreach {
      binding =>
        require(binding.name.matches("[A-Za-z_][A-Za-z0-9_]*"), s"Invalid name: ${binding.name}")
        require(
          names.add(binding.name.toLowerCase(Locale.ROOT)),
          s"Duplicate binding: ${binding.name}")
        val allowed = arguments.getOrElse(
          binding.generator,
          throw new IllegalArgumentException(s"Unknown generator: ${binding.generator}"))
        val seen = mutable.HashSet.empty[String]
        binding.arguments.foreach {
          case (name, _) =>
            require(seen.add(name), s"Duplicate argument: ${binding.generator}.$name")
            require(allowed.contains(name), s"Unknown argument: ${binding.generator}.$name")
        }
        val nulls = integer(binding, "nullPercent", 0)
        require(nulls >= 0 && nulls <= 100, "nullPercent must be between 0 and 100")
        if (binding.generator == "string") {
          val length = integer(binding, "length", 16)
          val spaces = integer(binding, "trailingSpaces", 0)
          require(length > 0 && length <= MaxStringLength, s"length must be 1..$MaxStringLength")
          require(spaces >= 0 && spaces <= length, "trailingSpaces must be between 0 and length")
        }
    }
  }

  def compile(bindings: Seq[Binding]): Plan = {
    validate(bindings)
    val columns = bindings.zipWithIndex.map {
      case (binding, column) =>
        val nulls = integer(binding, "nullPercent", 0)
        val (dataType, value): (DataType, Long => Any) = binding.generator match {
          case "long" => (LongType, (key: Long) => key % 1000000000L)
          case "int" => (IntegerType, (key: Long) => (key % 1000000L).toInt)
          case "double" => (DoubleType, (key: Long) => (key % 100000000L) / 100.0d)
          case "date" =>
            (DateType, (key: Long) => (EpochDay2020 + Math.floorMod(key, 3653L)).toInt)
          case "string" =>
            val length = integer(binding, "length", 16)
            val spaces = integer(binding, "trailingSpaces", 0)
            (
              StringType,
              (key: Long) => UTF8String.fromString(text(key, length - spaces) + " " * spaces))
          case other => throw new IllegalArgumentException(s"Unknown generator: $other")
        }
        val variableBytes = binding.generator match {
          case "string" =>
            val length = integer(binding, "length", 16).toLong
            ((length + 7L) / 8L) * 8L
          case _ => 0L
        }
        (
          StructField(binding.name, dataType, nullable = nulls > 0),
          column,
          nulls,
          value,
          variableBytes)
    }
    Plan(
      StructType(columns.map(_._1)),
      (context, rowId) => {
        require(rowId >= 0 && rowId < context.rows, s"Row $rowId is outside the input")
        InternalRow.fromSeq(columns.map {
          case (_, column, nulls, value, _) =>
            val key = XXH64.hashLong(rowId, context.seed + column)
            // Null selection uses an independent hash so nulls do not correlate with values.
            val isNull = nulls == 100 ||
              (nulls > 0 && Math.floorMod(XXH64.hashLong(key, context.seed ^ 0x5bd1e995L), 100L) <
                nulls)
            if (isNull) null else value(key)
        })
      },
      UnsafeRow.calculateBitSetWidthInBytes(columns.size).toLong + 8L * columns.size +
        columns.map(_._5).sum
    )
  }

  private def text(key: Long, length: Int): String = {
    val hex = java.lang.Long.toHexString(key)
    val builder = new StringBuilder(length)
    while (builder.length < length) builder.append(hex)
    builder.substring(0, length)
  }

  /**
   * Rejects inputs that would not fit before allocating them.
   *
   * JVM admission covers retained rows. Native admission covers retained batches and one active
   * row-to-columnar conversion buffer.
   */
  def admit(
      plan: Plan,
      context: Context,
      nativeMemoryBudgetBytes: Option[Long] = None,
      conversionBatchSize: Option[Int] = None): Unit = {
    conversionBatchSize.foreach {
      batchSize =>
        val batches = retainedBatchCount(context.rows, batchSize)
        require(
          batches <= MaxRetainedBatches,
          s"Benchmark input requires $batches retained batches, above the " +
            s"$MaxRetainedBatches batch limit; increase --batch-size or lower --rows"
        )
    }
    val heapRequired = estimatedRetainedRowBytes(plan, context.rows)
    val heapBudget = Runtime.getRuntime.maxMemory() / 2
    require(
      heapRequired <= heapBudget,
      s"Retained JVM inputs need about ${heapRequired >> 20} MiB, above the " +
        s"${heapBudget >> 20} MiB admission limit; lower --rows or raise the memory budget"
    )
    nativeMemoryBudgetBytes.foreach {
      budget =>
        require(budget > 0, "Native memory budget must be positive")
        val conversionRows =
          if (plan.schema.isEmpty) {
            0
          } else {
            conversionBatchSize.map {
              size =>
                require(size > 0, "Conversion batch size must be positive")
                math.min(context.rows, size)
            }.getOrElse(0)
          }
        // Keep the conservative retained-row allowance for native vectors, but the
        // conversion buffer holds only serialized row bytes.
        val nativeRequired = heapRequired + BigInt(plan.unsafeRowBytes) * conversionRows
        val nativeAvailable = budget / 2
        require(
          nativeRequired <= nativeAvailable,
          s"Native inputs and conversion buffer need about ${nativeRequired >> 20} MiB, " +
            s"above the ${nativeAvailable >> 20} MiB admission limit; " +
            "lower --rows or --batch-size, or raise the memory budget"
        )
    }
  }

  private[expression] def estimatedRetainedRowBytes(plan: Plan, rows: Int): BigInt = {
    def aligned(bytes: BigInt): BigInt =
      ((bytes + objectAlignment - 1) / objectAlignment) * objectAlignment

    // Budget uncompressed HotSpot object headers and references even on compressed heaps.
    val unsafeRowObject = aligned(BigInt(48))
    val arrayHeader = BigInt(24)
    val rowArray = aligned(arrayHeader + 8L * rows)
    val rowData = aligned(arrayHeader + plan.unsafeRowBytes)
    rowArray + (unsafeRowObject + rowData) * rows
  }

  private[expression] def boundedBatchSize(rows: Int, requestedBatchSize: Int): Int = {
    require(rows >= 0, "Row count must not be negative")
    require(requestedBatchSize > 0, "Batch size must be positive")
    math.min(rows, requestedBatchSize)
  }

  private[expression] def retainedBatchCount(rows: Int, batchSize: Int): Int = {
    require(rows >= 0, "Row count must not be negative")
    require(batchSize > 0, "Batch size must be positive")
    if (rows == 0) 0 else ((rows.toLong + batchSize - 1) / batchSize).toInt
  }

  private[expression] def estimatedConversionBufferBytes(
      plan: Plan,
      rows: Int,
      requestedBatchSize: Int): Long = {
    val bytes = BigInt(plan.unsafeRowBytes) * boundedBatchSize(rows, requestedBatchSize)
    require(bytes.isValidLong, "Estimated conversion buffer exceeds the supported size")
    bytes.toLong
  }

  def materializeRows(plan: Plan, context: Context): Array[UnsafeRow] = {
    admit(plan, context)
    val encoder = UnsafeProjection.create(plan.schema)
    encoder.initialize(0)
    Array.tabulate(context.rows)(rowId => encoder(plan.row(context, rowId.toLong)).copy())
  }

  /** Must be called inside a task-resource scope, which releases the native batches. */
  def materialize(
      plan: Plan,
      context: Context,
      batchSize: Int,
      nativeMemoryBudgetBytes: Long = Runtime.getRuntime.maxMemory()): Inputs = {
    require(batchSize > 0, "Batch size must be positive")
    require(TaskResources.inSparkTask(), "Native inputs require a task-resource scope")
    require(nativeMemoryBudgetBytes > 0, "Native memory budget must be positive")
    admit(plan, context, Some(nativeMemoryBudgetBytes), Some(batchSize))
    val rows = materializeRows(plan, context)
    val batches = if (rows.isEmpty) {
      Vector.empty
    } else {
      val conversionBatchSize = boundedBatchSize(rows.length, batchSize)
      if (plan.schema.isEmpty) {
        (0 until rows.length by conversionBatchSize).map {
          start =>
            new ColumnarBatch(
              Array.empty[ColumnVector],
              math.min(conversionBatchSize, rows.length - start))
        }.toVector
      } else {
        val conversionBufferBytes =
          estimatedConversionBufferBytes(plan, rows.length, conversionBatchSize)
        RowToVeloxColumnarExec
          .toColumnarBatchIterator(
            rows.iterator,
            plan.schema,
            conversionBatchSize,
            conversionBufferBytes)
          .zipWithIndex
          .map {
            case (batch, index) =>
              // The conversion iterator releases its previous batch when advanced.
              ColumnarBatches.retain(batch)
              TaskResources.addRecycler(s"ExpressionBenchmark input $index", 100)(batch.close())
              batch
          }
          .toVector
      }
    }
    Inputs(rows, batches)
  }
}
