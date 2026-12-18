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
package org.apache.spark.sql.execution

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.exception.{GlutenException, GlutenNativeException}
import org.apache.gluten.substrait.`type`.TypeBuilder
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.plan.PlanBuilder
import org.apache.gluten.substrait.rel.RelBuilder
import org.apache.gluten.vectorized.{ColumnarBatchInIterator, ColumnarBatchOutIterator, NativePlanEvaluator}

import org.apache.spark.{QueryContext, SparkArithmeticException, SparkConf, SparkNumberFormatException, SparkThrowable}
import org.apache.spark.sql.GlutenQueryTest
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ByteType, IntegerType}
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.task.TaskResources

import java.io.PrintWriter
import java.util.{Collections, Iterator => JIterator}
import java.util.concurrent.{CompletableFuture, CompletionException}

class GlutenJniExceptionSuite extends GlutenQueryTest with SharedSparkSession {
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.default.parallelism", "1")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "1024MB")
      .set("spark.ui.enabled", "false")
      // TaskResources.runUnsafe uses stage -1, which would match the default dump stage.
      .set(GlutenConfig.BENCHMARK_TASK_STAGEID.key, "0")
  }

  private def withNativeIterator(input: JIterator[ColumnarBatch], lateSplit: Boolean = false)(
      f: ColumnarBatchOutIterator => Unit): Unit = {
    assume(BackendsApiManager.getBackendName == "velox")
    withTempDir {
      spillDir =>
        TaskResources.runUnsafe {
          val context = new SubstraitContext
          val names = Collections.singletonList("value")
          val read = RelBuilder.makeReadRelForInputIterator(
            Collections.singletonList(TypeBuilder.makeI32(false)),
            names,
            context,
            context.nextOperatorId("exception-test"))
          val plan = PlanBuilder.makePlan(context, Collections.singletonList(read), names)
          val backend = BackendsApiManager.getBackendName
          val inputs = Array(new ColumnarBatchInIterator(backend, input))
          val out = NativePlanEvaluator
            .create(backend)
            .createKernelWithBatchIterator(
              plan.toProtobuf.toByteArray,
              Array.empty[Array[Byte]],
              if (lateSplit) Array.empty[ColumnarBatchInIterator] else inputs,
              0,
              spillDir.getCanonicalPath)
          try {
            if (lateSplit) {
              out.addIteratorSplits(inputs)
            }
            out.noMoreSplits()
            f(out)
          } finally {
            out.close()
          }
        }
    }
  }

  private def failingInput(
      original: Throwable,
      failInHasNext: Boolean): JIterator[ColumnarBatch] = {
    new JIterator[ColumnarBatch] {
      override def hasNext: Boolean = {
        if (failInHasNext) {
          throw original
        }
        true
      }

      override def next(): ColumnarBatch = throw original
    }
  }

  for (lateSplit <- Seq(false, true); failInHasNext <- Seq(true, false)) {
    test(s"JNI preserves the Spark throwable (lateSplit=$lateSplit, hasNext=$failInHasNext)") {
      val errors = Seq(
        new SparkArithmeticException(
          "CAST_OVERFLOW",
          Map(
            "value" -> "128",
            "sourceType" -> "\"INT\"",
            "targetType" -> "\"TINYINT\"",
            "ansiConfig" -> "\"spark.sql.ansi.enabled\""),
          Array.empty[QueryContext],
          ""
        ),
        new SparkNumberFormatException(
          "CAST_INVALID_INPUT",
          Map(
            "expression" -> "'invalid'",
            "sourceType" -> "\"STRING\"",
            "targetType" -> "\"INT\"",
            "ansiConfig" -> "\"spark.sql.ansi.enabled\""),
          Array.empty[QueryContext],
          ""
        )
      )
      errors.foreach {
        original =>
          val cause = new IllegalStateException("original cause")
          val suppressed = new IllegalArgumentException("original suppressed exception")
          original.initCause(cause)
          original.addSuppressed(suppressed)
          val stack = original.getStackTrace.toSeq
          val parameters = original.getMessageParameters
          val errorClass = original.getErrorClass
          val sqlState = original.getSqlState
          withNativeIterator(failingInput(original, failInHasNext), lateSplit) {
            out =>
              val actual = intercept[Exception] {
                out.hasNext0()
              }
              assert(actual eq original)
              assert(actual.getClass == original.getClass)
              assert(actual.getCause eq cause)
              assert(actual.getSuppressed.toSeq == Seq(suppressed))
              assert(actual.getStackTrace.toSeq == stack)
              actual match {
                case sparkError: SparkThrowable =>
                  assert(sparkError.getErrorClass == errorClass)
                  assert(sparkError.getMessageParameters == parameters)
                  assert(sparkError.getSqlState == sqlState)
                case _ => fail("Original SparkThrowable was lost")
              }
          }
      }
    }
  }

  test("nested native iterators retain the actual Java cause") {
    val original = new ArithmeticException("original arithmetic error")
    val translated = new GlutenException(original)
    Seq(original, translated).foreach {
      inputError =>
        withNativeIterator(failingInput(inputError, failInHasNext = true)) {
          inner =>
            withNativeIterator(inner) {
              outer =>
                val actual = intercept[GlutenException] {
                  outer.hasNext()
                }
                assert(actual.getCause eq original)
                if (inputError eq translated) {
                  assert(actual eq translated)
                }
            }
        }
    }
  }

  test("a Spark exception from a Java input is wrapped unless it was translated by Gluten") {
    val parameters = Map(
      "expression" -> "'invalid'",
      "sourceType" -> "\"STRING\"",
      "targetType" -> "\"INT\"",
      "ansiConfig" -> "\"spark.sql.ansi.enabled\"")
    val original =
      new SparkNumberFormatException(
        "CAST_INVALID_INPUT",
        parameters,
        Array.empty[QueryContext],
        "")
    withNativeIterator(failingInput(original, failInHasNext = true)) {
      out =>
        val actual = intercept[GlutenException] {
          out.hasNext()
        }
        assert(actual.getCause eq original)
    }

    val translated = new SparkArithmeticException(
      "DIVIDE_BY_ZERO",
      Map("config" -> "\"spark.sql.ansi.enabled\""),
      Array.empty[QueryContext],
      "")
    translated.initCause(new GlutenException("native division by zero"))
    withNativeIterator(failingInput(translated, failInHasNext = true)) {
      out =>
        val actual = intercept[SparkArithmeticException] {
          out.hasNext()
        }
        assert(actual eq translated)
    }
  }

  test("a cast exception delivered by a future survives a second native iterator") {
    val reason = "Cannot cast VARCHAR 'Not a valid type for specimen' to INTEGER. Invalid input"
    val original = new GlutenNativeException("cast", reason, reason)
    withNativeIterator(failingInput(original, failInHasNext = true)) {
      inner =>
        val cast = intercept[SparkNumberFormatException](inner.hasNext())
        assert(cast.getCause eq original)
        val result = new CompletableFuture[Boolean]()
        result.completeExceptionally(cast)
        val input = new JIterator[ColumnarBatch] {
          override def hasNext: Boolean = result.get()
          override def next(): ColumnarBatch = throw new NoSuchElementException
        }
        withNativeIterator(input) {
          outer => assert(intercept[SparkNumberFormatException](outer.hasNext()) eq cast)
        }
    }
  }

  test("the cast hook does not unwrap a future containing a Java-origin Spark error") {
    val callback = QueryExecutionErrors.castingCauseOverflowError(128, IntegerType, ByteType)
    val wrapper = new CompletionException(callback)
    withNativeIterator(failingInput(wrapper, failInHasNext = true)) {
      out => assert(intercept[GlutenException](out.hasNext()).getCause eq wrapper)
    }
  }

  test("the public iterator prefers an explicit Spark condition to a cast-like reason") {
    val reason = "Cannot cast INTEGER '128' to TINYINT. Overflow during arithmetic conversion: "
    val original = new GlutenNativeException("cast", reason, reason, "DIVIDE_BY_ZERO")
    withNativeIterator(failingInput(original, failInHasNext = true)) {
      out =>
        val error = intercept[SparkArithmeticException](out.hasNext())
        assert(error.getErrorClass == "DIVIDE_BY_ZERO")
        assert(error.getCause eq original)
    }
  }

  test("JNI restores Errors as well as Exceptions") {
    val original = new AssertionError("original error")
    withNativeIterator(failingInput(original, failInHasNext = false)) {
      out =>
        val actual = intercept[AssertionError] {
          out.next0()
        }
        assert(actual eq original)
    }
  }

  test("a failed stack trace describer does not replace the original throwable") {
    val original = new ArithmeticException("original exception") {
      override def printStackTrace(writer: PrintWriter): Unit = {
        throw new IllegalStateException("stack trace description failed")
      }
    }
    withNativeIterator(failingInput(original, failInHasNext = true)) {
      out =>
        val actual = intercept[ArithmeticException] {
          out.hasNext0()
        }
        assert(actual eq original)
    }
  }

  test("normal end of input is unchanged") {
    withNativeIterator(Collections.emptyList[ColumnarBatch]().iterator()) {
      out => assert(!out.hasNext())
    }
  }
}
