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
package org.apache.gluten.vectorized

import org.apache.gluten.exception.{GlutenException, GlutenNativeException}

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException
import org.apache.spark.sql.vectorized.ColumnarBatch

class ColumnarBatchOutIteratorExceptionSuite extends SparkFunSuite {
  private def iterator(error: RuntimeException): ColumnarBatchOutIterator = {
    new ColumnarBatchOutIterator(null, 0L) {
      override def hasNext0(): Boolean = throw error
      override def next0(): ColumnarBatch = throw error
    }
  }

  private val overflow =
    "Cannot cast INTEGER '2147483647' to TINYINT. Overflow during arithmetic conversion: "

  test("specific native cast translation precedes GlutenException pass-through") {
    Seq(true, false).foreach {
      hasNext =>
        val original = new GlutenNativeException("cast", overflow, "native trace")
        val it = iterator(original)
        val error = intercept[ArithmeticException] {
          if (hasNext) it.hasNext() else it.next()
        }
        assert(error.getClass.getName == "org.apache.spark.SparkArithmeticException")
        assert(error.getCause eq original)
        assert(error.getCause.getMessage == "native trace")
    }
  }

  test("cast-like text alone does not classify an error as a cast failure") {
    Seq(
      new GlutenException(overflow),
      new GlutenNativeException("", overflow, "native trace"),
      new GlutenNativeException("divide", overflow, "native trace")).foreach {
      original =>
        val error = intercept[GlutenException](iterator(original).hasNext())
        assert(error eq original)
    }
  }

  test("a Spark exception from a nested iterator is returned unchanged") {
    val original = new GlutenNativeException("cast", overflow, "native trace")
    val translated = intercept[ArithmeticException](iterator(original).next())
    Seq(true, false).foreach {
      hasNext =>
        val outer = iterator(translated)
        val error = intercept[ArithmeticException] {
          if (hasNext) outer.hasNext() else outer.next()
        }
        assert(error eq translated)
    }
  }

  test("untranslated native casts retain their original exception and diagnostic") {
    val diagnostic = "Not a valid type for x"
    val validForSpark = "Cannot cast VARCHAR '\u000042' to INTEGER. Invalid leading character: \"\""
    Seq("unknown", validForSpark).foreach {
      reason =>
        val original = new GlutenNativeException("cast", reason, diagnostic)
        val error = intercept[GlutenNativeException](iterator(original).next())
        assert(error eq original)
    }
  }

  test("string cast translation keeps the full native reason and cause") {
    // scalastyle:off nonascii
    val value = "bad'\"\\\n\r\t\u0000\u00e9\uD83D\uDE00"
    // scalastyle:on nonascii
    val reason = s"""Cannot cast VARCHAR '$value' to INTEGER. Invalid leading character: """""
    val original = new GlutenNativeException("cast", reason, "native trace")
    val error = intercept[NumberFormatException](iterator(original).next())
    assert(original.getReason == reason)
    assert(error.getCause eq original)
  }

  test("raw exceptions are still wrapped with their original cause") {
    val original = new IllegalArgumentException(overflow)
    val error = intercept[GlutenException] {
      iterator(original).next()
    }
    assert(error.getCause eq original)
  }

  test("schema conversion precedes GlutenException pass-through and preserves the cause") {
    for {
      message <- Seq("not allowed for requested type", "Not a valid type for")
      original <- Seq(new GlutenException(message), new GlutenNativeException("scan", "", message))
    } {
      val error = intercept[SchemaColumnConvertNotSupportedException](iterator(original).hasNext())
      assert(error.getCause eq original)
    }
  }
}
