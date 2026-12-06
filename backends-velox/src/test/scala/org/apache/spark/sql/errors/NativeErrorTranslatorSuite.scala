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
package org.apache.spark.sql.errors

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.exception.GlutenException
import org.apache.gluten.vectorized.ColumnarBatchOutIterator

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.execution.datasources.SchemaColumnConvertNotSupportedException
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.SparkVersionUtil

import org.scalatest.funsuite.AnyFunSuite

import java.io.IOException

class NativeErrorTranslatorSuite extends AnyFunSuite {

  private lazy val iteratorApi = BackendsApiManager.getIteratorApiInstance

  test("translates a type conversion error") {
    Seq("not allowed for requested type", "Not a valid type for INTEGER").foreach {
      reason =>
        val native = new GlutenException(s"Reason: $reason")
        val translated = iteratorApi.translateNativeError(native)
        assert(translated.isInstanceOf[SchemaColumnConvertNotSupportedException], reason)
        assert(translated.getCause eq native)
    }
  }

  test("translates a char/varchar length error") {
    val native = new GlutenException("Reason: Exceeds allowed length limitation: 3")
    val translated = iteratorApi.translateNativeError(native)
    if (SparkVersionUtil.gteSpark35) {
      assert(translated.isInstanceOf[SparkRuntimeException])
      assert(translated.getMessage.startsWith("[EXCEED_LIMIT_LENGTH]"), translated.getMessage)
    } else {
      assert(translated.getMessage == "Exceeds char/varchar type length limitation: 3")
    }
    assert(translated.getCause eq native)
  }

  test("translates a duplicate map key error") {
    Seq("Duplicate map key was found: 1", "Duplicate map key 1 was found.").foreach {
      reason =>
        val native = new GlutenException(s"Exception: VeloxUserError\nReason: $reason\n")
        val translated = iteratorApi.translateNativeError(native)
        assert(translated.isInstanceOf[SparkRuntimeException], reason)
        val sparkError = translated.asInstanceOf[SparkRuntimeException]
        assert(sparkError.getMessage.startsWith("[DUPLICATED_MAP_KEY]"), sparkError.getMessage)
        assert(sparkError.getMessageParameters.get("key") == "1", reason)
        assert(translated.getCause eq native)
    }
  }

  test("translates a getbit position error on Spark 3.x only") {
    Seq(
      "(-1 vs. 0) The value of 'pos' argument must be greater than or equal to zero." ->
        "Invalid bit position: -1 is less than zero",
      "(64 vs. 63) The value of 'pos' argument must not exceed the number of bits in 'x' - 1." ->
        "Invalid bit position: 64 exceeds the bit upper limit"
    ).foreach {
      case (reason, expected) =>
        val native = new GlutenException(s"Reason: $reason")
        val translated = iteratorApi.translateNativeError(native)
        if (SparkVersionUtil.gteSpark40) {
          assert(translated == null, reason)
        } else {
          assert(translated.isInstanceOf[IllegalArgumentException], reason)
          assert(translated.getMessage == expected)
          assert(translated.getCause eq native)
        }
    }
  }

  test("translates an assert_not_null error on Spark 4.x only") {
    val reason = "Reason: Null value appeared in non-nullable field"
    val native = new GlutenException(s"Exception: VeloxUserError\n$reason\nRetriable: False")
    val translated = iteratorApi.translateNativeError(native)
    if (SparkVersionUtil.gteSpark40) {
      assert(translated.isInstanceOf[SparkRuntimeException])
      assert(
        translated.getMessage.startsWith("[NOT_NULL_ASSERT_VIOLATION]"),
        translated.getMessage)
      assert(translated.getCause eq native)
    } else {
      assert(translated == null)
    }
  }

  test("reads the first non-null message in the cause chain") {
    val native = new GlutenException("Reason: Not a valid type for INTEGER")
    val wrapper = new RuntimeException(null, native)
    val translated = iteratorApi.translateNativeError(wrapper)
    assert(translated.isInstanceOf[SchemaColumnConvertNotSupportedException])
    assert(translated.getCause eq wrapper)

    // Only the first non-null message is read, so a known message deeper in the chain is ignored.
    assert(iteratorApi.translateNativeError(new RuntimeException("failed", native)) == null)
  }

  test("returns null for an error it does not recognize") {
    assert(
      iteratorApi.translateNativeError(new GlutenException("Reason: division by zero")) == null)
    assert(iteratorApi.translateNativeError(new RuntimeException(null: String)) == null)
    assert(iteratorApi.translateNativeError(null) == null)
  }

  private def failingIterator(error: Exception): ColumnarBatchOutIterator =
    new ColumnarBatchOutIterator(null, 0L) {
      override def hasNext0(): Boolean = throw error
      override def next0(): ColumnarBatch = throw error
    }

  test("public iterator uses the backend translation before passing through a GlutenException") {
    val native =
      new GlutenException("Not a valid type for INT; Exceeds allowed length limitation: 3")
    val translated = intercept[SchemaColumnConvertNotSupportedException] {
      failingIterator(native).hasNext()
    }
    assert(translated.getCause eq native)
  }

  test(
    "public iterator passes through an unknown GlutenException and wraps other exceptions once") {
    val unknown = new GlutenException("unknown native error")
    assert(intercept[GlutenException](failingIterator(unknown).next()) eq unknown)
    val other = new IOException("read failed")
    assert(intercept[GlutenException](failingIterator(other).next()).getCause eq other)
  }
}
