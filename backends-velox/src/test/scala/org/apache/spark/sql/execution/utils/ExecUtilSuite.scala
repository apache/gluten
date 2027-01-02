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
package org.apache.spark.sql.execution.utils

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, GenericInternalRow, RowOrdering}
import org.apache.spark.sql.catalyst.util.InternalRowComparableWrapper
import org.apache.spark.sql.types.IntegerType

import org.scalatest.funsuite.AnyFunSuite

import scala.collection.immutable.TreeMap

class ExecUtilSuite extends AnyFunSuite {

  test("key grouped fallback hash compares binary values by content") {
    val first = Array[Byte](1, 2, 3)
    val second = Array[Byte](1, 2, 3)

    assert(first ne second)
    assert(
      ExecUtil.keyGroupedFallbackHash(Seq(first)) ===
        ExecUtil.keyGroupedFallbackHash(Seq(second)))
  }

  for (useComparableHash <- Seq(false, true)) {
    test(s"key grouped partitioner routes known and absent keys (comparable=$useComparableHash)") {
      val types = Seq(IntegerType)
      val expressions = Seq(BoundReference(0, IntegerType, nullable = false))
      val ordering = RowOrdering.createNaturalAscendingOrdering(types)
      val ids = TreeMap.empty[InternalRow, Int](ordering)
        .updated(InternalRow(0), 2)
        .updated(InternalRow(1), 0)
        .updated(InternalRow(2), 1)
      val key = new GenericInternalRow(1)
      val comparable = if (useComparableHash) {
        Some(InternalRowComparableWrapper(key, expressions))
      } else {
        None
      }
      val partitioner = new KeyGroupedPartitionIdPartitioner(ids, types, comparable)
      def expectedReducer(value: Int): Int = {
        val hash = if (useComparableHash) {
          InternalRowComparableWrapper(InternalRow(value), expressions).hashCode()
        } else {
          Seq(value).hashCode()
        }
        Math.floorMod(hash, ids.size)
      }

      val firstAbsent = 3
      val firstReducer = expectedReducer(firstAbsent)
      val secondAbsent = (4 to 64).find(expectedReducer(_) != firstReducer).getOrElse {
        fail("Expected two absent keys with different Spark reducers")
      }
      Seq(
        0 -> 2,
        firstAbsent -> firstReducer,
        1 -> 0,
        secondAbsent -> expectedReducer(secondAbsent),
        2 -> 1,
        firstAbsent -> firstReducer).foreach {
        case (value, reducer) =>
          key.setInt(0, value)
          assert(partitioner.getPartition(key) == reducer, s"key $value")
      }
    }
  }
}
