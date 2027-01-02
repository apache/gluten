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
package org.apache.gluten.sql.shims

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.BoundReference
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.util.SparkShimVersionUtil

class KeyGroupedShuffleInfoSuite extends SparkFunSuite {
  private val expressions = Seq(BoundReference(0, IntegerType, nullable = false))

  test("key grouped shuffle rejects duplicate partition values") {
    val partitionValues = Seq(InternalRow(2), InternalRow(1), InternalRow(2))
    val partitioning = KeyGroupedPartitioningTestShim.create(expressions, partitionValues)

    assert(SparkShimLoader.getSparkShims.getKeyGroupedShuffleInfo(partitioning).isEmpty)
  }

  if (SparkShimVersionUtil.sparkMajorMinorVersion() == (4, 3)) {
    test("Spark 4.3 keeps vanilla shuffle for a valid keyed layout") {
      val partitioning =
        KeyGroupedPartitioningTestShim.create(expressions, Seq(InternalRow(1), InternalRow(2)))
      val shims = SparkShimLoader.getSparkShims
      assert(shims.isKeyGroupedPartitioning(partitioning))
      assert(shims.getKeyGroupedShuffleInfo(partitioning).isEmpty)
    }
  }

  if (SparkShimVersionUtil.sparkMajorMinorVersion() == (4, 2)) {
    test("keyed shuffle preserves an already sorted grouped layout") {
      val partitionValues = Seq(InternalRow(1), InternalRow(2))
      val partitioning = KeyGroupedPartitioningTestShim.create(expressions, partitionValues)

      val info = SparkShimLoader.getSparkShims.getKeyGroupedShuffleInfo(partitioning).get

      assert(info.partitioning eq partitioning)
      assert(info.partitionValues.map(_.getInt(0)) == Seq(1, 2))
    }

    test("keyed shuffle rejects layouts whose key order would change") {
      val partitioning =
        KeyGroupedPartitioningTestShim.create(expressions, Seq(InternalRow(2), InternalRow(1)))

      assert(SparkShimLoader.getSparkShims.getKeyGroupedShuffleInfo(partitioning).isEmpty)
    }

    test("keyed shuffle rejects ungrouped and empty layouts") {
      val ungrouped = KeyGroupedPartitioningTestShim.create(
        expressions,
        Seq(InternalRow(1), InternalRow(1), InternalRow(2)))
      val empty = KeyGroupedPartitioningTestShim.create(expressions, Seq.empty[InternalRow])

      Seq(ungrouped, empty).foreach {
        partitioning =>
          assert(SparkShimLoader.getSparkShims.getKeyGroupedShuffleInfo(partitioning).isEmpty)
      }
    }
  }
}
