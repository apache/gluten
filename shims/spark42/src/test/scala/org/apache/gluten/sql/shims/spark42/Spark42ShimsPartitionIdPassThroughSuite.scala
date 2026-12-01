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
package org.apache.gluten.sql.shims.spark42

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, DirectShufflePartitionID}
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, RoundRobinPartitioning, ShufflePartitionIdPassThrough}
import org.apache.spark.sql.types.IntegerType

import org.scalatest.funsuite.AnyFunSuite

class Spark42ShimsPartitionIdPassThroughSuite extends AnyFunSuite {
  private val shims = new Spark42Shims()
  private val id = AttributeReference("id", IntegerType)()

  test("returns the partition id expression of ShufflePartitionIdPassThrough") {
    val partitioning = ShufflePartitionIdPassThrough(DirectShufflePartitionID(id), 4)
    assert(shims.getShufflePartitionIdPassThrough(partitioning) ===
      Some(partitioning.partitionIdExpression))
  }

  test("returns None for other partitionings") {
    assert(shims.getShufflePartitionIdPassThrough(HashPartitioning(Seq(id), 4)).isEmpty)
    assert(shims.getShufflePartitionIdPassThrough(RoundRobinPartitioning(4)).isEmpty)
  }
}
