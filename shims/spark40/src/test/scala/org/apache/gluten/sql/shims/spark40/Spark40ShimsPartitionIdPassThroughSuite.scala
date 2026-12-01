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
package org.apache.gluten.sql.shims.spark40

import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, RoundRobinPartitioning, SinglePartition}
import org.apache.spark.sql.types.IntegerType

import org.scalatest.funsuite.AnyFunSuite

class Spark40ShimsPartitionIdPassThroughSuite extends AnyFunSuite {
  private val shims = new Spark40Shims()

  test("has no ShufflePartitionIdPassThrough before Spark 4.1") {
    val id = AttributeReference("id", IntegerType)()
    Seq(HashPartitioning(Seq(id), 4), RoundRobinPartitioning(4), SinglePartition).foreach {
      p => assert(shims.getShufflePartitionIdPassThrough(p).isEmpty)
    }
  }
}
