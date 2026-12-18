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
package org.apache.gluten.serialization

import org.apache.gluten.execution.{ColumnarCollectLimitExec, ColumnarCollectTailExec, ColumnarPartialProjectExec, RowToVeloxColumnarExec}
import org.apache.gluten.utils.Arm

import org.apache.spark.{ShuffleDependency, SparkConf}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.GlutenQueryTest
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, Literal}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

import com.google.common.io.ByteStreams

import java.io.ObjectOutputStream

import scala.collection.mutable

class VeloxTaskSerializationSuite extends GlutenQueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "1g")
      .set("spark.ui.enabled", "false")
      .set("spark.gluten.ui.enabled", "false")
  }

  test("ColumnarPartialProjectExec") {
    val rows = spark.sql("VALUES (1L, 2L)").queryExecution.sparkPlan
    val input = RowToVeloxColumnarExec(rows)
    val projection = Alias(Add(input.output.head, Literal(1L)), "incremented")()
    val plan = ColumnarPartialProjectExec(Seq(projection), input)(Seq(projection))
    assert(assertNoSparkPlanInStages(plan.executeColumnar()) == 1)
  }

  test("ColumnarCollectTailExec") {
    Seq(1 -> 1, 3 -> 2).foreach {
      case (partitions, stages) =>
        withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> partitions.toString) {
          val rows = spark.sql("VALUES (1L), (2L), (3L)").queryExecution.sparkPlan
          val plan = ColumnarCollectTailExec(2, RowToVeloxColumnarExec(rows))
          assert(assertNoSparkPlanInStages(plan.executeColumnar()) == stages)
        }
    }
  }

  test("ColumnarCollectLimitExec") {
    Seq(1 -> 1, 3 -> 2).foreach {
      case (partitions, stages) =>
        withSQLConf(SQLConf.LEAF_NODE_DEFAULT_PARALLELISM.key -> partitions.toString) {
          val rows = spark.sql("VALUES (1L), (2L), (3L)").queryExecution.sparkPlan
          val plan = ColumnarCollectLimitExec(2, RowToVeloxColumnarExec(rows))
          assert(assertNoSparkPlanInStages(plan.executeColumnar()) == stages)
        }
    }
  }

  // Checks each stage's task payload the way DAGScheduler.submitMissingTasks builds it: the final
  // RDD for the result stage and (rdd, dependency) for each shuffle map stage.
  private def assertNoSparkPlanInStages(rdd: RDD[_]): Int = {
    val shuffleDeps = mutable.LinkedHashMap.empty[Int, ShuffleDependency[_, _, _]]
    val visited = mutable.Set.empty[Int]
    def visit(r: RDD[_]): Unit = if (visited.add(r.id)) {
      r.dependencies.foreach {
        dep =>
          dep match {
            case s: ShuffleDependency[_, _, _] => shuffleDeps(s.shuffleId) = s
            case _ =>
          }
          visit(dep.rdd)
      }
    }
    // Walk first: like DAGScheduler, this materializes `dependencies_` before serializing.
    visit(rdd)
    val payloads = (rdd: AnyRef) +: shuffleDeps.values.toSeq.map(d => (d.rdd, d): AnyRef)
    payloads.foreach(assertNoSparkPlan)
    payloads.size
  }

  private def assertNoSparkPlan(payload: AnyRef): Unit = {
    val plans = mutable.Set.empty[String]
    val stream = new ObjectOutputStream(ByteStreams.nullOutputStream()) {
      enableReplaceObject(true)

      override protected def replaceObject(value: AnyRef): AnyRef = {
        value match {
          case plan: SparkPlan => plans += plan.getClass.getName
          case _ =>
        }
        value
      }
    }
    Arm.withResource(stream)(_.writeObject(payload))
    assert(
      plans.isEmpty,
      s"Task serialization captured SparkPlan instances: ${plans.toSeq.sorted.mkString(", ")}")
  }
}
