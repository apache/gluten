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
package org.apache.gluten.execution

import org.apache.gluten.test.TaskSerializationAgent.{Observation, Owner}
import org.apache.gluten.utils.Arm

import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.execution.SparkPlan

import com.google.common.io.ByteStreams
import org.scalatest.{Failed, Outcome}

import java.io.ObjectOutputStream
import java.util.HashSet

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

object TaskSerializationCheck extends Logging {
  // TODO: Existing captures that need to be fixed.
  private val knownSelfCaptures = Set(
    classOf[ColumnarPartialGenerateExec].getName,
    classOf[ColumnarCollectLimitExec].getName,
    classOf[ColumnarCollectTailExec].getName,
    classOf[ColumnarRangeExec].getName,
    classOf[LoadArrowDataExec].getName,
    classOf[OffloadArrowDataExec].getName,
    classOf[ArrowColumnarToVeloxColumnarExec].getName,
    classOf[VeloxRDDScanTransformer].getName,
    classOf[VeloxResizeBatchesExec].getName,
    classOf[GpuResizeBufferColumnarBatchExec].getName,
    "org.apache.spark.api.python.ColumnarArrowEvalPythonExec",
    "org.apache.spark.sql.delta.constraints.GlutenDeltaInvariantCheckerExec"
  )

  def recordOutput(observation: Observation, operator: SparkPlan, output: RDD[_]): Unit = {
    val context = output.context
    def inputIds(plan: SparkPlan): Seq[Integer] = plan match {
      case scan: VeloxRDDScanTransformer if scan.rdd.context eq context =>
        // RDDScan is a leaf in the physical plan, but reads an existing RDD.
        Seq(Integer.valueOf(scan.rdd.id))
      case _ =>
        // A fused plan's input can be below several nodes in the same stage.
        plan.children.flatMap {
          child =>
            val ids = observation.outputIds(context, child.id)
            if (ids.isEmpty) inputIds(child) else ids.asScala.toSeq
        }
    }

    val owner = if (operator.isInstanceOf[GlutenPlan]) {
      new Owner(operator.getClass.getName, inputIds(operator).toSet.asJava)
    } else {
      null
    }
    // Outputs from any plan can be input boundaries for GlutenPlan owners.
    observation.recordOutput(context, operator.id, output.id, owner)
  }

  def inspectTask(
      observation: Observation,
      context: SparkContext,
      rdds: java.util.Set[RDD[_]]): Unit = {
    // Inspect while Spark still owns the RDD graph. Only plan class names outlive the task.
    try {
      rdds.asScala.foreach {
        output =>
          observation.owners(context, output.id).asScala.foreach {
            owner =>
              // A pass-through plan returns its input RDD without adding a closure to it.
              if (!owner.inputIds.contains(output.id)) {
                val captured = captureIntroducedPlans(output, context, owner.inputIds)
                observation.recordCaptures(owner.operatorClass, captured)
              }
          }
      }
    } catch {
      case NonFatal(error) => observation.recordDiagnosticFailure(error)
    }
  }

  def validate(observation: Observation, suite: String, test: String, outcome: Outcome): Outcome = {
    if (!outcome.isSucceeded) {
      return outcome
    }
    val diagnosticFailure = observation.diagnosticFailure()
    if (diagnosticFailure != null) {
      return Failed(diagnosticFailure)
    }

    val captures = observation.captures().asScala.iterator.flatMap {
      case (operator, plans) => plans.asScala.iterator.map(operator -> _)
    }.toVector

    val (known, unexpected) = captures.partition {
      case (operator, captured) => operator == captured && knownSelfCaptures.contains(operator)
    }
    if (known.nonEmpty) {
      val operators = known.map(_._1).sorted.mkString(", ")
      logWarning(s"Known task SparkPlan captures in $suite / $test: $operators")
    }
    if (unexpected.nonEmpty) {
      val details = unexpected.sorted.map {
        case (operator, captured) =>
          if (operator == captured) operator else s"$operator -> $captured"
      }.mkString(", ")
      Failed(new AssertionError(
        s"Unexpected task SparkPlan captures in $suite / $test: $details"))
    } else {
      outcome
    }
  }

  private def captureIntroducedPlans(
      output: RDD[_],
      context: SparkContext,
      inputIds: java.util.Set[Integer]): java.util.Set[String] = {
    val plans = new HashSet[String]()
    val stream = new ObjectOutputStream(ByteStreams.nullOutputStream()) {
      enableReplaceObject(true)

      override protected def replaceObject(value: AnyRef): AnyRef = value match {
        // Prune inputs to isolate the references introduced by this operator.
        case rdd: RDD[_] if inputIds.contains(rdd.id) && (rdd.context eq context) => null
        case plan: SparkPlan =>
          plans.add(plan.getClass.getName)
          null
        case _ => value
      }
    }
    Arm.withResource(stream)(_.writeObject(output))
    plans
  }
}
