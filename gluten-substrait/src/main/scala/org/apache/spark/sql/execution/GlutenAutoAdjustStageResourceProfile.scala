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

import org.apache.gluten.config.{GlutenConfig, GlutenCoreConfig}
import org.apache.gluten.execution.{ColumnarToRowExecBase, CudfTag, GlutenPlan, WholeStageTransformer}
import org.apache.gluten.logging.LogLevelUtil
import org.apache.gluten.utils.PlanUtil

import org.apache.spark.annotation.Experimental
import org.apache.spark.internal.Logging
import org.apache.spark.resource.{ExecutorResourceRequest, ResourceProfile, ResourceProfileManager, TaskResourceRequest}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{GlutenAutoAdjustStageResourceProfile => GlutenResourceProfile}
import org.apache.spark.sql.execution.adaptive.QueryStageExec
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.command.{DataWritingCommandExec, ExecutedCommandExec}
import org.apache.spark.sql.execution.datasources.v2.{V2CommandExec, V2TableWriteExec}
import org.apache.spark.sql.execution.exchange.Exchange
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.SparkTestUtil

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

/**
 * This rule dynamically adjusts the resource profile of each stage. It handles three cases:
 *
 *   1. CPU/GPU hybrid execution with AQE: if every `WholeStageTransformer` in the stage is fully
 *      cuDF-offloaded, the stage is assigned a GPU resource profile so that Spark schedules its
 *      tasks on GPU-equipped executors.
 *   2. Whole-stage fallback: if a stage contains no native Gluten operators (or only
 *      columnar-to-row conversion nodes), heap memory is increased and off-heap memory is reduced,
 *      since the stage runs entirely on the JVM.
 *   3. Partial fallback: if the ratio of fallen (non-Gluten) nodes in a stage exceeds
 *      `spark.gluten.auto.adjustStageResources.fallenNode.ratio.threshold`, heap memory is
 *      increased and off-heap memory is decreased proportionally.
 */
@Experimental
case class GlutenAutoAdjustStageResourceProfile(glutenConf: GlutenConfig, spark: SparkSession)
  extends Rule[SparkPlan]
  with LogLevelUtil {

  lazy val sparkConf = spark.sparkContext.getConf

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!glutenConf.enableAutoAdjustStageResourceProfile) {
      return plan
    }
    if (!sparkConf.getBoolean(GlutenCoreConfig.SPARK_OFFHEAP_ENABLED_KEY, defaultValue = false)) {
      return plan
    }
    val rpManager = spark.sparkContext.resourceProfileManager
    val defaultRP = rpManager.defaultResourceProfile

    // initial resource profile config as default resource profile
    val taskResource = mutable.Map.empty[String, TaskResourceRequest] ++= defaultRP.taskResources
    val executorResource =
      mutable.Map.empty[String, ExecutorResourceRequest] ++= defaultRP.executorResources

    // TODO: Support hybrid execution without AQE by selecting the GPU profile per stage.
    if (
      glutenConf.enableColumnarCudf && glutenConf.enableHybridExecution &&
      SQLConf.get.adaptiveExecutionEnabled
    ) {
      val transformers = plan.collect { case t: WholeStageTransformer => t }
      if (
        transformers.nonEmpty && transformers.forall {
          t => t.offloadCuda || t.getTagValue(CudfTag.CudfTestingTag).getOrElse(false)
        }
      ) {
        return GlutenResourceProfile.setResourceProfileForGpu(
          plan,
          executorResource,
          taskResource,
          rpManager,
          glutenConf)
      }
    }

    val memoryRequest = executorResource.get(ResourceProfile.MEMORY)
    val offheapRequest = executorResource.get(ResourceProfile.OFFHEAP_MEM)
    logInfo(s"default memory request $memoryRequest")
    logInfo(s"default offheap request $offheapRequest")

    lazy val newExecutorMemory = new ExecutorResourceRequest(
      ResourceProfile.MEMORY,
      (memoryRequest.get.amount * glutenConf.autoAdjustStageRPHeapRatio).toLong
    )

    lazy val wholeStageFallbackRP: ResourceProfile = {
      val newExecutorOffheap =
        new ExecutorResourceRequest(ResourceProfile.OFFHEAP_MEM, offheapRequest.get.amount / 10)
      val adjustedExecutorResource = defaultRP.executorResources
        .updated(ResourceProfile.MEMORY, newExecutorMemory)
        .updated(ResourceProfile.OFFHEAP_MEM, newExecutorOffheap)
      new ResourceProfile(adjustedExecutorResource, defaultRP.taskResources)
    }

    lazy val partialFallbackRP: ResourceProfile = {
      val newOffHeapMemoryAmount =
        offheapRequest.get.amount * glutenConf.autoAdjustStageRPOffHeapRatio
      val newExecutorOffheap =
        new ExecutorResourceRequest(ResourceProfile.OFFHEAP_MEM, newOffHeapMemoryAmount.toLong)
      val adjustedExecutorResource = defaultRP.executorResources
        .updated(ResourceProfile.MEMORY, newExecutorMemory)
        .updated(ResourceProfile.OFFHEAP_MEM, newExecutorOffheap)
      new ResourceProfile(adjustedExecutorResource, defaultRP.taskResources)
    }

    def adjustStage(
        plan: SparkPlan,
        rpManager: ResourceProfileManager): SparkPlan = {
      val planNodes = GlutenResourceProfile.collectStagePlan(plan)
      if (planNodes.isEmpty) {
        return plan
      }
      log.info(s"detailPlanNodes ${planNodes.map(_.nodeName).mkString("Array(", ", ", ")")}")

      val countedPlanNodes = planNodes.filterNot(GlutenExplainUtils.shouldIgnoreInFallbackStats)
      if (countedPlanNodes.isEmpty) {
        return plan
      }

      // case 1: whole stage fallback to vanilla spark in such case we increase the heap
      //
      // one stage is considered as fallback if all node is not GlutenPlan
      // or all GlutenPlan node is C2R node.
      val wholeStageFallback = countedPlanNodes
        .filter(_.isInstanceOf[GlutenPlan])
        .count(!_.isInstanceOf[ColumnarToRowExecBase]) == 0
      if (wholeStageFallback) {
        return GlutenResourceProfile.applyNewResourceProfile(plan, wholeStageFallbackRP, rpManager)
      }

      // case 2: check whether fallback exists and decide whether increase heap memory
      // and decrease offheap memory.
      val fallenNodeCnt = countedPlanNodes.count {
        case _: GlutenPlan => false
        case i: InMemoryTableScanExec => !PlanUtil.isGlutenTableCache(i)
        case _ => true
      }
      val totalCount = countedPlanNodes.size

      if (1.0 * fallenNodeCnt / totalCount >= glutenConf.autoAdjustStageFallenNodeThreshold) {
        return GlutenResourceProfile.applyNewResourceProfile(plan, partialFallbackRP, rpManager)
      }
      plan
    }

    // AQE applies this rule per stage. Without AQE, nested exchanges mark child stages,
    // so adjust them bottom-up before the root stage.
    val childStagesAdjusted =
      plan.mapChildren(_.transformUp { case e: Exchange => adjustStage(e, rpManager) })
    adjustStage(childStagesAdjusted, rpManager)
  }
}

object GlutenAutoAdjustStageResourceProfile extends Logging {
  // collect all plan nodes belong to this stage including child query stage
  // but exclude query stage child
  def collectStagePlan(plan: SparkPlan): ArrayBuffer[SparkPlan] = {

    def collectStagePlan(plan: SparkPlan, planNodes: ArrayBuffer[SparkPlan]): Unit = {
      plan match {
        // V1/V2 writes have a physical computation child and must remain eligible for profiling.
        case _: DataWritingCommandExec | _: V2TableWriteExec =>
        case _: CommandResultExec | _: ExecutedCommandExec | _: V2CommandExec =>
          // Limitation: RunnableCommand exposes no physical child, so this collector cannot attach
          // a profile to worker RDDs created internally (e.g. by InsertIntoDataSourceDirCommand).
          return
        case _ =>
      }
      planNodes += plan
      if (plan.isInstanceOf[QueryStageExec]) {
        return
      }
      // A nested exchange and its input belong to the producer stage.
      plan.children.filterNot(_.isInstanceOf[Exchange]).foreach(collectStagePlan(_, planNodes))
    }

    val planNodes = new ArrayBuffer[SparkPlan]()
    collectStagePlan(plan, planNodes)
    planNodes
  }

  private def getFinalResourceProfile(
      rpManager: ResourceProfileManager,
      newRP: ResourceProfile): ResourceProfile = rpManager.synchronized {
    // Serialize lookup and registration so concurrent queries reuse equivalent profiles.
    // Spark's ResourceProfile.equals also requires matching IDs.
    rpManager.getEquivalentProfile(newRP).getOrElse {
      // register new resource profile here
      rpManager.addResourceProfile(newRP)
      newRP
    }
  }

  def applyNewResourceProfile(
      plan: SparkPlan,
      rp: ResourceProfile,
      rpManager: ResourceProfileManager): SparkPlan = {
    val finalRP = if (SparkTestUtil.isTesting) {
      // Just for test
      // ResourceProfiles are only supported on YARN and Kubernetes with dynamic allocation enabled
      rpManager.defaultResourceProfile
    } else {
      getFinalResourceProfile(rpManager, rp)
    }

    plan match {
      case _: Exchange | _: DataWritingCommandExec | _: V2TableWriteExec |
          _: ColumnarToRowTransition =>
        val child = plan.children.head
        logInfo(s"Apply resource profile $finalRP for child ${child.nodeName}")
        // Wrap the child with ApplyResourceProfileExec so that we can apply new ResourceProfile
        plan.withNewChildren(Seq(ApplyResourceProfileExec(child, finalRP)))
      case other =>
        logInfo(s"Apply resource profile $finalRP for plan ${other.nodeName}")
        ApplyResourceProfileExec(other, finalRP)
    }
  }

  def setResourceProfileForGpu(
      plan: SparkPlan,
      executorResource: mutable.Map[String, ExecutorResourceRequest],
      taskResource: mutable.Map[String, TaskResourceRequest],
      rpManager: ResourceProfileManager,
      glutenConf: GlutenConfig): SparkPlan = {
    val cpuResourceName = glutenConf.cpuResourceName
    val gpuResourceName = glutenConf.gpuResourceName

    executorResource.remove(glutenConf.cpuResourceName)
    taskResource.remove(cpuResourceName)

    executorResource.put(gpuResourceName, new ExecutorResourceRequest(gpuResourceName, 1))
    // The gpu task resource limits how many tasks can be launched in one executor.
    taskResource.put(
      gpuResourceName,
      new TaskResourceRequest(gpuResourceName, glutenConf.gpuResourceAmountPerTask))

    val rp = new ResourceProfile(executorResource.toMap, taskResource.toMap)
    applyNewResourceProfile(plan, rp, rpManager)
  }
}
