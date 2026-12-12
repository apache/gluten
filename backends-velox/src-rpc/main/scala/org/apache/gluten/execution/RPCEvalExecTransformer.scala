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

import org.apache.gluten.config.VeloxConfig
import org.apache.gluten.expression.{ConverterUtils, ExpressionConverter}
import org.apache.gluten.metrics.{MetricsUpdater, RPCMetricsUpdater}
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.rel.{RelBuilder, RelNode}

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, SortOrder}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.expression.RPCFunctionCall

import io.substrait.proto.RPCRel

import java.util.Locale

import scala.collection.JavaConverters._

/** The vanilla plan of an `RPCEval`. It has no JVM implementation: Gluten must offload it. */
case class RPCEvalExec(call: RPCFunctionCall, resultAttr: Attribute, child: SparkPlan)
  extends UnaryExecNode {

  override def output: Seq[Attribute] = child.output :+ resultAttr

  override def producedAttributes: AttributeSet = AttributeSet(resultAttr)

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException(
      s"RPC function ${call.name} runs only in Gluten's Velox backend, and this plan node was " +
        "not offloaded to it.")

  override protected def withNewChildInternal(newChild: SparkPlan): RPCEvalExec =
    copy(child = newChild)
}

/** Runs one RPC function call as a native RPC operator, through a Substrait `RPCRel`. */
case class RPCEvalExecTransformer(call: RPCFunctionCall, resultAttr: Attribute, child: SparkPlan)
  extends UnaryTransformSupport {

  @transient override lazy val metrics = RPCMetricsUpdater.createMetrics(sparkContext)

  /** The function's own runtime stats, by name, summed over tasks (see [[RPCMetricsUpdater]]). */
  @transient lazy val runtimeStats = RPCMetricsUpdater.createOtherStats(sparkContext)

  override def metricsUpdater(): MetricsUpdater = new RPCMetricsUpdater(metrics, runtimeStats)

  override def output: Seq[Attribute] = child.output :+ resultAttr

  override def producedAttributes: AttributeSet = AttributeSet(resultAttr)

  override def outputPartitioning: Partitioning = child.outputPartitioning

  // PER_ROW emits rows as their calls complete, so the child's order is lost.
  override def outputOrdering: Seq[SortOrder] = Nil

  override protected def withNewChildInternal(newChild: SparkPlan): RPCEvalExecTransformer =
    copy(child = newChild)

  private def streamingMode: RPCRel.StreamingMode = {
    call.streamingModeHint.getOrElse(
      VeloxConfig.get.rpcStreamingMode).toUpperCase(Locale.ROOT) match {
      case "BATCH" => RPCRel.StreamingMode.BATCH
      case "PER_ROW" => RPCRel.StreamingMode.PER_ROW
      case other =>
        throw new IllegalArgumentException(
          s"Unknown streaming mode $other for RPC function ${call.name}")
    }
  }

  private def dispatchBatchSize: Int =
    call.dispatchBatchSizeHint.getOrElse(VeloxConfig.get.rpcDispatchBatchSize)

  private def getRPCRel(
      context: SubstraitContext,
      operatorId: Long,
      input: RelNode,
      validation: Boolean): RelNode = {
    val arguments = call.children.map {
      arg =>
        ExpressionConverter
          .replaceWithExpressionTransformer(arg, attributeSeq = child.output)
          .doTransform(context)
    }.asJava
    val outputType = ConverterUtils.getTypeNode(call.dataType, nullable = true)
    if (validation) {
      RelBuilder.makeRPCRel(
        input,
        call.name,
        arguments,
        outputType,
        streamingMode,
        dispatchBatchSize,
        RelBuilder.createExtensionNode(child.output.asJava),
        context,
        operatorId)
    } else {
      RelBuilder.makeRPCRel(
        input,
        call.name,
        arguments,
        outputType,
        streamingMode,
        dispatchBatchSize,
        context,
        operatorId)
    }
  }

  override protected def doValidateInternal(): ValidationResult = {
    val context = new SubstraitContext
    val operatorId = context.nextOperatorId(this.nodeName)
    doNativeValidation(context, getRPCRel(context, operatorId, null, validation = true))
  }

  override protected def doTransform(context: SubstraitContext): TransformContext = {
    val childCtx = child.asInstanceOf[TransformSupport].transform(context)
    val operatorId = context.nextOperatorId(this.nodeName)
    TransformContext(output, getRPCRel(context, operatorId, childCtx.root, validation = false))
  }
}
