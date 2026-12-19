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
package org.apache.spark.sql.execution.python

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{TransformContext, TransformSupport, UnaryTransformSupport, ValidationResult}
import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.metrics.MetricsUpdater
import org.apache.gluten.proto.PythonUdfExtension
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression.{ExpressionBuilder, ExpressionNode}
import org.apache.gluten.substrait.extensions.ExtensionBuilder
import org.apache.gluten.substrait.rel.{RelBuilder, RelNode}
import org.apache.gluten.utils.PullOutProjectHelper

import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, NamedExpression, PythonUDF}
import org.apache.spark.sql.execution.{ProjectExec, SparkPlan}

import com.google.protobuf.ByteString

import java.util.{ArrayList => JArrayList}

import scala.collection.mutable

/**
 * Evaluates plain (non-vectorized) Spark Python UDFs natively through the Velox PythonCall
 * operator, instead of falling back to vanilla Spark.
 *
 * The UDFs are carried to the native side as a [[PythonUdfExtension]] packed into the
 * advanced-extension enhancement of a ProjectRel. The native planner
 * (SubstraitToVeloxPlanConverter::toVeloxPythonCallPlan) reads the carrier and builds a
 * core::PythonCallNode whose source columns are the child output and whose appended result columns
 * are the UDF results, matching this node's output = child.output ++ resultAttrs.
 *
 * Only PythonEvalType.SQL_BATCHED_UDF is offloaded. Arguments must be plain column references:
 * [[PullOutBatchEvalPythonPreProjectHelper]] pulls non-trivial argument expressions into a child
 * ProjectExec first, so each argument resolves to a source column index.
 */
case class BatchEvalPythonExecTransformer(
    udfs: Seq[PythonUDF],
    resultAttrs: Seq[Attribute],
    child: SparkPlan)
  extends EvalPythonExecBase
  with UnaryTransformSupport {

  // EvalPythonExec's own metrics are the vanilla Python runner's (data sent / returned), which
  // the native operator does not report. Expose the native operator metrics instead.
  // Note: "metrics" is made transient to avoid sending driver-side metrics to tasks.
  @transient override lazy val metrics =
    BackendsApiManager.getMetricsApiInstance.genProjectTransformerMetrics(sparkContext)

  override def metricsUpdater(): MetricsUpdater =
    BackendsApiManager.getMetricsApiInstance.genProjectTransformerMetricsUpdater(metrics)

  override protected def withNewChildInternal(
      newChild: SparkPlan): BatchEvalPythonExecTransformer =
    copy(udfs, resultAttrs, newChild)

  override protected def doValidateInternal(): ValidationResult = {
    val conf = GlutenConfig.get
    if (!conf.enableNativePythonUDF) {
      return ValidationResult.failed("Native Python UDF offload is disabled")
    }
    if (conf.nativePythonUDFEnvironmentUri.isEmpty) {
      return ValidationResult.failed(
        s"${GlutenConfig.NATIVE_PYTHON_UDF_ENVIRONMENT_URI.key} is not set")
    }
    if (conf.nativePythonUDFPythonVersion.isEmpty) {
      return ValidationResult.failed(
        s"${GlutenConfig.NATIVE_PYTHON_UDF_PYTHON_VERSION.key} is not set")
    }
    for (udf <- udfs) {
      if (!PythonUDF.isScalarPythonUDF(udf)) {
        return ValidationResult.failed(s"$udf is not a scalar Python UDF")
      }
      if (udf.evalType != PythonEvalType.SQL_BATCHED_UDF) {
        return ValidationResult.failed(
          s"Unsupported Python UDF eval type ${udf.evalType}; only SQL_BATCHED_UDF is supported")
      }
      // Arguments must be plain source column references after pre-projection.
      val nonColumnArg = udf.children.find {
        case a: Attribute => !child.output.exists(_.exprId == a.exprId)
        case _ => true
      }
      if (nonColumnArg.isDefined) {
        return ValidationResult.failed(
          s"Python UDF argument must be a child column reference, found: ${nonColumnArg.get}")
      }
    }

    val context = new SubstraitContext
    val operatorId = context.nextOperatorId(this.nodeName)
    val relNode = getRelNode(null, context, operatorId, child.output)
    doNativeValidation(context, relNode)
  }

  override protected def doTransform(context: SubstraitContext): TransformContext = {
    val childCtx = child.asInstanceOf[TransformSupport].transform(context)
    val operatorId = context.nextOperatorId(this.nodeName)
    val relNode = getRelNode(childCtx.root, context, operatorId, child.output)
    TransformContext(output, relNode)
  }

  private def getRelNode(
      input: RelNode,
      context: SubstraitContext,
      operatorId: Long,
      inputAttributes: Seq[Attribute]): RelNode = {
    val conf = GlutenConfig.get
    val extBuilder = PythonUdfExtension
      .newBuilder()
      .setEnvironmentUri(conf.nativePythonUDFEnvironmentUri)
      .setPythonVersion(conf.nativePythonUDFPythonVersion)
      .setEvalType(PythonEvalType.SQL_BATCHED_UDF)

    udfs.foreach {
      udf =>
        val udfBuilder = PythonUdfExtension.PythonUdf
          .newBuilder()
          .setName(udf.name)
          .setCommand(ByteString.copyFrom(udf.func.command.toArray))
          .setDeterministic(udf.udfDeterministic)
          .setResultType(
            ConverterUtils.getTypeNode(udf.dataType, udf.nullable).toProtobuf.toByteString)
        udf.children.foreach {
          case a: Attribute =>
            udfBuilder.addArgIndices(inputAttributes.indexWhere(_.exprId == a.exprId))
          case other =>
            // Guarded by doValidateInternal; pre-projection makes every argument a column.
            throw new IllegalStateException(s"Unexpected Python UDF argument: $other")
        }
        extBuilder.addUdfs(udfBuilder.build())
    }

    val extensionNode = ExtensionBuilder.makeAdvancedExtension(
      BackendsApiManager.getTransformerApiInstance.packPBMessage(extBuilder.build()))

    // Pass-through selections for the source columns. The native converter builds the node's
    // output type itself (source columns ++ UDF result columns) and ignores these expressions,
    // but a ProjectRel is still shaped with its input selections.
    val expressionNodes = new JArrayList[ExpressionNode]
    inputAttributes.indices.foreach(i => expressionNodes.add(ExpressionBuilder.makeSelection(i)))

    RelBuilder.makeProjectRel(
      input,
      expressionNodes,
      extensionNode,
      context,
      operatorId,
      inputAttributes.size)
  }
}

/**
 * Pulls the argument expressions of a [[BatchEvalPythonExec]]'s UDFs into a child ProjectExec, so
 * that after the rewrite every UDF argument is a plain column reference. The native Velox
 * PythonCall path reads arguments as source-column field accesses, so non-trivial argument
 * expressions must be materialized beforehand. Mirrors PullOutArrowEvalPythonPreProjectHelper.
 */
object PullOutBatchEvalPythonPreProjectHelper extends PullOutProjectHelper {

  private def rewriteUDF(
      udf: PythonUDF,
      expressionMap: mutable.HashMap[Expression, NamedExpression]): PythonUDF = {
    val newChildren = udf.children.map(replaceExpressionWithAttribute(_, expressionMap))
    udf.withNewChildren(newChildren).asInstanceOf[PythonUDF]
  }

  def pullOutPreProject(batchEvalPythonExec: BatchEvalPythonExec): SparkPlan = {
    // A chained UDF, f(g(x)), carries g as an argument of f. g is a Python UDF and cannot be
    // evaluated by a ProjectExec, so leave such nodes untouched; they fall back to vanilla Spark.
    val hasChainedUDF = batchEvalPythonExec.udfs.exists(
      _.children.exists(_.exists(_.isInstanceOf[PythonUDF])))
    if (hasChainedUDF) {
      return batchEvalPythonExec
    }
    val expressionMap = new mutable.HashMap[Expression, NamedExpression]()
    batchEvalPythonExec.udfs
      .flatMap(_.children)
      .foreach(replaceExpressionWithAttribute(_, expressionMap))
    if (expressionMap.isEmpty) {
      batchEvalPythonExec
    } else {
      val preProject = ProjectExec(
        eliminateProjectList(batchEvalPythonExec.child.outputSet, expressionMap.values.toSeq),
        batchEvalPythonExec.child)
      val newUDFs = batchEvalPythonExec.udfs.map(f => rewriteUDF(f, expressionMap))
      val newBatchEvalPythonExec =
        batchEvalPythonExec.copy(udfs = newUDFs, child = preProject)
      newBatchEvalPythonExec.copyTagsFrom(batchEvalPythonExec)
      newBatchEvalPythonExec
    }
  }
}
