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
package org.apache.spark.sql.execution.benchmark.expression

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.runtime.Runtimes
import org.apache.gluten.substrait.`type`.TypeBuilder
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.extensions.ExtensionBuilder
import org.apache.gluten.utils.SubstraitUtil
import org.apache.gluten.vectorized.VeloxExpressionEvaluator

import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.task.TaskResources

import io.substrait.proto.{ExpressionReference, ExtendedExpression, Type}

import scala.collection.JavaConverters._

/**
 * Builds the native evaluator for a prepared scalar expression.
 *
 * The expression is converted with Gluten's production expression converter and must pass the
 * standalone native expression validator. This does not establish that the planner would offload a
 * production projection containing the expression.
 */
private[expression] object NativeExpression {
  // Velox QueryConfig::kDebugDisableExpressionWithMemoization, forwarded by the native runtime.
  private val DisableMemoization =
    "spark.gluten.sql.columnar.backend.velox.debug_disable_expression_with_memoization"

  /** Serializes one expression as a Substrait ExtendedExpression over `attributes`. */
  def serialize(expression: Expression, attributes: Seq[Attribute]): Array[Byte] = {
    val context = new SubstraitContext
    val node =
      try SubstraitUtil.toSubstraitExpression(expression, attributes, context)
      catch {
        case unsupported: GlutenNotSupportException =>
          throw new UnsupportedNativeExpression(unsupported.getMessage, unsupported)
      }
    val inputType =
      TypeBuilder.makeStruct(false, ConverterUtils.collectAttributeTypeNodes(attributes))
    if (
      !BackendsApiManager.getValidatorApiInstance.doNativeValidateExpression(
        context,
        node,
        inputType)
    ) {
      throw new UnsupportedNativeExpression(s"Native validation rejected: ${expression.sql}")
    }
    val schema = SubstraitUtil.toNameStruct(attributes.asJava).toBuilder
    schema.getStructBuilder.setNullability(Type.Nullability.NULLABILITY_REQUIRED)
    val extensions = context.registeredFunction.asScala.map {
      case (name, id) => ExtensionBuilder.makeFunctionMapping(name, id).toProtobuf
    }
    ExtendedExpression
      .newBuilder()
      .setBaseSchema(schema)
      .addAllExtensions(extensions.toSeq.asJava)
      .addReferredExpr(
        ExpressionReference
          .newBuilder()
          .setExpression(node.toProtobuf)
          .addOutputNames("result"))
      .build()
      .toByteArray
  }

  /**
   * Creates an evaluator in a task-scoped runtime.
   *
   * By default, cross-batch dictionary memoization is disabled so repeated evaluations measure the
   * function rather than cached results. The runtime is released with the task-resource scope.
   */
  def create(
      expression: Expression,
      attributes: Seq[Attribute],
      memoization: Boolean = false): VeloxExpressionEvaluator = {
    require(TaskResources.inSparkTask(), "Native evaluation requires a task-resource scope")
    val serialized = serialize(expression, attributes)
    val runtime = Runtimes.contextInstance(
      BackendsApiManager.getBackendName,
      s"ExpressionBenchmark(memoization=$memoization)",
      Map(DisableMemoization -> (!memoization).toString).asJava)
    val evaluator = VeloxExpressionEvaluator.create(runtime, serialized)
    TaskResources.addRecycler("ExpressionBenchmark evaluator", 100)(evaluator.close())
    evaluator
  }
}

final private[expression] class UnsupportedNativeExpression(
    message: String,
    cause: Throwable = null)
  extends RuntimeException(message, cause)
