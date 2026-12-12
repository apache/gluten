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
package org.apache.spark.sql.expression

import org.apache.gluten.config.VeloxConfig
import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.expression.{ExpressionTransformer, GenericExpressionTransformer, Transformable}

import org.apache.spark.sql.catalyst.expressions.{Expression, ExprId, NamedExpression, Unevaluable, UserDefinedExpression}
import org.apache.spark.sql.types.DataType

/**
 * A call of a native RPC function. Planning moves each call out of its operator into its own
 * `RPCEval` node, which runs as the native RPC operator.
 *
 * A call is nondeterministic, so that Spark neither merges two calls nor moves one across a join,
 * and never foldable (as every [[Unevaluable]]); as a [[UserDefinedExpression]], Spark's analyzer
 * pulls it out of grouping expressions as it does for other nondeterministic UDFs.
 *
 * A call left in a position the RPC operator cannot serve (a lambda body) runs as the native scalar
 * function of the same name, if `rpc.allowScalarFallback` is set.
 *
 * @param streamingModeHint
 *   `PER_ROW` or `BATCH`, to override `rpc.streamingMode` for this call
 * @param dispatchBatchSizeHint
 *   to override `rpc.dispatchBatchSize` for this call
 * @param callId
 *   identifies this call across the copies of it that Spark's analyzer makes. For example,
 *   `HandleNullInputsForUDF` reads the argument of a Scala UDF with a primitive parameter twice (in
 *   `IsNull` and in `KnownNotNull`), so a call in that argument appears twice in its operator. The
 *   copies share the id and are planned as one call; two calls written in the query have different
 *   ids. As `PythonUDF.resultId`, it is not part of the call's equality.
 */
case class RPCFunctionCall(
    name: String,
    children: Seq[Expression],
    dataType: DataType,
    streamingModeHint: Option[String] = None,
    dispatchBatchSizeHint: Option[Int] = None)(val callId: ExprId = NamedExpression.newExprId)
  extends Unevaluable
  with UserDefinedExpression
  with Transformable {

  override lazy val deterministic: Boolean = false

  override def nullable: Boolean = true

  override def prettyName: String = name

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Expression = copy(children = newChildren)(callId)

  override protected def otherCopyArgs: Seq[AnyRef] = callId :: Nil

  /** The scalar path. */
  override def getTransformer(
      childrenTransformers: Seq[ExpressionTransformer]): ExpressionTransformer = {
    if (!VeloxConfig.get.rpcAllowScalarFallback) {
      throw new GlutenNotSupportException(
        s"RPC function $name cannot run on the RPC operator here, and " +
          s"${VeloxConfig.RPC_ALLOW_SCALAR_FALLBACK.key} is false.")
    }
    GenericExpressionTransformer(name, childrenTransformers, this)
  }
}
