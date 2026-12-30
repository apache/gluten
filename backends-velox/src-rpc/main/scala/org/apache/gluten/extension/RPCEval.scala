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
package org.apache.gluten.extension

import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.expression.RPCFunctionCall

/**
 * Evaluates one RPC function call over the rows of its child and appends the result. The call's
 * arguments are attributes of the child or literals: a `Project` below computes anything else.
 */
case class RPCEval(call: RPCFunctionCall, resultAttr: Attribute, child: LogicalPlan)
  extends UnaryNode {

  override def output: Seq[Attribute] = child.output :+ resultAttr

  override def producedAttributes: AttributeSet = AttributeSet(resultAttr)

  // A call never moves, so its node stays where extraction put it.
  override lazy val deterministic: Boolean = false

  override protected def withNewChildInternal(newChild: LogicalPlan): RPCEval =
    copy(child = newChild)
}
