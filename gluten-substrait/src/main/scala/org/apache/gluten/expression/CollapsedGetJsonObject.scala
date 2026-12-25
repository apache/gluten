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
package org.apache.gluten.expression

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BinaryExpression, Expression}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.types.DataType

/**
 * Native execution tries the collapsed lookup before the original calls. Spark must evaluate only
 * the original calls, since its combined path can match different duplicate keys or wildcards.
 * CodegenFallback also prevents Spark CSE from extracting the collapsed child; a Spark fallback
 * operator containing this expression cannot use whole-stage code generation.
 */
case class CollapsedGetJsonObject(collapsed: Expression, original: Expression)
  extends BinaryExpression
  with CodegenFallback {

  override def left: Expression = collapsed
  override def right: Expression = original
  override def dataType: DataType = original.dataType
  override def nullable: Boolean = original.nullable

  override def eval(input: InternalRow): Any = original.eval(input)

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): CollapsedGetJsonObject =
    copy(collapsed = newLeft, original = newRight)
}
