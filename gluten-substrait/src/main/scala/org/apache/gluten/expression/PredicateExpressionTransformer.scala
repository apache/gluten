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

import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression.{ExpressionBuilder, ExpressionNode}

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.types._

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

case class InTransformer(substraitExprName: String, child: ExpressionTransformer, original: In)
  extends UnaryExpressionTransformer {
  override def doTransform(context: SubstraitContext): ExpressionNode = {
    assert(original.list.forall(_.foldable))
    // Stores the values in a List Literal. A value can fail to evaluate, for example
    // element_at(array(1), 0), when Spark's ConstantFolding keeps it because it sits in a
    // conditional branch. Fall back to vanilla Spark, which evaluates it only for rows that reach
    // the branch.
    val values: Set[Any] =
      try {
        original.list.map(_.eval()).toSet
      } catch {
        case NonFatal(e) =>
          throw new GlutenNotSupportException(s"Failed to evaluate the IN list of $original", e)
      }
    InExpressionTransformer.toTransformer(child.doTransform(context), values, child.dataType)
  }
}

case class InSetTransformer(
    substraitExprName: String,
    child: ExpressionTransformer,
    original: InSet)
  extends UnaryExpressionTransformer {
  override def doTransform(context: SubstraitContext): ExpressionNode = {
    InExpressionTransformer.toTransformer(
      child.doTransform(context),
      original.hset,
      original.child.dataType)
  }
}

object InExpressionTransformer {

  def toTransformer(
      leftNode: ExpressionNode,
      values: Set[Any],
      valueType: DataType): ExpressionNode = {
    val expressionNodes = new java.util.ArrayList[ExpressionNode](
      values.toSeq
        // Sort elements for deterministic behaviours
        .sortBy(Literal(_, valueType).toString())
        .map(value => ExpressionBuilder.makeLiteral(value, valueType, value == null))
        .asJava)

    ExpressionBuilder.makeSingularOrListNode(leftNode, expressionNodes)
  }
}

case class DecimalArithmeticExpressionTransformer(
    substraitExprName: String,
    left: ExpressionTransformer,
    right: ExpressionTransformer,
    resultType: DecimalType,
    original: Expression)
  extends BinaryExpressionTransformer {
  override def dataType: DataType = resultType
}
