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
import org.apache.gluten.expression.ConverterUtils.FunctionConfig
import org.apache.gluten.expression.ExpressionConverter.replaceWithExpressionTransformer
import org.apache.gluten.extension.columnar.validator.Validators.FallbackByCollation
import org.apache.gluten.substrait.`type`.StructNode
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression._

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.types.{TimestampNTZType, TimestampType}

import java.lang.{Integer => JInteger}
import java.util.{ArrayList => JArrayList}

import scala.collection.JavaConverters._

case class VeloxAliasTransformer(
    substraitExprName: String,
    child: ExpressionTransformer,
    original: Expression)
  extends UnaryExpressionTransformer {

  override def doTransform(context: SubstraitContext): ExpressionNode = {
    child.doTransform(context)
  }
}

case class VeloxNamedStructTransformer(
    substraitExprName: String,
    original: CreateNamedStruct,
    attributeSeq: Seq[Attribute])
  extends ExpressionTransformer {
  override def children: Seq[ExpressionTransformer] = {
    original.valExprs.map(replaceWithExpressionTransformer(_, attributeSeq))
  }
}

case class VeloxGetStructFieldTransformer(
    substraitExprName: String,
    child: ExpressionTransformer,
    ordinal: Int,
    original: GetStructField)
  extends BinaryExpressionTransformer {
  override def left: ExpressionTransformer = child
  override def right: ExpressionTransformer = LiteralTransformer(ordinal)
  override def doTransform(context: SubstraitContext): ExpressionNode = {
    val childNode = child.doTransform(context)
    childNode match {
      case node: StructLiteralNode =>
        node.getFieldLiteral(ordinal)
      case node: SelectionNode =>
        // Append the nested index to selection node.
        node.addNestedChildIdx(JInteger.valueOf(ordinal))
      case node: NullLiteralNode =>
        val nodeType =
          node.getTypeNode.asInstanceOf[StructNode].getFieldTypes.get(ordinal)
        ExpressionBuilder.makeNullLiteral(nodeType)
      case _ =>
        super.doTransform(context)
    }
  }
}

case class VeloxHashExpressionTransformer(
    substraitExprName: String,
    children: Seq[ExpressionTransformer],
    original: HashExpression[_])
  extends ExpressionTransformer {

  override def doTransform(context: SubstraitContext): ExpressionNode = {
    val seed = Literal(original.seed, original.dataType)
    val inputTypes = original.children.map(_.dataType)
    val hashName = substraitExprName match {
      case ExpressionNames.COLLATION_AWARE_HASH =>
        if (inputTypes.exists(FallbackByCollation.hasUnsupportedCollation)) {
          throw new GlutenNotSupportException("Velox hash does not support non-binary collations")
        }
        ExpressionNames.MURMUR3HASH
      case _ => substraitExprName
    }
    val nodes = (LiteralTransformer(seed) +: children).map(_.doTransform(context)).asJava
    val childrenTypes = seed.dataType +: inputTypes
    val functionName =
      ConverterUtils.makeFuncName(hashName, childrenTypes, FunctionConfig.OPT)
    val functionId = context.registerFunction(functionName)
    val typeNode = ConverterUtils.getTypeNode(original.dataType, original.nullable)
    ExpressionBuilder.makeScalarFunction(functionId, nodes, typeNode)
  }
}

case class ToUnixTimestampTransformer(
    substraitExprName: String,
    timeExpTransformer: ExpressionTransformer,
    formatTransformer: ExpressionTransformer,
    original: Expression)
  extends ExpressionTransformer {

  override def children: Seq[ExpressionTransformer] = {
    timeExpTransformer.dataType match {
      case _: TimestampType => Seq(timeExpTransformer)
      case TimestampNTZType => Seq(timeExpTransformer)
      case _ => Seq(timeExpTransformer, formatTransformer)
    }
  }
}

/**
 * Transformer for Spark's `from_json`. Velox matches JSON keys against the field names of the
 * result type exactly (as Spark does), so the struct field names must not be lowercased.
 */
case class VeloxFromJsonTransformer(
    substraitExprName: String,
    children: Seq[ExpressionTransformer],
    original: Expression)
  extends ExpressionTransformer {
  override def doTransform(context: SubstraitContext): ExpressionNode = {
    val funcName: String =
      ConverterUtils.makeFuncName(substraitExprName, original.children.map(_.dataType))
    val functionId = context.registerFunction(funcName)
    val childNodes = new JArrayList[ExpressionNode]()
    children.foreach(c => childNodes.add(c.doTransform(context)))
    val typeNode =
      ConverterUtils.getTypeNode(dataType, nullable, preserveStructFieldNames = true)
    ExpressionBuilder.makeScalarFunction(functionId, childNodes, typeNode)
  }
}
