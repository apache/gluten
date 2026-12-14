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

import org.apache.gluten.expression.ConverterUtils.FunctionConfig
import org.apache.gluten.expression.ExpressionConverter.replaceWithExpressionTransformer
import org.apache.gluten.substrait.`type`.StructNode
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression._

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.types.{ArrayType, BooleanType, ByteType, DataType, IntegerType, LongType, MapType, NullType, ShortType, StructType, TimestampNTZType, TimestampType}

import java.lang.{Integer => JInteger}
import java.util.{ArrayList => JArrayList}

import scala.language.existentials

case class VeloxAliasTransformer(
    substraitExprName: String,
    child: ExpressionTransformer,
    original: Expression)
  extends UnaryExpressionTransformer {

  override def doTransform(context: SubstraitContext): ExpressionNode = {
    child.doTransform(context)
  }
}

case class VeloxToJsonInputTransformer(child: ExpressionTransformer)
  extends UnaryExpressionTransformer {
  override def substraitExprName: String = "cast"
  override def original: Expression = child.original

  override def doTransform(context: SubstraitContext): ExpressionNode = {
    // Spark's struct field names are JSON keys, not case-insensitive column references.
    // Restore them by position without changing the field types or the rest of the plan.
    val inputType = ConverterUtils.getTypeNode(dataType, nullable, preserveStructFieldNames = true)
    ExpressionBuilder.makeCast(inputType, child.doTransform(context), CastNode.CastMode.LEGACY)
  }
}

object VeloxToJsonInputTransformer {
  val CAST_MATCH_STRUCT_BY_NAME: String =
    "spark.gluten.sql.columnar.backend.velox.cast_match_struct_by_name"
  val JSON_IGNORE_NULL_FIELDS: String =
    "spark.gluten.sql.columnar.backend.velox.spark.json_ignore_null_fields"

  // The raw settings are forwarded to Velox and parsed there by Folly. Recognize its boolean
  // spellings here so validation can fall back on unknown values without changing forwarding.
  private val FalseValues = """(?i)[ \t-\r]*(?:0+|false|f|no|n|off)[ \t-\r]*""".r
  private val TrueValues = """(?i)[ \t-\r]*(?:0*1|true|t|yes|y|on)[ \t-\r]*""".r

  def parseFollyBoolean(value: String): Option[Boolean] = {
    if (FalseValues.pattern.matcher(value).matches()) {
      Some(false)
    } else if (TrueValues.pattern.matcher(value).matches()) {
      Some(true)
    } else {
      None
    }
  }

  // Only widen offload to schemas whose JSON representation is safe to preserve by position.
  // In particular, Velox serializes decimals, malformed UTF-8, existence defaults and complex
  // map keys differently from Spark. This does not change the existing no-rename path.
  def supportsSchemaForRename(dataType: DataType): Boolean = dataType match {
    case struct: StructType =>
      struct.forall {
        field =>
          !field.metadata.contains("EXISTS_DEFAULT") && supportsSchemaForRename(field.dataType)
      }
    case ArrayType(elementType, _) => supportsSchemaForRename(elementType)
    case MapType(keyType, valueType, _) =>
      isSupportedScalar(keyType) && supportsSchemaForRename(valueType)
    case NullType => true
    case other => isSupportedScalar(other)
  }

  private def isSupportedScalar(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType => true
    case _ => false
  }

  def hasFieldName(dataType: DataType)(matches: String => Boolean): Boolean = dataType match {
    case struct: StructType =>
      struct.exists(field => matches(field.name) || hasFieldName(field.dataType)(matches))
    case ArrayType(elementType, _) => hasFieldName(elementType)(matches)
    case MapType(keyType, valueType, _) =>
      hasFieldName(keyType)(matches) || hasFieldName(valueType)(matches)
    case _ => false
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
    // As of Spark 3.3, there are 3 kinds of HashExpression.
    // HiveHash is not supported in native backend and will fail native validation.
    val (seedNode, seedType) = original match {
      case XxHash64(_, seed) =>
        (ExpressionBuilder.makeLongLiteral(seed), LongType)
      case Murmur3Hash(_, seed) =>
        (ExpressionBuilder.makeIntLiteral(seed), IntegerType)
      case HiveHash(_) =>
        (ExpressionBuilder.makeIntLiteral(0), IntegerType)
    }
    val nodes = new JArrayList[ExpressionNode]()
    // Seed as the first argument
    nodes.add(seedNode)
    children.foreach(
      expression => {
        nodes.add(expression.doTransform(context))
      })
    val childrenTypes = seedType +: original.children.map(child => child.dataType)
    val functionName =
      ConverterUtils.makeFuncName(substraitExprName, childrenTypes, FunctionConfig.OPT)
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
