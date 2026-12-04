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

import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, BinaryComparison, EqualNullSafe, Expression, In, InSet, Literal => SparkLiteral, Not, Or}
import org.apache.spark.sql.types.BinaryType

import com.google.protobuf.ByteString
import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions.PaimonSplitReadSpec
import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions.PaimonSplitReadSpec.{PredicateField, PredicateNode}
import org.apache.paimon.data.{BinaryString, Decimal, Timestamp}
import org.apache.paimon.predicate.{CompoundPredicate, LeafPredicate, Predicate}
import org.apache.paimon.types.{DataType, DataTypeRoot, DecimalType, LocalZonedTimestampType, RowType, TimestampType}

import scala.collection.JavaConverters._

/** Encode scan predicates using field indices in the SDK read projection. */
private[execution] object PaimonPredicateConverter {
  def referencesAny(predicate: Predicate, names: Set[String]): Boolean = predicate match {
    case group: CompoundPredicate => group.children().asScala.exists(referencesAny(_, names))
    case leaf: LeafPredicate => leaf.fieldNames().asScala.exists(names.contains)
    case _ => true
  }

  def addPredicates(
      spec: PaimonSplitReadSpec.Builder,
      rowType: RowType,
      dataFilters: Seq[Predicate],
      scanFilters: Seq[Expression]): Unit = {
    val fields = spec.getReadFieldsList.asScala.map(name => rowType.getField(name))
    fields.foreach(field => spec.addPredicateFields(fieldType(field.`type`())))
    val indices = fields.iterator.map(_.name()).zipWithIndex.toMap
    dataFilters.flatMap(encode(_, indices)).foreach(p => spec.addPredicates(p))
    val binaryFields = indices.filter {
      case (_, index) =>
        fields(index).`type`().isAnyOf(DataTypeRoot.BINARY, DataTypeRoot.VARBINARY)
    }
    if (binaryFields.nonEmpty) {
      scanFilters.flatMap(binaryFilter(_, binaryFields)).foreach(p => spec.addPredicates(p))
    }
  }

  private def fieldType(t: DataType): PredicateField = {
    val result = PredicateField.newBuilder().setTypeRoot(t.getTypeRoot.name())
    t match {
      case d: DecimalType => result.setPrecision(d.getPrecision).setScale(d.getScale)
      case ts: TimestampType => result.setPrecision(ts.getPrecision)
      case ts: LocalZonedTimestampType => result.setPrecision(ts.getPrecision)
      case _ =>
    }
    result.build()
  }

  // Every branch of an OR must contribute. A partial AND is a necessary condition.
  private def compound(
      function: String,
      children: Seq[Option[PredicateNode]]): Option[PredicateNode] = {
    val terms = children.flatten
    if (terms.isEmpty || (function != "AND" && terms.size != children.size)) None
    else Some(PredicateNode.newBuilder().setFunction(function).addAllChildren(terms.asJava).build())
  }

  private def encode(p: Predicate, indices: Map[String, Int]): Option[PredicateNode] = p match {
    case group: CompoundPredicate =>
      compound(group.function().toJson, group.children().asScala.toSeq.map(encode(_, indices)))
    case leaf: LeafPredicate =>
      for {
        field <- Option(leaf.fieldRefOptional().orElse(null))
        index <- indices.get(field.name())
        node <-
          leafNode(index, leaf.function().toJson, Option(leaf.literals()).toSeq.flatMap(_.asScala))
      } yield node
    case _ => None
  }

  private def leafNode(index: Int, function: String, values: Seq[Any]): Option[PredicateNode] = {
    val literals = values.map(literal)
    if (literals.exists(_.isEmpty)) None
    else Some(PredicateNode.newBuilder().setFunction(function).setFieldIndex(index)
      .addAllLiterals(literals.flatten.asJava).build())
  }

  // Paimon Spark 1.4's V2 filter converter omits binary literals. Gluten can still see
  // direct comparisons on the scan. Keep a disjunction intact and leave computed values to Spark.
  def binaryFilter(expr: Expression, indices: Map[String, Int]): Option[PredicateNode] = {
    def leaf(a: AttributeReference, fn: String, values: Seq[Array[Byte]]): Option[PredicateNode] =
      indices.get(a.name).flatMap(index => leafNode(index, fn, values))
    def comparison(
        a: AttributeReference,
        bytes: Array[Byte],
        symbol: String,
        reverse: Boolean): Option[PredicateNode] = {
      val fn = symbol match {
        case "=" | "<=>" => "EQUAL"
        case "<" => if (reverse) "GREATER_THAN" else "LESS_THAN"
        case ">" => if (reverse) "LESS_THAN" else "GREATER_THAN"
        case "<=" => if (reverse) "GREATER_OR_EQUAL" else "LESS_OR_EQUAL"
        case ">=" => if (reverse) "LESS_OR_EQUAL" else "GREATER_OR_EQUAL"
        case _ => return None
      }
      leaf(a, fn, Seq(bytes))
    }
    expr match {
      case c: BinaryComparison => (c.left, c.right) match {
          case (a: AttributeReference, SparkLiteral(v: Array[Byte], BinaryType)) =>
            comparison(a, v, c.symbol, reverse = false)
          case (SparkLiteral(v: Array[Byte], BinaryType), a: AttributeReference) =>
            comparison(a, v, c.symbol, reverse = true)
          case _ => None
        }
      case In(a: AttributeReference, list) =>
        val values = list.collect { case SparkLiteral(v: Array[Byte], BinaryType) => v }
        if (values.size == list.size && values.nonEmpty) leaf(a, "IN", values) else None
      case InSet(a: AttributeReference, set) =>
        val values = set.iterator.collect { case v: Array[Byte] => v }.toVector
        if (values.size == set.size && values.nonEmpty) leaf(a, "IN", values) else None
      case Not(inner) => binaryFilter(inner, indices).flatMap {
          child =>
            child.getFunction match {
              case "EQUAL" =>
                val different = child.toBuilder.setFunction("NOT_EQUAL").build()
                // NOT (x <=> non-null literal) also matches a null x.
                if (inner.isInstanceOf[EqualNullSafe]) {
                  val isNull = child.toBuilder.clearLiterals().setFunction("IS_NULL")
                  Some(PredicateNode.newBuilder().setFunction("OR").addChildren(different)
                    .addChildren(isNull).build())
                } else Some(different)
              case "IN" => Some(child.toBuilder.setFunction("NOT_IN").build())
              case _ => None
            }
        }
      case And(left, right) =>
        compound("AND", Seq(binaryFilter(left, indices), binaryFilter(right, indices)))
      case Or(left, right) =>
        compound("OR", Seq(binaryFilter(left, indices), binaryFilter(right, indices)))
      case _ => None
    }
  }

  private def literal(value: Any): Option[PredicateNode.Literal] = {
    val b = PredicateNode.Literal.newBuilder()
    value match {
      case x: Boolean => b.setBoolean(x)
      case x: Byte => b.setInteger(x.toLong)
      case x: Short => b.setInteger(x.toLong)
      case x: Int => b.setInteger(x.toLong)
      case x: Long => b.setInteger(x)
      case x: Float => b.setFp32(x)
      case x: Double => b.setFp64(x)
      case x: BinaryString => b.setBytesValue(ByteString.copyFrom(x.toBytes))
      case x: Array[Byte] => b.setBytesValue(ByteString.copyFrom(x))
      case x: Decimal => b.setBytesValue(ByteString.copyFrom(x.toUnscaledBytes))
      case x: Timestamp =>
        b.setTimestamp(PredicateNode.TimestampValue.newBuilder()
          .setEpochMillis(x.getMillisecond).setNanosOfMillisecond(x.getNanoOfMillisecond))
      case _ => return None
    }
    Some(b.build())
  }
}
