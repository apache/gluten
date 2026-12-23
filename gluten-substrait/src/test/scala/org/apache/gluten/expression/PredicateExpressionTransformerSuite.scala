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
import org.apache.gluten.substrait.expression.{DeferredSingularOrListNode, ExpressionBuilder, ExpressionNode, SingularOrListNode}

import org.apache.spark.sql.catalyst.expressions.{BoundReference, In, InSet, Literal}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import io.substrait.proto.Type
import org.scalatest.funsuite.AnyFunSuite

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}
import java.util

class PredicateExpressionTransformerSuite extends AnyFunSuite {

  private def transformInSet(values: Set[Any], dataType: DataType): ExpressionNode = {
    val ref = BoundReference(0, dataType, nullable = true)
    val child = BoundReferenceTransformer("bound_ref", ref)
    InSetTransformer(ExpressionNames.IN_SET, child, InSet(ref, values))
      .doTransform(new SubstraitContext)
  }

  private def transformIn(values: Seq[Any], dataType: DataType): ExpressionNode = {
    val ref = BoundReference(0, dataType, nullable = true)
    val child = BoundReferenceTransformer("bound_ref", ref)
    val literals = values.map(Literal(_, dataType))
    InTransformer(ExpressionNames.IN, child, In(ref, literals))
      .doTransform(new SubstraitContext)
  }

  test("InSetTransformer defers literal node construction until toProtobuf") {
    val node = transformInSet(Set(1), YearMonthIntervalType.DEFAULT)
    assert(node.isInstanceOf[DeferredSingularOrListNode])

    // Eager conversion fails during doTransform, while deferred conversion only builds literals
    // when toProtobuf() runs.
    assertThrows[GlutenNotSupportException] {
      transformIn(Seq(1), YearMonthIntervalType.DEFAULT)
    }
    assertThrows[GlutenNotSupportException] {
      node.toProtobuf
    }
  }

  test("DeferredSingularOrListNode matches eager SingularOrListNode across types and nulls") {
    val cases: Seq[(DataType, Seq[Any])] = Seq(
      (IntegerType, Seq(10, 2, null, -5, 100)),
      (LongType, Seq(100L, -1L, 0L, null)),
      (
        StringType,
        Seq(
          UTF8String.fromString("zeta"),
          UTF8String.fromString("alpha"),
          null,
          UTF8String.fromString("mid"))),
      (
        DecimalType(10, 2),
        Seq(Decimal(12345L, 10, 2), Decimal(-50L, 10, 2), null, Decimal(0L, 10, 2))),
      (BinaryType, Seq(Array[Byte](1, 2), Array[Byte](3), null)),
      (BooleanType, Seq(true, false, null)),
      (DoubleType, Seq(3.5d, -1.25d, null)),
      (DateType, Seq(19000, 18000, null)),
      (TimestampType, Seq(1700000000000000L, 1600000000000000L, null)),
      (
        ArrayType(IntegerType),
        Seq(
          new GenericArrayData(Array(2, 3)),
          new GenericArrayData(Array(1)),
          new GenericArrayData(Array.empty[Int]),
          null)),
      (
        MapType(StringType, IntegerType),
        Seq(
          ArrayBasedMapData(Array(UTF8String.fromString("k")), Array(1)),
          ArrayBasedMapData(Array.empty[UTF8String], Array.empty[Int]),
          null))
    )

    cases.foreach {
      case (dataType, values) =>
        val deferred = transformInSet(values.toSet, dataType)
        val eager = transformIn(values, dataType)
        assert(deferred.isInstanceOf[DeferredSingularOrListNode])
        assert(eager.isInstanceOf[SingularOrListNode])

        val deferredProto = deferred.toProtobuf
        assert(deferredProto === eager.toProtobuf)

        val options = deferredProto.getSingularOrList.getOptionsList
        assert(options.size() === values.size)
        val nullOption = options.stream().filter(_.getLiteral.hasNull).findFirst()
        assert(nullOption.isPresent)
        assert(ConverterUtils.isNullable(getNullability(nullOption.get().getLiteral.getNull)))
    }
  }

  test("DeferredSingularOrListNode handles empty and null-only sets") {
    val emptyDeferred = transformInSet(Set.empty, IntegerType)
    val emptyEager = transformIn(Seq.empty, IntegerType)
    assert(emptyDeferred.toProtobuf === emptyEager.toProtobuf)
    assert(emptyDeferred.toProtobuf.getSingularOrList.getOptionsCount === 0)

    Seq(IntegerType, NullType).foreach {
      dataType =>
        val nullOnlyDeferred = transformInSet(Set(null), dataType)
        val nullOnlyEager = transformIn(Seq(null), dataType)
        val proto = nullOnlyDeferred.toProtobuf
        assert(proto === nullOnlyEager.toProtobuf)
        assert(proto.getSingularOrList.getOptionsCount === 1)
        assert(proto.getSingularOrList.getOptions(0).getLiteral.hasNull)
    }
  }

  test("DeferredSingularOrListNode is idempotent, copies input list defensively, and serializes") {
    val rawValues = new util.ArrayList[Object]()
    rawValues.add(UTF8String.fromString("a"))
    rawValues.add(null)
    rawValues.add(UTF8String.fromString("b"))

    val node = ExpressionBuilder.makeDeferredSingularOrListNode(
      ExpressionBuilder.makeSelection(0),
      rawValues,
      StringType)

    // Mutating the caller's list after construction must not affect serialization.
    rawValues.clear()

    val first = node.toProtobuf
    val second = node.toProtobuf
    assert(first === second)
    assert(first.getSingularOrList.getOptionsCount === 3)
    assert(first.getSingularOrList.getOptions(0).getLiteral.getString === "a")
    assert(first.getSingularOrList.getOptions(1).getLiteral.hasNull)
    assert(first.getSingularOrList.getOptions(2).getLiteral.getString === "b")

    val baos = new ByteArrayOutputStream()
    val oos = new ObjectOutputStream(baos)
    try {
      oos.writeObject(node)
    } finally {
      oos.close()
    }
    val ois = new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray))
    val roundTripped =
      try {
        ois.readObject().asInstanceOf[DeferredSingularOrListNode]
      } finally {
        ois.close()
      }
    assert(roundTripped.toProtobuf === first)
  }

  test("DeferredSingularOrListNode preserves deterministic order on large InSet") {
    val values: Set[Any] = (0 until 10000).map(Int.box).toSet
    val node = transformInSet(values, IntegerType)
    assert(node.isInstanceOf[DeferredSingularOrListNode])

    val proto = node.toProtobuf
    val options = proto.getSingularOrList.getOptionsList
    assert(options.size() === 10000)
    val expected = (0 until 10000).sortBy(_.toString)
    assert((0 until 10000).forall(i => options.get(i).getLiteral.getI32 == expected(i)))
  }

  private def getNullability(substraitType: Type): Type.Nullability = {
    substraitType.getKindCase match {
      case Type.KindCase.BOOL => substraitType.getBool.getNullability
      case Type.KindCase.I32 => substraitType.getI32.getNullability
      case Type.KindCase.I64 => substraitType.getI64.getNullability
      case Type.KindCase.FP64 => substraitType.getFp64.getNullability
      case Type.KindCase.STRING => substraitType.getString.getNullability
      case Type.KindCase.BINARY => substraitType.getBinary.getNullability
      case Type.KindCase.DATE => substraitType.getDate.getNullability
      case Type.KindCase.PRECISION_TIMESTAMP_TZ =>
        substraitType.getPrecisionTimestampTz.getNullability
      case Type.KindCase.DECIMAL => substraitType.getDecimal.getNullability
      case Type.KindCase.LIST => substraitType.getList.getNullability
      case Type.KindCase.MAP => substraitType.getMap.getNullability
      case other => fail(s"Unexpected Substrait type kind: $other")
    }
  }
}
