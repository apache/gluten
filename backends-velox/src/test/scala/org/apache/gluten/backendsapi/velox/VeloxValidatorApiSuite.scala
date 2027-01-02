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
package org.apache.gluten.backendsapi.velox

import org.apache.spark.sql.catalyst.expressions.{BoundReference, Cast, EvalMode}
import org.apache.spark.sql.types._

import org.scalatest.funsuite.AnyFunSuite

class VeloxValidatorApiSuite extends AnyFunSuite {

  test("ANSI complex-type casts fall back on narrowing but not widening") {
    val validator = new VeloxValidatorApi
    def supported(from: DataType, to: DataType, mode: EvalMode.Value): Boolean = {
      val cast = Cast(BoundReference(0, from, nullable = true), to, None, mode)
      validator.doExprValidate("cast", cast)
    }

    for (
      (wide, narrow) <- Seq(
        ArrayType(LongType) -> ArrayType(IntegerType),
        MapType(StringType, LongType) -> MapType(StringType, IntegerType),
        new StructType().add("v", LongType) -> new StructType().add("v", IntegerType)
      )
    ) {
      assert(!supported(wide, narrow, EvalMode.ANSI))
      assert(supported(narrow, wide, EvalMode.ANSI))
      assert(supported(wide, narrow, EvalMode.LEGACY))
      assert(supported(wide, narrow, EvalMode.TRY))
    }
    assert(supported(LongType, IntegerType, EvalMode.ANSI))
  }

  test("struct values with no fields, or whose fields are all VOID, are not supported") {
    val voidOnly = new StructType().add("v", NullType)
    for (
      dataType <- Seq(
        voidOnly,
        new StructType(),
        new StructType().add("n", voidOnly),
        ArrayType(voidOnly),
        MapType(StringType, new StructType()))
    ) {
      val schema = new StructType().add("a", dataType)
      assert(VeloxValidatorApi.validateSchema(schema).isDefined, schema)
    }
    // A row schema with no columns, or VOID columns only (SELECT null AS x), is supported.
    for (
      schema <- Seq(
        new StructType(),
        voidOnly,
        new StructType().add("x", NullType).add("y", NullType),
        new StructType().add("a", voidOnly.add("c", IntegerType)))
    ) {
      assert(VeloxValidatorApi.validateSchema(schema).isEmpty, schema)
    }
  }
}
