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
package org.apache.gluten.utils

import org.apache.gluten.substrait.`type`.TypeBuilder
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression.{ExpressionBuilder, ExpressionNode}
import org.apache.gluten.substrait.extensions.ExtensionBuilder
import org.apache.gluten.substrait.rel.RelBuilder

import com.google.protobuf.StringValue
import io.substrait.proto.{Rel, RPCRel}
import org.scalatest.funsuite.AnyFunSuite

import java.util.Arrays

/** Pins the RPCRel producer contract: every builder argument lands in its proto field. */
class RPCRelProtoSuite extends AnyFunSuite {

  private val readInput = RelBuilder.makeReadRelForInputIterator(
    Arrays.asList(TypeBuilder.makeI64(true), TypeBuilder.makeString(true)),
    Arrays.asList("a", "b"),
    new SubstraitContext,
    0L)

  private val arguments = Arrays.asList[ExpressionNode](
    ExpressionBuilder.makeSelection(1),
    ExpressionBuilder.makeStringLiteral("opts"))

  test("makeRPCRel round-trips through toProtobuf") {
    val context = new SubstraitContext
    val rel = RelBuilder.makeRPCRel(
      readInput,
      "demo_rpc",
      arguments,
      TypeBuilder.makeString(true),
      RPCRel.StreamingMode.BATCH,
      16,
      context,
      7L)
    val proto = rel.toProtobuf
    assert(proto.hasRpc, "Rel oneof should carry an RPCRel")
    val rpc = proto.getRpc
    assert(rpc.hasCommon && rpc.getCommon.hasDirect)
    assert(rpc.getInput.hasRead)
    assert(rpc.getFunctionName === "demo_rpc")
    assert(rpc.getArgumentsCount === 2)
    assert(rpc.getArguments(0).getSelection.getDirectReference.getStructField.getField === 1)
    assert(rpc.getArguments(1).getLiteral.getString === "opts")
    assert(rpc.getOutputType.hasString)
    assert(rpc.getStreamingMode === RPCRel.StreamingMode.BATCH)
    assert(rpc.getDispatchBatchSize === 16)
    assert(!rpc.hasAdvancedExtension)
    assert(context.registeredRelMap.containsKey(7L))

    // Serialized bytes parse back to an equal message.
    assert(Rel.parseFrom(proto.toByteArray) === proto)
  }

  test("makeRPCRel with an advanced extension keeps it") {
    val extension = ExtensionBuilder.makeAdvancedExtension(
      com.google.protobuf.Any.pack(StringValue.newBuilder().setValue("hint").build()))
    val rel = RelBuilder.makeRPCRel(
      readInput,
      "demo_rpc",
      arguments,
      TypeBuilder.makeString(true),
      RPCRel.StreamingMode.PER_ROW,
      0,
      extension,
      new SubstraitContext,
      0L)
    val rpc = rel.toProtobuf.getRpc
    assert(rpc.hasAdvancedExtension)
    assert(rpc.getAdvancedExtension.getEnhancement.is(classOf[StringValue]))
    assert(rpc.getStreamingMode === RPCRel.StreamingMode.PER_ROW)
    assert(rpc.getDispatchBatchSize === 0)
  }

  test("an unset streaming mode serializes as UNSPECIFIED") {
    val rpc = RPCRel.newBuilder().setFunctionName("f").build()
    assert(rpc.getStreamingMode === RPCRel.StreamingMode.STREAMING_MODE_UNSPECIFIED)
    assert(rpc.getStreamingMode.getNumber === 0)
  }
}
