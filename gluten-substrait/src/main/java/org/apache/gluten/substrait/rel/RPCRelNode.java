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
package org.apache.gluten.substrait.rel;

import org.apache.gluten.substrait.expression.ExpressionNode;
import org.apache.gluten.substrait.extensions.AdvancedExtensionNode;
import org.apache.gluten.substrait.type.TypeNode;

import io.substrait.proto.RPCRel;
import io.substrait.proto.Rel;
import io.substrait.proto.RelCommon;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Calls an asynchronous RPC function on each input row. The output is the input columns followed by
 * one result column of {@code outputType}. Arguments must be field references or literals.
 */
public class RPCRelNode implements RelNode, Serializable {
  private final RelNode input;
  private final String functionName;
  private final List<ExpressionNode> arguments = new ArrayList<>();
  private final TypeNode outputType;
  private final RPCRel.StreamingMode streamingMode;
  private final int dispatchBatchSize;
  private final AdvancedExtensionNode extensionNode;

  public RPCRelNode(
      RelNode input,
      String functionName,
      List<ExpressionNode> arguments,
      TypeNode outputType,
      RPCRel.StreamingMode streamingMode,
      int dispatchBatchSize) {
    this(input, functionName, arguments, outputType, streamingMode, dispatchBatchSize, null);
  }

  public RPCRelNode(
      RelNode input,
      String functionName,
      List<ExpressionNode> arguments,
      TypeNode outputType,
      RPCRel.StreamingMode streamingMode,
      int dispatchBatchSize,
      AdvancedExtensionNode extensionNode) {
    this.input = input;
    this.functionName = functionName;
    this.arguments.addAll(arguments);
    this.outputType = outputType;
    this.streamingMode = streamingMode;
    this.dispatchBatchSize = dispatchBatchSize;
    this.extensionNode = extensionNode;
  }

  @Override
  public Rel toProtobuf() {
    RelCommon.Builder relCommonBuilder = RelCommon.newBuilder();
    relCommonBuilder.setDirect(RelCommon.Direct.newBuilder());

    RPCRel.Builder rpcBuilder = RPCRel.newBuilder();
    rpcBuilder.setCommon(relCommonBuilder.build());
    if (input != null) {
      rpcBuilder.setInput(input.toProtobuf());
    }
    rpcBuilder.setFunctionName(functionName);
    for (ExpressionNode argument : arguments) {
      rpcBuilder.addArguments(argument.toProtobuf());
    }
    rpcBuilder.setOutputType(outputType.toProtobuf());
    rpcBuilder.setStreamingMode(streamingMode);
    rpcBuilder.setDispatchBatchSize(dispatchBatchSize);
    if (extensionNode != null) {
      rpcBuilder.setAdvancedExtension(extensionNode.toProtobuf());
    }

    Rel.Builder builder = Rel.newBuilder();
    builder.setRpc(rpcBuilder.build());
    return builder.build();
  }

  @Override
  public List<RelNode> childNodes() {
    return Collections.singletonList(input);
  }
}
