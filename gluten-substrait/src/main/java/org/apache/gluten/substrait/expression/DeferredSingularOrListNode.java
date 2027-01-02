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
package org.apache.gluten.substrait.expression;

import org.apache.gluten.expression.ConverterUtils;
import org.apache.gluten.substrait.type.TypeNode;

import io.substrait.proto.Expression;
import org.apache.spark.sql.types.DataType;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/**
 * A SingularOrList expression node that keeps raw Catalyst values and builds Substrait literal
 * entries transiently in {@link #toProtobuf()} instead of retaining one {@link LiteralNode} per
 * element.
 */
public class DeferredSingularOrListNode implements ExpressionNode, Serializable {
  private final ExpressionNode value;
  private final List<Object> rawValues;
  private final DataType dataType;

  DeferredSingularOrListNode(ExpressionNode value, List<?> rawValues, DataType dataType) {
    this.value = value;
    this.rawValues = new ArrayList<>(rawValues);
    this.dataType = dataType;
  }

  @Override
  public Expression toProtobuf() {
    Expression.SingularOrList.Builder builder = Expression.SingularOrList.newBuilder();
    builder.setValue(value.toProtobuf());
    TypeNode nonNullTypeNode = null;
    TypeNode nullTypeNode = null;
    for (Object obj : rawValues) {
      TypeNode typeNode;
      if (obj == null) {
        if (nullTypeNode == null) {
          nullTypeNode = ConverterUtils.getTypeNode(dataType, true);
        }
        typeNode = nullTypeNode;
      } else {
        if (nonNullTypeNode == null) {
          nonNullTypeNode = ConverterUtils.getTypeNode(dataType, false);
        }
        typeNode = nonNullTypeNode;
      }
      LiteralNode literalNode = ExpressionBuilder.makeLiteral(obj, typeNode);
      builder.addOptions(literalNode.toProtobuf());
    }
    Expression.Builder expressionBuilder = Expression.newBuilder();
    expressionBuilder.setSingularOrList(builder);
    return expressionBuilder.build();
  }
}
