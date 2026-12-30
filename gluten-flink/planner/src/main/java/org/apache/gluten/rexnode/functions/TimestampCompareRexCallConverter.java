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
package org.apache.gluten.rexnode.functions;

import org.apache.gluten.rexnode.RexConversionContext;
import org.apache.gluten.rexnode.RexNodeConverter;
import org.apache.gluten.rexnode.ValidationResult;

import io.github.zhztheplayer.velox4j.expression.CallTypedExpr;
import io.github.zhztheplayer.velox4j.expression.ConstantTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;
import io.github.zhztheplayer.velox4j.type.BigIntType;
import io.github.zhztheplayer.velox4j.type.TimestampType;
import io.github.zhztheplayer.velox4j.variant.BigIntValue;

import org.apache.calcite.rex.RexCall;

import java.util.List;

/**
 * Converts a comparison between two timestamps to the velox comparison over the timestamp values.
 * An earlier path cast both operands to BIGINT first, which drops the fraction of a second:
 * timestamps that differ only below one second compared equal.
 *
 * <p>Flink compares timestamps regardless of their declared precisions while velox requires one
 * type on both sides, so the lower-precision side is retyped to the higher precision.
 */
class TimestampCompareRexCallConverter extends BaseRexCallConverter {

  TimestampCompareRexCallConverter(String functionName) {
    super(functionName);
  }

  static boolean comparesTimestamps(RexCall callNode) {
    return callNode.getOperands().stream()
        .allMatch(param -> RexNodeConverter.toType(param.getType()) instanceof TimestampType);
  }

  @Override
  public ValidationResult isSuitable(RexCall callNode, RexConversionContext context) {
    return comparesTimestamps(callNode)
        ? ValidationResult.success()
        : ValidationResult.failure("Operands are not both timestamps");
  }

  @Override
  public TypedExpr toTypedExpr(RexCall callNode, RexConversionContext context) {
    List<TypedExpr> params = alignPrecisions(getParams(callNode, context));
    if ("notequalto".equals(functionName)) {
      // velox has no not-equal comparison over timestamps; a <> b is NOT(a = b).
      TypedExpr equality = new CallTypedExpr(getResultType(callNode), params, "equalto");
      return new CallTypedExpr(getResultType(callNode), List.of(equality), "not");
    }
    return new CallTypedExpr(getResultType(callNode), params, functionName);
  }

  // truncate_timestamp keeps the value when retyping to a higher precision.
  private static List<TypedExpr> alignPrecisions(List<TypedExpr> params) {
    if (params.size() != 2
        || !(params.get(0).getReturnType() instanceof TimestampType)
        || !(params.get(1).getReturnType() instanceof TimestampType)) {
      return params;
    }
    TimestampType left = (TimestampType) params.get(0).getReturnType();
    TimestampType right = (TimestampType) params.get(1).getReturnType();
    if (left.getPrecision() == right.getPrecision()) {
      return params;
    }
    int precision = Math.max(left.getPrecision(), right.getPrecision());
    return List.of(retype(params.get(0), left, precision), retype(params.get(1), right, precision));
  }

  private static TypedExpr retype(TypedExpr expr, TimestampType type, int precision) {
    return type.getPrecision() == precision
        ? expr
        : new CallTypedExpr(
            new TimestampType(precision, type.isLocalZoned()),
            List.of(
                expr,
                new ConstantTypedExpr(new BigIntType(), new BigIntValue((long) precision), null)),
            "truncate_timestamp");
  }
}
