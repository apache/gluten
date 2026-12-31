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

import io.github.zhztheplayer.velox4j.expression.CallTypedExpr;
import io.github.zhztheplayer.velox4j.expression.ConstantTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;
import io.github.zhztheplayer.velox4j.type.BigIntType;
import io.github.zhztheplayer.velox4j.type.DateType;
import io.github.zhztheplayer.velox4j.type.TimestampType;
import io.github.zhztheplayer.velox4j.type.Type;
import io.github.zhztheplayer.velox4j.type.VarCharType;
import io.github.zhztheplayer.velox4j.variant.BigIntValue;

import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;

import java.util.List;

/**
 * Converts the Flink CAST shapes that involve a timestamp type to the velox flinksql functions
 * carrying Flink's semantics (the generic velox {@code cast} follows Spark: it applies the session
 * timezone to the no-timezone type).
 *
 * <p>The CAST shapes without a timestamp type stay on the generic velox {@code cast}.
 *
 * <p>While the planner's type mapping erased a TIMESTAMP_LTZ to a velox TIMESTAMP, these routes
 * were keyed by the Flink type names with the precision passed as an explicit argument. The velox4j
 * Flink timestamp types now carry both the time-zone kind and the precision ({@code
 * FlinkTimestampType} / {@code FlinkTimestampLtzType}), so the routes read them from the operand
 * types, and cover every shape with a timestamp source or target:
 *
 * <ul>
 *   <li>timestamp to string: the wall clock, or the session-timezone wall clock of a TIMESTAMP_LTZ;
 *       the fraction keeps the declared precision.
 *   <li>string to timestamp: the string is parsed at the target precision (the fraction is floored
 *       while parsing), followed by the kind conversion for a TIMESTAMP_LTZ target.
 *   <li>date to timestamp: the date's midnight, followed by the kind conversion for a TIMESTAMP_LTZ
 *       target.
 *   <li>timestamp to timestamp: the session-timezone conversion between the two kinds, plus the
 *       target precision (a floor to a lower precision; a retyping to a higher one).
 *   <li>timestamp to date: the wall-clock date, or the session-timezone date of a TIMESTAMP_LTZ.
 * </ul>
 */
public class CastRexCallConverter extends BaseRexCallConverter {

  public CastRexCallConverter() {
    super("cast");
  }

  @Override
  public TypedExpr toTypedExpr(RexCall callNode, RexConversionContext context) {
    RexNode operand = callNode.getOperands().get(0);
    Type sourceType = RexNodeConverter.toType(operand.getType());
    Type resultType = getResultType(callNode);
    TypedExpr source = RexNodeConverter.toTypedExpr(operand, context);

    if (resultType instanceof TimestampType) {
      TimestampType target = (TimestampType) resultType;
      if (sourceType instanceof VarCharType) {
        // Flink's CAST parses the string at the target precision: the
        // fraction is floored while parsing, so no truncation follows.
        source =
            new CallTypedExpr(
                resultType,
                List.of(source, precision(target.getPrecision())),
                "string_to_timestamp");
        return convertKind(source, sourceType, resultType);
      } else if (sourceType instanceof DateType) {
        source = new CallTypedExpr(resultType, List.of(source), "date_to_timestamp");
      } else if (!(sourceType instanceof TimestampType)) {
        return new CallTypedExpr(resultType, List.of(source), functionName);
      }
      source = convertKind(source, sourceType, resultType);
      return truncate(source, sourceType, target);
    }
    if (sourceType instanceof TimestampType) {
      String toFunction = castToFunction(resultType);
      if (toFunction != null) {
        return new CallTypedExpr(resultType, List.of(source), toFunction);
      }
    }
    return new CallTypedExpr(resultType, List.of(source), functionName);
  }

  // The flinksql function of a cast from a timestamp to a string or a date, or
  // null to stay on the generic velox cast. Flink's TIME is an INTEGER in
  // velox, which these VARCHAR- and DATE-returning functions do not produce.
  private static String castToFunction(Type resultType) {
    if (resultType instanceof DateType) {
      return "timestamp_to_date";
    }
    if (resultType instanceof VarCharType) {
      return "timestamp_to_string";
    }
    return null;
  }

  private static TypedExpr convertKind(TypedExpr source, Type sourceType, Type resultType) {
    boolean fromLtz =
        sourceType instanceof TimestampType && ((TimestampType) sourceType).isLocalZoned();
    boolean toLtz = ((TimestampType) resultType).isLocalZoned();
    if (fromLtz == toLtz) {
      return source;
    }
    return new CallTypedExpr(
        resultType, List.of(source), toLtz ? "timestamp_to_ltz" : "ltz_to_timestamp");
  }

  // truncate_timestamp floors the fraction of a higher source precision. A same-kind cast to a
  // higher precision also goes through it as a value no-op: the call retypes the expression,
  // so that Flink prints the fraction with the target precision.
  private static TypedExpr truncate(TypedExpr source, Type sourceType, TimestampType target) {
    if (!(sourceType instanceof TimestampType)) {
      return source;
    }
    TimestampType sourceTimestamp = (TimestampType) sourceType;
    // A kind conversion already carries the target precision.
    boolean wideningAcrossKinds =
        sourceTimestamp.getPrecision() < target.getPrecision()
            && sourceTimestamp.isLocalZoned() != target.isLocalZoned();
    if (sourceTimestamp.getPrecision() == target.getPrecision() || wideningAcrossKinds) {
      return source;
    }
    return new CallTypedExpr(
        target, List.of(source, precision(target.getPrecision())), "truncate_timestamp");
  }

  private static ConstantTypedExpr precision(int value) {
    return new ConstantTypedExpr(new BigIntType(), new BigIntValue((long) value), null);
  }
}
