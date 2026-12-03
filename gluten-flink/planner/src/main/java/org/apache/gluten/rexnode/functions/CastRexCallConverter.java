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

import io.github.zhztheplayer.velox4j.expression.CallTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;

import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.type.SqlTypeName;

/**
 * Converts Flink CAST, routing the one form whose Flink semantics differ from velox's CAST once
 * {@code adjust_timestamp_to_session_timezone} is off: CAST(TIMESTAMP_LTZ AS DATE).
 *
 * <p>The planner maps Timestamp_LTZ to velox TIMESTAMP (type erased, value kept as the UTC
 * instant). Flink takes the session-zone date of that instant ({@code
 * DateTimeUtils.timestampWithLocalZoneToDate}); with the flag on, velox's CAST(... AS DATE) took
 * the session-zone date by accident of the presto fold, with it off it takes the UTC date. The
 * operand is routed by name to the flinksql {@code date_from_instant} entry — the same type-erasure
 * stopgap DATE_FORMAT uses ({@code date_format_ltz}).
 */
public class CastRexCallConverter extends BaseRexCallConverter {
  private static final String DATE_FROM_INSTANT = "date_from_instant";
  private final DefaultRexCallConverter defaultConverter = new DefaultRexCallConverter("cast");

  public CastRexCallConverter() {
    super("cast");
  }

  @Override
  public TypedExpr toTypedExpr(RexCall callNode, RexConversionContext context) {
    if (isLtzToDate(callNode)) {
      TypedExpr source = getParams(callNode, context).get(0);
      return new CallTypedExpr(
          getResultType(callNode), java.util.List.of(source), DATE_FROM_INSTANT);
    }
    return defaultConverter.toTypedExpr(callNode, context);
  }

  private static boolean isLtzToDate(RexCall callNode) {
    if (callNode.getOperands().size() != 1) {
      return false;
    }
    RexNode operand = callNode.getOperands().get(0);
    return operand.getType().getSqlTypeName() == SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE
        && callNode.getType().getSqlTypeName() == SqlTypeName.DATE;
  }
}
