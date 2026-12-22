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

import java.util.Map;

/**
 * Converts Flink CAST, routing the forms whose Flink semantics differ from velox's generic CAST
 * once {@code adjust_timestamp_to_session_timezone} is off. The planner maps Timestamp_LTZ to velox
 * TIMESTAMP (type erased, value kept as the UTC instant), and the generic CAST's presto hooks only
 * apply the session timezone with that flag on — so every conversion that needs a zone for an LTZ
 * operand or result is routed by name, by Flink source/target type, to a flinksql entry that reads
 * the session timezone directly:
 *
 * <ul>
 *   <li>CAST(TIMESTAMP_LTZ AS DATE) → {@code date_from_instant} (session-zone date of the instant)
 *   <li>CAST(TIMESTAMP_LTZ AS VARCHAR) → {@code ltz_to_string} (instant rendered in the session
 *       timezone, Flink's TIMESTAMP_LTZ string form)
 *   <li>CAST(VARCHAR AS TIMESTAMP_LTZ) → {@code string_to_ltz} (session wall clock parsed into the
 *       instant; strings with their own offset keep it)
 *   <li>CAST(TIMESTAMP_LTZ AS TIMESTAMP) → {@code ltz_to_timestamp} (the instant's session-timezone
 *       wall clock; Flink's timestampWithLocalZoneToTimestamp)
 *   <li>CAST(TIMESTAMP AS TIMESTAMP_LTZ) → {@code timestamp_to_ltz} (the instant denoted by the
 *       session-timezone wall clock; Flink's timestampToTimestampWithLocalZone)
 * </ul>
 *
 * <p>Every other CAST keeps the default conversion. These routes are the same type-erasure stopgap
 * DATE_FORMAT uses ({@code date_format_ltz}).
 */
public class CastRexCallConverter extends BaseRexCallConverter {
  private static final String LTZ = "TIMESTAMP_WITH_LOCAL_TIME_ZONE";

  /** Flink source type -> Flink target type -> flinksql entry reading the session timezone. */
  private static final Map<String, Map<String, String>> LTZ_ROUTES =
      Map.of(
          LTZ,
          Map.of(
              "DATE", "date_from_instant",
              "VARCHAR", "ltz_to_string",
              "CHAR", "ltz_to_string",
              "TIMESTAMP", "ltz_to_timestamp"),
          "VARCHAR",
          Map.of(LTZ, "string_to_ltz"),
          "CHAR",
          Map.of(LTZ, "string_to_ltz"),
          // The no-timezone TIMESTAMP as a source: only its cast to LTZ needs a
          // route (the wall clock read in the session zone); every other cast
          // from it keeps the default wall-clock conversion.
          "TIMESTAMP",
          Map.of(LTZ, "timestamp_to_ltz"));

  private final DefaultRexCallConverter defaultConverter = new DefaultRexCallConverter("cast");

  public CastRexCallConverter() {
    super("cast");
  }

  @Override
  public TypedExpr toTypedExpr(RexCall callNode, RexConversionContext context) {
    if (callNode.getOperands().size() == 1) {
      RexNode operand = callNode.getOperands().get(0);
      String source = operand.getType().getSqlTypeName().getName();
      String target = callNode.getType().getSqlTypeName().getName();
      String route = LTZ_ROUTES.getOrDefault(source, Map.of()).get(target);
      if (route != null) {
        TypedExpr sourceExpr = getParams(callNode, context).get(0);
        return new CallTypedExpr(getResultType(callNode), java.util.List.of(sourceExpr), route);
      }
    }
    return defaultConverter.toTypedExpr(callNode, context);
  }
}
