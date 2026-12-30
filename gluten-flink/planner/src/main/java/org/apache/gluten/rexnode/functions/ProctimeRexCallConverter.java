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
import io.github.zhztheplayer.velox4j.expression.TypedExpr;

import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;

import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;

import java.util.Collections;
import java.util.List;

/**
 * Converts Flink's PROCTIME() to the velox flinksql now function: the current instant, typed
 * TIMESTAMP_LTZ(3) as Flink declares it.
 *
 * <p>The planner wraps PROCTIME() in PROCTIME_MATERIALIZE; a PROCTIME_MATERIALIZE over a proctime
 * attribute keeps the attribute's own value.
 */
class ProctimeRexCallConverter extends BaseRexCallConverter {

  ProctimeRexCallConverter() {
    super("now");
  }

  @Override
  public ValidationResult isSuitable(RexCall callNode, RexConversionContext context) {
    if (callNode.getOperands().size() > 1) {
      return ValidationResult.failure(
          String.format(
              "PROCTIME expects at most 1 operand, but found: %s",
              getFunctionProtoTypeName(callNode)));
    }
    return ValidationResult.success();
  }

  @Override
  public TypedExpr toTypedExpr(RexCall callNode, RexConversionContext context) {
    List<RexNode> operands = callNode.getOperands();
    if (operands.size() == 1 && !isProctimeCall(operands.get(0))) {
      return RexNodeConverter.toTypedExpr(operands.get(0), context);
    }
    return new CallTypedExpr(getResultType(callNode), Collections.emptyList(), functionName);
  }

  private static boolean isProctimeCall(RexNode node) {
    return node instanceof RexCall
        && FlinkSqlOperatorTable.PROCTIME
            .getName()
            .equals(((RexCall) node).getOperator().getName());
  }
}
