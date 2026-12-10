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
import io.github.zhztheplayer.velox4j.expression.CastTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;

import org.apache.flink.table.planner.calcite.FlinkRexBuilder;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;

import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeName;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class RexCallConverterFactoryTest {

  private static FlinkTypeFactory typeFactory;
  private static RexBuilder rexBuilder;
  private static RexConversionContext context;

  @BeforeAll
  public static void setUp() {
    typeFactory =
        new FlinkTypeFactory(
            Thread.currentThread().getContextClassLoader(), FlinkTypeSystem.INSTANCE);
    rexBuilder = new FlinkRexBuilder(typeFactory);
    context = new RexConversionContext(Collections.emptyList());
  }

  /**
   * A one-operand "-" is the Flink unary minus; it must resolve to the negate converter and emit a
   * same-typed negate call.
   */
  @Test
  public void testUnaryMinusResolvesWithSingleOperand() {
    SqlFunction minus =
        new SqlFunction(
            "-",
            SqlKind.OTHER_FUNCTION,
            ReturnTypes.ARG0,
            null,
            OperandTypes.NUMERIC,
            SqlFunctionCategory.NUMERIC);
    RexNode operand =
        rexBuilder.makeLiteral(7, typeFactory.createSqlType(SqlTypeName.INTEGER), false);
    RexCall call = (RexCall) rexBuilder.makeCall(minus, operand);
    RexCallConverter converter = RexCallConverterFactory.getConverter(call, context);
    assertThat(converter).isInstanceOf(UnaryMinusRexCallConverter.class);
    TypedExpr expr = converter.toTypedExpr(call, context);
    assertThat(expr).isInstanceOf(CallTypedExpr.class);
    assertThat(((CallTypedExpr) expr).getFunctionName()).isEqualTo("negate");
    assertThat(expr.getInputs()).hasSize(1);
  }

  /** A two-operand "-" over decimals still resolves to the decimal arithmetic converter. */
  @Test
  public void testBinaryDecimalMinusResolvesToDecimalConverter() {
    SqlFunction minus =
        new SqlFunction(
            "-",
            SqlKind.OTHER_FUNCTION,
            ReturnTypes.ARG0,
            null,
            OperandTypes.NUMERIC,
            SqlFunctionCategory.NUMERIC);
    RexNode left =
        rexBuilder.makeExactLiteral(
            new BigDecimal("12.34"), typeFactory.createSqlType(SqlTypeName.DECIMAL, 10, 2));
    RexNode right =
        rexBuilder.makeExactLiteral(
            new BigDecimal("1.00"), typeFactory.createSqlType(SqlTypeName.DECIMAL, 10, 2));
    RexCall call = (RexCall) rexBuilder.makeCall(minus, left, right);
    RexCallConverter converter = RexCallConverterFactory.getConverter(call, context);
    assertThat(converter).isInstanceOf(DecimalArithmeticOperatorRexCallConverters.class);
  }

  /**
   * FLOOR over a DECIMAL resolves through the numeric-only converter: the operand guard accepts
   * DECIMAL (velox's flinksql floor/ceil cover decimal(p, s) -> decimal(p, 0)), so the decimal form
   * is no longer rejected at planning time.
   */
  @Test
  public void testFloorDecimalResolvesToNumericOnlyConverter() {
    RexNode operand =
        rexBuilder.makeExactLiteral(
            new BigDecimal("55.67"), typeFactory.createSqlType(SqlTypeName.DECIMAL, 10, 2));
    RexCall call = (RexCall) rexBuilder.makeCall(SqlStdOperatorTable.FLOOR, operand);
    RexCallConverter converter = RexCallConverterFactory.getConverter(call, context);
    assertThat(converter).isInstanceOf(NumericOnlyRexCallConverter.class);
    TypedExpr expr = converter.toTypedExpr(call, context);
    assertThat(expr).isInstanceOf(CallTypedExpr.class);
    assertThat(((CallTypedExpr) expr).getFunctionName()).isEqualTo("floor");
  }

  /** Unary minus over a DECIMAL resolves through the negate converter (guard accepts DECIMAL). */
  @Test
  public void testUnaryMinusDecimalResolvesToNegateConverter() {
    SqlFunction minus =
        new SqlFunction(
            "-",
            SqlKind.OTHER_FUNCTION,
            ReturnTypes.ARG0,
            null,
            OperandTypes.NUMERIC,
            SqlFunctionCategory.NUMERIC);
    RexNode operand =
        rexBuilder.makeExactLiteral(
            new BigDecimal("-12.34"), typeFactory.createSqlType(SqlTypeName.DECIMAL, 10, 2));
    RexCall call = (RexCall) rexBuilder.makeCall(minus, operand);
    RexCallConverter converter = RexCallConverterFactory.getConverter(call, context);
    assertThat(converter).isInstanceOf(UnaryMinusRexCallConverter.class);
  }

  /**
   * ROUND over a decimal narrows the scale by the (value-dependent) second argument, which a velox
   * signature cannot express; the converter must emit a same-typed round call wrapped in a cast to
   * Flink's inferred result type.
   */
  @Test
  public void testRoundDecimalEmitsPostCast() {
    RexNode operand =
        rexBuilder.makeExactLiteral(
            new BigDecimal("55.67"), typeFactory.createSqlType(SqlTypeName.DECIMAL, 10, 2));
    RexCall call = (RexCall) rexBuilder.makeCall(FlinkSqlOperatorTable.ROUND, operand);
    RexCallConverter converter = RexCallConverterFactory.getConverter(call, context);
    assertThat(converter).isInstanceOf(DecimalPostCastRexCallConverter.class);
    TypedExpr expr = converter.toTypedExpr(call, context);
    assertThat(expr).isInstanceOf(CastTypedExpr.class);
    TypedExpr input = expr.getInputs().get(0);
    assertThat(input).isInstanceOf(CallTypedExpr.class);
    assertThat(((CallTypedExpr) input).getFunctionName()).isEqualTo("round");
    // The inner call stays same-typed (decimal in, decimal out)...
    assertThat(input.getReturnType())
        .isInstanceOf(io.github.zhztheplayer.velox4j.type.DecimalType.class);
    // ...and the cast lands on Flink's round type (decimal with narrowed scale).
    assertThat(expr.getReturnType())
        .isInstanceOf(io.github.zhztheplayer.velox4j.type.DecimalType.class);
    assertThat(expr.getReturnType()).isNotEqualTo(input.getReturnType());
  }

  /** Simple name-mapped entries resolve to the default converter. */
  @Test
  public void testFloorResolvesToNumericOnlyConverter() {
    RexNode operand =
        rexBuilder.makeLiteral(1.5, typeFactory.createSqlType(SqlTypeName.DOUBLE), false);
    RexLiteral lit = (RexLiteral) operand;
    RexCall call = (RexCall) rexBuilder.makeCall(SqlStdOperatorTable.FLOOR, lit);
    RexCallConverter converter = RexCallConverterFactory.getConverter(call, context);
    assertThat(converter).isInstanceOf(NumericOnlyRexCallConverter.class);
    TypedExpr expr = converter.toTypedExpr(call, context);
    assertThat(expr).isInstanceOf(CallTypedExpr.class);
    assertThat(((CallTypedExpr) expr).getFunctionName()).isEqualTo("floor");
  }

  /** The datetime form FLOOR(ts TO DAY) is rejected at planning time, not at velox runtime. */
  @Test
  public void testFloorDatetimeFormRejectedAtPlanning() {
    SqlFunction floor =
        new SqlFunction(
            "FLOOR",
            SqlKind.FLOOR,
            ReturnTypes.ARG0,
            null,
            OperandTypes.ANY,
            SqlFunctionCategory.NUMERIC);
    RexNode ts = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.TIMESTAMP), 0);
    // The parser renders FLOOR(ts TO DAY) with a SYMBOL operand; SYMBOL
    // maps to VARCHAR at the converter layer, so a VARCHAR literal is
    // type-equivalent for the guard under test.
    RexNode unit =
        rexBuilder.makeLiteral("DAY", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
    RexCall call = (RexCall) rexBuilder.makeCall(floor, ts, unit);
    assertThatThrownBy(() -> RexCallConverterFactory.getConverter(call, context))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("No suitable converter found for: FLOOR");
  }

  /**
   * PROCTIME() materializes as current_timestamp with a TIMESTAMP result: the plan declares the
   * proctime column as TIMESTAMP (TIMESTAMP_LTZ) and every typed consumer downstream (the rank
   * operator copying the column by its declared kind, a windowing descriptor over it) reads it as
   * such - the former unix_timestamp mapping returned a BIGINT instead.
   */
  @Test
  public void testProctimeMapsToCurrentTimestampWithTimestampResult() {
    RexCall call = (RexCall) rexBuilder.makeCall(FlinkSqlOperatorTable.PROCTIME);
    assertThat(call.getType().getSqlTypeName())
        .isEqualTo(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE);
    assertThat(call.getOperands()).isEmpty();
    RexCallConverter converter = RexCallConverterFactory.getConverter(call, context);
    assertThat(converter).isInstanceOf(DefaultRexCallConverter.class);
    TypedExpr expr = converter.toTypedExpr(call, context);
    assertThat(expr).isInstanceOf(CallTypedExpr.class);
    assertThat(((CallTypedExpr) expr).getFunctionName()).isEqualTo("current_timestamp");
    assertThat(expr.getInputs()).isEmpty();
    assertThat(expr.getReturnType())
        .isInstanceOf(io.github.zhztheplayer.velox4j.type.TimestampType.class);
  }

  /** Unary minus over a year-month interval is rejected at planning time. */
  @Test
  public void testUnaryMinusIntervalRejectedAtPlanning() {
    SqlFunction minus =
        new SqlFunction(
            "-",
            SqlKind.OTHER_FUNCTION,
            ReturnTypes.ARG0,
            null,
            OperandTypes.NUMERIC,
            SqlFunctionCategory.NUMERIC);
    RexNode operand =
        rexBuilder.makeNullLiteral(
            typeFactory.createSqlIntervalType(
                new org.apache.calcite.sql.SqlIntervalQualifier(
                    org.apache.calcite.avatica.util.TimeUnit.YEAR,
                    org.apache.calcite.rel.type.RelDataType.PRECISION_NOT_SPECIFIED,
                    org.apache.calcite.avatica.util.TimeUnit.YEAR,
                    org.apache.calcite.rel.type.RelDataType.PRECISION_NOT_SPECIFIED,
                    org.apache.calcite.sql.parser.SqlParserPos.ZERO)));
    RexCall call = (RexCall) rexBuilder.makeCall(minus, operand);
    assertThatThrownBy(() -> RexCallConverterFactory.getConverter(call, context))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("No suitable converter found for: -");
  }
}
