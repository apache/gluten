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
import io.github.zhztheplayer.velox4j.expression.ConstantTypedExpr;
import io.github.zhztheplayer.velox4j.expression.FieldAccessTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;
import io.github.zhztheplayer.velox4j.type.IntegerType;
import io.github.zhztheplayer.velox4j.type.TimestampType;
import io.github.zhztheplayer.velox4j.type.VarCharType;
import io.github.zhztheplayer.velox4j.variant.BigIntValue;

import org.apache.flink.table.planner.calcite.FlinkRexBuilder;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.calcite.FlinkTypeSystem;
import org.apache.flink.table.planner.functions.sql.FlinkSqlOperatorTable;

import org.apache.calcite.avatica.util.TimeUnit;
import org.apache.calcite.rel.type.RelDataType;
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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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

  @Test
  public void testExtractOverTimestampLtzRoutesToLtzEntry() {
    RexNode ltz =
        rexBuilder.makeInputRef(
            typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 6), 0);
    RexNode unit = rexBuilder.makeFlag(TimeUnit.HOUR);
    RexCall call = (RexCall) rexBuilder.makeCall(SqlStdOperatorTable.EXTRACT, unit, ltz);
    RexConversionContext namedContext = new RexConversionContext(List.of("ltz"));
    TypedExpr expr =
        RexCallConverterFactory.getConverter(call, namedContext).toTypedExpr(call, namedContext);
    assertThat(((CallTypedExpr) expr).getFunctionName()).isEqualTo("extract_ltz");
  }

  @Test
  public void testExtractOverTimestampKeepsWallClockEntry() {
    RexNode ts = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 6), 0);
    RexNode unit = rexBuilder.makeFlag(TimeUnit.HOUR);
    RexCall call = (RexCall) rexBuilder.makeCall(SqlStdOperatorTable.EXTRACT, unit, ts);
    RexConversionContext namedContext = new RexConversionContext(List.of("ts"));
    TypedExpr expr =
        RexCallConverterFactory.getConverter(call, namedContext).toTypedExpr(call, namedContext);
    assertThat(((CallTypedExpr) expr).getFunctionName()).isEqualTo("extract");
  }

  @Test
  public void testDateFormatOverTimestampKeepsWallClockEntry() {
    RexNode ts = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 6), 0);
    assertDateFormatFunction(ts, "date_format");
  }

  @Test
  public void testDateFormatOverTimestampLtzRoutesToLtzEntry() {
    RexNode ltz =
        rexBuilder.makeInputRef(
            typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 6), 0);
    assertDateFormatFunction(ltz, "date_format_ltz");
  }

  private RexNode ts(boolean localZoned, int precision) {
    return rexBuilder.makeInputRef(
        typeFactory.createSqlType(
            localZoned ? SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE : SqlTypeName.TIMESTAMP,
            precision),
        0);
  }

  private TypedExpr convertCast(RexNode from, RelDataType to) {
    RexCall call = (RexCall) rexBuilder.makeAbstractCast(to, from);
    RexConversionContext namedContext = new RexConversionContext(List.of("f0"));
    return RexCallConverterFactory.getConverter(call, namedContext).toTypedExpr(call, namedContext);
  }

  private static String functionName(TypedExpr expr) {
    assertThat(expr).isInstanceOf(CallTypedExpr.class);
    return ((CallTypedExpr) expr).getFunctionName();
  }

  @Test
  public void testCastTimestampToStringRoutesToFlinkFunction() {
    RelDataType varchar = typeFactory.createSqlType(SqlTypeName.VARCHAR);

    TypedExpr expr = convertCast(ts(false, 6), varchar);
    assertThat(functionName(expr)).isEqualTo("timestamp_to_string");
    assertThat(expr.getInputs()).hasSize(1);
    assertThat(expr.getReturnType()).isInstanceOf(VarCharType.class);
    assertThat(functionName(convertCast(ts(true, 3), varchar))).isEqualTo("timestamp_to_string");
  }

  @Test
  public void testCastStringToTimestampParsesAtTheTargetPrecision() {
    RexNode s = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.VARCHAR), 0);

    // Flink's CAST parses the string at the target precision: the fraction is
    // floored while parsing and no truncation follows.
    CallTypedExpr parsed =
        (CallTypedExpr) convertCast(s, typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 3));
    assertThat(functionName(parsed)).isEqualTo("string_to_timestamp");
    assertThat(parsed.getInputs()).hasSize(2);
    assertThat(((ConstantTypedExpr) parsed.getInputs().get(1)).getValue())
        .isEqualTo(new BigIntValue(3L));
    assertThat(functionName(convertCast(s, typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 9))))
        .isEqualTo("string_to_timestamp");

    CallTypedExpr ltz =
        (CallTypedExpr)
            convertCast(
                s, typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 6));
    assertThat(functionName(ltz)).isEqualTo("timestamp_to_ltz");
    CallTypedExpr parsedLtz = (CallTypedExpr) ltz.getInputs().get(0);
    assertThat(functionName(parsedLtz)).isEqualTo("string_to_timestamp");
    assertThat(((ConstantTypedExpr) parsedLtz.getInputs().get(1)).getValue())
        .isEqualTo(new BigIntValue(6L));
  }

  @Test
  public void testCastBetweenTimestampKindsConvertsTimezoneAndTruncates() {
    assertThat(
            functionName(
                convertCast(
                    ts(false, 3),
                    typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 6))))
        .isEqualTo("timestamp_to_ltz");
    assertThat(
            functionName(
                convertCast(ts(true, 3), typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 6))))
        .isEqualTo("ltz_to_timestamp");

    // A same-kind cast to a higher precision retypes the expression with the
    // target precision instead of passing the operand through.
    CallTypedExpr widened =
        (CallTypedExpr)
            convertCast(ts(false, 3), typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 6));
    assertThat(functionName(widened)).isEqualTo("truncate_timestamp");
    assertThat(widened.getInputs().get(0)).isInstanceOf(FieldAccessTypedExpr.class);
    assertThat(((ConstantTypedExpr) widened.getInputs().get(1)).getValue())
        .isEqualTo(new BigIntValue(6L));
    TimestampType widenedType = (TimestampType) widened.getReturnType();
    assertThat(widenedType.getPrecision()).isEqualTo(6);
    assertThat(widenedType.isLocalZoned()).isFalse();

    CallTypedExpr widenedLtz =
        (CallTypedExpr)
            convertCast(
                ts(true, 3),
                typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 6));
    assertThat(functionName(widenedLtz)).isEqualTo("truncate_timestamp");
    TimestampType widenedLtzType = (TimestampType) widenedLtz.getReturnType();
    assertThat(widenedLtzType.getPrecision()).isEqualTo(6);
    assertThat(widenedLtzType.isLocalZoned()).isTrue();

    CallTypedExpr sameKind =
        (CallTypedExpr)
            convertCast(ts(false, 6), typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 3));
    assertThat(functionName(sameKind)).isEqualTo("truncate_timestamp");
    assertThat(sameKind.getInputs().get(0)).isInstanceOf(FieldAccessTypedExpr.class);

    CallTypedExpr otherKind =
        (CallTypedExpr)
            convertCast(
                ts(false, 6),
                typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3));
    assertThat(functionName(otherKind)).isEqualTo("truncate_timestamp");
    assertThat(functionName(otherKind.getInputs().get(0))).isEqualTo("timestamp_to_ltz");
  }

  /** Flink formats CAST(CAST(x AS TIMESTAMP(6)) AS STRING) with six fraction digits. */
  @Test
  public void testCastWidenedTimestampToStringSeesTheTargetPrecision() {
    RexNode widened =
        rexBuilder.makeAbstractCast(
            typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 6), ts(false, 3));
    TypedExpr formatted = convertCast(widened, typeFactory.createSqlType(SqlTypeName.VARCHAR));
    assertThat(functionName(formatted)).isEqualTo("timestamp_to_string");
    TimestampType printedType = (TimestampType) formatted.getInputs().get(0).getReturnType();
    assertThat(printedType.getPrecision()).isEqualTo(6);
  }

  /** PROCTIME() is the current instant typed TIMESTAMP_LTZ(3), like Flink declares it. */
  @Test
  public void testProctimeKeepsTheLocalZonedTimestampType() {
    RexCall call = (RexCall) rexBuilder.makeCall(FlinkSqlOperatorTable.PROCTIME);
    TypedExpr expr = RexCallConverterFactory.getConverter(call, context).toTypedExpr(call, context);
    assertThat(functionName(expr)).isEqualTo("now");
    assertThat(expr.getInputs()).isEmpty();
    TimestampType type = (TimestampType) expr.getReturnType();
    assertThat(type.getPrecision()).isEqualTo(3);
    assertThat(type.isLocalZoned()).isTrue();

    // The planner wraps PROCTIME() in PROCTIME_MATERIALIZE.
    RexCall materialized =
        (RexCall) rexBuilder.makeCall(FlinkSqlOperatorTable.PROCTIME_MATERIALIZE, call);
    TypedExpr materializedExpr =
        RexCallConverterFactory.getConverter(materialized, context)
            .toTypedExpr(materialized, context);
    assertThat(functionName(materializedExpr)).isEqualTo("now");
    assertThat(materializedExpr.getInputs()).isEmpty();
    assertThat(((TimestampType) materializedExpr.getReturnType()).isLocalZoned()).isTrue();

    // A proctime attribute is materialized to its own value.
    RexNode attribute =
        rexBuilder.makeInputRef(
            typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3), 0);
    RexCall materializedAttribute =
        (RexCall) rexBuilder.makeCall(FlinkSqlOperatorTable.PROCTIME_MATERIALIZE, attribute);
    RexConversionContext namedContext = new RexConversionContext(List.of("f0"));
    TypedExpr attributeExpr =
        RexCallConverterFactory.getConverter(materializedAttribute, namedContext)
            .toTypedExpr(materializedAttribute, namedContext);
    assertThat(attributeExpr).isInstanceOf(FieldAccessTypedExpr.class);
    assertThat(((TimestampType) attributeExpr.getReturnType()).getPrecision()).isEqualTo(3);
  }

  @Test
  public void testTimestampComparisonAlignsPrecisions() {
    RexNode ts = ts(false, 6);
    RexLiteral literal =
        (RexLiteral)
            rexBuilder.makeLiteral(
                new org.apache.calcite.util.TimestampString("2020-01-01 00:00:00"),
                typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 0),
                false);
    RexCall call = (RexCall) rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN, ts, literal);
    RexConversionContext namedContext = new RexConversionContext(List.of("f0"));
    CallTypedExpr expr =
        (CallTypedExpr)
            RexCallConverterFactory.getConverter(call, namedContext)
                .toTypedExpr(call, namedContext);
    assertThat(expr.getFunctionName()).isEqualTo("greaterthan");
    assertThat(((TimestampType) expr.getInputs().get(0).getReturnType()).getPrecision())
        .isEqualTo(6);
    CallTypedExpr retyped = (CallTypedExpr) expr.getInputs().get(1);
    assertThat(retyped.getFunctionName()).isEqualTo("truncate_timestamp");
    assertThat(((TimestampType) retyped.getReturnType()).getPrecision()).isEqualTo(6);
    assertThat(((ConstantTypedExpr) retyped.getInputs().get(1)).getValue())
        .isEqualTo(new BigIntValue(6L));
  }

  /** A TIME target is an INTEGER in velox: it is not routed to the string function. */
  @Test
  public void testCastTimestampToTimeStaysOnTheGenericCast() {
    RelDataType time = typeFactory.createSqlType(SqlTypeName.TIME);
    TypedExpr expr = convertCast(ts(false, 6), time);
    assertThat(functionName(expr)).isEqualTo("cast");
    assertThat(expr.getReturnType()).isInstanceOf(IntegerType.class);
    assertThat(expr.getInputs().get(0)).isInstanceOf(FieldAccessTypedExpr.class);
  }

  @Test
  public void testCastDateToTimestampRoutesByTargetKind() {
    RexNode date = rexBuilder.makeInputRef(typeFactory.createSqlType(SqlTypeName.DATE), 0);

    assertThat(functionName(convertCast(date, typeFactory.createSqlType(SqlTypeName.TIMESTAMP, 3))))
        .isEqualTo("date_to_timestamp");
    CallTypedExpr ltz =
        (CallTypedExpr)
            convertCast(
                date, typeFactory.createSqlType(SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE, 3));
    assertThat(functionName(ltz)).isEqualTo("timestamp_to_ltz");
    assertThat(functionName(ltz.getInputs().get(0))).isEqualTo("date_to_timestamp");
  }

  @Test
  public void testCastTimestampToDateRoutesToFlinkFunction() {
    RelDataType date = typeFactory.createSqlType(SqlTypeName.DATE);

    assertThat(functionName(convertCast(ts(false, 3), date))).isEqualTo("timestamp_to_date");
    assertThat(functionName(convertCast(ts(true, 3), date))).isEqualTo("timestamp_to_date");
  }

  private TypedExpr convertCall(RexCall call) {
    RexConversionContext namedContext = new RexConversionContext(List.of("f0", "f1"));
    return RexCallConverterFactory.getConverter(call, namedContext).toTypedExpr(call, namedContext);
  }

  @Test
  public void testTimestampComparisonComparesTheTimestampValues() {
    Map<String, String> operators = new HashMap<>();
    operators.put("=", "equalto");
    operators.put(">", "greaterthan");
    operators.put("<", "lessthan");
    operators.put(">=", "greaterthanorequal");
    operators.put("<=", "lessthanorequal");
    operators
        .entrySet()
        .forEach(
            entry -> {
              RexCall call =
                  (RexCall) rexBuilder.makeCall(op(entry.getKey()), ts(false, 6), ts(true, 6));
              TypedExpr expr = convertCall(call);
              assertThat(functionName(expr)).isEqualTo(entry.getValue());
              assertThat(expr.getInputs()).allMatch(input -> input instanceof FieldAccessTypedExpr);
            });

    // a <> b is NOT(a = b): velox has no not-equal comparison over timestamps.
    CallTypedExpr notEqual =
        (CallTypedExpr)
            convertCall((RexCall) rexBuilder.makeCall(op("<>"), ts(false, 6), ts(false, 6)));
    assertThat(functionName(notEqual)).isEqualTo("not");
    assertThat(functionName(notEqual.getInputs().get(0))).isEqualTo("equalto");
  }

  private static org.apache.calcite.sql.SqlOperator op(String name) {
    switch (name) {
      case "=":
        return SqlStdOperatorTable.EQUALS;
      case "<>":
        return SqlStdOperatorTable.NOT_EQUALS;
      case ">":
        return SqlStdOperatorTable.GREATER_THAN;
      case "<":
        return SqlStdOperatorTable.LESS_THAN;
      case ">=":
        return SqlStdOperatorTable.GREATER_THAN_OR_EQUAL;
      default:
        return SqlStdOperatorTable.LESS_THAN_OR_EQUAL;
    }
  }

  @Test
  public void testTimestampVersusIntervalKeepsTheIntegerComparison() {
    RexNode interval =
        rexBuilder.makeInputRef(
            typeFactory.createSqlIntervalType(
                new org.apache.calcite.sql.SqlIntervalQualifier(
                    org.apache.calcite.avatica.util.TimeUnit.DAY,
                    org.apache.calcite.rel.type.RelDataType.PRECISION_NOT_SPECIFIED,
                    org.apache.calcite.avatica.util.TimeUnit.DAY,
                    org.apache.calcite.rel.type.RelDataType.PRECISION_NOT_SPECIFIED,
                    org.apache.calcite.sql.parser.SqlParserPos.ZERO)),
            1);
    RexCall call =
        (RexCall)
            rexBuilder.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, ts(false, 6), interval);
    RexConversionContext namedContext = new RexConversionContext(List.of("f0", "f1"));
    assertThat(RexCallConverterFactory.getConverter(call, namedContext))
        .isInstanceOf(TimestampIntervalRexCallConverter.class);
  }

  private void assertDateFormatFunction(RexNode timestamp, String expectedName) {
    RexNode format =
        rexBuilder.makeLiteral("yyyy-MM-dd", typeFactory.createSqlType(SqlTypeName.VARCHAR), false);
    RexCall call =
        (RexCall) rexBuilder.makeCall(FlinkSqlOperatorTable.DATE_FORMAT, timestamp, format);
    RexConversionContext namedContext = new RexConversionContext(List.of("ts"));
    RexCallConverter converter = RexCallConverterFactory.getConverter(call, namedContext);
    assertThat(converter).isInstanceOf(LtzRoutingRexCallConverter.class);
    TypedExpr expr = converter.toTypedExpr(call, namedContext);
    assertThat(expr).isInstanceOf(CallTypedExpr.class);
    assertThat(((CallTypedExpr) expr).getFunctionName()).isEqualTo(expectedName);
    assertThat(expr.getInputs()).hasSize(2);
  }
}
