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
package org.apache.gluten.rexnode;

import org.apache.gluten.rexnode.functions.RexCallConverter;
import org.apache.gluten.rexnode.functions.RexCallConverterFactory;
import org.apache.gluten.util.LogicalTypeConverter;

import io.github.zhztheplayer.velox4j.expression.ConstantTypedExpr;
import io.github.zhztheplayer.velox4j.expression.FieldAccessTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;
import io.github.zhztheplayer.velox4j.type.ArrayType;
import io.github.zhztheplayer.velox4j.type.Type;
import io.github.zhztheplayer.velox4j.variant.ArrayValue;
import io.github.zhztheplayer.velox4j.variant.BigIntValue;
import io.github.zhztheplayer.velox4j.variant.BooleanValue;
import io.github.zhztheplayer.velox4j.variant.DoubleValue;
import io.github.zhztheplayer.velox4j.variant.HugeIntValue;
import io.github.zhztheplayer.velox4j.variant.IntegerValue;
import io.github.zhztheplayer.velox4j.variant.SmallIntValue;
import io.github.zhztheplayer.velox4j.variant.TimestampValue;
import io.github.zhztheplayer.velox4j.variant.TinyIntValue;
import io.github.zhztheplayer.velox4j.variant.VarBinaryValue;
import io.github.zhztheplayer.velox4j.variant.VarCharValue;
import io.github.zhztheplayer.velox4j.variant.Variant;

import org.apache.flink.calcite.shaded.com.google.common.collect.Range;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.util.Preconditions;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.NlsString;
import org.apache.calcite.util.TimeString;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Convertor to convert RexNode to velox TypedExpr */
public class RexNodeConverter {

  // Flink TIME-typed values ride on the INTEGER milliseconds-of-day carrier.
  // The designed carrier surfaces — the LOCALTIME / CURRENT_TIME direct
  // projections, comparisons and other carrier predicates (IS [NOT] NULL,
  // SEARCH) on the carrier, CAST between TIME-typed values and TIME literals
  // (INTEGER constants) — keep consistent carrier semantics. Any other call
  // whose own type or a direct operand is TIME would either fail against the
  // velox signatures or silently evaluate the integer carrier as a plain
  // number, so it is rejected here instead.
  private static final Set<String> CARRIER_PROJECTION_OPERATORS =
      Set.of("LOCALTIME", "CURRENT_TIME");

  private static final Set<String> COMPARISON_OPERATORS = Set.of("=", "<>", "<", "<=", ">", ">=");

  // IS [NOT] NULL only checks the carrier's nullability and SEARCH compares
  // carrier values (the Calcite form of IN / LIKE over a point or range set);
  // both are carrier-isomorphic and lower to existing converters (isnull /
  // isnotnull, and the SearchRexCallConverter).
  private static final Set<String> CARRIER_PREDICATE_OPERATORS =
      Set.of("IS NULL", "IS NOT NULL", "SEARCH");

  private static final String TIME_UNSUPPORTED_SUFFIX =
      "gluten-flink supports TIME-typed values only on the INTEGER milliseconds-of-day"
          + " carrier: the LOCALTIME / CURRENT_TIME direct projections, comparisons"
          + " and other carrier predicates (IS [NOT] NULL, SEARCH) on the carrier,"
          + " CAST between TIME-typed values and TIME literals keep carrier"
          + " semantics; other TIME expressions (arithmetic, EXTRACT, CAST to or"
          + " away from TIME across other types, CASE, ...) lose TIME semantics"
          + " on the INTEGER carrier and are rejected.";

  // Binary-typed calls outside this set are rejected at planning: flinksql
  // registers VARBINARY signatures for the hash family only, so anything
  // else would fail at runtime on an unresolved velox signature.
  private static final Set<String> BINARY_ALLOWLIST =
      Set.of(
          "MD5",
          "SHA1",
          "SHA2",
          "SHA224",
          "SHA256",
          "SHA384",
          "SHA512",
          "CAST",
          "CASE",
          "COALESCE",
          "IS NULL",
          "IS NOT NULL");

  /**
   * Rejects a RexCall that would silently integer-ize TIME semantics. Rules: the LOCALTIME /
   * CURRENT_TIME carrier projections, comparisons and other carrier predicates (IS [NOT] NULL,
   * SEARCH) and CAST between TIME-typed values pass (they keep carrier semantics); any other call
   * whose result type or any direct operand type is TIME fails with an explicit planner-time error.
   */
  private static void maybeRejectTimeTypedCall(RexCall rexCall) {
    String operatorName = rexCall.getOperator().getName();
    if (CARRIER_PROJECTION_OPERATORS.contains(operatorName)) {
      return;
    }
    boolean resultIsTime = rexCall.getType().getSqlTypeName() == SqlTypeName.TIME;
    boolean hasTimeOperand = hasTimeOperand(rexCall);
    if ("CAST".equals(operatorName)) {
      // CAST between TIME-typed values keeps the carrier semantics (e.g.
      // CAST(CURRENT_TIME AS TIME)); CAST to TIME from another type would
      // lower to a velox cast(<type> AS INTEGER) that neither computes the
      // milliseconds-of-day nor parses a time-of-day string, and CAST away
      // from TIME (e.g. to VARCHAR) would expose the raw integer as the
      // rendered value.
      if (resultIsTime && !hasTimeOperand) {
        throw new RuntimeException(
            "Operator '"
                + operatorName
                + "' casts a non-TIME operand to TIME, which is not supported: "
                + TIME_UNSUPPORTED_SUFFIX
                + " Offending node: "
                + rexCall);
      }
      if (hasTimeOperand && !resultIsTime) {
        throw new RuntimeException(
            "Operator '"
                + operatorName
                + "' casts a TIME-typed operand away from TIME, which is not supported: "
                + TIME_UNSUPPORTED_SUFFIX
                + " Offending node: "
                + rexCall);
      }
      return;
    }
    if (COMPARISON_OPERATORS.contains(operatorName)
        || CARRIER_PREDICATE_OPERATORS.contains(operatorName)) {
      return;
    }
    if (resultIsTime) {
      throw new RuntimeException(
          "Operator '"
              + operatorName
              + "' produces a TIME-typed result, which is not supported: "
              + TIME_UNSUPPORTED_SUFFIX
              + " Offending node: "
              + rexCall);
    }
    if (hasTimeOperand) {
      throw new RuntimeException(
          "Operator '"
              + operatorName
              + "' has a TIME-typed operand, which is not supported: "
              + TIME_UNSUPPORTED_SUFFIX
              + " Offending node: "
              + rexCall);
    }
  }

  private static boolean hasTimeOperand(RexCall rexCall) {
    for (RexNode operand : rexCall.getOperands()) {
      if (operand.getType().getSqlTypeName() == SqlTypeName.TIME) {
        return true;
      }
    }
    return false;
  }

  private static void maybeRejectBinaryTypedCall(RexCall rexCall) {
    String operatorName = rexCall.getOperator().getName();
    if (hasBinaryOperandOrResult(rexCall) && !BINARY_ALLOWLIST.contains(operatorName)) {
      throw new RuntimeException(
          "Operator '"
              + operatorName
              + "' is not supported for binary-typed operands or results. Offending node: "
              + rexCall);
    }
  }

  private static boolean hasBinaryOperandOrResult(RexCall rexCall) {
    return containsBinary(rexCall.getType())
        || rexCall.getOperands().stream().anyMatch(o -> containsBinary(o.getType()));
  }

  // Binary casts velox cannot reproduce are rejected: bytes-to-string (Flink
  // decodes UTF-8 with U+FFFD, velox keeps raw bytes) and length-bounded
  // targets (Flink truncates or zero-pads to n, velox has no bounded binary).
  // CAST AS BYTES keeps identical bytes and stays offloaded. Flink applies a
  // nested cast element by element, so the checks look inside ARRAY, MAP and
  // ROW rather than at the outermost type only.
  private static void maybeRejectBinaryCast(RexCall rexCall, RexNode operand) {
    RelDataType source = operand.getType();
    RelDataType target = rexCall.getType();
    if (containsBinary(source) && containsFamily(target, SqlTypeFamily.CHARACTER)) {
      throw unsupportedCast(rexCall, "a binary-typed operand to a string type");
    }
    if (containsBoundedBinary(target)) {
      throw unsupportedCast(rexCall, "an operand to a length-bounded binary type");
    }
  }

  private static RuntimeException unsupportedCast(RexCall rexCall, String what) {
    return new RuntimeException(
        "Operator '"
            + rexCall.getOperator().getName()
            + "' casts "
            + what
            + ", which is not supported. Offending node: "
            + rexCall);
  }

  private static boolean containsBinary(RelDataType type) {
    return containsFamily(type, SqlTypeFamily.BINARY);
  }

  /**
   * Whether the type, or a component of it inside ARRAY / MULTISET / MAP / ROW, is in the family.
   */
  private static boolean containsFamily(RelDataType type, SqlTypeFamily family) {
    SqlTypeName kind = type.getSqlTypeName();
    if (kind == SqlTypeName.ARRAY || kind == SqlTypeName.MULTISET) {
      return containsFamily(type.getComponentType(), family);
    }
    if (kind == SqlTypeName.MAP) {
      return containsFamily(type.getKeyType(), family)
          || containsFamily(type.getValueType(), family);
    }
    if (type.isStruct()) {
      return type.getFieldList().stream().anyMatch(f -> containsFamily(f.getType(), family));
    }
    return kind.getFamily() == family;
  }

  /** Whether the type holds a BINARY-family component whose length is below MAX_LENGTH. */
  private static boolean containsBoundedBinary(RelDataType type) {
    SqlTypeName kind = type.getSqlTypeName();
    if (kind == SqlTypeName.ARRAY || kind == SqlTypeName.MULTISET) {
      return containsBoundedBinary(type.getComponentType());
    }
    if (kind == SqlTypeName.MAP) {
      return containsBoundedBinary(type.getKeyType()) || containsBoundedBinary(type.getValueType());
    }
    if (type.isStruct()) {
      return type.getFieldList().stream().anyMatch(f -> containsBoundedBinary(f.getType()));
    }
    return kind.getFamily() == SqlTypeFamily.BINARY
        && type.getPrecision() != VarBinaryType.MAX_LENGTH;
  }

  public static TypedExpr toTypedExpr(RexNode rexNode, RexConversionContext context) {
    if (rexNode instanceof RexLiteral) {
      RexLiteral literal = (RexLiteral) rexNode;
      return new ConstantTypedExpr(toType(literal.getType()), toVariant(literal), null);
    } else if (rexNode instanceof RexCall) {
      RexCall rexCall = (RexCall) rexNode;
      maybeRejectTimeTypedCall(rexCall);
      maybeRejectBinaryTypedCall(rexCall);
      if (rexCall.getOperator().getKind() == SqlKind.CAST && rexCall.getOperands().size() == 1) {
        RexNode operand = rexCall.getOperands().get(0);
        // An identity cast (types equal ignoring only nullability, e.g. around folded
        // literals) carries no semantics; velox rejects same-type casts, so pass through.
        if (isSameTypeIgnoringNullability(rexCall.getType(), operand.getType())) {
          return toTypedExpr(operand, context);
        }
        maybeRejectBinaryCast(rexCall, operand);
      }
      RexCallConverter converter = RexCallConverterFactory.getConverter(rexCall, context);
      return converter.toTypedExpr(rexCall, context);
    } else if (rexNode instanceof RexInputRef) {
      RexInputRef inputRef = (RexInputRef) rexNode;
      List<String> inputAttributes = context.getInputAttributeNames();
      Preconditions.checkArgument(
          inputAttributes.size() > inputRef.getIndex(),
          "InputRef index " + inputRef.getIndex() + " not in " + inputAttributes);
      return FieldAccessTypedExpr.create(
          toType(inputRef.getType()), inputAttributes.get(inputRef.getIndex()));
    } else if (rexNode instanceof RexFieldAccess) {
      RexFieldAccess fieldAccess = (RexFieldAccess) rexNode;
      return FieldAccessTypedExpr.create(
          toTypedExpr(fieldAccess.getReferenceExpr(), context), fieldAccess.getField().getName());
    } else {
      throw new RuntimeException("Unrecognized RexNode: " + rexNode.getClass().getName());
    }
  }

  public static List<TypedExpr> toTypedExpr(List<RexNode> rexNodes, RexConversionContext context) {
    return rexNodes.stream()
        .map(rexNode -> toTypedExpr(rexNode, context))
        .collect(Collectors.toList());
  }

  // TODO: use LogicalRelDataTypeConverter
  public static Type toType(RelDataType relDataType) {
    return LogicalTypeConverter.toVLType(FlinkTypeFactory.toLogicalType(relDataType));
  }

  /**
   * Structural equality ignoring nullability only: name, precision, scale, and every component type
   * recursively (field names included). ANY is opaque and never qualifies.
   */
  private static boolean isSameTypeIgnoringNullability(RelDataType a, RelDataType b) {
    if (a == b) {
      return true;
    }
    SqlTypeName kind = a.getSqlTypeName();
    if (kind != b.getSqlTypeName()
        || a.getPrecision() != b.getPrecision()
        || a.getScale() != b.getScale()) {
      return false;
    }
    if (kind == SqlTypeName.ARRAY || kind == SqlTypeName.MULTISET) {
      return isSameTypeIgnoringNullability(a.getComponentType(), b.getComponentType());
    }
    if (kind == SqlTypeName.MAP) {
      return isSameTypeIgnoringNullability(a.getKeyType(), b.getKeyType())
          && isSameTypeIgnoringNullability(a.getValueType(), b.getValueType());
    }
    if (kind == SqlTypeName.ANY) {
      return false;
    }
    if (a.isStruct()) {
      if (a.getFieldCount() != b.getFieldCount()) {
        return false;
      }
      for (int i = 0; i < a.getFieldCount(); i++) {
        RelDataTypeField fieldA = a.getFieldList().get(i);
        RelDataTypeField fieldB = b.getFieldList().get(i);
        if (!fieldA.getName().equals(fieldB.getName())
            || !isSameTypeIgnoringNullability(fieldA.getType(), fieldB.getType())) {
          return false;
        }
      }
      return true;
    }
    // Scalars: name + precision + scale carry the identity (charset/collation are factory-wide).
    return true;
  }

  private static Variant toNullVariant(SqlTypeName sqlTypeName) {
    // A typed null needs no per-type carrier: the velox-side
    // ConstantTypedExpr renders a null variant as a null constant of the
    // EXPRESSION type (the variant kind is irrelevant on the null path).
    // The velox serde accepts both an explicit "value": null (what velox4j
    // emits today via @JsonInclude(ALWAYS)) and an absent "value" member as
    // the typed null. VarCharValue is the natural null-accepting carrier.
    switch (sqlTypeName) {
      case BOOLEAN:
      case TINYINT:
      case SMALLINT:
      case INTEGER:
      case BIGINT:
      case DOUBLE:
      case FLOAT:
      case VARCHAR:
      case CHAR:
      case VARBINARY:
      case DECIMAL:
      case DATE:
      case INTERVAL_SECOND:
      case SYMBOL:
      case TIME:
      case TIMESTAMP:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        return new VarCharValue(null);
      default:
        throw new RuntimeException("Unsupported null rex node type: " + sqlTypeName);
    }
  }

  public static Variant toVariant(RexLiteral literal) {
    if (literal.getValue() == null || literal.isNull()) {
      // A typed null literal. velox4j serializes null carriers with an
      // explicit "value": null (@JsonInclude(ALWAYS) on the Variant base
      // class); the velox-side serde accepts both an explicit null and an
      // absent "value" member as the typed null.
      return toNullVariant(literal.getType().getSqlTypeName());
    }
    switch (literal.getType().getSqlTypeName()) {
      case BOOLEAN:
        return new BooleanValue((boolean) literal.getValue());
      case TINYINT:
        return new TinyIntValue(Integer.valueOf(literal.getValue().toString()));
      case SMALLINT:
        return new SmallIntValue(Integer.valueOf(literal.getValue().toString()));
      case INTEGER:
        return new IntegerValue(Integer.valueOf(literal.getValue().toString()));
      case BIGINT:
        return new BigIntValue(Long.valueOf(literal.getValue().toString()));
      case DOUBLE:
        return new DoubleValue(Double.valueOf(literal.getValue().toString()));
      case VARCHAR:
        return new VarCharValue(literal.getValueAs(String.class));
      case CHAR:
        // For CHAR, we convert it to VARCHAR
        return new VarCharValue(literal.getValueAs(String.class));
        // No BINARY case: BINARY(n) literals never reach here (rejected at
        // toType; constant X'..' expressions fold ahead of conversion).
      case VARBINARY:
        return VarBinaryValue.create(literal.getValueAs(byte[].class));
      case DECIMAL:
        BigDecimal bigDecimal = literal.getValueAs(BigDecimal.class);
        if (bigDecimal.precision() <= 18) {
          return new BigIntValue(bigDecimal.unscaledValue().longValueExact());
        } else {
          return new HugeIntValue(bigDecimal.unscaledValue());
        }
        // Interval literals: Calcite stores day-time family values in
        // milliseconds and year-month family values in months. The day-time
        // value feeds plus/minus/multiply with BIGINT storage, and the
        // year-month value feeds IntervalYearMonth (int32 storage).
      case INTERVAL_DAY:
      case INTERVAL_DAY_HOUR:
      case INTERVAL_DAY_MINUTE:
      case INTERVAL_DAY_SECOND:
      case INTERVAL_HOUR:
      case INTERVAL_HOUR_MINUTE:
      case INTERVAL_HOUR_SECOND:
      case INTERVAL_MINUTE:
      case INTERVAL_MINUTE_SECOND:
      case INTERVAL_SECOND:
        return new BigIntValue(
            literal.getValueAs(BigDecimal.class).unscaledValue().longValueExact());
      case INTERVAL_YEAR:
      case INTERVAL_MONTH:
      case INTERVAL_YEAR_MONTH:
        return new IntegerValue(
            literal.getValueAs(BigDecimal.class).unscaledValue().intValueExact());
      case SYMBOL:
        return new VarCharValue(literal.getValue().toString());
      case DATE:
        // Calcite keeps a DATE literal as int epoch days — the velox DATE representation; NULL
        // maps to a null variant (folded NULLs of any type still fail velox4j serialization).
        Integer dateValue = literal.getValueAs(Integer.class);
        return dateValue == null ? new VarCharValue(null) : new IntegerValue(dateValue);
      case TIMESTAMP:
      case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
        // Calcite 1.32 resolves both names through the same branch
        // (TimestampString.getMillisSinceEpoch()); Flink's folding round-trip
        // stores an LTZ literal as a GMT-frame TimestampString and reads it
        // back atOffset(UTC) — the same epoch-millis base as TIMESTAMP.
        // RexLiteral#getValueAs does not support java.sql.Timestamp, so take
        // the epoch millis directly. It keeps the wall time as UTC, which is
        // the same base as TimestampData#getMillisecond used by the row
        // serializer. A NULL literal maps to a null variant (planner no
        // longer NPEs; velox4j serialization of inner nulls is a known gap).
        Long epochMillis = literal.getValueAs(Long.class);
        return epochMillis == null
            ? new VarCharValue(null)
            : TimestampValue.create(
                Math.floorDiv(epochMillis, 1000L), Math.floorMod(epochMillis, 1000L) * 1_000_000L);
      case TIME:
        // Calcite stores TIME literals as the millisecond-of-day Integer —
        // the same encoding the velox side uses for TIME.
        return new IntegerValue(literal.getValueAs(Integer.class));
      default:
        throw new RuntimeException(
            "Unsupported rex node type: " + literal.getType().getSqlTypeName());
    }
  }

  public static TypedExpr toTypedExpr(Set<Range> ranges, RelDataType relDataType) {
    List<Variant> values = new ArrayList<>(ranges.size());
    for (Range range : ranges) {
      if (range.lowerEndpoint() != range.upperEndpoint()) {
        throw new RuntimeException("Not support multi ranges " + range);
      }
      values.add(toVariant(range.lowerEndpoint(), relDataType.getSqlTypeName()));
    }
    Variant arrayValue = new ArrayValue(values);
    return new ConstantTypedExpr(ArrayType.create(toType(relDataType)), arrayValue, null);
  }

  public static List<TypedExpr> toTypedExpr(Range range, RelDataType relDataType) {
    List<TypedExpr> results = new ArrayList<>(2);
    Type resType = toType(relDataType);
    results.add(
        new ConstantTypedExpr(
            resType, toVariant(range.lowerEndpoint(), relDataType.getSqlTypeName()), null));
    results.add(
        new ConstantTypedExpr(
            resType, toVariant(range.upperEndpoint(), relDataType.getSqlTypeName()), null));
    return results;
  }

  public static Variant toVariant(Comparable comparable, SqlTypeName typeName) {
    switch (typeName) {
      case INTEGER:
        return new IntegerValue(((BigDecimal) comparable).intValue());
      case VARCHAR:
        if (comparable instanceof NlsString) {
          return new VarCharValue(((NlsString) comparable).getValue());
        }
        return new VarCharValue(comparable.toString());
      case CHAR:
        return new VarCharValue(((NlsString) comparable).getValue());
      case TIME:
        // Calcite holds TIME range bounds as TimeString — the raw form TIME
        // RexLiterals store (see makeTimeLiteral); convert to the
        // millisecond-of-day value the INTEGER carrier uses.
        return new IntegerValue(((TimeString) comparable).getMillisOfDay());
      default:
        throw new RuntimeException("Unsupported range type: " + typeName);
    }
  }
}
