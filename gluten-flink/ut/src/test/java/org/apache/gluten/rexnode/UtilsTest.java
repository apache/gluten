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

import io.github.zhztheplayer.velox4j.expression.CallTypedExpr;
import io.github.zhztheplayer.velox4j.expression.FieldAccessTypedExpr;
import io.github.zhztheplayer.velox4j.expression.InputTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;
import io.github.zhztheplayer.velox4j.type.IntegerType;
import io.github.zhztheplayer.velox4j.type.RowType;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for the per-key filterNulls semantics of {@link Utils#generateJoinEqualCondition}:
 * filterNulls[i] == false marks a null-safe position emitted as equalnullsafe, filterNulls[i] ==
 * true keeps equalto, and a null array falls back to equalto on every position.
 */
public class UtilsTest {

  private static final RowType LEFT_TYPE =
      new RowType(List.of("lk0", "lk1"), List.of(new IntegerType(), new IntegerType()));
  private static final RowType RIGHT_TYPE =
      new RowType(List.of("rk0", "rk1"), List.of(new IntegerType(), new IntegerType()));

  private static List<FieldAccessTypedExpr> keyAccesses(RowType inputType, String... fieldNames) {
    InputTypedExpr input = new InputTypedExpr(inputType);
    return Arrays.stream(fieldNames)
        .map(name -> FieldAccessTypedExpr.create(input, name))
        .collect(Collectors.toList());
  }

  private static List<String> equalFunctionNames(TypedExpr condition) {
    return ((CallTypedExpr) condition)
        .getInputs().stream()
            .map(child -> ((CallTypedExpr) child).getFunctionName())
            .collect(Collectors.toList());
  }

  @Test
  public void testFilterNullsFalseEmitsEqualNullSafeAndTrueEmitsEqualTo() {
    List<FieldAccessTypedExpr> leftKeys = keyAccesses(LEFT_TYPE, "lk0", "lk1");
    List<FieldAccessTypedExpr> rightKeys = keyAccesses(RIGHT_TYPE, "rk0", "rk1");
    TypedExpr condition =
        Utils.generateJoinEqualCondition(leftKeys, rightKeys, new boolean[] {true, false});
    assertThat(((CallTypedExpr) condition).getFunctionName()).isEqualTo("and");
    assertThat(equalFunctionNames(condition)).containsExactly("equalto", "equalnullsafe");
    CallTypedExpr nullSafeEqual = (CallTypedExpr) ((CallTypedExpr) condition).getInputs().get(1);
    assertThat(((FieldAccessTypedExpr) nullSafeEqual.getInputs().get(0)).getFieldName())
        .isEqualTo("lk1");
    assertThat(((FieldAccessTypedExpr) nullSafeEqual.getInputs().get(1)).getFieldName())
        .isEqualTo("rk1");
  }

  @Test
  public void testNullFilterNullsDefaultsToEqualToOnEveryKey() {
    List<FieldAccessTypedExpr> leftKeys = keyAccesses(LEFT_TYPE, "lk0", "lk1");
    List<FieldAccessTypedExpr> rightKeys = keyAccesses(RIGHT_TYPE, "rk0", "rk1");
    assertThat(
            equalFunctionNames(
                Utils.generateJoinEqualCondition(leftKeys, rightKeys, new boolean[] {true, true})))
        .containsExactly("equalto", "equalto");
    assertThat(equalFunctionNames(Utils.generateJoinEqualCondition(leftKeys, rightKeys, null)))
        .containsExactly("equalto", "equalto");
    assertThat(equalFunctionNames(Utils.generateJoinEqualCondition(leftKeys, rightKeys)))
        .containsExactly("equalto", "equalto");
  }

  @Test
  public void testEmptyKeysReturnNull() {
    assertThat(Utils.generateJoinEqualCondition(List.of(), List.of(), null)).isNull();
    assertThat(Utils.generateJoinEqualCondition(List.of(), List.of())).isNull();
  }

  @Test
  public void testMismatchedArgumentLengthsFailFast() {
    List<FieldAccessTypedExpr> leftKeys = keyAccesses(LEFT_TYPE, "lk0", "lk1");
    List<FieldAccessTypedExpr> shortRightKeys = keyAccesses(RIGHT_TYPE, "rk0");
    assertThatThrownBy(() -> Utils.generateJoinEqualCondition(leftKeys, shortRightKeys, null))
        .isInstanceOf(IllegalArgumentException.class);
    List<FieldAccessTypedExpr> rightKeys = keyAccesses(RIGHT_TYPE, "rk0", "rk1");
    assertThatThrownBy(
            () ->
                Utils.generateJoinEqualCondition(
                    leftKeys, rightKeys, new boolean[] {true, false, true}))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
