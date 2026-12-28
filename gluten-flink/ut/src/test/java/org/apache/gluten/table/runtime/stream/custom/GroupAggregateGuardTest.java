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
package org.apache.gluten.table.runtime.stream.custom;

import org.apache.gluten.table.runtime.operators.GlutenOneInputOperator;
import org.apache.gluten.table.runtime.stream.common.GlutenStreamingTestBase;

import io.github.zhztheplayer.velox4j.plan.GroupAggregationNode;

import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.TableException;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercise native group aggregation through streaming SQL. */
class GroupAggregateGuardTest extends GlutenStreamingTestBase {

  @Override
  @BeforeEach
  public void before() throws Exception {
    super.before();
    createSimpleBoundedValuesTable(
        "agg_input", "k BIGINT, c BIGINT", List.of(Row.of(1L, 10L), Row.of(1L, 10L)));
  }

  @Test
  void testDistinctRejectedAtPlanTime() {
    assertDistinctRejected("COUNT(DISTINCT c)");
  }

  @Test
  void testMixedDistinctRejectedAtPlanTime() {
    assertDistinctRejected("COUNT(*), COUNT(DISTINCT c) FILTER (WHERE c > 10)");
  }

  private void assertDistinctRejected(String calls) {
    assertThatThrownBy(
            () -> explainExecutionPlan("SELECT k, " + calls + " FROM agg_input GROUP BY k"))
        .isInstanceOf(TableException.class)
        .hasMessageContaining("Velox group aggregation does not support DISTINCT");
  }

  @Test
  void testPlainCountStillOffloads() {
    assertGroupAggregateOffloaded(tEnv().sqlQuery("SELECT k, COUNT(c) FROM agg_input GROUP BY k"));
  }

  @Test
  void testSumIntPreservesFlinkTypeAndOverflow() {
    env().setParallelism(1);
    createSimpleBoundedValuesTable(
        "sum_input",
        "k INT, c INT",
        List.of(Row.of(1, Integer.MAX_VALUE), Row.of(1, 1), Row.of(2, null), Row.of(null, 42)));
    // Keep a native Calc before the keyed exchange for the values source.
    String query = "SELECT k, SUM(c) FROM sum_input WHERE k IS NOT NULL GROUP BY k";
    Table result = tEnv().sqlQuery(query);
    assertThat(result.getResolvedSchema().getColumnDataTypes().get(1)).isEqualTo(DataTypes.INT());
    assertGroupAggregateOffloaded(result);

    // Both values for key 1 arrive in one batch, so the first emission is the wrapped sum.
    assertThat(runQuery(query)).containsExactlyInAnyOrder("+I[1, -2147483648]", "+I[2, null]");
  }

  private void assertGroupAggregateOffloaded(Table result) {
    assertThat(
            tEnv()
                .toChangelogStream(result)
                .javaStream()
                .getTransformation()
                .getTransitivePredecessors())
        .filteredOn(OneInputTransformation.class::isInstance)
        .extracting(t -> ((OneInputTransformation<?, ?>) t).getOperator())
        .anyMatch(
            op ->
                op instanceof GlutenOneInputOperator
                    && ((GlutenOneInputOperator<?, ?>) op).getPlanNode().getNode()
                        instanceof GroupAggregationNode);
  }
}
