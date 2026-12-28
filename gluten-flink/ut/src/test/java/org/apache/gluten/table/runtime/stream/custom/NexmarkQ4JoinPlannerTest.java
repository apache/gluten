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

import org.apache.gluten.streaming.api.operators.GlutenTwoInputOperatorFactory;
import org.apache.gluten.streaming.runtime.partitioner.GlutenKeyGroupStreamPartitioner;
import org.apache.gluten.table.runtime.operators.GlutenOneInputOperator;
import org.apache.gluten.table.runtime.stream.common.GlutenStreamingTestBase;

import io.github.zhztheplayer.velox4j.plan.KeyGroupPartitionFunctionSpec;
import io.github.zhztheplayer.velox4j.plan.LocalPartitionNode;
import io.github.zhztheplayer.velox4j.plan.StreamJoinNode;
import io.github.zhztheplayer.velox4j.plan.StreamPartitionNode;
import io.github.zhztheplayer.velox4j.serde.Serde;
import io.github.zhztheplayer.velox4j.stateful.StateKeySpec;
import io.github.zhztheplayer.velox4j.stateful.StatefulRecord;
import io.github.zhztheplayer.velox4j.type.BigIntType;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.TwoInputTransformation;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.ExplainDetail;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.config.ExecutionConfigOptions;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.types.Row;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Plan-level checks for the q4 Join subchain; no job is submitted by these tests. */
class NexmarkQ4JoinPlannerTest extends GlutenStreamingTestBase {

  private static String q4JoinQuery() {
    return "SELECT A.id, A.`dateTime`, A.expires, A.category, "
        + "B.auction, B.price, B.`dateTime` AS dateTime0 "
        + "FROM auction A, bid B "
        + "WHERE A.id = B.auction "
        + "AND B.`dateTime` BETWEEN A.`dateTime` AND A.expires";
  }

  private void createInputs() {
    createSimpleBoundedValuesTable(
        "auction",
        "id bigint, `dateTime` timestamp(3), expires timestamp(3), category bigint",
        List.of());
    createSimpleBoundedValuesTable(
        "bid", "auction bigint, price bigint, `dateTime` timestamp(3)", List.of());
  }

  private void createInputs(StreamTableEnvironment tableEnv) {
    final String auctionData = TestValuesTableFactory.registerData(List.of());
    tableEnv.executeSql(
        "CREATE TABLE auction ("
            + "id bigint, `dateTime` timestamp(3), expires timestamp(3), category bigint"
            + ") WITH ('connector'='values', 'bounded'='true', 'data-id'='"
            + auctionData
            + "', 'nested-projection-supported'='true')");
    final String bidData = TestValuesTableFactory.registerData(List.of());
    tableEnv.executeSql(
        "CREATE TABLE bid ("
            + "auction bigint, price bigint, `dateTime` timestamp(3)"
            + ") WITH ('connector'='values', 'bounded'='true', 'data-id'='"
            + bidData
            + "', 'nested-projection-supported'='true')");
  }

  private static TwoInputTransformation<?, ?, ?> findJoin(Transformation<?> transformation) {
    if (transformation instanceof TwoInputTransformation
        && ((TwoInputTransformation<?, ?, ?>) transformation).getOperatorFactory()
            instanceof GlutenTwoInputOperatorFactory) {
      return (TwoInputTransformation<?, ?, ?>) transformation;
    }
    for (Transformation<?> input : transformation.getInputs()) {
      final TwoInputTransformation<?, ?, ?> found = findJoin(input);
      if (found != null) {
        return found;
      }
    }
    return null;
  }

  private static void checkExchange(Transformation<?> input, int width, int max) {
    assertThat(input).isInstanceOf(PartitionTransformation.class);
    PartitionTransformation<?> exchange = (PartitionTransformation<?>) input;
    assertThat(exchange.getParallelism()).isEqualTo(width);
    assertThat(exchange.getPartitioner()).isInstanceOf(GlutenKeyGroupStreamPartitioner.class);
    GlutenKeyGroupStreamPartitioner router =
        (GlutenKeyGroupStreamPartitioner) exchange.getPartitioner();
    assertThat(router.getMaxParallelism()).isEqualTo(max);
    SerializationDelegate<StreamRecord<StatefulRecord>> delegate =
        new SerializationDelegate<>(null);
    for (int key = 0; key < width; key++) {
      delegate.setInstance(new StreamRecord<>(new StatefulRecord("test", 0L, 0L, false, key)));
      assertThat(router.selectChannel(delegate)).isEqualTo(key);
    }
    OneInputTransformation<?, ?> generator =
        (OneInputTransformation<?, ?>) exchange.getInputs().get(0);
    GlutenOneInputOperator<?, ?> operator = (GlutenOneInputOperator<?, ?>) generator.getOperator();
    StreamPartitionNode node = (StreamPartitionNode) operator.getPlanNode().getNode();
    assertThat(node.getNumPartitions()).isEqualTo(width);
    LocalPartitionNode local = (LocalPartitionNode) node.getPartition();
    KeyGroupPartitionFunctionSpec spec =
        (KeyGroupPartitionFunctionSpec) local.getPartitionFunctionSpec();
    assertThat(spec.getKeyChannels()).containsExactly(0);
    assertThat(spec.getMaxParallelism()).isEqualTo(max);
  }

  @Test
  void testQ4JoinPlan() {
    final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(2);
    env.setMaxParallelism(256);
    final EnvironmentSettings settings =
        EnvironmentSettings.newInstance().inStreamingMode().build();
    final StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);
    createInputs(tableEnv);

    final String query = q4JoinQuery();
    final Table joinTable = tableEnv.sqlQuery(query);
    final String explain = joinTable.explain(ExplainDetail.JSON_EXECUTION_PLAN);
    assertThat(explain).isNotBlank().contains("Join");

    final TwoInputTransformation<?, ?, ?> join =
        findJoin(
            tableEnv.toRetractStream(joinTable, TypeInformation.of(Row.class)).getTransformation());
    assertThat(join).isNotNull();
    // Observed on the translated transformation, never set by the test.
    assertThat(join.getParallelism()).isEqualTo(2);
    assertThat(join.getStateKeySelector1()).isNull();
    assertThat(join.getStateKeySelector2()).isNull();
    assertThat(join.getStateKeyType()).isNull();

    final GlutenTwoInputOperatorFactory factory =
        (GlutenTwoInputOperatorFactory) join.getOperatorFactory();
    final StreamJoinNode joinNode = (StreamJoinNode) factory.getOperator().getPlanNode().getNode();
    assertThat(joinNode.getLeftKeyedStateSpec()).isInstanceOf(StateKeySpec.class);
    assertThat(joinNode.getRightKeyedStateSpec()).isInstanceOf(StateKeySpec.class);
    assertThat(joinNode.getLeftKeyedStateSpec().getKeyChannels()).containsExactly(0);
    assertThat(joinNode.getRightKeyedStateSpec().getKeyChannels()).containsExactly(0);
    assertThat(joinNode.getLeftKeyedStateSpec().getKeyTypes().get(0))
        .isInstanceOf(BigIntType.class);
    assertThat(joinNode.getRightKeyedStateSpec().getKeyTypes().get(0))
        .isInstanceOf(BigIntType.class);
    assertThat(joinNode.getFilterNullKeys()).containsExactly(true);
    assertThat(joinNode.getOutputType().size()).isEqualTo(7);
    assertThat(joinNode.getOutputType().getNames())
        .containsExactly("id", "dateTime", "expires", "category", "auction", "price", "dateTime0");

    final JsonNode json = Serde.parseTree(Serde.toJson(joinNode));
    assertThat(json.get("leftKeyedStateSpec").get("name").asText()).isEqualTo("StateKeySpec");
    assertThat(json.get("rightKeyedStateSpec").get("name").asText()).isEqualTo("StateKeySpec");
    final String condition = json.get("probe").get("joinCondition").toString();
    assertThat(condition)
        .contains("equalto")
        .doesNotContain("CastTypedExpr")
        .contains("greaterthanorequal")
        .contains("lessthanorequal")
        .contains("id")
        .contains("auction")
        .contains("dateTime0")
        .contains("dateTime")
        .contains("expires");

    checkExchange(join.getInput1(), 2, 256);
    checkExchange(join.getInput2(), 2, 256);
  }

  @Test
  void testNonEquiOnlyJoinFailsAtPlanning() {
    createInputs();
    final Table joinTable =
        tEnv().sqlQuery("SELECT A.id, B.price FROM auction A JOIN bid B ON A.id > B.auction");
    assertThatThrownBy(() -> tEnv().toRetractStream(joinTable, TypeInformation.of(Row.class)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("requires an equality key");
  }

  @Test
  void testEnabledTtlFailsAtPlanning() {
    createInputs();
    final Table joinTable = tEnv().sqlQuery(q4JoinQuery());
    final Duration oldTtl = tEnv().getConfig().get(ExecutionConfigOptions.IDLE_STATE_RETENTION);
    tEnv().getConfig().set(ExecutionConfigOptions.IDLE_STATE_RETENTION, Duration.ofMillis(1));
    try {
      assertThatThrownBy(() -> tEnv().toRetractStream(joinTable, TypeInformation.of(Row.class)))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("does not support state TTL");
    } finally {
      tEnv().getConfig().set(ExecutionConfigOptions.IDLE_STATE_RETENTION, oldTtl);
    }
  }

  @Test
  void testLeftTtlHintFailsAtPlanning() {
    assertTtlHintRejected("A");
  }

  @Test
  void testRightTtlHintFailsAtPlanning() {
    assertTtlHintRejected("B");
  }

  private void assertTtlHintRejected(String alias) {
    createInputs();
    final Table joinTable =
        tEnv()
            .sqlQuery(
                "SELECT /*+ STATE_TTL('"
                    + alias
                    + "' = '1h') */ A.id, B.price "
                    + "FROM auction AS A INNER JOIN bid AS B ON A.id = B.auction");
    assertThatThrownBy(() -> tEnv().toRetractStream(joinTable, TypeInformation.of(Row.class)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not support state TTL");
  }

  @Test
  void testCompositeKeyWithOneUniqueInput() {
    final String id = TestValuesTableFactory.registerData(List.of());
    tEnv()
        .executeSql(
            "CREATE TABLE listings (id bigint, category bigint, PRIMARY KEY (id) NOT ENFORCED) "
                + "WITH ('connector'='values', 'bounded'='true', 'data-id'='"
                + id
                + "')");
    createSimpleBoundedValuesTable("offers", "category bigint, auction bigint", List.of());
    final Table query =
        tEnv()
            .sqlQuery(
                "SELECT * FROM listings A JOIN offers B ON A.id = B.auction AND A.category = B.category");
    final TwoInputTransformation<?, ?, ?> join =
        findJoin(
            tEnv()
                .toRetractStream(query, TypeInformation.of(Row.class))
                .javaStream()
                .getTransformation());
    assertThat(join).isNotNull();
    GlutenTwoInputOperatorFactory factory =
        (GlutenTwoInputOperatorFactory) join.getOperatorFactory();
    StreamJoinNode node = (StreamJoinNode) factory.getOperator().getPlanNode().getNode();
    assertThat(node.getLeftKeyedStateSpec().getKeyChannels()).containsExactly(0, 1);
    assertThat(node.getRightKeyedStateSpec().getKeyChannels()).containsExactly(1, 0);
    assertThat(node.getFilterNullKeys()).containsExactly(true, true);
  }
}
