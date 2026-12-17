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
package org.apache.gluten.velox;

import org.apache.gluten.streaming.api.operators.GlutenStreamSource;
import org.apache.gluten.table.runtime.config.VeloxConnectorConfig;

import io.github.zhztheplayer.velox4j.connector.PulsarTableHandle;
import io.github.zhztheplayer.velox4j.expression.FieldAccessTypedExpr;
import io.github.zhztheplayer.velox4j.plan.EmptyNode;
import io.github.zhztheplayer.velox4j.plan.PlanNode;
import io.github.zhztheplayer.velox4j.plan.ProjectNode;
import io.github.zhztheplayer.velox4j.plan.TableScanNode;
import io.github.zhztheplayer.velox4j.plan.TableScanWithWatermarkNode;
import io.github.zhztheplayer.velox4j.plan.WatermarkPushDownSpec;
import io.github.zhztheplayer.velox4j.type.IntegerType;

import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.operators.StreamSource;
import org.apache.flink.streaming.api.transformations.LegacySourceTransformation;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;

class PulsarSourceSinkFactoryTest {

  private final PulsarSourceSinkFactory factory = new PulsarSourceSinkFactory();

  @Test
  void serviceLoaderDiscoversPulsarFactory() {
    List<String> factoryNames =
        StreamSupport.stream(ServiceLoader.load(VeloxSourceSinkFactory.class).spliterator(), false)
            .map(factory -> factory.getClass().getName())
            .collect(Collectors.toList());

    assertThat(factoryNames).contains("org.apache.gluten.velox.PulsarSourceSinkFactory");
  }

  @Test
  @SuppressWarnings("unchecked")
  void runtimeConnectorConfigIncludesPulsarConnector() throws Exception {
    Field connectors = VeloxConnectorConfig.class.getDeclaredField("CONNECTORS");
    connectors.setAccessible(true);

    assertThat((List<String>) connectors.get(null)).contains("connector-pulsar");
  }

  @Test
  void tableParametersMapFlinkSqlOptionsToVeloxPulsarOptions() {
    PulsarSource source = new PulsarSource();
    source.options.put("pulsar.client.serviceUrl", "pulsar://127.0.0.1:16650");
    source.options.put("admin-url", "http://127.0.0.1:18080");
    source.options.put("topics", "persistent://public/default/gluten-pulsar-smoke");
    source.options.put("pulsar.consumer.subscriptionName", "gluten-test-sub");
    source.options.put("format", "raw");
    source.options.put("value.format", "json");
    source.options.put("source.start.message-id", "earliest");
    source.subscriptionType = FakeSubscriptionType.Shared;

    Map<String, String> tableParameters =
        PulsarSourceSinkFactory.buildTableParameters(null, source);

    assertThat(tableParameters)
        .containsEntry("service.url", "pulsar://127.0.0.1:16650")
        .containsEntry("admin.url", "http://127.0.0.1:18080")
        .containsEntry("topic", "persistent://public/default/gluten-pulsar-smoke")
        .containsEntry("subscription.name", "gluten-test-sub")
        .containsEntry("subscription.type", "shared")
        .containsEntry("format", "json")
        .containsEntry("initial.position", "earliest");
  }

  @Test
  void detectsWrappedPulsarSource() {
    assertThat(PulsarSourceSinkFactory.isPulsarSource(new WrappedSource())).isTrue();
  }

  @Test
  void detectsFlinkPulsarSourceFromPulsarSn() {
    assertThat(PulsarSourceSinkFactory.isPulsarSource(new FlinkPulsarSource())).isTrue();
  }

  @Test
  void matchAcceptsLegacyFlinkPulsarSourceTransformation() {
    RowType rowType =
        (RowType)
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.INT()),
                    DataTypes.FIELD("name", DataTypes.STRING()))
                .getLogicalType();
    LegacySourceTransformation<RowData> transformation =
        new LegacySourceTransformation<>(
            "PulsarSource",
            new StreamSource<>(new FlinkPulsarSource()),
            InternalTypeInfo.of(rowType),
            1,
            Boundedness.CONTINUOUS_UNBOUNDED,
            false);

    assertThat(factory.match(transformation)).isTrue();
  }

  @Test
  void buildVeloxSourceWithoutWatermarkPushDownUsesTableScan() {
    PlanNode scan = buildScanNode(Optional.empty());

    assertThat(scan).isInstanceOf(TableScanNode.class);
    assertThat(scan).isNotInstanceOf(TableScanWithWatermarkNode.class);
  }

  @Test
  void buildVeloxSourceWithWatermarkPushDownUsesTableScanWithWatermark() {
    WatermarkPushDownSpec watermarkPushDownSpec = createWatermarkPushDownSpec();

    PlanNode scan = buildScanNode(Optional.of(watermarkPushDownSpec));

    assertThat(scan).isInstanceOf(TableScanWithWatermarkNode.class);
    assertThat(((TableScanWithWatermarkNode) scan).getWatermarkPushDownSpec())
        .isSameAs(watermarkPushDownSpec);
  }

  @Test
  void forwardsJsonIgnoreParseErrors() {
    PlanNode scan =
        buildScanNode(
            Optional.empty(), Map.of("format", "json", "json.ignore-parse-errors", "true"));

    PulsarTableHandle handle = (PulsarTableHandle) ((TableScanNode) scan).getTableHandle();
    assertThat(handle.getTableParameters()).containsEntry("json.ignore-parse-errors", "true");
  }

  @Test
  void forwardsFlinkCheckpointModeToNativePulsar() {
    for (boolean checkpointEnabled : new boolean[] {true, false}) {
      for (Optional<WatermarkPushDownSpec> spec :
          List.of(
              Optional.<WatermarkPushDownSpec>empty(),
              Optional.of(createWatermarkPushDownSpec()))) {
        PlanNode scan = buildScanNode(spec, Map.of(), checkpointEnabled);
        PulsarTableHandle handle =
            (PulsarTableHandle)
                (scan instanceof TableScanWithWatermarkNode
                    ? ((TableScanWithWatermarkNode) scan).getTableHandle()
                    : ((TableScanNode) scan).getTableHandle());
        assertThat(handle.getTableParameters())
            .containsEntry("checkpoint.enabled", Boolean.toString(checkpointEnabled));
      }
    }
  }

  private PlanNode buildScanNode(Optional<WatermarkPushDownSpec> watermarkPushDownSpec) {
    return buildScanNode(watermarkPushDownSpec, Map.of());
  }

  private PlanNode buildScanNode(
      Optional<WatermarkPushDownSpec> watermarkPushDownSpec, Map<String, String> tableOptions) {
    return buildScanNode(watermarkPushDownSpec, tableOptions, false);
  }

  private PlanNode buildScanNode(
      Optional<WatermarkPushDownSpec> watermarkPushDownSpec,
      Map<String, String> tableOptions,
      boolean checkpointEnabled) {
    Map<String, Object> parameters = new HashMap<>();
    parameters.put(ScanTableSource.class.getName(), null);
    parameters.put(SourceOptionsUtils.TABLE_OPTIONS_KEY, tableOptions);
    parameters.put("checkpoint.enabled", checkpointEnabled);
    parameters.put("watermarkPushDownSpec", watermarkPushDownSpec);
    LegacySourceTransformation<RowData> transformation =
        (LegacySourceTransformation<RowData>)
            factory.buildVeloxSource(createLegacyPulsarTransformation(), parameters);

    GlutenStreamSource source = (GlutenStreamSource) transformation.getOperator();
    return source.getPlanNode().getNode();
  }

  private static LegacySourceTransformation<RowData> createLegacyPulsarTransformation() {
    RowType rowType =
        (RowType)
            DataTypes.ROW(
                    DataTypes.FIELD("id", DataTypes.INT()),
                    DataTypes.FIELD("name", DataTypes.STRING()))
                .getLogicalType();
    return new LegacySourceTransformation<>(
        "PulsarSource",
        new StreamSource<>(new FlinkPulsarSource()),
        InternalTypeInfo.of(rowType),
        1,
        Boundedness.CONTINUOUS_UNBOUNDED,
        false);
  }

  private static WatermarkPushDownSpec createWatermarkPushDownSpec() {
    IntegerType integerType = new IntegerType();
    io.github.zhztheplayer.velox4j.type.RowType rowType =
        new io.github.zhztheplayer.velox4j.type.RowType(List.of("id"), List.of(integerType));
    ProjectNode project =
        new ProjectNode(
            "watermark_project",
            List.of(new EmptyNode(rowType)),
            List.of("watermark"),
            List.of(FieldAccessTypedExpr.create(integerType, "id")));
    return new WatermarkPushDownSpec(project, 1000L, 200L, -1);
  }

  private static class PulsarSource {
    private final Map<String, String> options = new HashMap<>();
    private FakeSubscriptionType subscriptionType;
  }

  /** Name matches flink-connector-pulsar-sn SourceFunction. */
  private static class FlinkPulsarSource implements SourceFunction<RowData> {
    private final Map<String, String> options = new HashMap<>();

    FlinkPulsarSource() {
      options.put("service.url", "pulsar://127.0.0.1:6650");
      options.put("topic", "persistent://public/default/test");
      options.put("subscription.name", "gluten-test");
      options.put("format", "json");
    }

    @Override
    public void run(SourceContext<RowData> ctx) {}

    @Override
    public void cancel() {}
  }

  private static class WrappedSource {
    private final Object source = new PulsarSource();
  }

  private enum FakeSubscriptionType {
    Shared
  }
}
