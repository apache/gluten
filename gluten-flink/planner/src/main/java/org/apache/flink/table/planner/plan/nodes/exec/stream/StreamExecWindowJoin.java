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
package org.apache.flink.table.planner.plan.nodes.exec.stream;

import org.apache.gluten.rexnode.RexConversionContext;
import org.apache.gluten.rexnode.RexNodeConverter;
import org.apache.gluten.rexnode.Utils;
import org.apache.gluten.streaming.api.operators.GlutenTwoInputOperatorFactory;
import org.apache.gluten.table.runtime.operators.GlutenOneInputOperator;
import org.apache.gluten.table.runtime.operators.GlutenTwoInputOperator;
import org.apache.gluten.util.LogicalTypeConverter;
import org.apache.gluten.util.PlanNodeIdGenerator;

import io.github.zhztheplayer.velox4j.connector.ExternalStreamTableHandle;
import io.github.zhztheplayer.velox4j.plan.EmptyNode;
import io.github.zhztheplayer.velox4j.plan.FilterNode;
import io.github.zhztheplayer.velox4j.plan.NestedLoopJoinNode;
import io.github.zhztheplayer.velox4j.plan.PlanNode;
import io.github.zhztheplayer.velox4j.plan.StatefulPlanNode;
import io.github.zhztheplayer.velox4j.plan.StreamWindowJoinNode;
import io.github.zhztheplayer.velox4j.plan.TableScanNode;

import org.apache.flink.FlinkVersion;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.transformations.TwoInputTransformation;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.logical.HoppingWindowSpec;
import org.apache.flink.table.planner.plan.logical.TumblingWindowSpec;
import org.apache.flink.table.planner.plan.logical.WindowAttachedWindowingStrategy;
import org.apache.flink.table.planner.plan.logical.WindowingStrategy;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.SingleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.spec.JoinSpec;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.planner.plan.nodes.exec.utils.TransformationMetadata;
import org.apache.flink.table.planner.plan.utils.JoinUtil;
import org.apache.flink.table.planner.plan.utils.KeySelectorUtil;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.RowType;

import org.apache.flink.shaded.guava31.com.google.common.collect.Lists;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import org.apache.calcite.rex.RexNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** {@link StreamExecNode} for WindowJoin. */
@ExecNodeMetadata(
    name = "stream-exec-window-join",
    version = 1,
    consumedOptions = "table.local-time-zone",
    producedTransformations = StreamExecWindowJoin.WINDOW_JOIN_TRANSFORMATION,
    minPlanVersion = FlinkVersion.v1_15,
    minStateVersion = FlinkVersion.v1_15)
public class StreamExecWindowJoin extends ExecNodeBase<RowData>
    implements StreamExecNode<RowData>, SingleTransformationTranslator<RowData> {

  public static final String WINDOW_JOIN_TRANSFORMATION = "window-join";

  public static final String FIELD_NAME_JOIN_SPEC = "joinSpec";
  public static final String FIELD_NAME_LEFT_WINDOWING = "leftWindowing";
  public static final String FIELD_NAME_RIGHT_WINDOWING = "rightWindowing";

  @JsonProperty(FIELD_NAME_JOIN_SPEC)
  private final JoinSpec joinSpec;

  @JsonProperty(FIELD_NAME_LEFT_WINDOWING)
  private final WindowingStrategy leftWindowing;

  @JsonProperty(FIELD_NAME_RIGHT_WINDOWING)
  private final WindowingStrategy rightWindowing;

  public StreamExecWindowJoin(
      ReadableConfig tableConfig,
      JoinSpec joinSpec,
      WindowingStrategy leftWindowing,
      WindowingStrategy rightWindowing,
      InputProperty leftInputProperty,
      InputProperty rightInputProperty,
      RowType outputType,
      String description) {
    this(
        ExecNodeContext.newNodeId(),
        ExecNodeContext.newContext(StreamExecWindowJoin.class),
        ExecNodeContext.newPersistedConfig(StreamExecWindowJoin.class, tableConfig),
        joinSpec,
        leftWindowing,
        rightWindowing,
        Lists.newArrayList(leftInputProperty, rightInputProperty),
        outputType,
        description);
  }

  @JsonCreator
  public StreamExecWindowJoin(
      @JsonProperty(FIELD_NAME_ID) int id,
      @JsonProperty(FIELD_NAME_TYPE) ExecNodeContext context,
      @JsonProperty(FIELD_NAME_CONFIGURATION) ReadableConfig persistedConfig,
      @JsonProperty(FIELD_NAME_JOIN_SPEC) JoinSpec joinSpec,
      @JsonProperty(FIELD_NAME_LEFT_WINDOWING) WindowingStrategy leftWindowing,
      @JsonProperty(FIELD_NAME_RIGHT_WINDOWING) WindowingStrategy rightWindowing,
      @JsonProperty(FIELD_NAME_INPUT_PROPERTIES) List<InputProperty> inputProperties,
      @JsonProperty(FIELD_NAME_OUTPUT_TYPE) RowType outputType,
      @JsonProperty(FIELD_NAME_DESCRIPTION) String description) {
    super(id, context, persistedConfig, inputProperties, outputType, description);
    checkArgument(inputProperties.size() == 2);
    this.joinSpec = checkNotNull(joinSpec);
    validate(leftWindowing);
    validate(rightWindowing);
    this.leftWindowing = leftWindowing;
    this.rightWindowing = rightWindowing;
  }

  private void validate(WindowingStrategy windowing) {
    // validate window strategy
    if (!windowing.isRowtime()) {
      throw new TableException("Processing time Window Join is not supported yet.");
    }

    if (!(windowing instanceof WindowAttachedWindowingStrategy)) {
      throw new TableException(windowing.getClass().getName() + " is not supported yet.");
    }
  }

  // The shapes that offload to the velox WindowJoin operator: INNER joins
  // over TUMBLE or HOP windows on non-LTZ time attributes, with or without a
  // residual join condition. Any other shape - other join types, SESSION
  // windows, TIMESTAMP_LTZ time attributes - fails here at plan time, naming
  // what is not supported; the join never runs on another engine.
  private void validateSupportedShape() {
    if (joinSpec.getJoinType() != FlinkJoinType.INNER) {
      throw new TableException(
          "Velox window join supports only INNER joins, got: " + joinSpec.getJoinType());
    }
    if (!isSupportedWindow(leftWindowing) || !isSupportedWindow(rightWindowing)) {
      throw new TableException("Velox window join supports only TUMBLE and HOP windows");
    }
    if (leftWindowing.getTimeAttributeType() instanceof LocalZonedTimestampType
        || rightWindowing.getTimeAttributeType() instanceof LocalZonedTimestampType) {
      throw new TableException(
          "Velox window join does not support TIMESTAMP_LTZ time attributes yet");
    }
  }

  // TUMBLE and HOP windows: the operator keys its state by the window end
  // and fires when the watermark passes it, so it does not care how the TVF
  // computed the window. Both kinds tag every output row with exactly one
  // window (a row appears once per window it belongs to). SESSION windows
  // are left out until a test covers them.
  private static boolean isSupportedWindow(WindowingStrategy windowing) {
    return windowing.getWindow() instanceof TumblingWindowSpec
        || windowing.getWindow() instanceof HoppingWindowSpec;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<RowData> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    int leftWindowEndIndex = ((WindowAttachedWindowingStrategy) leftWindowing).getWindowEnd();
    int rightWindowEndIndex = ((WindowAttachedWindowingStrategy) rightWindowing).getWindowEnd();
    final ExecEdge leftInputEdge = getInputEdges().get(0);
    final ExecEdge rightInputEdge = getInputEdges().get(1);

    final Transformation<RowData> leftTransform =
        (Transformation<RowData>) leftInputEdge.translateToPlan(planner);
    final Transformation<RowData> rightTransform =
        (Transformation<RowData>) rightInputEdge.translateToPlan(planner);

    final RowType leftType = (RowType) leftInputEdge.getOutputType();
    final RowType rightType = (RowType) rightInputEdge.getOutputType();
    JoinUtil.validateJoinSpec(joinSpec, leftType, rightType, true);

    final int[] leftJoinKey = joinSpec.getLeftKeys();
    final int[] rightJoinKey = joinSpec.getRightKeys();

    final InternalTypeInfo<RowData> leftTypeInfo = InternalTypeInfo.of(leftType);
    final InternalTypeInfo<RowData> rightTypeInfo = InternalTypeInfo.of(rightType);

    // --- Begin Gluten-specific code changes ---
    validateSupportedShape();
    TwoInputStreamOperator operator;
    io.github.zhztheplayer.velox4j.type.RowType leftInputType =
        (io.github.zhztheplayer.velox4j.type.RowType) LogicalTypeConverter.toVLType(leftType);
    io.github.zhztheplayer.velox4j.type.RowType rightInputType =
        (io.github.zhztheplayer.velox4j.type.RowType) LogicalTypeConverter.toVLType(rightType);
    // The operator evaluates no join condition: it emits the equi-join pairs
    // of a window (see the probe node below). A residual condition is
    // therefore applied by a velox Filter operator above the join, see
    // createResidualFilter.
    final boolean residual = joinSpec.getNonEquiCondition().isPresent();
    io.github.zhztheplayer.velox4j.type.RowType outputType =
        (io.github.zhztheplayer.velox4j.type.RowType)
            LogicalTypeConverter.toVLType(getOutputType());
    rightInputType = Utils.substituteSameName(leftInputType, rightInputType, outputType);

    PlanNode leftInput =
        new TableScanNode(
            PlanNodeIdGenerator.newId(),
            leftInputType,
            new ExternalStreamTableHandle("connector-external-stream"),
            List.of());
    PlanNode rightInput =
        new TableScanNode(
            PlanNodeIdGenerator.newId(),
            rightInputType,
            new ExternalStreamTableHandle("connector-external-stream"),
            List.of());
    // The state key is the composite (equi key..., window end): the
    // window end rides the key row, so the exchange, the state bucketing
    // and the timer key all agree on one key.
    List<Integer> leftKeyIndexes = new ArrayList<>();
    for (int channel : leftJoinKey) {
      leftKeyIndexes.add(channel);
    }
    if (!leftKeyIndexes.contains(leftWindowEndIndex)) {
      leftKeyIndexes.add(leftWindowEndIndex);
    }
    List<Integer> rightKeyIndexes = new ArrayList<>();
    for (int channel : rightJoinKey) {
      rightKeyIndexes.add(channel);
    }
    if (!rightKeyIndexes.contains(rightWindowEndIndex)) {
      rightKeyIndexes.add(rightWindowEndIndex);
    }
    // The probe carries no condition: the state buckets (join key...,
    // window end) already enforce every key-equality conjunct, so the
    // operator takes its native fast path (zero-copy dictionary cross
    // product) over the equi-join pairs. The probe mirrors the join type;
    // the window join operator itself implements the semantics. A residual
    // condition is not evaluated here, it filters the pairs above the join.
    NestedLoopJoinNode probeNode =
        new NestedLoopJoinNode(
            PlanNodeIdGenerator.newId(),
            Utils.toVLJoinType(joinSpec.getJoinType()),
            null,
            new EmptyNode(leftInputType),
            new EmptyNode(rightInputType),
            outputType);
    PlanNode join =
        new StreamWindowJoinNode(
            PlanNodeIdGenerator.newId(),
            leftInput,
            rightInput,
            probeNode,
            outputType,
            leftWindowEndIndex,
            rightWindowEndIndex,
            leftKeyIndexes,
            rightKeyIndexes,
            /* shiftTimeZone = */ 0,
            /* joinType = */ Utils.toVLJoinType(joinSpec.getJoinType()));
    operator =
        new GlutenTwoInputOperator(
            new StatefulPlanNode(join.getId(), join),
            leftInput.getId(),
            rightInput.getId(),
            leftInputType,
            rightInputType,
            Map.of(join.getId(), outputType),
            RowData.class,
            RowData.class,
            "StreamExecWindowJoin");

    final RowType returnType = (RowType) getOutputType();
    final TwoInputTransformation<RowData, RowData, RowData> transform =
        ExecNodeUtil.createTwoInputTransformation(
            leftTransform,
            rightTransform,
            createTransformationMeta(WINDOW_JOIN_TRANSFORMATION, config),
            new GlutenTwoInputOperatorFactory<RowData, RowData, RowData>(
                (StreamOperator<RowData>) operator),
            InternalTypeInfo.of(returnType),
            leftTransform.getParallelism(),
            0L,
            false);
    // --- End Gluten-specific code changes ---

    // set KeyType and Selector for state
    RowDataKeySelector leftSelect =
        KeySelectorUtil.getRowDataSelector(
            planner.getFlinkContext().getClassLoader(), leftJoinKey, leftTypeInfo);
    RowDataKeySelector rightSelect =
        KeySelectorUtil.getRowDataSelector(
            planner.getFlinkContext().getClassLoader(), rightJoinKey, rightTypeInfo);
    transform.setStateKeySelectors(leftSelect, rightSelect);
    transform.setStateKeyType(leftSelect.getProducedType());
    if (residual) {
      // This node's output becomes the filter's transformation: a second
      // gluten operator (a velox Filter) chained above the join. For INNER
      // the equi-join pairs of a window that the residual predicate accepts
      // are exactly the join's result, so the filter is exact.
      return createResidualFilter(
          transform, outputType, joinSpec.getNonEquiCondition().get(), returnType);
    }
    return transform;
  }

  // The residual predicate is a velox expression and resolves its columns by
  // name over the join output (left fields, then right fields). A column
  // name that appears on both sides could make it address the wrong one, so
  // repeated names get an "_R<i>" suffix. Positions and types stay as they
  // are: the join output binds to this type by position.
  private static io.github.zhztheplayer.velox4j.type.RowType uniqueOutputType(
      io.github.zhztheplayer.velox4j.type.RowType output) {
    List<String> names = new ArrayList<>();
    for (String name : output.getNames()) {
      String unique = name;
      for (int i = 0; names.contains(unique); i++) {
        unique = name + "_R" + i;
      }
      names.add(unique);
    }
    return new io.github.zhztheplayer.velox4j.type.RowType(names, output.getChildren());
  }

  // The residual condition's operator: a gluten one-input operator whose
  // velox plan is a single Filter over the join result. It sits directly
  // above the join with the join's parallelism, so Flink can chain both into
  // one task, and it returns the rows that pass unchanged. The predicate's
  // input references address the concatenation of left and right, which is
  // the join output; the names come from uniqueOutputType.
  private Transformation<RowData> createResidualFilter(
      Transformation<RowData> joinTransform,
      io.github.zhztheplayer.velox4j.type.RowType joinOutputType,
      RexNode residual,
      RowType returnType) {
    io.github.zhztheplayer.velox4j.type.RowType filterInputType = uniqueOutputType(joinOutputType);
    PlanNode filter =
        new FilterNode(
            PlanNodeIdGenerator.newId(),
            List.of(new EmptyNode(filterInputType)),
            RexNodeConverter.toTypedExpr(
                residual, new RexConversionContext(filterInputType.getNames())));
    final OneInputStreamOperator filterOperator =
        new GlutenOneInputOperator(
            new StatefulPlanNode(filter.getId(), filter),
            PlanNodeIdGenerator.newId(),
            filterInputType,
            Map.of(filter.getId(), filterInputType),
            RowData.class,
            RowData.class,
            "StreamExecWindowJoin");
    return ExecNodeUtil.createOneInputTransformation(
        joinTransform,
        new TransformationMetadata("gluten-calc", "Gluten window join residual filter"),
        filterOperator,
        InternalTypeInfo.of(returnType),
        joinTransform.getParallelism(),
        false);
  }
}
