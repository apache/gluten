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
import org.apache.gluten.streaming.runtime.partitioner.GlutenKeyGroupStreamPartitioner;
import org.apache.gluten.table.runtime.keyselector.GlutenKeySelector;
import org.apache.gluten.table.runtime.operators.GlutenOneInputOperator;
import org.apache.gluten.table.runtime.operators.GlutenTwoInputOperator;
import org.apache.gluten.util.LogicalTypeConverter;
import org.apache.gluten.util.PlanNodeIdGenerator;

import io.github.zhztheplayer.velox4j.connector.ExternalStreamTableHandle;
import io.github.zhztheplayer.velox4j.expression.CallTypedExpr;
import io.github.zhztheplayer.velox4j.expression.FieldAccessTypedExpr;
import io.github.zhztheplayer.velox4j.expression.InputTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;
import io.github.zhztheplayer.velox4j.plan.EmptyNode;
import io.github.zhztheplayer.velox4j.plan.NestedLoopJoinNode;
import io.github.zhztheplayer.velox4j.plan.PlanNode;
import io.github.zhztheplayer.velox4j.plan.ProjectNode;
import io.github.zhztheplayer.velox4j.plan.StatefulPlanNode;
import io.github.zhztheplayer.velox4j.plan.StreamJoinNode;
import io.github.zhztheplayer.velox4j.plan.TableScanNode;
import io.github.zhztheplayer.velox4j.stateful.StateKeySpec;
import io.github.zhztheplayer.velox4j.type.BooleanType;

import org.apache.flink.FlinkVersion;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.TwoInputStreamOperator;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.TwoInputTransformation;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.SingleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.StateMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.spec.JoinSpec;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.planner.plan.nodes.exec.utils.TransformationMetadata;
import org.apache.flink.table.planner.plan.utils.JoinUtil;
import org.apache.flink.table.planner.plan.utils.KeySelectorUtil;
import org.apache.flink.table.planner.plan.utils.MinibatchUtil;
import org.apache.flink.table.runtime.generated.GeneratedJoinCondition;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.runtime.operators.join.stream.MiniBatchStreamingJoinOperator;
import org.apache.flink.table.runtime.operators.join.stream.StreamingSemiAntiJoinOperator;
import org.apache.flink.table.runtime.operators.join.stream.state.JoinInputSideSpec;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;

import org.apache.flink.shaded.guava31.com.google.common.collect.Lists;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import org.apache.calcite.rex.RexNode;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * {@link StreamExecNode} for regular Joins.
 *
 * <p>Regular joins are the most generic type of join in which any new records or changes to either
 * side of the join input are visible and are affecting the whole join result.
 */
@ExecNodeMetadata(
    name = "stream-exec-join",
    version = 1,
    producedTransformations = StreamExecJoin.JOIN_TRANSFORMATION,
    minPlanVersion = FlinkVersion.v1_15,
    minStateVersion = FlinkVersion.v1_15)
public class StreamExecJoin extends ExecNodeBase<RowData>
    implements StreamExecNode<RowData>, SingleTransformationTranslator<RowData> {

  public static final String JOIN_TRANSFORMATION = "join";

  public static final String LEFT_STATE_NAME = "leftState";

  public static final String RIGHT_STATE_NAME = "rightState";

  public static final String FIELD_NAME_JOIN_SPEC = "joinSpec";
  public static final String FIELD_NAME_LEFT_UPSERT_KEYS = "leftUpsertKeys";
  public static final String FIELD_NAME_RIGHT_UPSERT_KEYS = "rightUpsertKeys";

  @JsonProperty(FIELD_NAME_JOIN_SPEC)
  private final JoinSpec joinSpec;

  @JsonProperty(FIELD_NAME_LEFT_UPSERT_KEYS)
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  private final List<int[]> leftUpsertKeys;

  @JsonProperty(FIELD_NAME_RIGHT_UPSERT_KEYS)
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  private final List<int[]> rightUpsertKeys;

  @Nullable
  @JsonProperty(FIELD_NAME_STATE)
  @JsonInclude(JsonInclude.Include.NON_NULL)
  private final List<StateMetadata> stateMetadataList;

  public StreamExecJoin(
      ReadableConfig tableConfig,
      JoinSpec joinSpec,
      List<int[]> leftUpsertKeys,
      List<int[]> rightUpsertKeys,
      InputProperty leftInputProperty,
      InputProperty rightInputProperty,
      Map<Integer, Long> stateTtlFromHint,
      RowType outputType,
      String description) {
    this(
        ExecNodeContext.newNodeId(),
        ExecNodeContext.newContext(StreamExecJoin.class),
        ExecNodeContext.newPersistedConfig(StreamExecJoin.class, tableConfig),
        joinSpec,
        leftUpsertKeys,
        rightUpsertKeys,
        StateMetadata.getMultiInputOperatorDefaultMeta(
            stateTtlFromHint, tableConfig, LEFT_STATE_NAME, RIGHT_STATE_NAME),
        Lists.newArrayList(leftInputProperty, rightInputProperty),
        outputType,
        description);
  }

  @JsonCreator
  public StreamExecJoin(
      @JsonProperty(FIELD_NAME_ID) int id,
      @JsonProperty(FIELD_NAME_TYPE) ExecNodeContext context,
      @JsonProperty(FIELD_NAME_CONFIGURATION) ReadableConfig persistedConfig,
      @JsonProperty(FIELD_NAME_JOIN_SPEC) JoinSpec joinSpec,
      @JsonProperty(FIELD_NAME_LEFT_UPSERT_KEYS) List<int[]> leftUpsertKeys,
      @JsonProperty(FIELD_NAME_RIGHT_UPSERT_KEYS) List<int[]> rightUpsertKeys,
      @Nullable @JsonProperty(FIELD_NAME_STATE) List<StateMetadata> stateMetadataList,
      @JsonProperty(FIELD_NAME_INPUT_PROPERTIES) List<InputProperty> inputProperties,
      @JsonProperty(FIELD_NAME_OUTPUT_TYPE) RowType outputType,
      @JsonProperty(FIELD_NAME_DESCRIPTION) String description) {
    super(id, context, persistedConfig, inputProperties, outputType, description);
    checkArgument(inputProperties.size() == 2);
    this.joinSpec = checkNotNull(joinSpec);
    this.leftUpsertKeys = leftUpsertKeys;
    this.rightUpsertKeys = rightUpsertKeys;
    this.stateMetadataList = stateMetadataList;
  }

  @Override
  @SuppressWarnings("unchecked")
  protected Transformation<RowData> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    final ExecEdge leftInputEdge = getInputEdges().get(0);
    final ExecEdge rightInputEdge = getInputEdges().get(1);

    final Transformation<RowData> leftTransform =
        (Transformation<RowData>) leftInputEdge.translateToPlan(planner);
    final Transformation<RowData> rightTransform =
        (Transformation<RowData>) rightInputEdge.translateToPlan(planner);
    // Gluten-specific: effective join inputs, possibly wrapped in a pass-through gluten
    // operator (see the gluten branch below) so both input edges carry StatefulRecord.
    Transformation<RowData> effLeftTransform = leftTransform;
    Transformation<RowData> effRightTransform = rightTransform;

    final RowType leftType = (RowType) leftInputEdge.getOutputType();
    final RowType rightType = (RowType) rightInputEdge.getOutputType();
    JoinUtil.validateJoinSpec(joinSpec, leftType, rightType, true);

    final int[] leftJoinKey = joinSpec.getLeftKeys();
    final int[] rightJoinKey = joinSpec.getRightKeys();

    final InternalTypeInfo<RowData> leftTypeInfo = InternalTypeInfo.of(leftType);
    final JoinInputSideSpec leftInputSpec =
        JoinUtil.analyzeJoinInput(
            planner.getFlinkContext().getClassLoader(), leftTypeInfo, leftJoinKey, leftUpsertKeys);

    final InternalTypeInfo<RowData> rightTypeInfo = InternalTypeInfo.of(rightType);
    final JoinInputSideSpec rightInputSpec =
        JoinUtil.analyzeJoinInput(
            planner.getFlinkContext().getClassLoader(),
            rightTypeInfo,
            rightJoinKey,
            rightUpsertKeys);

    GeneratedJoinCondition generatedCondition =
        JoinUtil.generateConditionFunction(
            config, planner.getFlinkContext().getClassLoader(), joinSpec, leftType, rightType);

    List<Long> leftAndRightStateRetentionTime =
        StateMetadata.getStateTtlForMultiInputOperator(config, 2, stateMetadataList);
    long leftStateRetentionTime = leftAndRightStateRetentionTime.get(0);
    long rightStateRetentionTime = leftAndRightStateRetentionTime.get(1);

    TwoInputStreamOperator operator;
    FlinkJoinType joinType = joinSpec.getJoinType();
    final boolean isMiniBatchEnabled = MinibatchUtil.isMiniBatchEnabled(config);
    if (joinType == FlinkJoinType.ANTI || joinType == FlinkJoinType.SEMI) {
      operator =
          new StreamingSemiAntiJoinOperator(
              joinType == FlinkJoinType.ANTI,
              leftTypeInfo,
              rightTypeInfo,
              generatedCondition,
              leftInputSpec,
              rightInputSpec,
              joinSpec.getFilterNulls(),
              leftStateRetentionTime,
              rightStateRetentionTime);
    } else {
      boolean leftIsOuter = joinType == FlinkJoinType.LEFT || joinType == FlinkJoinType.FULL;
      boolean rightIsOuter = joinType == FlinkJoinType.RIGHT || joinType == FlinkJoinType.FULL;
      if (isMiniBatchEnabled) {
        operator =
            MiniBatchStreamingJoinOperator.newMiniBatchStreamJoinOperator(
                joinType,
                leftTypeInfo,
                rightTypeInfo,
                generatedCondition,
                leftInputSpec,
                rightInputSpec,
                leftIsOuter,
                rightIsOuter,
                joinSpec.getFilterNulls(),
                leftStateRetentionTime,
                rightStateRetentionTime,
                MinibatchUtil.createMiniBatchCoTrigger(config));
      } else {
        // --- Begin Gluten-specific code changes ---
        checkArgument(joinType == FlinkJoinType.INNER, "StreamJoin supports only INNER");
        checkArgument(leftJoinKey.length > 0, "Native StreamJoin requires an equality key");
        // The native join retains both sides without expiring idle state.
        checkArgument(
            leftStateRetentionTime == 0 && rightStateRetentionTime == 0,
            "Native StreamJoin does not support state TTL. Disable TTL on both inputs.");
        io.github.zhztheplayer.velox4j.type.RowType leftInputType =
            (io.github.zhztheplayer.velox4j.type.RowType)
                LogicalTypeConverter.toVLType(leftInputEdge.getOutputType());
        io.github.zhztheplayer.velox4j.type.RowType rightInputType =
            (io.github.zhztheplayer.velox4j.type.RowType)
                LogicalTypeConverter.toVLType(rightInputEdge.getOutputType());
        io.github.zhztheplayer.velox4j.type.RowType outputType =
            (io.github.zhztheplayer.velox4j.type.RowType)
                LogicalTypeConverter.toVLType(getOutputType());
        rightInputType = Utils.substituteSameName(leftInputType, rightInputType, outputType);
        // A unique key of one input cannot replace any of the join predicates.
        List<FieldAccessTypedExpr> leftKeys =
            Utils.analyzeJoinKeys(leftInputType, leftJoinKey, List.of());
        List<FieldAccessTypedExpr> rightKeys =
            Utils.analyzeJoinKeys(rightInputType, rightJoinKey, List.of());
        TypedExpr joinCondition =
            Utils.generateJoinEqualCondition(leftKeys, rightKeys, joinSpec.getFilterNulls());
        RexNode condition = joinSpec.getNonEquiCondition().orElse(null);
        if (condition != null) {
          RexConversionContext conversionContext = new RexConversionContext(outputType.getNames());
          TypedExpr nonEqual = RexNodeConverter.toTypedExpr(condition, conversionContext);
          joinCondition =
              joinCondition == null
                  ? nonEqual
                  : new CallTypedExpr(new BooleanType(), List.of(joinCondition, nonEqual), "and");
        }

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
        StateKeySpec leftKeyedStateSpec = Utils.joinStateKeySpec(leftInputType, leftJoinKey);
        StateKeySpec rightKeyedStateSpec = Utils.joinStateKeySpec(rightInputType, rightJoinKey);
        boolean[] filterNulls = joinSpec.getFilterNulls();
        List<Boolean> filterNullKeys = new ArrayList<>(filterNulls.length);
        for (boolean filterNull : filterNulls) {
          filterNullKeys.add(filterNull);
        }
        NestedLoopJoinNode probeNode =
            new NestedLoopJoinNode(
                PlanNodeIdGenerator.newId(),
                Utils.toVLJoinType(joinType),
                joinCondition,
                new EmptyNode(leftInputType),
                new EmptyNode(rightInputType),
                outputType);
        PlanNode join =
            new StreamJoinNode(
                PlanNodeIdGenerator.newId(),
                leftInput,
                rightInput,
                probeNode,
                outputType,
                leftKeyedStateSpec,
                rightKeyedStateSpec,
                filterNullKeys);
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
                "StreamExecJoin");
        // Both key generators must route to the join width, even when a
        // bounded source (or only one side of the join) runs at parallelism 1.
        int joinParallelism = planner.getExecEnv().getParallelism();
        if (joinParallelism <= 0) {
          joinParallelism =
              Math.max(
                  1, Math.max(leftTransform.getParallelism(), rightTransform.getParallelism()));
        }
        effLeftTransform =
            prepareJoinInput(
                effLeftTransform,
                leftInputType,
                leftJoinKey,
                leftInputEdge,
                planner,
                joinParallelism,
                "left");
        effRightTransform =
            prepareJoinInput(
                effRightTransform,
                rightInputType,
                rightJoinKey,
                rightInputEdge,
                planner,
                joinParallelism,
                "right");
        // --- End Gluten-specific code changes ---
      }
    }

    final RowType returnType = (RowType) getOutputType();
    final TwoInputTransformation<RowData, RowData, RowData> transform;
    if (operator instanceof GlutenTwoInputOperator) {
      transform =
          ExecNodeUtil.createTwoInputTransformation(
              effLeftTransform,
              effRightTransform,
              createTransformationMeta(JOIN_TRANSFORMATION, config),
              new GlutenTwoInputOperatorFactory<RowData, RowData, RowData>(
                  (StreamOperator<RowData>) operator),
              InternalTypeInfo.of(returnType),
              effLeftTransform.getParallelism(),
              0L,
              false);
    } else {
      transform =
          ExecNodeUtil.createTwoInputTransformation(
              leftTransform,
              rightTransform,
              createTransformationMeta(JOIN_TRANSFORMATION, config),
              operator,
              InternalTypeInfo.of(returnType),
              leftTransform.getParallelism(),
              false);
    }

    // Set KeyType and Selector for state. Native path only: its operator reads the
    // transformation's current key for state scoping, so the selectors are functionally
    // required there. The gluten path runs keyed state inside velox (StateKeySpec
    // channels), and Flink-side selectors would only force an unnecessary key-by.
    if (!(operator instanceof GlutenTwoInputOperator)) {
      RowDataKeySelector leftSelect =
          KeySelectorUtil.getRowDataSelector(
              planner.getFlinkContext().getClassLoader(), leftJoinKey, leftTypeInfo);
      RowDataKeySelector rightSelect =
          KeySelectorUtil.getRowDataSelector(
              planner.getFlinkContext().getClassLoader(), rightJoinKey, rightTypeInfo);
      transform.setStateKeySelectors(leftSelect, rightSelect);
      transform.setStateKeyType(leftSelect.getProducedType());
    }
    return transform;
  }

  /** Keep an existing compatible hash exchange or rebuild it for the downstream join. */
  @SuppressWarnings("unchecked")
  private static Transformation<RowData> prepareJoinInput(
      Transformation<RowData> input,
      io.github.zhztheplayer.velox4j.type.RowType vlInputType,
      int[] joinKeys,
      ExecEdge inputEdge,
      PlannerBase planner,
      int parallelism,
      String side) {
    Transformation<RowData> upstream = input;
    if (input instanceof PartitionTransformation) {
      PartitionTransformation<?> exchange = (PartitionTransformation<?>) input;
      upstream = (Transformation<RowData>) exchange.getInputs().get(0);
      if (exchange.getPartitioner() instanceof GlutenKeyGroupStreamPartitioner) {
        if (exchange.getParallelism() == parallelism) {
          return input;
        }
        // StreamExecExchange encoded the old width inside StreamPartitionNode.
        // Replacing only the Flink partitioner would still send rows to the old channels.
        upstream = (Transformation<RowData>) upstream.getInputs().get(0);
      }
    }
    Transformation<RowData> wrapped =
        StreamExecExchange.isGlutenProduced(upstream)
            ? upstream
            : wrapWithGlutenPassThrough(upstream, vlInputType, side);
    int maxParallelism = StreamExecExchange.resolveKeyGroupCount(planner, parallelism);
    Transformation<RowData> keyGenerator =
        StreamExecExchange.buildExchangeKeyGenerator(
            wrapped, inputEdge, joinKeys, maxParallelism, parallelism);
    // Raw partitioner type mirrors StreamExecExchange: GlutenKeyGroupStreamPartitioner
    // selects the channel from the velox-computed key inside each StatefulRecord.
    StreamPartitioner glutenPartitioner =
        new GlutenKeyGroupStreamPartitioner(new GlutenKeySelector(), maxParallelism);
    PartitionTransformation<RowData> keyed =
        new PartitionTransformation<>(keyGenerator, glutenPartitioner);
    keyed.setParallelism(parallelism);
    keyed.setOutputType(InternalTypeInfo.of(inputEdge.getOutputType()));
    return keyed;
  }

  /**
   * Wraps a RowData-producing input of the gluten join in a pass-through gluten operator (an
   * identity project over an empty placeholder, the same plan form StreamExecCalc emits) so the
   * join input edge carries StatefulRecord regardless of whether the source side has a pushed-down
   * filter. The placeholder matters: a TableScanNode child would translate to a stateful source
   * operator, which forbids addInput - this wrapper must consume records pushed from upstream.
   */
  private static Transformation<RowData> wrapWithGlutenPassThrough(
      Transformation<RowData> input,
      io.github.zhztheplayer.velox4j.type.RowType inputType,
      String side) {
    List<TypedExpr> identityProjections = new ArrayList<>(inputType.getNames().size());
    for (String name : inputType.getNames()) {
      identityProjections.add(FieldAccessTypedExpr.create(new InputTypedExpr(inputType), name));
    }
    PlanNode project =
        new ProjectNode(
            PlanNodeIdGenerator.newId(),
            List.of(new EmptyNode(inputType)),
            inputType.getNames(),
            identityProjections);
    OneInputStreamOperator wrapOperator =
        new GlutenOneInputOperator(
            new StatefulPlanNode(project.getId(), project),
            PlanNodeIdGenerator.newId(),
            inputType,
            Map.of(project.getId(), inputType),
            RowData.class,
            RowData.class,
            "StreamExecJoinInputWrapper-" + side);
    return ExecNodeUtil.createOneInputTransformation(
        input,
        new TransformationMetadata(
            "gluten-join-input-wrap", "Gluten join input wrapper (" + side + ")"),
        wrapOperator,
        input.getOutputType(),
        input.getParallelism(),
        false);
  }
}
