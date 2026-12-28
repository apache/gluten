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

import org.apache.gluten.streaming.api.operators.GlutenOneInputOperatorFactory;
import org.apache.gluten.streaming.api.operators.GlutenOperator;
import org.apache.gluten.streaming.api.operators.GlutenTwoInputOperatorFactory;
import org.apache.gluten.streaming.runtime.partitioner.GlutenKeyGroupStreamPartitioner;
import org.apache.gluten.table.runtime.keyselector.GlutenKeySelector;
import org.apache.gluten.table.runtime.operators.GlutenOneInputOperator;
import org.apache.gluten.util.LogicalTypeConverter;
import org.apache.gluten.util.PlanNodeIdGenerator;

import io.github.zhztheplayer.velox4j.plan.EmptyNode;
import io.github.zhztheplayer.velox4j.plan.KeyGroupPartitionFunctionSpec;
import io.github.zhztheplayer.velox4j.plan.LocalPartitionNode;
import io.github.zhztheplayer.velox4j.plan.PartitionFunctionSpec;
import io.github.zhztheplayer.velox4j.plan.PlanNode;
import io.github.zhztheplayer.velox4j.plan.StatefulPlanNode;
import io.github.zhztheplayer.velox4j.plan.StreamPartitionNode;

import org.apache.flink.FlinkVersion;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.api.transformations.TwoInputTransformation;
import org.apache.flink.streaming.runtime.partitioner.GlobalPartitioner;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty.HashDistribution;
import org.apache.flink.table.planner.plan.nodes.exec.common.CommonExecExchange;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.planner.plan.nodes.exec.utils.TransformationMetadata;
import org.apache.flink.table.planner.plan.utils.KeySelectorUtil;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.flink.runtime.state.KeyGroupRangeAssignment.DEFAULT_LOWER_BOUND_MAX_PARALLELISM;
import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * This {@link ExecNode} represents a change of partitioning of the input elements for stream.
 *
 * <p>TODO Remove this class once FLINK-21224 is finished.
 */
@ExecNodeMetadata(
    name = "stream-exec-exchange",
    version = 1,
    producedTransformations = StreamExecExchange.EXCHANGE_TRANSFORMATION,
    minPlanVersion = FlinkVersion.v1_15,
    minStateVersion = FlinkVersion.v1_15)
public class StreamExecExchange extends CommonExecExchange implements StreamExecNode<RowData> {

  public static final String EXCHANGE_TRANSFORMATION = "exchange";

  public StreamExecExchange(
      ReadableConfig tableConfig,
      InputProperty inputProperty,
      RowType outputType,
      String description) {
    this(
        ExecNodeContext.newNodeId(),
        ExecNodeContext.newContext(StreamExecExchange.class),
        ExecNodeContext.newPersistedConfig(StreamExecExchange.class, tableConfig),
        Collections.singletonList(inputProperty),
        outputType,
        description);
  }

  @JsonCreator
  public StreamExecExchange(
      @JsonProperty(FIELD_NAME_ID) int id,
      @JsonProperty(FIELD_NAME_TYPE) ExecNodeContext context,
      @JsonProperty(FIELD_NAME_CONFIGURATION) ReadableConfig persistedConfig,
      @JsonProperty(FIELD_NAME_INPUT_PROPERTIES) List<InputProperty> inputProperties,
      @JsonProperty(FIELD_NAME_OUTPUT_TYPE) RowType outputType,
      @JsonProperty(FIELD_NAME_DESCRIPTION) String description) {
    super(id, context, persistedConfig, inputProperties, outputType, description);
    checkArgument(inputProperties.size() == 1);
  }

  @SuppressWarnings("unchecked")
  @Override
  protected Transformation<RowData> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    Transformation<RowData> inputTransform =
        (Transformation<RowData>) getInputEdges().get(0).translateToPlan(planner);

    final StreamPartitioner partitioner;
    final int parallelism;
    final InputProperty inputProperty = getInputProperties().get(0);
    final InputProperty.DistributionType distributionType =
        inputProperty.getRequiredDistribution().getType();
    switch (distributionType) {
      case SINGLETON:
        partitioner = new GlobalPartitioner<>();
        parallelism = 1;
        break;
      case HASH:
        // TODO Eliminate duplicate keys
        int[] keys = ((HashDistribution) inputProperty.getRequiredDistribution()).getKeys();
        InternalTypeInfo<RowData> inputType =
            (InternalTypeInfo<RowData>) inputTransform.getOutputType();
        KeySelector keySelector =
            KeySelectorUtil.getRowDataSelector(
                planner.getFlinkContext().getClassLoader(), keys, inputType);
        // --- Begin Gluten-specific code changes ---
        // The gluten exchange optimization below only applies when the input is
        // produced by a gluten operator (vector output, one- or two-input);
        // other shapes (e.g. a SourceTransformation feeding the hash exchange
        // in a plain GROUP BY) must take the vanilla Flink fallback instead of
        // failing with a ClassCastException.
        if (isGlutenProduced(inputTransform)) {
          // TODO: velox's parallelism need to be set here, as some nodes need it.
          // should set it when operator init.
          parallelism = inputTransform.getParallelism();
          // The native partition function is created here at translation time,
          // while Flink resolves the key-group count for the downstream keyed
          // operator later: the job-wide value from the ExecutionConfig if set,
          // else the scheduler default derived from the parallelism. Resolve
          // the same value so records are routed to the subtask that owns
          // their key groups.
          int maxParallelism = resolveKeyGroupCount(planner, parallelism);
          keySelector = new GlutenKeySelector();
          inputTransform =
              buildExchangeKeyGenerator(
                  inputTransform, getInputEdges().get(0), keys, maxParallelism, parallelism);
          partitioner = new GlutenKeyGroupStreamPartitioner(keySelector, maxParallelism);
        } else {
          parallelism = ExecutionConfig.PARALLELISM_DEFAULT;
          partitioner =
              new KeyGroupStreamPartitioner<>(keySelector, DEFAULT_LOWER_BOUND_MAX_PARALLELISM);
        }
        // --- End Gluten-specific code changes ---
        break;
      default:
        throw new TableException(String.format("%s is not supported now!", distributionType));
    }

    final Transformation<RowData> transformation =
        new PartitionTransformation<>(inputTransform, partitioner);
    createTransformationMeta(EXCHANGE_TRANSFORMATION, config).fill(transformation);
    transformation.setParallelism(parallelism);
    transformation.setOutputType(InternalTypeInfo.of(getOutputType()));
    return transformation;
  }

  /**
   * Returns whether the transformation, looking through partition exchanges, is produced by a
   * gluten operator, i.e. its runtime output is StatefulRecord rather than plain RowData. Covers
   * one-input and two-input chains, bare gluten operators and factory wrappers (the offloaded join
   * wraps its operator in a factory). Shared with StreamExecJoin, which must apply the same shape
   * detection to its join inputs.
   *
   * <p>Detection reads {@code getOperatorFactory()} only: {@code getOperator()} is a Flink
   * {@code @VisibleForTesting} helper that unconditionally casts the factory to {@code
   * SimpleOperatorFactory} and throws {@code ClassCastException} on gluten factory wrappers (the
   * exact q23 e2e failure: an exchange translated above an offloaded join whose transformation
   * holds a {@code GlutenTwoInputOperatorFactory}).
   */
  public static boolean isGlutenProduced(Transformation<?> transformation) {
    Transformation<?> upstream = transformation;
    while (upstream instanceof PartitionTransformation) {
      upstream = ((PartitionTransformation<?>) upstream).getInputs().get(0);
    }
    StreamOperatorFactory<?> factory = null;
    if (upstream instanceof OneInputTransformation) {
      factory = ((OneInputTransformation<?, ?>) upstream).getOperatorFactory();
    } else if (upstream instanceof TwoInputTransformation) {
      factory = ((TwoInputTransformation<?, ?, ?>) upstream).getOperatorFactory();
    }
    if (factory instanceof GlutenOneInputOperatorFactory
        || factory instanceof GlutenTwoInputOperatorFactory) {
      return true;
    }
    // ExecNodeUtil.createOneInputTransformation wraps plain operators in a
    // SimpleOperatorFactory: unwrap it so chains built on gluten one-input operators
    // (e.g. the exchange key generator feeding a third-level keyed exchange) still count.
    return factory instanceof SimpleOperatorFactory
        && ((SimpleOperatorFactory<?>) factory).getOperator() instanceof GlutenOperator;
  }

  /**
   * Resolves the key-group count the gluten exchange routes by: the job-wide value from the
   * ExecutionConfig if set, else the scheduler default derived from the parallelism. Exposed so
   * every gluten keyed exchange feeding one operator derives the same value.
   */
  public static int resolveKeyGroupCount(PlannerBase planner, int parallelism) {
    int maxParallelism = planner.getExecEnv().getConfig().getMaxParallelism();
    if (maxParallelism <= 0) {
      maxParallelism = KeyGroupRangeAssignment.computeDefaultMaxParallelism(parallelism);
    }
    return maxParallelism;
  }

  /**
   * Wraps {@code input} in the gluten exchange key generator: a pass-through velox plan
   * (LocalPartition REPARTITION + StreamPartition over a key-group partition function) that
   * annotates every StatefulRecord with its native key, which {@link
   * GlutenKeyGroupStreamPartitioner} then routes by. StreamExecJoin reuses this to rebuild the
   * exchange of a bare join input: mixing the vanilla Flink key-group hash on one join side with
   * the velox one on the other silently routes the two sides of a single join key to different
   * subtasks, and the join never sees the pair.
   */
  public static Transformation<RowData> buildExchangeKeyGenerator(
      Transformation<RowData> input,
      ExecEdge inputEdge,
      int[] keys,
      int maxParallelism,
      int parallelism) {
    io.github.zhztheplayer.velox4j.type.RowType glutenInputType =
        (io.github.zhztheplayer.velox4j.type.RowType)
            LogicalTypeConverter.toVLType(inputEdge.getOutputType());
    io.github.zhztheplayer.velox4j.type.RowType outputType =
        (io.github.zhztheplayer.velox4j.type.RowType)
            LogicalTypeConverter.toVLType(inputEdge.getOutputType());
    String id = PlanNodeIdGenerator.newId();
    List<Integer> keyIndexes = Arrays.stream(keys).boxed().collect(Collectors.toList());
    // Keyed shuffle routes by key group (the same value the state
    // backend derives key groups with), so each subtask receives
    // exactly the key groups its state owns.
    PartitionFunctionSpec partitionFunctionSpec =
        new KeyGroupPartitionFunctionSpec(glutenInputType, keyIndexes, maxParallelism);
    PlanNode localPartition =
        new LocalPartitionNode(
            id, List.of(new EmptyNode(outputType)), "REPARTITION", false, partitionFunctionSpec);
    PlanNode exchange = new StreamPartitionNode(id, localPartition, parallelism);
    final OneInputStreamOperator exchangeKeyGenerator =
        new GlutenOneInputOperator(
            new StatefulPlanNode(id, exchange),
            id,
            glutenInputType,
            Map.of(id, outputType),
            RowData.class,
            RowData.class,
            "StreamExecExchange");
    return ExecNodeUtil.createOneInputTransformation(
        input,
        new TransformationMetadata("exchange-hash", "Gluten exchange hash"),
        exchangeKeyGenerator,
        input.getOutputType(),
        parallelism,
        false);
  }
}
