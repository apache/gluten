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

import org.apache.gluten.rexnode.Utils;
import org.apache.gluten.streaming.api.operators.GlutenOperator;
import org.apache.gluten.streaming.api.operators.GlutenStreamSource;
import org.apache.gluten.streaming.runtime.partitioner.GlutenKeyGroupStreamPartitioner;
import org.apache.gluten.table.runtime.operators.GlutenOneInputOperator;
import org.apache.gluten.util.LogicalTypeConverter;
import org.apache.gluten.util.PlanNodeIdGenerator;

import io.github.zhztheplayer.velox4j.expression.FieldAccessTypedExpr;
import io.github.zhztheplayer.velox4j.plan.EmptyNode;
import io.github.zhztheplayer.velox4j.plan.HashPartitionFunctionSpec;
import io.github.zhztheplayer.velox4j.plan.PartitionFunctionSpec;
import io.github.zhztheplayer.velox4j.plan.PlanNode;
import io.github.zhztheplayer.velox4j.plan.StatefulPlanNode;
import io.github.zhztheplayer.velox4j.plan.StreamRankNode;
import io.github.zhztheplayer.velox4j.plan.StreamTopNNode;
import io.github.zhztheplayer.velox4j.plan.TopNNode;
import io.github.zhztheplayer.velox4j.plan.TopNRowNumberNode;
import io.github.zhztheplayer.velox4j.sort.SortOrder;
import io.github.zhztheplayer.velox4j.stateful.KeyedStateSpec;
import io.github.zhztheplayer.velox4j.type.BigIntType;
import io.github.zhztheplayer.velox4j.type.BooleanType;
import io.github.zhztheplayer.velox4j.type.DateType;
import io.github.zhztheplayer.velox4j.type.DecimalType;
import io.github.zhztheplayer.velox4j.type.DoubleType;
import io.github.zhztheplayer.velox4j.type.HugeIntType;
import io.github.zhztheplayer.velox4j.type.IntegerType;
import io.github.zhztheplayer.velox4j.type.RealType;
import io.github.zhztheplayer.velox4j.type.SmallIntType;
import io.github.zhztheplayer.velox4j.type.TimestampType;
import io.github.zhztheplayer.velox4j.type.TinyIntType;
import io.github.zhztheplayer.velox4j.type.Type;
import io.github.zhztheplayer.velox4j.type.VarCharType;
import io.github.zhztheplayer.velox4j.type.VarbinaryType;

import org.apache.flink.FlinkVersion;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.transformations.LegacySourceTransformation;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.table.api.TableException;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.SingleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.StateMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.spec.PartitionSpec;
import org.apache.flink.table.planner.plan.nodes.exec.spec.SortSpec;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.planner.plan.utils.RankProcessStrategy;
import org.apache.flink.table.runtime.operators.rank.ConstantRankRange;
import org.apache.flink.table.runtime.operators.rank.RankRange;
import org.apache.flink.table.runtime.operators.rank.RankType;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.typeutils.TypeCheckUtils;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.flink.table.api.config.ExecutionConfigOptions.TABLE_EXEC_RANK_TOPN_CACHE_SIZE;
import static org.apache.flink.util.Preconditions.checkArgument;
import static org.apache.flink.util.Preconditions.checkNotNull;

/** Stream {@link ExecNode} for Rank. */
@ExecNodeMetadata(
    name = "stream-exec-rank",
    version = 1,
    consumedOptions = {"table.exec.rank.topn-cache-size"},
    producedTransformations = StreamExecRank.RANK_TRANSFORMATION,
    minPlanVersion = FlinkVersion.v1_15,
    minStateVersion = FlinkVersion.v1_15)
public class StreamExecRank extends ExecNodeBase<RowData>
    implements StreamExecNode<RowData>, SingleTransformationTranslator<RowData> {

  public static final String RANK_TRANSFORMATION = "rank";

  public static final String FIELD_NAME_RANK_TYPE = "rankType";
  public static final String FIELD_NAME_PARTITION_SPEC = "partition";
  public static final String FIELD_NAME_SORT_SPEC = "orderBy";
  public static final String FIELD_NAME_RANK_RANG = "rankRange";
  public static final String FIELD_NAME_RANK_STRATEGY = "rankStrategy";
  public static final String FIELD_NAME_GENERATE_UPDATE_BEFORE = "generateUpdateBefore";
  public static final String FIELD_NAME_OUTPUT_RANK_NUMBER = "outputRowNumber";

  public static final String STATE_NAME = "rankState";

  @JsonProperty(FIELD_NAME_RANK_TYPE)
  private final RankType rankType;

  @JsonProperty(FIELD_NAME_PARTITION_SPEC)
  private final PartitionSpec partitionSpec;

  @JsonProperty(FIELD_NAME_SORT_SPEC)
  private final SortSpec sortSpec;

  @JsonProperty(FIELD_NAME_RANK_RANG)
  private final RankRange rankRange;

  @JsonProperty(FIELD_NAME_RANK_STRATEGY)
  private final RankProcessStrategy rankStrategy;

  @JsonProperty(FIELD_NAME_OUTPUT_RANK_NUMBER)
  private final boolean outputRankNumber;

  @JsonProperty(FIELD_NAME_GENERATE_UPDATE_BEFORE)
  private final boolean generateUpdateBefore;

  @Nullable
  @JsonProperty(FIELD_NAME_STATE)
  @JsonInclude(JsonInclude.Include.NON_NULL)
  private final List<StateMetadata> stateMetadataList;

  public StreamExecRank(
      ReadableConfig tableConfig,
      RankType rankType,
      PartitionSpec partitionSpec,
      SortSpec sortSpec,
      RankRange rankRange,
      RankProcessStrategy rankStrategy,
      boolean outputRankNumber,
      boolean generateUpdateBefore,
      InputProperty inputProperty,
      RowType outputType,
      String description) {
    this(
        ExecNodeContext.newNodeId(),
        ExecNodeContext.newContext(StreamExecRank.class),
        ExecNodeContext.newPersistedConfig(StreamExecRank.class, tableConfig),
        rankType,
        partitionSpec,
        sortSpec,
        rankRange,
        rankStrategy,
        outputRankNumber,
        generateUpdateBefore,
        StateMetadata.getOneInputOperatorDefaultMeta(tableConfig, STATE_NAME),
        Collections.singletonList(inputProperty),
        outputType,
        description);
  }

  @JsonCreator
  public StreamExecRank(
      @JsonProperty(FIELD_NAME_ID) int id,
      @JsonProperty(FIELD_NAME_TYPE) ExecNodeContext context,
      @JsonProperty(FIELD_NAME_CONFIGURATION) ReadableConfig persistedConfig,
      @JsonProperty(FIELD_NAME_RANK_TYPE) RankType rankType,
      @JsonProperty(FIELD_NAME_PARTITION_SPEC) PartitionSpec partitionSpec,
      @JsonProperty(FIELD_NAME_SORT_SPEC) SortSpec sortSpec,
      @JsonProperty(FIELD_NAME_RANK_RANG) RankRange rankRange,
      @JsonProperty(FIELD_NAME_RANK_STRATEGY) RankProcessStrategy rankStrategy,
      @JsonProperty(FIELD_NAME_OUTPUT_RANK_NUMBER) boolean outputRankNumber,
      @JsonProperty(FIELD_NAME_GENERATE_UPDATE_BEFORE) boolean generateUpdateBefore,
      @Nullable @JsonProperty(FIELD_NAME_STATE) List<StateMetadata> stateMetadataList,
      @JsonProperty(FIELD_NAME_INPUT_PROPERTIES) List<InputProperty> inputProperties,
      @JsonProperty(FIELD_NAME_OUTPUT_TYPE) RowType outputType,
      @JsonProperty(FIELD_NAME_DESCRIPTION) String description) {
    super(id, context, persistedConfig, inputProperties, outputType, description);
    checkArgument(inputProperties.size() == 1);
    this.rankType = checkNotNull(rankType);
    this.rankRange = checkNotNull(rankRange);
    this.rankStrategy = checkNotNull(rankStrategy);
    this.sortSpec = checkNotNull(sortSpec);
    this.partitionSpec = checkNotNull(partitionSpec);
    this.outputRankNumber = outputRankNumber;
    this.generateUpdateBefore = generateUpdateBefore;
    this.stateMetadataList = stateMetadataList;
  }

  @SuppressWarnings("unchecked")
  @Override
  protected Transformation<RowData> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    switch (rankType) {
      case ROW_NUMBER:
        break;
      case RANK:
        throw new TableException("RANK() on streaming table is not supported currently");
      case DENSE_RANK:
        throw new TableException("DENSE_RANK() on streaming table is not supported currently");
      default:
        throw new TableException(
            String.format("Streaming tables do not support %s rank function.", rankType));
    }

    ExecEdge inputEdge = getInputEdges().get(0);
    RowType inputRowType = (RowType) inputEdge.getOutputType();

    // --- Begin Gluten-specific code changes ---
    // TopN-only translation guards, checked before any translation (every
    // rejection fails loud with a "not supported" message): only the grouped
    // TopN shapes of an insert-only input (AppendFast) and a constant rank
    // range reach the native operator.
    //
    // The bare LIMIT shape (ORDER BY ... LIMIT without an OVER window) rides
    // in through the StreamExecSortLimit subclass, which calls this same
    // translation; the shadow class has no vanilla fallback channel, so the
    // shape is rejected at the translation entry - before every other
    // guard - as not supported yet (the shape has no partition key).
    final boolean bareLimit = this instanceof StreamExecSortLimit;
    if (bareLimit) {
      throw new TableException(
          "Gluten rank: the bare LIMIT shape (ORDER BY ... LIMIT without an OVER window,"
              + " the StreamExecSortLimit binding) is not supported: the global shape has"
              + " no partition key and the native keyed state backend is not supported for"
              + " empty keys yet");
    }
    if (!(rankStrategy instanceof RankProcessStrategy.AppendFastStrategy)) {
      throw new TableException(
          String.format(
              "Gluten rank only supports the AppendFast (insert-only) strategy, got %s",
              rankStrategy));
    }
    if (!(rankRange instanceof ConstantRankRange)) {
      throw new TableException(
          String.format("Gluten rank only supports a constant rank range, got %s", rankRange));
    }
    final ConstantRankRange constantRange = (ConstantRankRange) rankRange;
    final int[] sortFields = sortSpec.getFieldIndices();
    final LogicalType[] sortFieldTypes = sortSpec.getFieldTypes(inputRowType);
    // FirstN: a single proctime ascending sort key routes to the per-key
    // counter branch in Flink (StreamExecRank there checks it before
    // Top1); the PROCTIME mapping is out of this version's boundary, so
    // the shape cannot stand here and is rejected.
    if (sortFields.length == 1
        && TypeCheckUtils.isProcTime(sortFieldTypes[0])
        && sortSpec.getFieldSpec(0).getIsAscendingOrder()) {
      throw new TableException(
          "Gluten rank does not support the FirstN shape (a single proctime ascending "
              + "sort key) in this version: the PROCTIME mapping it depends on is out "
              + "of this version's boundary");
    }
    // Top1: the (1,1) rank range routes to FastTop1Function semantics in
    // Flink; the native branch is out of this version's boundary.
    if (constantRange.getRankStart() == 1 && constantRange.getRankEnd() == 1) {
      throw new TableException(
          "Gluten rank does not support Top1 (rank range [1,1]) in this version: "
              + "the native Top1 branch is out of this version's boundary");
    }
    // The rank window end rides on the int32 limit/count of the core TopN
    // child node below; a window past the int32 range is rejected here
    // instead of wrapping on the Java side and failing at the native plan
    // deserialization.
    if (constantRange.getRankEnd() > Integer.MAX_VALUE) {
      throw new TableException(
          String.format(
              "Gluten rank does not support a rank range end above %d: got rank end %s"
                  + " (the TopN child node carries the window end as an int32)",
              Integer.MAX_VALUE, constantRange.getRankEnd()));
    }
    // The global rank shape (no PARTITION BY): Flink keys it with an empty
    // key (EmptyRowDataKeySelector) and the native keyed state backend
    // requires a non-empty key channel - the shape returns once the state
    // key backend supports empty keys.
    if (partitionSpec.getFieldIndices().length == 0) {
      throw new TableException(
          "Gluten rank requires a PARTITION BY: the global shape (no partition key) "
              + "is not supported yet and returns once the native keyed state backend "
              + "supports empty keys");
    }

    Transformation<RowData> inputTransform =
        (Transformation<RowData>) inputEdge.translateToPlan(planner);

    // The offloaded source-direct keyed input: with the StreamExecExchange
    // revert the source-direct keyed edge feeds the rank vertex with
    // StatefulRecord records (the offload generator lets the source emit
    // vectors for a gluten vertex head), while the vanilla
    // KeyGroupStreamPartitioner keys every record - a guaranteed class cast
    // failure at any parallelism. Rejected at translation instead.
    if (isOffloadedSourceDirectInput(inputTransform)) {
      throw new TableException(
          "Gluten rank does not support an offloaded source-direct keyed input in this "
              + "version: the vanilla key-group partitioner cannot route the vector "
              + "records of the offloaded source; route the input through a gluten "
              + "operator first");
    }

    // A non-gluten input only routes compatibly at parallelism 1 under
    // the operator-state interim: the unoffloaded KeyGroupStreamPartitioner
    // keys by a different hash chain than the native key-group space, so
    // at parallelism above 1 records leave their state owner (the
    // keyed-state integration lifts the restriction). The gluten hash
    // exchange in front of the rank is a gluten input: its
    // PartitionTransformation wrapper carries the records unchanged.
    if (inputTransform.getParallelism() > 1 && !isGlutenOneInputOperatorInput(inputTransform)) {
      throw new TableException(
          String.format(
              "Gluten rank at parallelism %d requires its input to be a gluten "
                  + "one-input operator: a non-gluten input only routes compatibly "
                  + "at parallelism 1 under the operator-state interim (the "
                  + "keyed-state integration lifts the restriction)",
              inputTransform.getParallelism()));
    }

    io.github.zhztheplayer.velox4j.type.RowType inputType =
        (io.github.zhztheplayer.velox4j.type.RowType) LogicalTypeConverter.toVLType(inputRowType);
    io.github.zhztheplayer.velox4j.type.RowType outputType =
        (io.github.zhztheplayer.velox4j.type.RowType)
            LogicalTypeConverter.toVLType(getOutputType());

    // TIME must be rejected on the raw logical type: the converter already
    // maps TimeType to IntegerType (LogicalTypeConverter), so the converted
    // white list below would pass a TIME column and the type would travel
    // the native path as an INTEGER round-trip mismatch.
    for (int i = 0; i < sortFields.length; i++) {
      if (inputRowType.getTypeAt(sortFields[i]).getTypeRoot()
          == LogicalTypeRoot.TIME_WITHOUT_TIME_ZONE) {
        throw new TableException(
            String.format(
                "Gluten rank does not support sort key type TIME at field %d", sortFields[i]));
      }
    }

    // The core TopN child node below is the sort specification carrier: its
    // constructor requires non-empty, unique sorting keys, and the native
    // operator resolves each sorting key by its column name against the
    // input schema - which a duplicated input column name would silently
    // resolve to the first match. Flink's planner folds duplicated ORDER BY
    // keys and rejects a window without ORDER BY before this node sees the
    // rel, so the three shapes are defense in depth: they are rejected here
    // at translation instead of failing at the native plan deserialization.
    // A sort key that is also a partition key is a legal shape: the child's
    // partition keys stay empty (the partition lives in the KeyedStateSpec).
    if (sortFields.length == 0) {
      throw new TableException(
          "Gluten rank is not supported without an ORDER BY: the rank window needs at"
              + " least one sort key");
    }
    if (new HashSet<>(Arrays.stream(sortFields).boxed().collect(Collectors.toList())).size()
        != sortFields.length) {
      throw new TableException(
          "Gluten rank is not supported with duplicated sort keys: the TopN child node"
              + " needs unique sorting keys");
    }
    if (new HashSet<>(inputRowType.getFieldNames()).size() != inputRowType.getFieldNames().size()) {
      throw new TableException(
          "Gluten rank is not supported with duplicated input column names: the sort keys"
              + " resolve by column name and would be ambiguous");
    }

    // The native sort-key comparator (the rank tree comparator over the
    // RowContainer columns) covers these velox type kinds: the 11 scalar
    // kinds plus DECIMAL (BIGINT/HUGEINT kind by precision) and DATE
    // (INTEGER kind); TIMESTAMP_LTZ is normalized to TIMESTAMP by the
    // converter.
    for (int i = 0; i < sortFields.length; i++) {
      checkSortKeyTypeSupported(inputType.getChildren().get(sortFields[i]), sortFields[i]);
    }

    // The row storage of the native operator (velox RowContainer over the
    // full input schema) accepts a fixed set of column kinds for EVERY
    // input column: the scalar kinds plus DECIMAL (BIGINT/HUGEINT kind by
    // precision) and DATE (INTEGER kind); TIMESTAMP_LTZ is normalized to
    // TIMESTAMP and CHAR to VARCHAR by the converter. A rank query whose
    // row carries anything else (nested types, ...) would pass planning
    // and fail at operator initialization on the cluster - so it is
    // rejected at translation time with the same kind of message as the
    // other guards.
    for (int i = 0; i < inputType.getChildren().size(); i++) {
      checkInputColumnTypeSupported(inputType.getChildren().get(i), i);
    }

    // The keyed-state spec of the plan (pure plan data): the partition key
    // channels and their types - the native operator builds its keyed
    // backend from it, the Flink-side transformation stays non-keyed.
    final List<Integer> keyChannels = new ArrayList<>();
    final List<Type> keyTypes = new ArrayList<>();
    for (int field : partitionSpec.getFieldIndices()) {
      checkPartitionKeyTypeSupported(inputRowType.getTypeAt(field), field);
      keyChannels.add(field);
      keyTypes.add(LogicalTypeConverter.toVLType(inputRowType.getTypeAt(field)));
    }
    final KeyedStateSpec keyedStateSpec = new KeyedStateSpec(keyChannels, keyTypes);

    // The TopN cache bound of the native rank operator
    // (table.exec.rank.topn-cache-size, consumed from the option the
    // annotation already declares).
    final long cacheSize = config.get(TABLE_EXEC_RANK_TOPN_CACHE_SIZE);

    // The rank window end on the int32 carrier of the TopN child node: the
    // bound guard above keeps the exact conversion.
    final int rankEnd = Math.toIntExact(constantRange.getRankEnd());

    // The upstream three-piece plan: the core TopN child is the
    // specification carrier only (sorting keys / orders and the window
    // end) and is never instantiated as a batch operator; it pairs with the
    // rank column of the output.
    final List<FieldAccessTypedExpr> sortKeys = Utils.generateFieldAccesses(inputType, sortFields);
    final List<SortOrder> sortOrders = generateSortOrders(sortSpec);
    final PlanNode topNNode;
    if (outputRankNumber) {
      // partitionKeys stay empty: the partition lives in the KeyedStateSpec
      // and a sort key may also be a partition key.
      topNNode =
          new TopNRowNumberNode(
              PlanNodeIdGenerator.newId(),
              List.of(),
              sortKeys,
              sortOrders,
              null,
              rankEnd,
              List.of(new EmptyNode(inputType)));
    } else {
      topNNode =
          new TopNNode(
              PlanNodeIdGenerator.newId(),
              sortKeys,
              sortOrders,
              rankEnd,
              false,
              List.of(new EmptyNode(inputType)));
    }
    List<Integer> sortKeyIndexes = Arrays.stream(sortFields).boxed().collect(Collectors.toList());
    PartitionFunctionSpec sortKeySelectorSpec =
        new HashPartitionFunctionSpec(inputType, sortKeyIndexes);
    final PlanNode streamTopNNode =
        new StreamTopNNode(
            PlanNodeIdGenerator.newId(),
            List.of(new EmptyNode(inputType)), // sources
            topNNode,
            sortKeySelectorSpec,
            outputType,
            generateUpdateBefore,
            outputRankNumber,
            cacheSize,
            constantRange.getRankStart(),
            keyedStateSpec,
            inputType);
    List<Integer> keyIndexes =
        Arrays.stream(partitionSpec.getFieldIndices()).boxed().collect(Collectors.toList());
    PartitionFunctionSpec keySelectorSpec = new HashPartitionFunctionSpec(inputType, keyIndexes);
    final PlanNode streamRankNode =
        new StreamRankNode(
            PlanNodeIdGenerator.newId(),
            List.of(new EmptyNode(inputType)), // sources
            keySelectorSpec,
            streamTopNNode,
            outputType);
    final OneInputStreamOperator operator =
        new GlutenOneInputOperator(
            new StatefulPlanNode(streamRankNode.getId(), streamRankNode),
            PlanNodeIdGenerator.newId(),
            inputType,
            Map.of(streamRankNode.getId(), outputType),
            RowData.class,
            RowData.class,
            "StreamExecRank");
    // --- End Gluten-specific code changes ---

    OneInputTransformation<RowData, RowData> transform =
        ExecNodeUtil.createOneInputTransformation(
            inputTransform,
            createTransformationMeta(RANK_TRANSFORMATION, config),
            operator,
            InternalTypeInfo.of((RowType) getOutputType()),
            inputTransform.getParallelism(),
            false);

    // The transformation stays NON-keyed: the key belongs to the velox keyed
    // state backend via the plan's KeyedStateSpec, and declaring a Flink key
    // selector would conflict with the velox key-group routing at
    // parallelism > 1.
    return transform;
  }

  // The source-direct input of the keyed rank shape: the rank input (or the
  // transformation it partitions) is an offloaded gluten source. The
  // partitioning wrapper does not change the source's record shape, so the
  // check unwraps PartitionTransformation chains.
  private static boolean isOffloadedSourceDirectInput(Transformation<?> inputTransform) {
    Transformation<?> current = inputTransform;
    while (current instanceof PartitionTransformation) {
      current = ((PartitionTransformation<?>) current).getInputs().get(0);
    }
    return current instanceof LegacySourceTransformation
        && ((LegacySourceTransformation<?>) current).getOperator() instanceof GlutenStreamSource;
  }

  // The gluten one-input operator behind the input transformation: a gluten
  // one-input operator itself, or one behind the gluten hash exchange - the
  // exchange wraps its gluten operator in a PartitionTransformation whose
  // partitioner is the gluten key-group router, which forwards the records
  // unchanged. Every partitioner of the wrapper chain must be the gluten
  // router: a vanilla partitioner (the unoffloaded KeyGroupStreamPartitioner)
  // keys and ships RowData records instead, which the rank operator cannot
  // consume, so a chain carrying one is not a gluten input.
  private static boolean isGlutenOneInputOperatorInput(Transformation<?> inputTransform) {
    Transformation<?> current = inputTransform;
    while (current instanceof PartitionTransformation) {
      if (!(((PartitionTransformation<?>) current).getPartitioner()
          instanceof GlutenKeyGroupStreamPartitioner)) {
        return false;
      }
      current = ((PartitionTransformation<?>) current).getInputs().get(0);
    }
    return current instanceof OneInputTransformation
        && ((OneInputTransformation<?, ?>) current).getOperator() instanceof GlutenOperator;
  }

  // The native keyed state backend supports fixed-width scalar and
  // varchar/varbinary key columns only (KeyTable::checkStateKeyTypes);
  // unsupported partition key types fail loud at translation time instead
  // of dying inside the first probe.
  private static void checkPartitionKeyTypeSupported(LogicalType type, int fieldIndex) {
    final boolean supported =
        (TypeCheckUtils.isNumeric(type) && !TypeCheckUtils.isDecimal(type))
            || TypeCheckUtils.isTimestamp(type)
            || TypeCheckUtils.isTimestampWithLocalZone(type)
            || TypeCheckUtils.isBoolean(type)
            || TypeCheckUtils.isCharacterString(type)
            || TypeCheckUtils.isBinaryString(type);
    if (!supported) {
      throw new TableException(
          String.format(
              "Gluten rank does not support partition key type %s at field %d", type, fieldIndex));
    }
  }

  // The native sort-key comparator (the rank tree comparator over
  // RowContainer columns) covers exactly these velox type kinds: the 11
  // base kinds plus DECIMAL (BIGINT/HUGEINT kind by precision) and DATE
  // (INTEGER kind); a sort key outside the set fails loud at translation
  // time instead of on the first row comparison.
  private static void checkSortKeyTypeSupported(Type type, int fieldIndex) {
    final boolean supported =
        type instanceof BooleanType
            || type instanceof TinyIntType
            || type instanceof SmallIntType
            || type instanceof IntegerType
            || type instanceof BigIntType
            || type instanceof HugeIntType
            || type instanceof RealType
            || type instanceof DoubleType
            || type instanceof VarCharType
            || type instanceof VarbinaryType
            || type instanceof TimestampType
            || type instanceof DecimalType
            || type instanceof DateType;
    if (!supported) {
      throw new TableException(
          String.format(
              "Gluten rank does not support sort key type %s at field %d", type, fieldIndex));
    }
  }

  // The row storage of the native rank operator (velox RowContainer over
  // the full input schema) accepts a fixed set of column kinds for every
  // input column: the scalar kinds plus DECIMAL (BIGINT/HUGEINT kind by
  // precision) and DATE (INTEGER kind); a column outside the set fails at
  // operator initialization on the cluster - the guard rejects it at
  // translation time instead.
  private static void checkInputColumnTypeSupported(Type type, int fieldIndex) {
    final boolean supported =
        type instanceof BooleanType
            || type instanceof TinyIntType
            || type instanceof SmallIntType
            || type instanceof IntegerType
            || type instanceof BigIntType
            || type instanceof HugeIntType
            || type instanceof RealType
            || type instanceof DoubleType
            || type instanceof VarCharType
            || type instanceof VarbinaryType
            || type instanceof TimestampType
            || type instanceof DecimalType
            || type instanceof DateType;
    if (!supported) {
      throw new TableException(
          String.format(
              "Gluten rank row storage does not support input column type %s at field %d",
              type, fieldIndex));
    }
  }

  private List<SortOrder> generateSortOrders(SortSpec sortSpec) {
    final List<SortOrder> sortOrders = new ArrayList<>();
    boolean[] ascendingOrders = sortSpec.getAscendingOrders();
    boolean[] nullLasts = sortSpec.getNullsIsLast();
    checkArgument(ascendingOrders.length == nullLasts.length);
    for (int i = 0; i < ascendingOrders.length; i++) {
      sortOrders.add(new SortOrder(ascendingOrders[i], !nullLasts[i]));
    }
    return sortOrders;
  }
}
