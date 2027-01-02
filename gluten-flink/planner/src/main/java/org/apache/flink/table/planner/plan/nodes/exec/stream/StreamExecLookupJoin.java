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

import org.apache.gluten.table.runtime.lookup.LookupCsvTableSource;
import org.apache.gluten.table.runtime.operators.GlutenOneInputOperator;
import org.apache.gluten.util.LogicalTypeConverter;
import org.apache.gluten.util.PlanNodeIdGenerator;

import io.github.zhztheplayer.velox4j.connector.Assignment;
import io.github.zhztheplayer.velox4j.connector.ExternalStreamTableHandle;
import io.github.zhztheplayer.velox4j.connector.LookupCsvColumnHandle;
import io.github.zhztheplayer.velox4j.connector.LookupCsvTableHandle;
import io.github.zhztheplayer.velox4j.expression.FieldAccessTypedExpr;
import io.github.zhztheplayer.velox4j.join.JoinType;
import io.github.zhztheplayer.velox4j.plan.IndexLookupJoinNode;
import io.github.zhztheplayer.velox4j.plan.StatefulPlanNode;
import io.github.zhztheplayer.velox4j.plan.TableScanNode;

import org.apache.flink.FlinkVersion;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.planner.calcite.FlinkTypeFactory;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.MultipleTransformationTranslator;
import org.apache.flink.table.planner.plan.nodes.exec.StateMetadata;
import org.apache.flink.table.planner.plan.nodes.exec.common.CommonExecLookupJoin;
import org.apache.flink.table.planner.plan.nodes.exec.spec.TemporalTableSourceSpec;
import org.apache.flink.table.planner.plan.nodes.exec.utils.ExecNodeUtil;
import org.apache.flink.table.planner.plan.schema.TableSourceTable;
import org.apache.flink.table.planner.plan.utils.KeySelectorUtil;
import org.apache.flink.table.planner.plan.utils.LookupJoinUtil;
import org.apache.flink.table.planner.utils.ShortcutUtils;
import org.apache.flink.table.runtime.keyselector.EmptyRowDataKeySelector;
import org.apache.flink.table.runtime.keyselector.RowDataKeySelector;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.runtime.operators.join.lookup.KeyedLookupJoinWrapper;
import org.apache.flink.table.runtime.operators.join.lookup.LookupJoinRunner;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.runtime.util.StateConfigUtil;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.tools.RelBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.apache.flink.table.planner.plan.nodes.exec.common.CommonExecSink.PARTITIONER_TRANSFORMATION;
import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * The stream lookup join. A synchronous INNER join over one field key on a lookup-csv table runs on
 * the velox index lookup join; every other shape keeps Flink's own translation.
 *
 * <p>The native plan has the single real input as the probe side and the lookup table as a metadata
 * scan: the file is read once by the native index source and indexed by the key, so every probe row
 * is an in-memory lookup. The output follows the Flink lookup join layout, the input columns
 * followed by the table columns; the native join matches its output columns to the lookup scan by
 * name, so a table column whose name collides with an input column is renamed in the scan (a
 * numeric suffix) and its column handle carries the table column name.
 */
@ExecNodeMetadata(
    name = "stream-exec-lookup-join",
    version = 1,
    producedTransformations = CommonExecLookupJoin.LOOKUP_JOIN_TRANSFORMATION,
    minPlanVersion = FlinkVersion.v1_15,
    minStateVersion = FlinkVersion.v1_15)
public class StreamExecLookupJoin extends CommonExecLookupJoin
    implements StreamExecNode<RowData>, MultipleTransformationTranslator<RowData> {
  private static final Logger LOG = LoggerFactory.getLogger(StreamExecLookupJoin.class);

  public static final String FIELD_NAME_REQUIRE_UPSERT_MATERIALIZE = "requireUpsertMaterialize";
  public static final String FIELD_NAME_LOOKUP_KEY_CONTAINS_PRIMARY_KEY =
      "lookupKeyContainsPrimaryKey";
  public static final String STATE_NAME = "lookupJoinState";

  /** The id the velox connector of the CSV lookup table is registered under. */
  static final String LOOKUP_CONNECTOR_ID = "connector-lookup-csv";

  @JsonProperty(FIELD_NAME_LOOKUP_KEY_CONTAINS_PRIMARY_KEY)
  private final boolean lookupKeyContainsPrimaryKey;

  @JsonProperty(FIELD_NAME_REQUIRE_UPSERT_MATERIALIZE)
  @JsonInclude(JsonInclude.Include.NON_DEFAULT)
  private final boolean upsertMaterialize;

  @Nullable
  @JsonProperty(FIELD_NAME_STATE)
  @JsonInclude(JsonInclude.Include.NON_NULL)
  private final List<StateMetadata> stateMetadataList;

  // Copies of the fields CommonExecLookupJoin keeps private; the translation below reads them
  // to decide between the native and the Flink path. They are not serialized: the base class
  // owns the JSON of these properties.
  private final FlinkJoinType glutenJoinType;
  private final Map<Integer, LookupJoinUtil.LookupKey> glutenLookupKeys;
  private final List<RexNode> glutenProjectionOnTemporalTable;
  private final RexNode glutenFilterOnTemporalTable;
  private final RexNode glutenPreFilterCondition;
  private final RexNode glutenRemainingJoinCondition;
  private final ChangelogMode glutenInputChangelogMode;
  private final LookupJoinUtil.AsyncLookupOptions glutenAsyncLookupOptions;
  private final LookupJoinUtil.RetryLookupOptions glutenRetryOptions;

  public StreamExecLookupJoin(
      ReadableConfig tableConfig,
      FlinkJoinType joinType,
      @Nullable RexNode preFilterCondition,
      @Nullable RexNode remainingJoinCondition,
      TemporalTableSourceSpec temporalTableSourceSpec,
      Map<Integer, LookupJoinUtil.LookupKey> lookupKeys,
      @Nullable List<RexNode> projectionOnTemporalTable,
      @Nullable RexNode filterOnTemporalTable,
      boolean lookupKeyContainsPrimaryKey,
      boolean upsertMaterialize,
      @Nullable LookupJoinUtil.AsyncLookupOptions asyncLookupOptions,
      @Nullable LookupJoinUtil.RetryLookupOptions retryOptions,
      ChangelogMode inputChangelogMode,
      InputProperty inputProperty,
      RowType outputType,
      String description) {
    this(
        ExecNodeContext.newNodeId(),
        ExecNodeContext.newContext(StreamExecLookupJoin.class),
        ExecNodeContext.newPersistedConfig(StreamExecLookupJoin.class, tableConfig),
        joinType,
        preFilterCondition,
        remainingJoinCondition,
        temporalTableSourceSpec,
        lookupKeys,
        projectionOnTemporalTable,
        filterOnTemporalTable,
        lookupKeyContainsPrimaryKey,
        upsertMaterialize,
        asyncLookupOptions,
        retryOptions,
        inputChangelogMode,
        // serialize state meta only when upsert materialize is enabled
        upsertMaterialize
            ? StateMetadata.getOneInputOperatorDefaultMeta(tableConfig, STATE_NAME)
            : null,
        Collections.singletonList(inputProperty),
        outputType,
        description);
  }

  @JsonCreator
  public StreamExecLookupJoin(
      @JsonProperty(FIELD_NAME_ID) int id,
      @JsonProperty(FIELD_NAME_TYPE) ExecNodeContext context,
      @JsonProperty(FIELD_NAME_CONFIGURATION) ReadableConfig persistedConfig,
      @JsonProperty(FIELD_NAME_JOIN_TYPE) FlinkJoinType joinType,
      @JsonProperty(FIELD_NAME_PRE_FILTER_CONDITION) @Nullable RexNode preFilterCondition,
      @JsonProperty(FIELD_NAME_REMAINING_JOIN_CONDITION) @Nullable RexNode remainingJoinCondition,
      @JsonProperty(FIELD_NAME_TEMPORAL_TABLE) TemporalTableSourceSpec temporalTableSourceSpec,
      @JsonProperty(FIELD_NAME_LOOKUP_KEYS) Map<Integer, LookupJoinUtil.LookupKey> lookupKeys,
      @JsonProperty(FIELD_NAME_PROJECTION_ON_TEMPORAL_TABLE) @Nullable
          List<RexNode> projectionOnTemporalTable,
      @JsonProperty(FIELD_NAME_FILTER_ON_TEMPORAL_TABLE) @Nullable RexNode filterOnTemporalTable,
      @JsonProperty(FIELD_NAME_LOOKUP_KEY_CONTAINS_PRIMARY_KEY) boolean lookupKeyContainsPrimaryKey,
      @JsonProperty(FIELD_NAME_REQUIRE_UPSERT_MATERIALIZE) boolean upsertMaterialize,
      @JsonProperty(FIELD_NAME_ASYNC_OPTIONS) @Nullable
          LookupJoinUtil.AsyncLookupOptions asyncLookupOptions,
      @JsonProperty(FIELD_NAME_RETRY_OPTIONS) @Nullable
          LookupJoinUtil.RetryLookupOptions retryOptions,
      @JsonProperty(FIELD_NAME_INPUT_CHANGELOG_MODE) @Nullable ChangelogMode inputChangelogMode,
      @JsonProperty(FIELD_NAME_STATE) @Nullable List<StateMetadata> stateMetadataList,
      @JsonProperty(FIELD_NAME_INPUT_PROPERTIES) List<InputProperty> inputProperties,
      @JsonProperty(FIELD_NAME_OUTPUT_TYPE) RowType outputType,
      @JsonProperty(FIELD_NAME_DESCRIPTION) String description) {
    super(
        id,
        context,
        persistedConfig,
        joinType,
        preFilterCondition,
        remainingJoinCondition,
        temporalTableSourceSpec,
        lookupKeys,
        projectionOnTemporalTable,
        filterOnTemporalTable,
        asyncLookupOptions,
        retryOptions,
        inputChangelogMode,
        inputProperties,
        outputType,
        description);
    this.lookupKeyContainsPrimaryKey = lookupKeyContainsPrimaryKey;
    this.upsertMaterialize = upsertMaterialize;
    this.stateMetadataList = stateMetadataList;
    this.glutenJoinType = joinType;
    this.glutenLookupKeys = lookupKeys;
    this.glutenProjectionOnTemporalTable = projectionOnTemporalTable;
    this.glutenFilterOnTemporalTable = filterOnTemporalTable;
    this.glutenPreFilterCondition = preFilterCondition;
    this.glutenRemainingJoinCondition = remainingJoinCondition;
    this.glutenInputChangelogMode = inputChangelogMode;
    this.glutenAsyncLookupOptions = asyncLookupOptions;
    this.glutenRetryOptions = retryOptions;
  }

  @Override
  @SuppressWarnings("unchecked")
  public Transformation<RowData> translateToPlanInternal(
      PlannerBase planner, ExecNodeConfig config) {
    final Optional<Transformation<RowData>> nativePlan =
        translateToVeloxLookupJoin(planner, config);
    return nativePlan.isPresent()
        ? nativePlan.get()
        : createJoinTransformation(planner, config, upsertMaterialize, lookupKeyContainsPrimaryKey);
  }

  // Whether the two row types have the same column names and types. The row-level nullability
  // is left out: the planner types a table row as nullable, the factory context as not null.
  private static boolean sameColumns(RowType left, RowType right) {
    if (left.getFieldCount() != right.getFieldCount()) {
      return false;
    }
    for (int i = 0; i < left.getFieldCount(); i++) {
      if (!left.getFieldNames().get(i).equals(right.getFieldNames().get(i))
          || !left.getTypeAt(i).equals(right.getTypeAt(i))) {
        return false;
      }
    }
    return true;
  }

  // Why the lookup join keeps the Flink translation, or empty when the native path serves it.
  // The checks that need no planner come first; the temporal table is resolved last.
  private Optional<String> nativeUnsupportedReason(PlannerBase planner) {
    if (glutenAsyncLookupOptions != null) {
      return Optional.of("async lookup");
    }
    if (glutenRetryOptions != null) {
      return Optional.of("lookup retry");
    }
    if (upsertMaterialize) {
      return Optional.of("upsert materialize");
    }
    if (glutenJoinType != FlinkJoinType.INNER) {
      return Optional.of("join type " + glutenJoinType);
    }
    if (glutenPreFilterCondition != null) {
      return Optional.of("a pre-filter on the input");
    }
    if (glutenRemainingJoinCondition != null) {
      return Optional.of("a remaining join condition");
    }
    if (glutenProjectionOnTemporalTable != null || glutenFilterOnTemporalTable != null) {
      return Optional.of("a calc on the lookup table");
    }
    // The changelog mode is absent from plans written before it existed: the
    // input kind is then unknown, and the native path only serves insert-only
    // input.
    if (glutenInputChangelogMode == null
        || !glutenInputChangelogMode.containsOnly(RowKind.INSERT)) {
      return Optional.of("a retracting or unknown input changelog mode");
    }
    if (glutenLookupKeys.size() != 1
        || !(glutenLookupKeys.values().iterator().next()
            instanceof LookupJoinUtil.FieldRefLookupKey)) {
      return Optional.of("the lookup keys " + glutenLookupKeys);
    }
    final RowType inputRowType = (RowType) getInputEdges().get(0).getOutputType();
    // Every input column crosses into the native plan: the type converter maps
    // the Flink types the velox plan knows, and an unmapped one would
    // otherwise fail only when the plan is built.
    try {
      LogicalTypeConverter.toVLType(inputRowType);
    } catch (RuntimeException e) {
      return Optional.of("an input type the native plan does not support: " + e.getMessage());
    }
    final RelOptTable temporalTable =
        getTemporalTableSourceSpec()
            .getTemporalTable(planner.getFlinkContext(), ShortcutUtils.unwrapTypeFactory(planner));
    if (!(temporalTable instanceof TableSourceTable)
        || !(((TableSourceTable) temporalTable).tableSource() instanceof LookupCsvTableSource)) {
      return Optional.of("a table that is not a lookup-csv table");
    }
    final LookupCsvTableSource lookupTable =
        (LookupCsvTableSource) ((TableSourceTable) temporalTable).tableSource();
    final RowType tableRowType = FlinkTypeFactory.toLogicalRowType(temporalTable.getRowType());
    // The lookup join output appends the table columns to the input columns by position, and the
    // native reader serves the physical columns of the file in order: the table must have no
    // computed or metadata column the resolved row type would add.
    if (!sameColumns(tableRowType, lookupTable.getRowType())) {
      return Optional.of("a table row type that differs from its physical columns");
    }
    final int keyIndex =
        ((LookupJoinUtil.FieldRefLookupKey) glutenLookupKeys.values().iterator().next()).index;
    final int tableKeyIndex = glutenLookupKeys.keySet().iterator().next();
    final LogicalType keyType = tableRowType.getTypeAt(tableKeyIndex);
    if (!LookupCsvTableSource.isSupportedKeyType(keyType)) {
      return Optional.of("the key type " + keyType);
    }
    if (inputRowType.getTypeAt(keyIndex).getTypeRoot() != keyType.getTypeRoot()) {
      return Optional.of("an input key of a different type than the table key");
    }
    if (!tableRowType.getFields().stream()
        .allMatch(field -> LookupCsvTableSource.isSupportedColumnType(field.getType()))) {
      return Optional.of("a table column type the native reader does not serve");
    }
    return Optional.empty();
  }

  // The Flink translation of the shapes that are not served natively, kept as Flink writes it.
  @Override
  protected Transformation<RowData> createSyncLookupJoinWithState(
      Transformation<RowData> inputTransformation,
      RelOptTable temporalTable,
      ExecNodeConfig config,
      ClassLoader classLoader,
      Map<Integer, LookupJoinUtil.LookupKey> allLookupKeys,
      TableFunction<?> syncLookupFunction,
      RelBuilder relBuilder,
      RowType inputRowType,
      RowType tableSourceRowType,
      RowType resultRowType,
      boolean isLeftOuterJoin,
      boolean isObjectReuseEnabled,
      boolean lookupKeyContainsPrimaryKey) {

    final long stateRetentionTime =
        StateMetadata.getStateTtlForOneInputOperator(config, stateMetadataList);

    // create lookup function first
    ProcessFunction<RowData, RowData> processFunction =
        createSyncLookupJoinFunction(
            temporalTable,
            config,
            classLoader,
            allLookupKeys,
            syncLookupFunction,
            relBuilder,
            inputRowType,
            tableSourceRowType,
            resultRowType,
            isLeftOuterJoin,
            isObjectReuseEnabled);

    RowType rightRowType =
        getRightOutputRowType(getProjectionOutputRelDataType(relBuilder), tableSourceRowType);

    KeyedLookupJoinWrapper keyedLookupJoinWrapper =
        new KeyedLookupJoinWrapper(
            (LookupJoinRunner) processFunction,
            StateConfigUtil.createTtlConfig(stateRetentionTime),
            InternalSerializers.create(rightRowType),
            lookupKeyContainsPrimaryKey);

    KeyedProcessOperator<RowData, RowData, RowData> operator =
        new KeyedProcessOperator<>(keyedLookupJoinWrapper);

    List<Integer> refKeys =
        allLookupKeys.values().stream()
            .filter(key -> key instanceof LookupJoinUtil.FieldRefLookupKey)
            .map(key -> ((LookupJoinUtil.FieldRefLookupKey) key).index)
            .collect(Collectors.toList());
    RowDataKeySelector keySelector;

    // use single parallelism for empty key shuffle
    boolean singleParallelism = refKeys.isEmpty();
    if (singleParallelism) {
      // all lookup keys are constants, then use an empty key selector
      keySelector = EmptyRowDataKeySelector.INSTANCE;
    } else {
      // make it a deterministic asc order
      Collections.sort(refKeys);
      keySelector =
          KeySelectorUtil.getRowDataSelector(
              classLoader,
              refKeys.stream().mapToInt(Integer::intValue).toArray(),
              InternalTypeInfo.of(inputRowType));
    }
    final KeyGroupStreamPartitioner<RowData, RowData> partitioner =
        new KeyGroupStreamPartitioner<>(
            keySelector, KeyGroupRangeAssignment.DEFAULT_LOWER_BOUND_MAX_PARALLELISM);
    Transformation<RowData> partitionedTransform =
        new PartitionTransformation<>(inputTransformation, partitioner);
    createTransformationMeta(PARTITIONER_TRANSFORMATION, "Partitioner", "Partitioner", config)
        .fill(partitionedTransform);
    if (singleParallelism) {
      setSingletonParallelism(partitionedTransform);
    } else {
      partitionedTransform.setParallelism(inputTransformation.getParallelism(), false);
    }

    OneInputTransformation<RowData, RowData> transform =
        ExecNodeUtil.createOneInputTransformation(
            partitionedTransform,
            createTransformationMeta(LOOKUP_JOIN_MATERIALIZE_TRANSFORMATION, config),
            operator,
            InternalTypeInfo.of(resultRowType),
            partitionedTransform.getParallelism(),
            false);
    transform.setStateKeySelector(keySelector);
    transform.setStateKeyType(keySelector.getProducedType());
    if (singleParallelism) {
      setSingletonParallelism(transform);
    }
    return transform;
  }

  private void setSingletonParallelism(Transformation<RowData> transformation) {
    transformation.setParallelism(1);
    transformation.setMaxParallelism(1);
  }

  /**
   * The native plan of the lookup join, or empty when the shape is not served natively: the Flink
   * translation then runs unchanged, so none of the semantics of the other shapes (async, retry,
   * cache, materialize, calc on the table, remaining condition, retract input) is lost.
   */
  @SuppressWarnings("unchecked")
  private Optional<Transformation<RowData>> translateToVeloxLookupJoin(
      PlannerBase planner, ExecNodeConfig config) {
    final Optional<String> unsupported = nativeUnsupportedReason(planner);
    if (unsupported.isPresent()) {
      LOG.debug(
          "The lookup join {} keeps the Flink translation: {}",
          getDescription(),
          unsupported.get());
      return Optional.empty();
    }
    final LookupCsvTableSource lookupTable =
        (LookupCsvTableSource)
            ((TableSourceTable)
                    getTemporalTableSourceSpec()
                        .getTemporalTable(
                            planner.getFlinkContext(), ShortcutUtils.unwrapTypeFactory(planner)))
                .tableSource();
    final RowType tableRowType = lookupTable.getRowType();
    final ExecEdge inputEdge = getInputEdges().get(0);
    final RowType inputRowType = (RowType) inputEdge.getOutputType();
    final int keyIndex =
        ((LookupJoinUtil.FieldRefLookupKey) glutenLookupKeys.values().iterator().next()).index;
    final int tableKeyIndex = glutenLookupKeys.keySet().iterator().next();

    final io.github.zhztheplayer.velox4j.type.RowType inputType =
        (io.github.zhztheplayer.velox4j.type.RowType) LogicalTypeConverter.toVLType(inputRowType);
    final io.github.zhztheplayer.velox4j.type.RowType tableType =
        (io.github.zhztheplayer.velox4j.type.RowType) LogicalTypeConverter.toVLType(tableRowType);
    final RowType outputRowType = (RowType) getOutputType();
    checkArgument(
        outputRowType.getFieldCount()
            == inputRowType.getFieldCount() + tableRowType.getFieldCount(),
        "The lookup join output should be the input columns followed by the table columns");

    // The lookup scan: the table columns, renamed where the name collides with an input column
    // (the native join needs unique output names); each assignment names the table column.
    final List<String> outputNames = new ArrayList<>(inputType.getNames());
    final List<io.github.zhztheplayer.velox4j.type.Type> outputTypes =
        new ArrayList<>(inputType.getChildren());
    final List<String> scanNames = new ArrayList<>();
    final List<Assignment> assignments = new ArrayList<>();
    for (int i = 0; i < tableType.getNames().size(); i++) {
      final String tableColumn = tableType.getNames().get(i);
      String scanName = tableColumn;
      for (int suffix = 0; outputNames.contains(scanName); suffix++) {
        scanName = tableColumn + suffix;
      }
      scanNames.add(scanName);
      assignments.add(
          new Assignment(
              scanName, new LookupCsvColumnHandle(tableColumn, tableType.getChildren().get(i))));
      outputNames.add(scanName);
      outputTypes.add(tableType.getChildren().get(i));
    }
    final TableScanNode lookupScan =
        new TableScanNode(
            PlanNodeIdGenerator.newId(),
            new io.github.zhztheplayer.velox4j.type.RowType(scanNames, tableType.getChildren()),
            new LookupCsvTableHandle(
                LOOKUP_CONNECTOR_ID,
                lookupTable.getPath(),
                tableType,
                tableType.getNames().get(tableKeyIndex),
                lookupTable.hasHeader()),
            assignments);
    // The probe side is a scan of the single real input; the gluten operator feeds it.
    final TableScanNode probeScan =
        new TableScanNode(
            PlanNodeIdGenerator.newId(),
            inputType,
            new ExternalStreamTableHandle("connector-external-stream"),
            List.of());
    final IndexLookupJoinNode join =
        new IndexLookupJoinNode(
            PlanNodeIdGenerator.newId(),
            JoinType.INNER,
            List.of(
                FieldAccessTypedExpr.create(
                    inputType.getChildren().get(keyIndex), inputType.getNames().get(keyIndex))),
            List.of(
                FieldAccessTypedExpr.create(
                    tableType.getChildren().get(tableKeyIndex), scanNames.get(tableKeyIndex))),
            List.of(probeScan, lookupScan),
            new io.github.zhztheplayer.velox4j.type.RowType(outputNames, outputTypes));
    final OneInputStreamOperator<RowData, RowData> operator =
        new GlutenOneInputOperator(
            new StatefulPlanNode(join.getId(), join),
            PlanNodeIdGenerator.newId(),
            inputType,
            Map.of(
                join.getId(),
                new io.github.zhztheplayer.velox4j.type.RowType(outputNames, outputTypes)),
            RowData.class,
            RowData.class,
            "StreamExecLookupJoin");

    final Transformation<RowData> inputTransform =
        (Transformation<RowData>) inputEdge.translateToPlan(planner);
    final OneInputTransformation<RowData, RowData> transform =
        ExecNodeUtil.createOneInputTransformation(
            inputTransform,
            createTransformationMeta(LOOKUP_JOIN_TRANSFORMATION, config),
            operator,
            InternalTypeInfo.of(outputRowType),
            inputTransform.getParallelism(),
            false);
    LOG.debug("The lookup join {} runs on the velox index lookup join", getDescription());
    return Optional.of(transform);
  }
}
