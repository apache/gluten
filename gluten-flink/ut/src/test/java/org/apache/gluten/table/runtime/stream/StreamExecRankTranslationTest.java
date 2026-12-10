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
package org.apache.gluten.table.runtime.stream;

import org.apache.gluten.streaming.api.operators.GlutenOperator;
import org.apache.gluten.streaming.runtime.partitioner.GlutenKeyGroupStreamPartitioner;
import org.apache.gluten.table.runtime.operators.GlutenOneInputOperator;
import org.apache.gluten.table.runtime.stream.common.GlutenStreamingTestBase;

import io.github.zhztheplayer.velox4j.expression.FieldAccessTypedExpr;
import io.github.zhztheplayer.velox4j.plan.PlanNode;
import io.github.zhztheplayer.velox4j.plan.StreamRankNode;
import io.github.zhztheplayer.velox4j.plan.StreamTopNNode;
import io.github.zhztheplayer.velox4j.plan.TopNNode;
import io.github.zhztheplayer.velox4j.plan.TopNRowNumberNode;
import io.github.zhztheplayer.velox4j.sort.SortOrder;
import io.github.zhztheplayer.velox4j.stateful.KeyedStateSpec;
import io.github.zhztheplayer.velox4j.type.IntegerType;

import org.apache.flink.api.dag.Transformation;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.transformations.PartitionTransformation;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.delegation.Planner;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNode;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeConfig;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.spec.PartitionSpec;
import org.apache.flink.table.planner.plan.nodes.exec.spec.SortSpec;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecRank;
import org.apache.flink.table.planner.plan.utils.RankProcessStrategy;
import org.apache.flink.table.runtime.operators.rank.ConstantRankRange;
import org.apache.flink.table.runtime.operators.rank.RankType;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampKind;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Translation-level tests of the gluten shadow StreamExecRank (grouped TopN, Top1 and FirstN): the
 * translation guards (bare LIMIT/global shape/source-direct keyed input/TIME/nested columns/P>1
 * offloaded source/rank range end above int32) and the positive shapes (TopN with and without the
 * row number, the offset window, a sort key that is also a partition key; Top1 with and without the
 * row number, the [1,1] range reached through the EQUALS predicate; FirstN with and without the row
 * number and with the offset window - the single proctime ascending sort key). Every positive query
 * runs end to end through the velox operator at parallelism 1 in the via-calc form - an inner
 * projection places a gluten calc between the source and the rank so the feeding hash exchange
 * takes the native route (the from-elements direct form is a source-direct keyed input and is
 * rejected by its own guard). The plan-shape tests translate the same queries without running them
 * and pin the upstream three-piece plan (StreamRankNode -> StreamTopNNode -> TopN child) the native
 * operator is built from, including the non-keyed transformation. The parallelism-above-1 input
 * guard is covered at translation time too: the gluten-routed hash exchange over a gluten calc is
 * accepted and Flink's vanilla key-group partitioner wrapping the same operator is rejected. The
 * identification order is pinned as well: the FirstN shape is identified ahead of the Top1
 * identification (the proctime-ordered [1,1] window carries the firstN flag), and a global Top1
 * falls through to the partition guard.
 */
public class StreamExecRankTranslationTest extends GlutenStreamingTestBase {

  @BeforeEach
  public void before() throws Exception {
    super.before();
    // Exact changelog-order assertions need a single subtask.
    env().setParallelism(1);
    // The host's /etc/localtime is a legacy TZDB alias (Asia/Beijing); the
    // JVM reports it verbatim and velox's QueryConfig validation rejects
    // non-IANA ids. Pin the canonical id like the other upstream UT suites
    // (ScalarFunctionsTest/TemporalFunctionsTest) do.
    tEnv().getConfig().setLocalTimeZone(java.time.ZoneId.of("Asia/Shanghai"));
  }

  private void createProcTimeTable() {
    createSimpleBoundedValuesTable(
        "rank_pt",
        "k int, v bigint, pt as PROCTIME()",
        Arrays.asList(Row.of(1, 30L), Row.of(2, 50L), Row.of(1, 20L), Row.of(2, 40L)));
  }

  private void createRowTimeTable() {
    createSimpleBoundedValuesTable(
        "rank_rt",
        "k int, v bigint, rt timestamp(3)",
        Arrays.asList(
            Row.of(1, 30L, LocalDateTime.of(2024, 1, 1, 10, 0, 3)),
            Row.of(1, 20L, LocalDateTime.of(2024, 1, 1, 10, 0, 1)),
            Row.of(2, 50L, LocalDateTime.of(2024, 1, 1, 10, 0, 4)),
            Row.of(2, 40L, LocalDateTime.of(2024, 1, 1, 10, 0, 2))));
  }

  private void createLimitTable() {
    createSimpleBoundedValuesTable(
        "rank_l",
        "k int, v bigint",
        Arrays.asList(
            Row.of(1, 30L), Row.of(2, 50L), Row.of(1, 20L), Row.of(2, 40L), Row.of(1, 10L)));
  }

  private void createTypedTable() {
    // The values connector cannot parse DATE strings (the FromElements
    // formatter reads ints only), so the date crosses as a string and the
    // sort key casts it: same DATE type at the rank's sort spec, real date
    // values. Two rows share the decimal value so the mixed-direction case
    // exercises the DATE tie-break.
    createSimpleBoundedValuesTable(
        "rank_typed",
        "k int, d decimal(10,2), ds string",
        Arrays.asList(
            Row.of(1, java.math.BigDecimal.valueOf(1050, 2), "2024-01-15"),
            Row.of(1, java.math.BigDecimal.valueOf(1050, 2), "2024-01-20"),
            Row.of(1, java.math.BigDecimal.valueOf(575, 2), "2024-01-10")));
  }

  private void rejectAtTranslation(String query, String messagePart) {
    createPrintSinkTable("printT", tEnv().sqlQuery(query).getResolvedSchema());
    try {
      assertThatThrownBy(() -> tEnv().executeSql("insert into printT " + query))
          .hasMessageContaining(messagePart);
    } finally {
      tEnv().executeSql("drop table if exists printT");
    }
  }

  // The via-calc FirstN queries over the rank_pt data (a single proctime ascending sort key - the
  // per-key counter branch in Flink, identified ahead of Top1): an inner projection keeps a gluten
  // calc between the source and the rank so the feeding hash exchange takes the native route.
  private static final String FIRSTN_WITH_RN_QUERY =
      "SELECT k, v, rn FROM ("
          + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY pt) AS rn FROM"
          + "    (SELECT ABS(k) AS k, v, pt FROM rank_pt)"
          + ") WHERE rn <= 2";

  private static final String FIRSTN_WITHOUT_RN_QUERY =
      "SELECT k, v FROM ("
          + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY pt) AS rn FROM"
          + "    (SELECT ABS(k) AS k, v, pt FROM rank_pt)"
          + ") WHERE rn <= 2";

  private static final String FIRSTN_OFFSET_QUERY =
      "SELECT k, v, rn FROM ("
          + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY pt) AS rn FROM"
          + "    (SELECT ABS(k) AS k, v, pt FROM rank_pt)"
          + ") WHERE rn BETWEEN 2 AND 3";

  // The FirstN shape with the row number: the translation marks the node with the firstN flag
  // (the same three-piece plan as the other shapes) and the native AppendOnlyFirstNRanker emits
  // +I for the first two rows of every key with their arrival rank, in the input order - the
  // third row of a key is dropped and no -U, +U or -D ever appears.
  @Test
  public void testFirstNWithRowNumber() {
    createProcTimeTable();
    final Map.Entry<Transformation<?>, StreamRankNode> rank = translateRank(FIRSTN_WITH_RN_QUERY);
    assertThat(rank.getKey()).isInstanceOf(OneInputTransformation.class);
    assertThat(((OneInputTransformation<?, ?>) rank.getKey()).getStateKeySelector()).isNull();
    final StreamTopNNode topN = (StreamTopNNode) rank.getValue().getRanker();
    assertThat(topN.firstN()).isTrue();
    assertThat(topN.outputRankNumber()).isTrue();
    assertThat(topN.getRankStart()).isEqualTo(1L);
    assertThat(topN.getTopN()).isInstanceOf(TopNRowNumberNode.class);
    assertThat(((TopNRowNumberNode) topN.getTopN()).getLimit()).isEqualTo(2);
    runAndCheck(
        FIRSTN_WITH_RN_QUERY,
        Arrays.asList("+I[1, 30, 1]", "+I[2, 50, 1]", "+I[1, 20, 2]", "+I[2, 40, 2]"));
  }

  // The FirstN shape without the row number: the same first two rows of every key, +I only and no
  // rn column (the TopNNode child carries the window end).
  @Test
  public void testFirstNWithoutRowNumber() {
    createProcTimeTable();
    final Map.Entry<Transformation<?>, StreamRankNode> rank =
        translateRank(FIRSTN_WITHOUT_RN_QUERY);
    final StreamTopNNode topN = (StreamTopNNode) rank.getValue().getRanker();
    assertThat(topN.firstN()).isTrue();
    assertThat(topN.outputRankNumber()).isFalse();
    assertThat(topN.getTopN()).isInstanceOf(TopNNode.class);
    runAndCheck(
        FIRSTN_WITHOUT_RN_QUERY, Arrays.asList("+I[1, 30]", "+I[2, 50]", "+I[1, 20]", "+I[2, 40]"));
  }

  // The FirstN shape with an offset window (rn BETWEEN 2 AND 3 - Flink routes the offset form to
  // the same per-key counter branch): the rows below rankStart are counted but swallowed, the
  // emitted rows carry their arrival rank.
  @Test
  public void testFirstNOffsetWindow() {
    createProcTimeTable();
    final Map.Entry<Transformation<?>, StreamRankNode> rank = translateRank(FIRSTN_OFFSET_QUERY);
    final StreamTopNNode topN = (StreamTopNNode) rank.getValue().getRanker();
    assertThat(topN.firstN()).isTrue();
    assertThat(topN.getRankStart()).isEqualTo(2L);
    assertThat(((TopNRowNumberNode) topN.getTopN()).getLimit()).isEqualTo(3);
    runAndCheck(FIRSTN_OFFSET_QUERY, Arrays.asList("+I[1, 20, 2]", "+I[2, 40, 2]"));
  }

  // The via-calc Top1 query with the row number over the rank_l data: the [1,1] rank range
  // reaches the native Top1 path - each key's first row emits +I, a strictly better row
  // replaces it with (-U, +U), every emitted row carries rn 1 (a literal the calc above the
  // rank projects: see testTop1PlanShape).
  private static final String TOP1_WITH_RN_QUERY =
      "SELECT k, v, rn FROM ("
          + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
          + "    (SELECT ABS(k) AS k, v FROM rank_l)"
          + ") WHERE rn <= 1";

  // The same Top1 query without the row number in the output.
  private static final String TOP1_WITHOUT_RN_QUERY =
      "SELECT k, v FROM ("
          + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
          + "    (SELECT ABS(k) AS k, v FROM rank_l)"
          + ") WHERE rn <= 1";

  @Test
  public void testTop1WithRowNumber() {
    createLimitTable();
    runAndCheck(
        TOP1_WITH_RN_QUERY,
        Arrays.asList(
            "+I[1, 30, 1]",
            "+I[2, 50, 1]",
            "-U[1, 30, 1]",
            "+U[1, 20, 1]",
            "-U[2, 50, 1]",
            "+U[2, 40, 1]",
            "-U[1, 20, 1]",
            "+U[1, 10, 1]"));
  }

  // The Top1 shape without the row number: the same replacements, no rn column, and no -D/+I
  // (the eviction changelog of the TopN shape) anywhere.
  @Test
  public void testTop1WithoutRowNumber() {
    createLimitTable();
    runAndCheck(
        TOP1_WITHOUT_RN_QUERY,
        Arrays.asList(
            "+I[1, 30]",
            "+I[2, 50]",
            "-U[1, 30]",
            "+U[1, 20]",
            "-U[2, 50]",
            "+U[2, 40]",
            "-U[1, 20]",
            "+U[1, 10]"));
  }

  // The EQUALS predicate reaches the same [1,1] constant rank range (the planner normalizes
  // rn = 1 to it), so the query translates to the Top1 plan shape.
  @Test
  public void testTop1EqualsPredicate() {
    createLimitTable();
    assertRankShape(
        "SELECT k, v, rn FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
            + "    (SELECT ABS(k) AS k, v FROM rank_l)"
            + ") WHERE rn = 1",
        false,
        1,
        1,
        Arrays.asList("v"),
        10000L);
  }

  // The plan shape of the Top1 range: rankStart 1 and a TopN child count of 1, the same
  // three-piece nodes and the non-keyed transformation as the TopN shapes. Both queries reach
  // the rank as the without-row-number shape: Flink's planner removes the rank-number output
  // column of a ROW_NUMBER window whose range is a single rank
  // (ConstantRankNumberColumnRemoveRule) and projects the constant in the calc above, so the
  // query that selects rn no longer asks the rank for the column. The TopNRowNumberNode child
  // with limit 1 is the plan-level shape of the same range (the velox4j and velox levels pin
  // it); the rank translation itself builds it only for a rank node that still outputs the
  // number.
  @Test
  public void testTop1PlanShape() {
    createLimitTable();
    assertRankShape(TOP1_WITHOUT_RN_QUERY, false, 1, 1, Arrays.asList("v"), 10000L);
    assertRankShape(TOP1_WITH_RN_QUERY, false, 1, 1, Arrays.asList("v"), 10000L);
  }

  // The FirstN shape carries the [1,1] rank range too (a single proctime ascending sort key
  // under rn <= 1). The planner never hands that shape to the rank translation: the rank-number
  // column is removed for the single-rank range (ConstantRankNumberColumnRemoveRule), which is
  // exactly when the proctime window converts to a deduplicate node. So the rank node is built
  // directly over a pre-built input with the proctime row type: the translation identifies the
  // FirstN shape ahead of the Top1 identification - the same order Flink routes the shapes in -
  // and marks the node with the firstN flag, so the proctime-ordered [1,1] window never reaches
  // the native Top1 path. The controls are three shapes that are not FirstN and carry a false
  // flag: the sort key on a plain column, the proctime key in descending order, and a two-column
  // sort key over proctime and v.
  @Test
  public void testFirstNPrecedesTop1() {
    createLimitTable();
    final Transformation<RowData> input = viaCalcRankInput();
    final RowType proctimeRowType =
        RowType.of(
            new LogicalType[] {
              new IntType(),
              new BigIntType(),
              new LocalZonedTimestampType(true, TimestampKind.PROCTIME, 3)
            },
            new String[] {"k", "v", "pt"});
    final Planner planner = ((TableEnvironmentImpl) tEnv()).getPlanner();
    final ConstantRankRange top1Range = new ConstantRankRange(1, 1);

    // (1,1) over pt ascending with the row number: the overlap shape, FirstN wins.
    final StreamTopNNode firstN =
        rankerOf(
            rankOverPrebuiltInput(
                input,
                proctimeRowType,
                0,
                top1Range,
                true,
                new int[] {2},
                new boolean[] {true},
                true),
            planner);
    assertThat(firstN.firstN()).isTrue();
    assertThat(firstN.getRankStart()).isEqualTo(1L);
    assertThat(((TopNRowNumberNode) firstN.getTopN()).getLimit()).isEqualTo(1);
    // Without the row number: the same identification (the shape is about the sort key only).
    assertThat(
            rankerOf(
                    rankOverPrebuiltInput(
                        input,
                        proctimeRowType,
                        0,
                        top1Range,
                        false,
                        new int[] {2},
                        new boolean[] {true},
                        true),
                    planner)
                .firstN())
        .isTrue();

    // The controls: no firstN flag without the single proctime ascending sort key.
    assertThat(
            rankerOf(
                    rankOverPrebuiltInput(
                        input,
                        proctimeRowType,
                        0,
                        top1Range,
                        true,
                        new int[] {1},
                        new boolean[] {true},
                        true),
                    planner)
                .firstN())
        .isFalse();
    assertThat(
            rankerOf(
                    rankOverPrebuiltInput(
                        input,
                        proctimeRowType,
                        0,
                        top1Range,
                        true,
                        new int[] {2},
                        new boolean[] {false},
                        true),
                    planner)
                .firstN())
        .isFalse();
    assertThat(
            rankerOf(
                    rankOverPrebuiltInput(
                        input,
                        proctimeRowType,
                        0,
                        top1Range,
                        true,
                        new int[] {2, 1},
                        new boolean[] {true, true},
                        true),
                    planner)
                .firstN())
        .isFalse();
  }

  // Translates a rank node (no job is submitted) and returns its StreamTopNNode ranker: the
  // shape a rank translation built, read off the gluten one-input operator of the plan.
  private StreamTopNNode rankerOf(StreamExecRank rank, Planner planner) {
    final Transformation<?> transformation = rank.translateToPlan(planner);
    assertThat(transformation).isInstanceOf(OneInputTransformation.class);
    final OneInputTransformation<?, ?> oneInput = (OneInputTransformation<?, ?>) transformation;
    assertThat(oneInput.getStateKeySelector()).isNull();
    final Object operator = oneInput.getOperator();
    assertThat(operator).isInstanceOf(GlutenOneInputOperator.class);
    final PlanNode node = ((GlutenOneInputOperator) operator).getPlanNode().getNode();
    assertThat(node).isInstanceOf(StreamRankNode.class);
    return (StreamTopNNode) ((StreamRankNode) node).getRanker();
  }

  // A global Top1 (no PARTITION BY) passes the shape guards and is rejected by the partition
  // guard: the global shape has no partition key for the keyed state.
  @Test
  public void testGlobalTop1RejectedByPartitionGuard() {
    createLimitTable();
    rejectAtTranslation(
        "SELECT k, v FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM rank_l"
            + ") WHERE rn <= 1",
        "Gluten rank requires a PARTITION BY");
  }

  // The generic TopN shapes stay on the positive path: rowtime sort keys
  // and multi-column sort keys run the displacement chain with exact
  // changelogs (the via-calc form feeds the rank through a gluten calc).
  @Test
  public void testGenericTopNDisplacementChains() {
    createRowTimeTable();

    runAndCheck(
        "SELECT k, v, rn FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY rt) AS rn FROM"
            + "    (SELECT ABS(k) AS k, v, rt FROM rank_rt)"
            + ") WHERE rn <= 2",
        Arrays.asList(
            "+I[1, 30, 1]",
            "-U[1, 30, 1]",
            "+U[1, 20, 1]",
            "+I[1, 30, 2]",
            "+I[2, 50, 1]",
            "-U[2, 50, 1]",
            "+U[2, 40, 1]",
            "+I[2, 50, 2]"));

    // Multi-column sort keys (v, rt): the rows of each key displace within
    // their own window in arrival order.
    runAndCheck(
        "SELECT k, v, rn FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v, rt) AS rn FROM"
            + "    (SELECT ABS(k) AS k, v, rt FROM rank_rt)"
            + ") WHERE rn <= 2",
        Arrays.asList(
            "+I[1, 30, 1]",
            "-U[1, 30, 1]",
            "+U[1, 20, 1]",
            "+I[1, 30, 2]",
            "+I[2, 50, 1]",
            "-U[2, 50, 1]",
            "+U[2, 40, 1]",
            "+I[2, 50, 2]"));
  }

  // The bare ORDER BY ... LIMIT shape enters through the StreamExecSortLimit
  // binding, which calls the same shadow translation; the shape has no
  // partition key and the shadow class has no vanilla fallback channel, so
  // it is rejected at the translation entry - before every other guard -
  // and no job is submitted.
  @Test
  public void testBareLimitRejected() {
    createLimitTable();
    rejectAtTranslation("SELECT k, v FROM rank_l ORDER BY v LIMIT 3", "is not supported");
  }

  // The bare LIMIT with an offset: the StreamExecSortLimit binding with an
  // offset+1 rank start - rejected the same way at the translation entry.
  @Test
  public void testBareLimitWithOffsetRejected() {
    createLimitTable();
    rejectAtTranslation("SELECT k, v FROM rank_l ORDER BY v LIMIT 2 OFFSET 1", "is not supported");
  }

  // The offset window: emissions below rankStart are swallowed by the
  // native isInRankRange gate.
  @Test
  public void testOffsetWindow() {
    createLimitTable();
    runAndCheck(
        "SELECT k, v, rn FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
            + "    (SELECT ABS(k) AS k, v FROM rank_l)"
            + ") WHERE rn BETWEEN 2 AND 3",
        Arrays.asList(
            "+I[1, 30, 2]", "+I[2, 50, 2]", "-U[1, 30, 2]", "+U[1, 20, 2]", "+I[1, 30, 3]"));
  }

  // DECIMAL and DATE sort keys including a mixed-direction multi-key shape
  // whose DATE column breaks the decimal tie in descending order.
  @Test
  public void testDecimalAndDateSortKeys() {
    createTypedTable();
    // The date rides only in the ordering: the gluten RowData output prints
    // a DATE column as its raw epoch-day int, so the assertions use the
    // changelog sequence (which date displaced which) instead of the value.
    runAndCheck(
        "SELECT k, d, rn FROM ("
            + "  SELECT k, d, CAST(ds AS DATE) AS dt,"
            + "    ROW_NUMBER() OVER (PARTITION BY k ORDER BY CAST(ds AS DATE)) AS rn FROM"
            + "    (SELECT ABS(k) AS k, d, ds FROM rank_typed)"
            + ") WHERE rn <= 2",
        Arrays.asList(
            "+I[1, 10.50, 1]",
            "+I[1, 10.50, 2]",
            "-U[1, 10.50, 1]",
            "+U[1, 5.75, 1]",
            "-U[1, 10.50, 2]",
            "+U[1, 10.50, 2]"));
    // Mixed direction: the descending date tie-break on the equal decimals
    // displaces the first arrival instead of tail-inserting after it.
    runAndCheck(
        "SELECT k, d, rn FROM ("
            + "  SELECT k, d, CAST(ds AS DATE) AS dt,"
            + "    ROW_NUMBER() OVER (PARTITION BY k ORDER BY d ASC, CAST(ds AS DATE) DESC)"
            + "    AS rn FROM (SELECT ABS(k) AS k, d, ds FROM rank_typed)"
            + ") WHERE rn <= 2",
        Arrays.asList(
            "+I[1, 10.50, 1]",
            "-U[1, 10.50, 1]",
            "+U[1, 10.50, 1]",
            "+I[1, 10.50, 2]",
            "-U[1, 10.50, 1]",
            "+U[1, 5.75, 1]",
            "-U[1, 10.50, 2]",
            "+U[1, 10.50, 2]"));
  }

  // The global window shape (no PARTITION BY) is rejected at translation:
  // Flink keys it with an empty key and the native keyed state backend
  // requires a non-empty key channel.
  @Test
  public void testGlobalRankShapeRejected() {
    createLimitTable();
    rejectAtTranslation(
        "SELECT k, v FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM rank_l"
            + ") WHERE rn <= 2",
        "Gluten rank requires a PARTITION BY");
  }

  // The offloaded source-direct keyed input: the from-elements source
  // feeding the hash exchange directly (no gluten operator in between)
  // routes through the vanilla KeyGroupStreamPartitioner, which keys every
  // StatefulRecord - a guaranteed runtime failure at any parallelism.
  // Rejected at translation instead; the via-calc form above is the
  // supported shape.
  @Test
  public void testSourceDirectKeyedInputRejected() {
    createLimitTable();
    rejectAtTranslation(
        "SELECT k, v, rn FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM rank_l"
            + ") WHERE rn <= 2",
        "does not support an offloaded source-direct keyed input");
  }

  // A rank input column outside the native row storage's kind set (an
  // ARRAY) is rejected at translation time instead of failing at operator
  // initialization on the cluster. The array rides a datagen table column
  // (no data needed - the guard fires at translation) and is projected by
  // the outer query so column pruning cannot drop it from the rank input;
  // the via-calc wrap keeps the offloaded datagen source off the
  // source-direct guard so the row-storage guard itself is the one under
  // test.
  @Test
  public void testNestedInputColumnRejected() {
    tEnv()
        .executeSql(
            "CREATE TABLE rank_arr (k INT, v BIGINT, arr ARRAY<INT>) WITH ("
                + " 'connector' = 'datagen', 'rows-per-second' = '1', 'number-of-rows' = '4')");
    try {
      rejectAtTranslation(
          "SELECT k, v, arr FROM ("
              + "  SELECT k, v, arr,"
              + "    ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
              + "    (SELECT ABS(k) AS k, v, arr FROM rank_arr)"
              + ") WHERE rn <= 2",
          "row storage does not support input column type");
    } finally {
      tEnv().executeSql("drop table if exists rank_arr");
    }
  }

  // The offloaded source-direct keyed input at parallelism above 1: the
  // datagen source is offloaded on this stack (the fuzzer source factory
  // claims DataGeneratorSource), so the source-direct rejection fires at
  // any parallelism - the vanilla KeyGroupStreamPartitioner cannot key the
  // vector records the offloaded source emits. Rejected at translation
  // instead of failing at runtime; the via-calc form is the supported
  // shape. (A genuinely vanilla source at P>1 stays runnable: the reverted
  // exchange's vanilla branch hands the rank a default-parallelism
  // partitioned transformation, and vanilla records key cleanly - the e2e
  // 022-direct shape.)
  @Test
  public void testOffloadedSourceAtParallelismRejected() {
    env().setParallelism(2);
    tEnv()
        .executeSql(
            "CREATE TABLE rank_dg (k INT, v BIGINT) WITH ("
                + " 'connector' = 'datagen', 'rows-per-second' = '1', 'number-of-rows' = '4')");
    try {
      rejectAtTranslation(
          "SELECT k, v FROM ("
              + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM rank_dg"
              + ") WHERE rn <= 2",
          "does not support an offloaded source-direct keyed input");
    } finally {
      tEnv().executeSql("drop table if exists rank_dg");
      env().setParallelism(1);
    }
  }

  // TIME sort keys are rejected on the raw logical type: the converter
  // already maps TimeType to IntegerType, so a TIME column would pass the
  // converted white lists and travel the native path as an INTEGER
  // round-trip mismatch. The guard fires at translation time before any
  // data flows (the datagen table needs no rows); the via-calc wrap keeps
  // the offloaded datagen source off the source-direct guard so the TIME
  // guard itself is the one under test.
  @Test
  public void testTimeSortKeyRejected() {
    tEnv()
        .executeSql(
            "CREATE TABLE rank_time (k INT, t TIME) WITH ("
                + " 'connector' = 'datagen', 'rows-per-second' = '1', 'number-of-rows' = '4')");
    try {
      rejectAtTranslation(
          "SELECT k, t FROM ("
              + "  SELECT k, t, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t) AS rn FROM"
              + "    (SELECT ABS(k) AS k, t FROM rank_time)"
              + ") WHERE rn <= 2",
          "does not support sort key type TIME");
    } finally {
      tEnv().executeSql("drop table if exists rank_time");
    }
  }
  // Translates an INSERT statement through the shadow planner (no job is
  // submitted) and returns the rank transformation with its StreamRankNode.
  private Map.Entry<Transformation<?>, StreamRankNode> translateRank(String query) {
    createPrintSinkTable("printT", tEnv().sqlQuery(query).getResolvedSchema());
    try {
      final Planner planner = ((TableEnvironmentImpl) tEnv()).getPlanner();
      final List<ModifyOperation> modifyOperations =
          planner.getParser().parse("insert into printT " + query).stream()
              .map(op -> (ModifyOperation) op)
              .collect(Collectors.toList());
      final List<Transformation<?>> transformations = planner.translate(modifyOperations);
      final Deque<Transformation<?>> pending = new ArrayDeque<>(transformations);
      final Set<Transformation<?>> seen = Collections.newSetFromMap(new IdentityHashMap<>());
      while (!pending.isEmpty()) {
        final Transformation<?> transformation = pending.pop();
        if (!seen.add(transformation)) {
          continue;
        }
        if (transformation instanceof OneInputTransformation
            && ((OneInputTransformation<?, ?>) transformation).getOperator()
                instanceof GlutenOneInputOperator) {
          final PlanNode node =
              ((GlutenOneInputOperator)
                      ((OneInputTransformation<?, ?>) transformation).getOperator())
                  .getPlanNode()
                  .getNode();
          if (node instanceof StreamRankNode) {
            return Map.entry(transformation, (StreamRankNode) node);
          }
        }
        pending.addAll(transformation.getInputs());
      }
      throw new AssertionError("the translated plan carries no StreamRankNode: " + query);
    } finally {
      tEnv().executeSql("drop table if exists printT");
    }
  }

  private static List<String> fieldNames(List<FieldAccessTypedExpr> exprs) {
    return exprs.stream().map(FieldAccessTypedExpr::getFieldName).collect(Collectors.toList());
  }

  // The plan shape shared by the three TopN forms: the StreamRankNode's
  // ranker is a StreamTopNNode whose TopN child carries the sort
  // specification and the window end, whose KeyedStateSpec names the
  // partition key, and whose transformation is not keyed.
  private StreamTopNNode assertRankShape(
      String query,
      boolean outputRankNumber,
      long rankStart,
      long rankEnd,
      List<String> sortKeys,
      long cacheSize) {
    return assertRankShape(
        translateRank(query), outputRankNumber, rankStart, rankEnd, sortKeys, cacheSize);
  }

  private StreamTopNNode assertRankShape(
      Map.Entry<Transformation<?>, StreamRankNode> rank,
      boolean outputRankNumber,
      long rankStart,
      long rankEnd,
      List<String> sortKeys,
      long cacheSize) {
    // The Flink-side transformation stays non-keyed: the key belongs to
    // the velox keyed state backend through the KeyedStateSpec, no key
    // selector or key type is declared on the transformation.
    assertThat(rank.getKey()).isInstanceOf(OneInputTransformation.class);
    final OneInputTransformation<?, ?> rankTransformation =
        (OneInputTransformation<?, ?>) rank.getKey();
    assertThat(rankTransformation.getStateKeySelector()).isNull();
    assertThat(rankTransformation.getStateKeyType()).isNull();

    assertThat(rank.getValue().getRanker()).isInstanceOf(StreamTopNNode.class);
    final StreamTopNNode topN = (StreamTopNNode) rank.getValue().getRanker();
    assertThat(topN.getRankStart()).isEqualTo(rankStart);
    assertThat(topN.getCacheSize()).isEqualTo(cacheSize);
    assertThat(topN.outputRankNumber()).isEqualTo(outputRankNumber);
    assertThat(topN.generateUpdateBefore()).isNotNull();
    // The rank input is the planner's projection of (v, k): v BIGINT is the
    // sort column, the INTEGER partition column rides under the planner's
    // generated name at the key channel.
    final List<String> names = topN.getInputType().getNames();
    assertThat(names).hasSize(2).contains("v").doesNotHaveDuplicates();
    final KeyedStateSpec keyedStateSpec = topN.getKeyedStateSpec();
    assertThat(keyedStateSpec.getKeyChannels()).hasSize(1);
    final int keyChannel = keyedStateSpec.getKeyChannels().get(0);
    assertThat(names.get(keyChannel)).isNotEqualTo("v");
    assertThat(topN.getInputType().getChildren().get(keyChannel)).isInstanceOf(IntegerType.class);
    assertThat(keyedStateSpec.getKeyTypes()).hasSize(1);
    assertThat(keyedStateSpec.getKeyTypes().get(0)).isInstanceOf(IntegerType.class);
    assertThat(topN.getOutputType().getChildren()).hasSize(outputRankNumber ? 3 : 2);

    // "%K%" stands for the partition column's planner-generated name.
    final List<String> expectedSortKeys =
        sortKeys.stream()
            .map(k -> "%K%".equals(k) ? names.get(keyChannel) : k)
            .collect(Collectors.toList());
    if (outputRankNumber) {
      assertThat(topN.getTopN()).isInstanceOf(TopNRowNumberNode.class);
      final TopNRowNumberNode child = (TopNRowNumberNode) topN.getTopN();
      assertThat(child.getLimit()).isEqualTo((int) rankEnd);
      // The partition lives in the KeyedStateSpec: the child's partition
      // keys stay empty.
      assertThat(child.getPartitionKeys()).isEmpty();
      assertThat(fieldNames(child.getSortingKeys())).isEqualTo(expectedSortKeys);
      assertThat(child.getSortingOrders()).hasSize(expectedSortKeys.size());
      for (SortOrder order : child.getSortingOrders()) {
        assertThat(order.isAscending()).isTrue();
        assertThat(order.isNullsFirst()).isTrue();
      }
    } else {
      assertThat(topN.getTopN()).isInstanceOf(TopNNode.class);
      final TopNNode child = (TopNNode) topN.getTopN();
      assertThat(child.getCount()).isEqualTo((int) rankEnd);
      assertThat(child.isPartial()).isFalse();
      assertThat(fieldNames(child.getSortingKeys())).isEqualTo(expectedSortKeys);
      assertThat(child.getSortingOrders()).hasSize(expectedSortKeys.size());
    }
    return topN;
  }

  // The plan shape of the three TopN forms: with the row number (TopNRowNumberNode
  // child), without it (TopNNode child) and the offset window (rank start above 1).
  @Test
  public void testRankPlanShape() {
    createLimitTable();
    assertRankShape(
        "SELECT k, v, rn FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
            + "    (SELECT ABS(k) AS k, v FROM rank_l)"
            + ") WHERE rn <= 2",
        true,
        1,
        2,
        Arrays.asList("v"),
        10000L);
    assertRankShape(
        "SELECT k, v FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
            + "    (SELECT ABS(k) AS k, v FROM rank_l)"
            + ") WHERE rn <= 2",
        false,
        1,
        2,
        Arrays.asList("v"),
        10000L);
    assertRankShape(
        "SELECT k, v, rn FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
            + "    (SELECT ABS(k) AS k, v FROM rank_l)"
            + ") WHERE rn BETWEEN 2 AND 3",
        true,
        2,
        3,
        Arrays.asList("v"),
        10000L);
  }

  // A sort key that is also a partition key (PARTITION BY k ORDER BY k, v)
  // is a legal Flink shape: it passes translation, the child's partition
  // keys stay empty and both k and v ride as sorting keys.
  @Test
  public void testRankSortKeyOverlapsPartition() {
    createLimitTable();
    final StreamTopNNode topN =
        assertRankShape(
            "SELECT k, v, rn FROM ("
                + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY k, v) AS rn FROM"
                + "    (SELECT ABS(k) AS k, v FROM rank_l)"
                + ") WHERE rn <= 2",
            true,
            1,
            2,
            Arrays.asList("%K%", "v"),
            10000L);
    assertThat(((TopNRowNumberNode) topN.getTopN()).getPartitionKeys()).isEmpty();
  }

  // The rank window end rides on the int32 limit/count of the TopN child
  // node: a window end above the int32 range is rejected at translation
  // instead of wrapping on the cast and failing at the native plan deserialization.
  @Test
  public void testRankEndAboveInt32Rejected() {
    createLimitTable();
    rejectAtTranslation(
        "SELECT k, v, rn FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
            + "    (SELECT ABS(k) AS k, v FROM rank_l)"
            + ") WHERE rn <= 3000000000",
        "rank range end above");
  }

  // The TopN child node needs non-empty, unique sorting keys and unique input column
  // names (its core constructor checks them at the native plan deserialization); the translation
  // guards them as defense in depth. None of the three shapes is reachable through
  // Flink's planner: a duplicated ORDER BY key is folded before the rank node sees it, a window
  // without ORDER BY and a duplicated input column name are rejected / uniquified by the planner
  // itself. This pins the first fact: the duplicated key reaches the child as one sorting key.
  @Test
  public void testDuplicatedSortKeysFoldedBeforeTranslation() {
    createLimitTable();
    assertRankShape(
        "SELECT k, v, rn FROM ("
            + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v, v) AS rn FROM"
            + "    (SELECT ABS(k) AS k, v FROM rank_l)"
            + ") WHERE rn <= 2",
        true,
        1,
        2,
        Arrays.asList("v"),
        10000L);
  }

  // The via-calc TopN query over a datagen table: the datagen source takes
  // the environment parallelism at translation time, so the gluten calc and
  // the hash exchange in front of the rank run at the environment
  // parallelism too.
  private static final String PARALLEL_RANK_QUERY =
      "SELECT k, v, rn FROM ("
          + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
          + "    (SELECT ABS(k) AS k, v FROM rank_dg)"
          + ") WHERE rn <= 2";

  // The gluten-routed hash exchange in front of the rank: the exchange wraps
  // its gluten operator in a PartitionTransformation carried by the gluten
  // key-group partitioner and resolves the wrapper's parallelism to the
  // upstream parallelism.
  private PartitionTransformation<?> glutenHashExchangeOf(
      Map.Entry<Transformation<?>, StreamRankNode> rank) {
    assertThat(rank.getKey().getInputs()).hasSize(1);
    final Transformation<?> input = rank.getKey().getInputs().get(0);
    assertThat(input).isInstanceOf(PartitionTransformation.class);
    final PartitionTransformation<?> exchange = (PartitionTransformation<?>) input;
    assertThat(exchange.getPartitioner()).isInstanceOf(GlutenKeyGroupStreamPartitioner.class);
    assertThat(exchange.getInputs()).hasSize(1);
    assertThat(exchange.getInputs().get(0)).isInstanceOf(OneInputTransformation.class);
    assertThat(((OneInputTransformation<?, ?>) exchange.getInputs().get(0)).getOperator())
        .isInstanceOf(GlutenOperator.class);
    return exchange;
  }

  // A rank at parallelism above 1 fed by the gluten hash exchange over a
  // gluten calc (the shape of a keyed TopN over an offloaded input): the
  // wrapper is a gluten-routed input - the records cross the gluten
  // partitioner unchanged - so the translation accepts it and builds the
  // same three-piece plan as at parallelism 1.
  @Test
  public void testGlutenHashExchangeInputAtParallelism() {
    env().setParallelism(4);
    tEnv()
        .executeSql(
            "CREATE TABLE rank_dg (k INT, v BIGINT) WITH ("
                + " 'connector' = 'datagen', 'rows-per-second' = '1', 'number-of-rows' = '4')");
    try {
      final Map.Entry<Transformation<?>, StreamRankNode> rank = translateRank(PARALLEL_RANK_QUERY);
      final PartitionTransformation<?> exchange = glutenHashExchangeOf(rank);
      assertThat(exchange.getParallelism()).isEqualTo(4);
      assertThat(rank.getKey().getParallelism()).isEqualTo(4);
      assertRankShape(rank, true, 1, 2, Arrays.asList("v"), 10000L);
    } finally {
      tEnv().executeSql("drop table if exists rank_dg");
      env().setParallelism(1);
    }
  }

  // A rank at parallelism above 1 fed through Flink's vanilla
  // KeyGroupStreamPartitioner: the wrapper keys and ships RowData records
  // the rank operator cannot consume, so it is not a gluten-routed input
  // and the translation rejects it with the non-gluten input message. The
  // planner never produces the shape (the exchange's vanilla branch leaves
  // the wrapper's parallelism unresolved), so the test hands the rank
  // translation the gluten exchange operator of the query above re-wrapped
  // with the vanilla partitioner; the untouched gluten wrapper over the
  // same operator is the control that passes.
  @Test
  public void testVanillaKeyGroupPartitionerInputAtParallelismRejected() {
    env().setParallelism(4);
    tEnv()
        .executeSql(
            "CREATE TABLE rank_dg (k INT, v BIGINT) WITH ("
                + " 'connector' = 'datagen', 'rows-per-second' = '1', 'number-of-rows' = '4')");
    try {
      final Map.Entry<Transformation<?>, StreamRankNode> rank = translateRank(PARALLEL_RANK_QUERY);
      final PartitionTransformation<?> glutenExchange = glutenHashExchangeOf(rank);
      assertThat(glutenExchange.getParallelism()).isEqualTo(4);
      final RowType inputRowType =
          ((InternalTypeInfo<RowData>) glutenExchange.getOutputType()).toRowType();
      final int partitionChannel =
          ((StreamTopNNode) rank.getValue().getRanker())
              .getKeyedStateSpec()
              .getKeyChannels()
              .get(0);
      final int sortChannel = inputRowType.getFieldNames().indexOf("v");
      final Planner planner = ((TableEnvironmentImpl) tEnv()).getPlanner();

      // The control: the rank over the planner's own gluten-routed wrapper.
      final StreamExecRank overGlutenWrapper =
          rankOverPrebuiltInput(
              (Transformation<RowData>) glutenExchange,
              inputRowType,
              partitionChannel,
              sortChannel);
      assertThat(overGlutenWrapper.translateToPlan(planner))
          .isInstanceOf(OneInputTransformation.class);

      final KeySelector<RowData, RowData> keySelector = row -> row;
      final PartitionTransformation<RowData> vanillaWrapped =
          new PartitionTransformation<>(
              (Transformation<RowData>) glutenExchange.getInputs().get(0),
              new KeyGroupStreamPartitioner<>(keySelector, 128));
      vanillaWrapped.setParallelism(4);
      final StreamExecRank overVanillaWrapper =
          rankOverPrebuiltInput(vanillaWrapped, inputRowType, partitionChannel, sortChannel);
      assertThatThrownBy(() -> overVanillaWrapper.translateToPlan(planner))
          .hasMessageContaining("requires its input to be a gluten one-input operator");
    } finally {
      tEnv().executeSql("drop table if exists rank_dg");
      env().setParallelism(1);
    }
  }

  // A minimal input node whose translation returns a pre-built transformation:
  // it lets a test hand the rank translation an input shape the planner
  // never produces.
  private static final class PrebuiltInputNode extends ExecNodeBase<RowData> {

    private final Transformation<RowData> transformation;

    PrebuiltInputNode(Transformation<RowData> transformation, RowType outputType) {
      super(
          ExecNodeContext.newNodeId(),
          new ExecNodeContext("prebuilt-input_1"),
          new Configuration(),
          Collections.singletonList(InputProperty.DEFAULT),
          outputType,
          "prebuilt-input");
      this.transformation = transformation;
    }

    @Override
    public Transformation<RowData> translateToPlanInternal(
        PlannerBase planner, ExecNodeConfig config) {
      return transformation;
    }
  }

  // A rank node of the via-calc TopN shape (the row number output, the
  // window [1,2], the append-only strategy) over a pre-built input, so the
  // input guard is the translation step under test.
  private StreamExecRank rankOverPrebuiltInput(
      Transformation<RowData> input, RowType inputRowType, int partitionChannel, int sortChannel) {
    return rankOverPrebuiltInput(
        input,
        inputRowType,
        partitionChannel,
        sortChannel,
        new ConstantRankRange(1, 2),
        true,
        true);
  }

  // The input transformation of a planner-translated via-calc rank (the
  // gluten hash exchange in front of the rank): the pre-built-input tests
  // reuse it as the input of a rank node they build themselves.
  @SuppressWarnings("unchecked")
  private Transformation<RowData> viaCalcRankInput() {
    final Map.Entry<Transformation<?>, StreamRankNode> rank =
        translateRank(
            "SELECT k, v, rn FROM ("
                + "  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM"
                + "    (SELECT ABS(k) AS k, v FROM rank_l)"
                + ") WHERE rn <= 2");
    assertThat(rank.getKey().getInputs()).hasSize(1);
    return (Transformation<RowData>) rank.getKey().getInputs().get(0);
  }

  // The same rank node with an explicit rank range and sort direction.
  private StreamExecRank rankOverPrebuiltInput(
      Transformation<RowData> input,
      RowType inputRowType,
      int partitionChannel,
      int sortChannel,
      ConstantRankRange rankRange,
      boolean ascending,
      boolean nullsFirst) {
    return rankOverPrebuiltInput(
        input,
        inputRowType,
        partitionChannel,
        rankRange,
        false,
        new int[] {sortChannel},
        new boolean[] {ascending},
        nullsFirst);
  }

  // The same rank node with an explicit sort field list (channels + directions + the nulls-last
  // placement of the sort spec) and an explicit row-number output - the shape the FirstN
  // identification is varied over.
  private StreamExecRank rankOverPrebuiltInput(
      Transformation<RowData> input,
      RowType inputRowType,
      int partitionChannel,
      ConstantRankRange rankRange,
      boolean outputRankNumber,
      int[] sortChannels,
      boolean[] ascendings,
      boolean nullsLast) {
    final ExecNode<RowData> inputNode = new PrebuiltInputNode(input, inputRowType);
    final SortSpec.SortSpecBuilder sortSpec = SortSpec.builder();
    for (int i = 0; i < sortChannels.length; i++) {
      sortSpec.addField(sortChannels[i], ascendings[i], nullsLast);
    }
    final List<LogicalType> outputTypes = new ArrayList<>(inputRowType.getChildren());
    final List<String> outputNames = new ArrayList<>(inputRowType.getFieldNames());
    if (outputRankNumber) {
      outputTypes.add(new BigIntType());
      outputNames.add("rn");
    }
    final StreamExecRank rank =
        new StreamExecRank(
            tEnv().getConfig().getConfiguration(),
            RankType.ROW_NUMBER,
            new PartitionSpec(new int[] {partitionChannel}),
            sortSpec.build(),
            rankRange,
            new RankProcessStrategy.AppendFastStrategy(),
            true,
            outputRankNumber,
            InputProperty.DEFAULT,
            RowType.of(outputTypes.toArray(new LogicalType[0]), outputNames.toArray(new String[0])),
            "rank");
    rank.setInputEdges(
        Collections.singletonList(ExecEdge.builder().source(inputNode).target(rank).build()));
    return rank;
  }
}
