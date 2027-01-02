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

import org.apache.gluten.streaming.api.operators.GlutenOneInputOperatorFactory;
import org.apache.gluten.streaming.api.operators.GlutenOperator;
import org.apache.gluten.table.runtime.stream.common.GlutenStreamingTestBase;
import org.apache.gluten.util.LogicalTypeConverter;

import org.apache.flink.api.dag.Transformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperator;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.table.planner.delegation.PlannerBase;
import org.apache.flink.table.planner.plan.nodes.exec.ExecEdge;
import org.apache.flink.table.planner.plan.nodes.exec.ExecNodeContext;
import org.apache.flink.table.planner.plan.nodes.exec.InputProperty;
import org.apache.flink.table.planner.plan.nodes.exec.spec.TemporalTableSourceSpec;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecLookupJoin;
import org.apache.flink.table.planner.plan.nodes.exec.stream.StreamExecValues;
import org.apache.flink.table.planner.plan.utils.LookupJoinUtil;
import org.apache.flink.table.runtime.operators.join.FlinkJoinType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.Row;

import com.sun.jna.Library;
import com.sun.jna.Native;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The nexmark q13 shape, a bounded side input joined by lookup, over the lookup-csv table. The
 * synchronous INNER join over one field key runs on the velox index lookup join; the expected
 * output is computed here from the fixed bid rows and the side input file, independently of the
 * query engine. The other lookup join shapes keep the Flink translation.
 */
class LookupJoinTest extends GlutenStreamingTestBase {

  @TempDir Path tempDir;

  private static final String BID_COLUMNS =
      "auction BIGINT, bidder BIGINT, price BIGINT, `dateTime` TIMESTAMP(3), extra VARCHAR";

  // The fixed probe rows; the lookup key of q13 is mod(auction, 10000).
  private static final List<Row> BIDS =
      Arrays.asList(
          bid(1007L, 101L, 12000L, "2026-01-01T00:00:05.123"),
          bid(2007L, 102L, 14000L, "2026-01-01T00:00:06.500"),
          bid(42L, 103L, 900L, "2026-01-01T00:00:07.001"),
          bid(2L, 104L, 500L, "2026-01-01T00:00:08.250"),
          bid(3007L, 105L, 16000L, "2026-01-01T00:00:09.999"));

  // The side input in file order, keyed by mod(auction, 10000) of the bids above: key 1007
  // has two rows, key 2 one, keys 2007, 42 and 3007 none.
  private static final String SIDE_INPUT = "1007,seven-a\n2,two\n1007,seven-b\n";

  private static final String Q13 =
      "SELECT B.auction, B.bidder, B.price, B.`dateTime`, S.`value` AS side_value "
          + "FROM (SELECT *, PROCTIME() AS p_time FROM bid_src) B "
          + "JOIN side_input FOR SYSTEM_TIME AS OF B.p_time AS S "
          + "ON mod(B.auction, 10000) = S.key";

  @Override
  @BeforeEach
  public void before() throws Exception {
    super.before();
    // The printed TIMESTAMP values depend on the session time zone: outside UTC the
    // print sink shows a TIMESTAMP column shifted against the input wall-clock. The
    // session time zone is pinned so the expectations below are the input values
    // whatever the machine's default zone is.
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("UTC"));
    createSimpleBoundedValuesTable("bid_src", BID_COLUMNS, BIDS);
  }

  // The q13 shape plans to the gluten one-input operator: the lookup join is not left to Flink.
  @Test
  void testQ13ShapeRunsOnVeloxLookupJoin() throws Exception {
    createLookupTable("side_input", "key BIGINT, `value` VARCHAR", writeSideInput(SIDE_INPUT));
    assertThat(countVeloxLookupJoins(translate("INSERT INTO printT " + Q13))).isEqualTo(1);
  }

  // The full q13 output against the expectation computed from the inputs: one output row per
  // matching side row, in the probe order, several rows for one key in the file order, and
  // nothing for a probe row whose key is missing.
  @Test
  void testQ13OutputMatchesIndependentExpectation() throws Exception {
    createLookupTable("side_input", "key BIGINT, `value` VARCHAR", writeSideInput(SIDE_INPUT));
    assertThat(runUntilRows(Q13, 3)).isEqualTo(expectedJoin(BIDS, SIDE_INPUT, false));
  }

  // The output order of a batched lookup is the per-row lookup order: the probe rows keep their
  // order and the rows of one key keep the file order, whatever the batch boundaries. The keys
  // cycle through a key with two side rows, a key with one and a key without any.
  @Test
  void testBatchedLookupKeepsRowLookupOrder() throws Exception {
    final List<Row> bids = new ArrayList<>();
    for (int i = 0; i < 3000; ++i) {
      final long key = i % 3 == 0 ? 1007 : i % 3 == 1 ? 2 : 42;
      bids.add(bid(key + 10000L * i, 200L + i, 1000L + i, "2026-01-01T00:01:00.123"));
    }
    createSimpleBoundedValuesTable("bid_many", BID_COLUMNS, bids);
    createLookupTable("side_input", "key BIGINT, `value` VARCHAR", writeSideInput(SIDE_INPUT));
    final String query =
        "SELECT B.auction, S.`value` AS side_value FROM (SELECT *, PROCTIME() AS p_time FROM bid_many) B "
            + "JOIN side_input FOR SYSTEM_TIME AS OF B.p_time AS S "
            + "ON mod(B.auction, 10000) = S.key";
    final List<String> expected = new ArrayList<>();
    for (Row bid : bids) {
      for (String value : sideValues(SIDE_INPUT, (Long) bid.getField(0) % 10000)) {
        expected.add("+I[" + bid.getField(0) + ", " + value + "]");
      }
    }
    assertThat(expected).hasSize(3000);
    assertThat(runUntilRows(query, expected.size())).isEqualTo(expected);
  }

  // A side column whose name collides with an input column is served natively as well: the
  // native plan renames it in the lookup scan, the output positions do not change.
  @Test
  void testSideColumnNamedLikeAnInputColumn() throws Exception {
    createLookupTable(
        "side_named",
        "key BIGINT, bidder VARCHAR",
        // The lookup key is mod(auction, 10000), which is the auction itself for
        // the bids below 10000.
        writeSideInput("1007,seven\n2,two\n2007,seven\n3007,seven\n"));
    final String query =
        "SELECT B.auction, S.bidder FROM (SELECT *, PROCTIME() AS p_time FROM bid_src) B "
            + "JOIN side_named FOR SYSTEM_TIME AS OF B.p_time AS S "
            + "ON mod(B.auction, 10000) = S.key";
    assertThat(runUntilRows(query, 4))
        .isEqualTo(
            Arrays.asList("+I[1007, seven]", "+I[2007, seven]", "+I[2, two]", "+I[3007, seven]"));
    assertThat(countVeloxLookupJoins(translate("INSERT INTO printT " + query))).isEqualTo(1);
  }

  // A header line is skipped by the native reader.
  @Test
  void testHeaderLineIsSkipped() throws Exception {
    createLookupTable(
        "side_header",
        "key BIGINT, `value` VARCHAR",
        writeSideInput("key,value\n1007,seven\n2007,seven\n3007,seven\n"),
        true);
    final String query =
        "SELECT B.auction, S.`value` AS side_value FROM (SELECT *, PROCTIME() AS p_time FROM bid_src) B "
            + "JOIN side_header FOR SYSTEM_TIME AS OF B.p_time AS S "
            + "ON mod(B.auction, 10000) = S.key";
    assertThat(runUntilRows(query, 3))
        .isEqualTo(Arrays.asList("+I[1007, seven]", "+I[2007, seven]", "+I[3007, seven]"));
    assertThat(countVeloxLookupJoins(translate("INSERT INTO printT " + query))).isEqualTo(1);
  }

  // The runner keeps observing after the expected count: with an expectation far below the
  // real output, every row still comes back, so an extra tail can never pass unnoticed.
  @Test
  void testRunnerKeepsObservingAfterExpectedRows() throws Exception {
    createLookupTable("side_input", "key BIGINT, `value` VARCHAR", writeSideInput(SIDE_INPUT));
    final String query =
        "SELECT B.auction, S.`value` AS side_value FROM (SELECT *, PROCTIME() AS p_time FROM bid_src) B "
            + "JOIN side_input FOR SYSTEM_TIME AS OF B.p_time AS S "
            + "ON mod(B.auction, 10000) = S.key";
    assertThat(runUntilRows(query, 1))
        .isEqualTo(Arrays.asList("+I[1007, seven-a]", "+I[1007, seven-b]", "+I[2, two]"));
  }

  // An input column type the native plan does not map (SMALLINT) keeps the Flink
  // translation at plan time instead of failing when the velox plan is built. The admission is
  // checked directly on a node whose input carries such a column: the scan and calc operators
  // before a lookup join have their own type limits in this stack, so a SQL query with a
  // SMALLINT column never reaches the lookup join. The q13 types (BIGINT, VARCHAR, TIMESTAMP,
  // a proctime attribute) pass the input type check: the node carries no lookup table, so the
  // admission then stops at resolving the table, which is the first check after the type.
  @Test
  void testUnsupportedInputTypesFallBackToFlink() throws Exception {
    assertThatThrownBy(
            () ->
                nativeUnsupportedReason(
                    ROW(new BigIntType(), new VarCharType(), new TimestampType())))
        .hasMessage("Can not obtain temporalTable correctly!");
    assertThatThrownBy(
            () -> nativeUnsupportedReason(ROW(new BigIntType(), new VarCharType(), PROCTIME)))
        .hasMessage("Can not obtain temporalTable correctly!");
    assertThat(
            nativeUnsupportedReason(ROW(new BigIntType(), new SmallIntType(), new VarCharType())))
        .hasValueSatisfying(
            why -> assertThat(why).startsWith("an input type the native plan does not support"));
  }

  // FLOAT support depends on the planner's type mapping. A supported input
  // reaches the deliberately absent temporal table instead of falling back.
  @Test
  void testFloatAdmissionFollowsPlannerSupport() throws Exception {
    final FloatType field = new FloatType();
    final org.apache.flink.table.types.logical.RowType input =
        ROW(new BigIntType(), field, new VarCharType());
    try {
      assertThat(LogicalTypeConverter.toVLType(field))
          .isInstanceOf(io.github.zhztheplayer.velox4j.type.RealType.class);
    } catch (RuntimeException unsupported) {
      assertThat(unsupported).hasMessageStartingWith("Unsupported logical type:");
      assertThat(nativeUnsupportedReason(input))
          .hasValueSatisfying(
              why -> assertThat(why).startsWith("an input type the native plan does not support"));
      return;
    }
    assertThatThrownBy(() -> nativeUnsupportedReason(input))
        .hasMessage("Can not obtain temporalTable correctly!");
  }

  // A plan written before the input changelog mode existed carries no mode: the native
  // admission must fall back instead of dereferencing it.
  @Test
  void testMissingInputChangelogModeKeepsFlinkTranslation() throws Exception {
    assertThat(nativeUnsupportedReasonWithoutChangelogMode(ROW(new BigIntType())))
        .hasValue("a retracting or unknown input changelog mode");
  }

  // A LEFT join is not served natively: the Flink lookup join runs with the Java lookup function
  // of the table, and a missing key yields the input row with null side columns.
  @Test
  void testLeftJoinFallsBackToFlinkAndMatchesExpectation() throws Exception {
    createLookupTable("side_input", "key BIGINT, `value` VARCHAR", writeSideInput(SIDE_INPUT));
    final String query =
        "SELECT B.auction, B.bidder, B.price, B.`dateTime`, S.`value` AS side_value "
            + "FROM (SELECT *, PROCTIME() AS p_time FROM bid_src) B "
            + "LEFT JOIN side_input FOR SYSTEM_TIME AS OF B.p_time AS S "
            + "ON mod(B.auction, 10000) = S.key";
    assertThat(runUntilRows(query, 6)).isEqualTo(expectedJoin(BIDS, SIDE_INPUT, true));
    assertThat(countVeloxLookupJoins(translate("INSERT INTO printT " + query))).isZero();
  }

  // A constant lookup key and a filter on the side table are left to the Flink translation.
  @Test
  void testOtherShapesFallBackToFlink() throws Exception {
    createLookupTable("side_input", "key BIGINT, `value` VARCHAR", writeSideInput(SIDE_INPUT));
    final String probe = "(SELECT *, PROCTIME() AS p_time FROM bid_src) B ";
    assertThat(
            countVeloxLookupJoins(
                translate(
                    "INSERT INTO printT SELECT B.auction, S.`value` AS side_value FROM "
                        + probe
                        + "JOIN side_input FOR SYSTEM_TIME AS OF B.p_time AS S ON 7 = S.key")))
        .isZero();
    assertThat(
            countVeloxLookupJoins(
                translate(
                    "INSERT INTO printT SELECT B.auction, S.`value` AS side_value FROM "
                        + probe
                        + "JOIN side_input FOR SYSTEM_TIME AS OF B.p_time AS S "
                        + "ON mod(B.auction, 10000) = S.key AND S.`value` <> 'seven-b'")))
        .isZero();
  }

  // A table with a column type the native reader does not serve is left to Flink too.
  @Test
  void testUnsupportedColumnTypeFallsBackToFlink() throws Exception {
    createLookupTable(
        "side_input", "key BIGINT, `value` VARCHAR, flag BOOLEAN", writeSideInput(SIDE_INPUT));
    final String query =
        "SELECT B.auction, S.`value` AS side_value, S.flag FROM (SELECT *, PROCTIME() AS p_time FROM bid_src) B "
            + "JOIN side_input FOR SYSTEM_TIME AS OF B.p_time AS S "
            + "ON mod(B.auction, 10000) = S.key";
    assertThat(countVeloxLookupJoins(translate("INSERT INTO printT " + query))).isZero();
  }

  private static org.apache.flink.table.types.logical.RowType ROW(
      org.apache.flink.table.types.logical.LogicalType... types) {
    final String[] names = new String[types.length];
    java.util.Arrays.setAll(names, i -> "f" + i);
    return org.apache.flink.table.types.logical.RowType.of(types, names);
  }

  // The proctime attribute type of a `PROCTIME()` computed column.
  private static final org.apache.flink.table.types.logical.LogicalType PROCTIME =
      new org.apache.flink.table.types.logical.LocalZonedTimestampType(
          true, org.apache.flink.table.types.logical.TimestampKind.PROCTIME, 3);

  private static final org.apache.flink.table.types.logical.RowType EMPTY_ROW =
      org.apache.flink.table.types.logical.RowType.of(
          new org.apache.flink.table.types.logical.LogicalType[] {});

  // The native admission of a lookup join whose input has 'inputType': the planner-independent
  // reasons come first, the input type among them; the node carries no lookup table, so a
  // supported input type ends at resolving the table.
  private Optional<String> nativeUnsupportedReason(
      org.apache.flink.table.types.logical.RowType inputType) throws Exception {
    final StreamExecValues input =
        new StreamExecValues(
            new Configuration(), java.util.Collections.emptyList(), inputType, "in");
    final StreamExecLookupJoin node =
        new StreamExecLookupJoin(
            1,
            new ExecNodeContext("stream-exec-lookup-join_1"),
            new Configuration(),
            FlinkJoinType.INNER,
            null,
            null,
            new TemporalTableSourceSpec(null, null),
            Map.of(0, new LookupJoinUtil.FieldRefLookupKey(0)),
            null,
            null,
            true,
            false,
            null,
            null,
            ChangelogMode.insertOnly(),
            null,
            List.of(InputProperty.DEFAULT),
            EMPTY_ROW,
            "lookup");
    node.setInputEdges(List.of(ExecEdge.builder().source(input).target(node).build()));
    return admissionOf(node);
  }

  // The native admission of a node with no input changelog mode.
  private Optional<String> nativeUnsupportedReasonWithoutChangelogMode(
      org.apache.flink.table.types.logical.RowType inputType) throws Exception {
    final StreamExecValues input =
        new StreamExecValues(
            new Configuration(), java.util.Collections.emptyList(), inputType, "in");
    final StreamExecLookupJoin node =
        new StreamExecLookupJoin(
            1,
            new ExecNodeContext("stream-exec-lookup-join_1"),
            new Configuration(),
            FlinkJoinType.INNER,
            null,
            null,
            new TemporalTableSourceSpec(null, null),
            Map.of(0, new LookupJoinUtil.FieldRefLookupKey(0)),
            null,
            null,
            true,
            false,
            null,
            null,
            // No input changelog mode.
            null,
            null,
            List.of(InputProperty.DEFAULT),
            EMPTY_ROW,
            "lookup");
    node.setInputEdges(List.of(ExecEdge.builder().source(input).target(node).build()));
    return admissionOf(node);
  }

  // Reads the native admission of 'node' with the test's planner; the node carries no lookup
  // table, so a supported shape ends at resolving the table with Flink's own exception.
  private Optional<String> admissionOf(StreamExecLookupJoin node) throws Exception {
    final Method reason =
        StreamExecLookupJoin.class.getDeclaredMethod("nativeUnsupportedReason", PlannerBase.class);
    reason.setAccessible(true);
    try {
      return (Optional<String>)
          reason.invoke(node, (PlannerBase) ((TableEnvironmentImpl) tEnv()).getPlanner());
    } catch (java.lang.reflect.InvocationTargetException e) {
      if (e.getCause() instanceof Exception) {
        throw (Exception) e.getCause();
      }
      throw e;
    }
  }

  private static Row bid(long auction, long bidder, long price, String dateTime) {
    return Row.of(auction, bidder, price, LocalDateTime.parse(dateTime), "extra-" + auction);
  }

  private Path writeSideInput(String content) throws Exception {
    return writeSideInput(content, false);
  }

  private Path writeSideInput(String content, boolean header) throws Exception {
    final Path file = tempDir.resolve("side_input_" + System.nanoTime() + ".csv");
    Files.write(file, content.getBytes(StandardCharsets.UTF_8));
    return file;
  }

  // The C library, to redirect the file descriptor the native print sink writes to.
  private interface CLibrary extends Library {
    int dup(int oldfd);

    int dup2(int oldfd, int newfd);

    int open(String path, int flags, int mode);

    int close(int fd);
  }

  private static final CLibrary C_LIB = Native.load("c", CLibrary.class);
  private static final int O_WRONLY = 1;
  private static final int O_CREAT = 0100;
  private static final int O_TRUNC = 01000;

  /**
   * Runs the query into the print sink until 'expectedRows' rows have been printed and the output
   * has then stayed unchanged for a quiet window, cancels the job and returns every printed row.
   * The native print sink writes through the process's fd 1; the base class's quiet-period
   * heuristic alone can cut a still-draining job, and stopping at the expected count alone would
   * hide rows past it, so the expected count is only the earliest exit and the quiet window
   * decides. The gluten external-stream source does not end a bounded input by itself, so the job
   * cannot be awaited to completion.
   */
  private List<String> runUntilRows(String query, int expectedRows) throws Exception {
    final Path outputFile = tempDir.resolve("lookup_join.out");
    Files.deleteIfExists(outputFile);
    final int savedStdout = C_LIB.dup(1);
    final int fileFd = C_LIB.open(outputFile.toString(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    assertThat(fileFd).isNotNegative();
    C_LIB.dup2(fileFd, 1);
    JobClient jobClient = null;
    try {
      tEnv().executeSql("DROP TABLE IF EXISTS printT");
      createPrintSinkTable("printT", tEnv().sqlQuery(query).getResolvedSchema());
      final TableResult result = tEnv().executeSql("INSERT INTO printT " + query);
      jobClient = result.getJobClient().orElseThrow();
      awaitOutput(outputFile, expectedRows, jobClient.getJobExecutionResult());
    } finally {
      try {
        if (jobClient != null && !jobClient.getJobExecutionResult().isDone()) {
          jobClient.cancel().get();
        }
      } finally {
        // A failed job can also fail cancellation. Always restore Surefire's output.
        C_LIB.dup2(savedStdout, 1);
        C_LIB.close(fileFd);
        C_LIB.close(savedStdout);
        tEnv().executeSql("DROP TABLE IF EXISTS printT");
      }
    }
    return Files.readAllLines(outputFile, StandardCharsets.UTF_8);
  }

  // Waits for at least 'expectedRows' rows (bounded), then for the output to stay unchanged
  // for the quiet window, so rows after the expected count are still collected.
  private static void awaitOutput(
      Path outputFile, int expectedRows, java.util.concurrent.CompletableFuture<?> completion)
      throws Exception {
    final long deadline = System.currentTimeMillis() + java.time.Duration.ofSeconds(60).toMillis();
    while (countLines(outputFile) < expectedRows && System.currentTimeMillis() < deadline) {
      if (completion.isDone()) {
        completion.get();
        break;
      }
      Thread.sleep(50);
    }
    final long quietWindow = java.time.Duration.ofSeconds(3).toMillis();
    long lastChange = System.currentTimeMillis();
    long lastSize = Files.exists(outputFile) ? Files.size(outputFile) : 0;
    while (System.currentTimeMillis() - lastChange < quietWindow
        && System.currentTimeMillis() < deadline) {
      if (completion.isDone()) {
        completion.get();
        break;
      }
      Thread.sleep(100);
      final long size = Files.exists(outputFile) ? Files.size(outputFile) : 0;
      if (size != lastSize) {
        lastSize = size;
        lastChange = System.currentTimeMillis();
      }
    }
  }

  private static int countLines(Path file) throws Exception {
    if (!Files.exists(file)) {
      return 0;
    }
    try (java.util.stream.Stream<String> lines = Files.lines(file, StandardCharsets.UTF_8)) {
      return (int) lines.count();
    }
  }

  private void createLookupTable(String name, String columns, Path file) throws Exception {
    createLookupTable(name, columns, file, false);
  }

  private void createLookupTable(String name, String columns, Path file, boolean header)
      throws Exception {
    tEnv()
        .executeSql(
            String.format(
                "CREATE TABLE %s (%s) WITH ('connector' = 'lookup-csv', 'path' = '%s', "
                    + "'header' = '%s')",
                name, columns, file.toAbsolutePath(), header));
  }

  // Translates an INSERT into a print sink the way the table environment does, without running
  // it; the sink takes the schema of the query.
  private List<Transformation<?>> translate(String insertSql) throws Exception {
    final String select = insertSql.substring(insertSql.indexOf("SELECT"));
    tEnv().executeSql("DROP TABLE IF EXISTS printT");
    createPrintSinkTable("printT", tEnv().sqlQuery(select).getResolvedSchema());
    try {
      final TableEnvironmentImpl tableEnvironment = (TableEnvironmentImpl) tEnv();
      final List<Operation> operations = tableEnvironment.getParser().parse(insertSql);
      assertThat(operations).hasSize(1);
      assertThat(operations.get(0)).isInstanceOf(ModifyOperation.class);
      final Method translate =
          TableEnvironmentImpl.class.getDeclaredMethod("translate", List.class);
      translate.setAccessible(true);
      final Object translated =
          translate.invoke(tableEnvironment, List.of((ModifyOperation) operations.get(0)));
      @SuppressWarnings("unchecked")
      final List<Transformation<?>> transformations = (List<Transformation<?>>) translated;
      return transformations;
    } finally {
      tEnv().executeSql("DROP TABLE IF EXISTS printT");
    }
  }

  // The number of gluten one-input operators of the lookup join in the transformation graph.
  private static int countVeloxLookupJoins(List<Transformation<?>> transformations) {
    int count = 0;
    for (Transformation<?> transformation : transformations) {
      count += countVeloxLookupJoins(transformation);
    }
    return count;
  }

  // Flink wraps a one-input operator in a SimpleOperatorFactory; the gluten factory wraps its
  // operators itself. Both are unwrapped to the operator and its description.
  private static int countVeloxLookupJoins(Transformation<?> transformation) {
    int count = 0;
    if (transformation instanceof OneInputTransformation) {
      final StreamOperator<?> operator = operatorOf((OneInputTransformation<?, ?>) transformation);
      if (operator instanceof GlutenOperator
          && "StreamExecLookupJoin".equals(((GlutenOperator) operator).getDescription())) {
        ++count;
      }
    }
    for (Transformation<?> input : transformation.getInputs()) {
      count += countVeloxLookupJoins(input);
    }
    return count;
  }

  private static StreamOperator<?> operatorOf(OneInputTransformation<?, ?> transformation) {
    final StreamOperatorFactory<?> factory = transformation.getOperatorFactory();
    if (factory instanceof GlutenOneInputOperatorFactory) {
      return (StreamOperator<?>) ((GlutenOneInputOperatorFactory<?, ?>) factory).getOperator();
    }
    if (factory instanceof SimpleOperatorFactory) {
      return ((SimpleOperatorFactory<?>) factory).getOperator();
    }
    return null;
  }

  // The expected output: for every bid, in order, the side rows of mod(auction, 10000) in file
  // order; with 'leftOuter', a bid without side rows yields one row with a null value.
  private static List<String> expectedJoin(List<Row> bids, String sideInput, boolean leftOuter) {
    final Map<Long, List<String>> sideIndex = sideIndex(sideInput);
    final List<String> rows = new ArrayList<>();
    for (Row bid : bids) {
      final List<String> values =
          sideIndex.getOrDefault(Math.floorMod((Long) bid.getField(0), 10000L), new ArrayList<>());
      if (values.isEmpty() && leftOuter) {
        values.add("null");
      }
      for (String value : values) {
        rows.add(
            String.format(
                "+I[%s, %s, %s, %s, %s]",
                bid.getField(0),
                bid.getField(1),
                bid.getField(2),
                ((LocalDateTime) bid.getField(3)).toString(),
                value));
      }
    }
    return rows;
  }

  private static List<String> sideValues(String sideInput, long key) {
    return sideIndex(sideInput).getOrDefault(key, new ArrayList<>());
  }

  // The side input indexed by key, the rows of one key in file order.
  private static Map<Long, List<String>> sideIndex(String sideInput) {
    final Map<Long, List<String>> index = new HashMap<>();
    for (String line : sideInput.split("\n")) {
      if (line.isEmpty()) {
        continue;
      }
      final int comma = line.indexOf(',');
      index
          .computeIfAbsent(Long.parseLong(line.substring(0, comma)), k -> new ArrayList<>())
          .add(line.substring(comma + 1));
    }
    return index;
  }
}
