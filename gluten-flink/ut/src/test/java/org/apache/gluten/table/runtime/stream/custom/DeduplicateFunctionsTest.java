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

import org.apache.gluten.table.runtime.stream.common.GlutenStreamingTestBase;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** End-to-end tests for the Deduplicate stream operator. */
class DeduplicateFunctionsTest extends GlutenStreamingTestBase {

  /**
   * Folds the changelog of a two-column (key, value) query into the rows the table holds at the
   * end, so that a check does not depend on how many changes led there.
   */
  private List<String> finalResult(String query) {
    TreeMap<String, String> state = new TreeMap<>();
    for (String line : runQuery(query)) {
      String kind = line.substring(0, 2);
      String row = line.substring(2);
      String key = row.substring(1, row.indexOf(','));
      if (kind.equals("-U") || kind.equals("-D")) {
        state.remove(key);
      } else {
        state.put(key, row);
      }
    }
    return new ArrayList<>(state.values());
  }

  @Test
  void testRowtimeKeepFirst() {
    List<Row> rows =
        Arrays.asList(
            Row.of(1, 100L, "2025-06-24 10:05:00"),
            Row.of(1, 90L, "2025-06-24 10:03:00"),
            Row.of(2, 200L, "2025-06-24 10:01:00"));
    createSimpleBoundedValuesTable(
        "tblRowFirst",
        "a int, b bigint, tstr string, ts AS CAST(tstr AS TIMESTAMP(3)),"
            + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
        rows);
    String query =
        "select a, b from (select a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts ASC) AS rn"
            + " from tblRowFirst) where rn = 1";
    runAndCheck(query, Arrays.asList("+I[1, 100]", "-U[1, 100]", "+U[1, 90]", "+I[2, 200]"));
  }

  @Test
  void testGlobalRowtimeKeepLast() {
    List<Row> rows =
        Arrays.asList(
            Row.of(100L, "2025-06-24 10:00:00"),
            Row.of(120L, "2025-06-24 10:05:00"),
            Row.of(90L, "2025-06-24 10:03:00"));
    createSimpleBoundedValuesTable(
        "tblRowGlobal",
        "b bigint, tstr string, ts AS CAST(tstr AS TIMESTAMP(3)),"
            + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
        rows);
    String query =
        "select b from (select b, ROW_NUMBER() OVER (ORDER BY ts DESC) AS rn from tblRowGlobal)"
            + " where rn = 1";
    runAndCheck(query, Arrays.asList("+I[100]", "-U[100]", "+U[120]"));
  }

  @Test
  void testRowtimeKeepLast() {
    List<Row> rows =
        Arrays.asList(
            Row.of(1, 100L, "2025-06-24 10:01:00"),
            Row.of(1, 200L, "2025-06-24 10:03:00"),
            Row.of(2, 300L, "2025-06-24 10:01:00"),
            Row.of(1, 150L, "2025-06-24 10:02:00"),
            Row.of(1, 250L, "2025-06-24 10:03:00"));
    createSimpleBoundedValuesTable(
        "tblRowLast",
        "a int, b bigint, tstr string, ts AS CAST(tstr AS TIMESTAMP(3)),"
            + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
        rows);
    String query =
        "select a, b from (select a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts DESC) AS rn"
            + " from tblRowLast) where rn = 1";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[1, 100]", "-U[1, 100]", "+U[1, 200]", "+I[2, 300]", "-U[1, 200]", "+U[1, 250]"));
  }

  @Test
  void testRowtimeKeepLastFinalResult() {
    List<Row> rows =
        Arrays.asList(
            Row.of(1, 100L, "2025-06-24 10:01:00"),
            Row.of(1, 200L, "2025-06-24 10:03:00"),
            Row.of(2, 300L, "2025-06-24 10:01:00"),
            Row.of(1, 150L, "2025-06-24 10:02:00"),
            Row.of(1, 250L, "2025-06-24 10:03:00"));
    createSimpleBoundedValuesTable(
        "tblRowLastFinal",
        "a int, b bigint, tstr string, ts AS CAST(tstr AS TIMESTAMP(3)),"
            + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
        rows);
    String query =
        "select a, b from (select a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts DESC) AS rn"
            + " from tblRowLastFinal) where rn = 1";
    // Each key keeps its newest row; among equal rowtimes the later one wins.
    assertThat(finalResult(query)).isEqualTo(Arrays.asList("[1, 250]", "[2, 300]"));
  }

  @Test
  void testRowtimeKeepFirstFinalResult() {
    List<Row> rows =
        Arrays.asList(
            Row.of(1, 100L, "2025-06-24 10:05:00"),
            Row.of(1, 90L, "2025-06-24 10:03:00"),
            Row.of(1, 95L, "2025-06-24 10:04:00"),
            Row.of(2, 200L, "2025-06-24 10:01:00"),
            Row.of(2, 210L, "2025-06-24 10:01:00"));
    createSimpleBoundedValuesTable(
        "tblRowFirstFinal",
        "a int, b bigint, tstr string, ts AS CAST(tstr AS TIMESTAMP(3)),"
            + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
        rows);
    String query =
        "select a, b from (select a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts ASC) AS rn"
            + " from tblRowFirstFinal) where rn = 1";
    // Each key keeps its oldest row; among equal rowtimes the earlier one wins.
    assertThat(finalResult(query)).isEqualTo(Arrays.asList("[1, 90]", "[2, 200]"));
  }

  @Test
  void testStateTtlIsRejectedAtTranslation() {
    createSimpleBoundedValuesTable(
        "tblRowTtl",
        "a int, b bigint, tstr string, ts AS CAST(tstr AS TIMESTAMP(3)),"
            + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
        Arrays.asList(Row.of(1, 100L, "2025-06-24 10:05:00")));
    String query =
        "select a, b from (select a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts ASC) AS rn"
            + " from tblRowTtl) where rn = 1";
    // The native operator does not expire state, so a query with a state TTL must not reach it.
    tEnv().getConfig().set("table.exec.state.ttl", "1 h");
    try {
      assertThatThrownBy(() -> tEnv().executeSql(query))
          .hasStackTraceContaining("Gluten deduplicate does not support state TTL yet");
    } finally {
      tEnv().getConfig().set("table.exec.state.ttl", "0 ms");
    }
  }

  @Test
  void testCheckpointingIsRejectedAtTranslation() {
    // Checkpointing is switched on a separate environment, because it cannot be switched off
    // again and the other tests share theirs. The native operator cannot save its state yet.
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.enableCheckpointing(10_000);
    StreamTableEnvironment checkpointingEnv = StreamTableEnvironment.create(env);
    createSimpleBoundedValuesTable(
        checkpointingEnv,
        "tblCheckpoint",
        "a int, b bigint, tstr string, ts AS CAST(tstr AS TIMESTAMP(3)),"
            + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
        Arrays.asList(Row.of(1, 100L, "2025-06-24 10:05:00")));
    String query =
        "select a, b from (select a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts ASC) AS rn"
            + " from tblCheckpoint) where rn = 1";
    assertThatThrownBy(() -> checkpointingEnv.executeSql(query))
        .hasStackTraceContaining("Gluten deduplicate does not support checkpointing yet");
  }

  @Test
  void testMiniBatchCompactChangesIsRejectedAtTranslation() {
    createSimpleBoundedValuesTable(
        "tblCompactChanges",
        "a int, b bigint, tstr string, ts AS CAST(tstr AS TIMESTAMP(3)),"
            + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
        Arrays.asList(Row.of(1, 100L, "2025-06-24 10:05:00")));
    String query =
        "select a, b from (select a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts DESC) AS rn"
            + " from tblCompactChanges) where rn = 1";
    // Flink keeps only the latest change of a key with mini-batch and compact-changes both on; the
    // native operator does not implement it. allow-latency has no default in this environment.
    tEnv().getConfig().set("table.exec.mini-batch.enabled", "true");
    tEnv().getConfig().set("table.exec.mini-batch.allow-latency", "5 s");
    tEnv().getConfig().set("table.exec.deduplicate.mini-batch.compact-changes-enabled", "true");
    try {
      assertThatThrownBy(() -> tEnv().executeSql(query))
          .hasStackTraceContaining(
              "Gluten deduplicate does not support mini-batch with compact changes yet");
    } finally {
      tEnv().getConfig().set("table.exec.mini-batch.enabled", "false");
      tEnv().getConfig().getConfiguration().removeKey("table.exec.mini-batch.allow-latency");
      tEnv().getConfig().set("table.exec.deduplicate.mini-batch.compact-changes-enabled", "false");
    }
  }

  @Test
  void testRowtimeKeepLastWithMiniBatchEnabled() {
    List<Row> rows =
        Arrays.asList(
            Row.of(1, 100L, "2025-06-24 10:01:00"),
            Row.of(1, 200L, "2025-06-24 10:03:00"),
            Row.of(1, 150L, "2025-06-24 10:02:00"),
            Row.of(2, 300L, "2025-06-24 10:01:00"));
    createSimpleBoundedValuesTable(
        "tblMiniBatch",
        "a int, b bigint, tstr string, ts AS CAST(tstr AS TIMESTAMP(3)),"
            + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND",
        rows);
    String query =
        "select a, b from (select a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY ts DESC) AS rn"
            + " from tblMiniBatch) where rn = 1";
    // Without compact-changes Flink's mini-batch path also emits every accepted change: the key
    // keeps 100 and then 200, while the older row 150 changes nothing.
    tEnv().getConfig().set("table.exec.mini-batch.enabled", "true");
    tEnv().getConfig().set("table.exec.mini-batch.allow-latency", "5 s");
    try {
      runAndCheck(query, Arrays.asList("+I[1, 100]", "-U[1, 100]", "+U[1, 200]", "+I[2, 300]"));
    } finally {
      tEnv().getConfig().set("table.exec.mini-batch.enabled", "false");
      tEnv().getConfig().getConfiguration().removeKey("table.exec.mini-batch.allow-latency");
    }
  }
}
