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

import org.apache.flink.types.Row;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SQL-level tests for the TUMBLE window TVF (velox projection) and the TUMBLE window join (velox
 * operator). Each test compares the rows the gluten translation produces against the rows Flink
 * semantics requires.
 *
 * <p>Event-time assignment used throughout (TUMBLE 5 seconds, window end exclusive): ts=02 lands in
 * [00:00:00, 00:00:05), ts=05 and ts=08 both land in [00:00:05, 00:00:10). The test base runs in
 * bounded mode: the final MAX_WATERMARK fires every pending window, including those whose end the
 * last event does not reach.
 */
class WindowJoinTumbleTest extends GlutenStreamingTestBase {
  @BeforeEach
  void setUtcSessionTimeZone() {
    // Velox's tz database lacks some JVM default zone IDs (e.g. Asia/Beijing); pin
    // the session zone, as the E2E SQL does with table.local-time-zone='UTC'.
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("UTC"));
  }

  private void createTumbleTables() {
    createSimpleBoundedValuesTable(
        "tumbleSrc",
        "ts TIMESTAMP(3), k INT, v VARCHAR, " + "WATERMARK FOR ts AS ts - INTERVAL '1' SECOND",
        Arrays.asList(
            Row.of(LocalDateTime.parse("2024-01-01T00:00:02"), 1, "a"),
            Row.of(LocalDateTime.parse("2024-01-01T00:00:05"), 1, "b"),
            Row.of(LocalDateTime.parse("2024-01-01T00:00:08"), 2, "c")));
  }

  @Test
  void testTumbleTVFWindowBounds() {
    // TVF projection only (no aggregation): every row is tagged with its
    // window bounds. Row (1, a) at ts=2 falls in [00:00:00, 00:00:05); rows
    // (1, b) at ts=5 and (2, c) at ts=8 both fall in [00:00:05, 00:00:10).
    createTumbleTables();
    String query =
        "SELECT k, window_start, window_end "
            + "FROM TABLE("
            + "  TUMBLE(TABLE tumbleSrc, DESCRIPTOR(ts), INTERVAL '5' SECONDS)"
            + ") ";
    List<String> rows = runQuery(query);
    assertThat(rows).hasSize(3);
    assertThat(rows)
        .containsExactlyInAnyOrder(
            "+I[1, 2024-01-01T00:00:00.000, 2024-01-01T00:00:05.000]",
            "+I[1, 2024-01-01T00:00:05.000, 2024-01-01T00:00:10.000]",
            "+I[2, 2024-01-01T00:00:05.000, 2024-01-01T00:00:10.000]");
  }

  @Test
  void testTumbleTVFRawProjection() {
    // The TVF output carries the input columns unchanged plus the exact
    // window bounds; the row values and the bounds are asserted together.
    createTumbleTables();
    String query =
        "SELECT k, v, window_start, window_end "
            + "FROM TABLE("
            + "  TUMBLE(TABLE tumbleSrc, DESCRIPTOR(ts), INTERVAL '5' SECONDS)"
            + ")";
    List<String> rows = runQuery(query);
    assertThat(rows).hasSize(3);
    assertThat(rows)
        .containsExactlyInAnyOrder(
            "+I[1, a, 2024-01-01T00:00:00.000, 2024-01-01T00:00:05.000]",
            "+I[1, b, 2024-01-01T00:00:05.000, 2024-01-01T00:00:10.000]",
            "+I[2, c, 2024-01-01T00:00:05.000, 2024-01-01T00:00:10.000]");
  }

  @Test
  void testTumbleWindowJoin() {
    // Left and right read the same table: every row pairs with the rows of
    // the other side in the same (key, window). (1, a) at ts=2 is alone in
    // [00:00:00, 00:00:05); (1, b) and (2, c) are each alone in their (key,
    // window) in [00:00:05, 00:00:10). Flink returns three pairs. The
    // trailing (3, d) at ts=15 only advances the watermark past [00:00:05,
    // 00:00:10); its own window stays open until the end of input.
    createSimpleBoundedValuesTable(
        "tumbleJoinSrc",
        "ts TIMESTAMP(3), k INT, v VARCHAR, " + "WATERMARK FOR ts AS ts - INTERVAL '1' SECOND",
        Arrays.asList(
            Row.of(LocalDateTime.parse("2024-01-01T00:00:02"), 1, "a"),
            Row.of(LocalDateTime.parse("2024-01-01T00:00:05"), 1, "b"),
            Row.of(LocalDateTime.parse("2024-01-01T00:00:08"), 2, "c"),
            Row.of(LocalDateTime.parse("2024-01-01T00:00:15"), 3, "d")));
    tEnv()
        .executeSql(
            "CREATE VIEW leftSide AS "
                + "SELECT k AS lk, v AS lv, window_start, window_end "
                + "FROM TABLE(TUMBLE(TABLE tumbleJoinSrc, DESCRIPTOR(ts), INTERVAL '5' SECONDS))");
    tEnv()
        .executeSql(
            "CREATE VIEW rightSide AS "
                + "SELECT k AS rk, v AS rv, window_start, window_end "
                + "FROM TABLE(TUMBLE(TABLE tumbleJoinSrc, DESCRIPTOR(ts), INTERVAL '5' SECONDS))");
    String query =
        "SELECT lk, lv, rk, rv FROM leftSide AS L "
            + "JOIN rightSide AS R "
            + "ON L.lk = R.rk AND L.window_start = R.window_start AND L.window_end = R.window_end";
    List<String> rows = runQuery(query);
    assertThat(rows)
        .containsExactlyInAnyOrder("+I[1, a, 1, a]", "+I[1, b, 1, b]", "+I[2, c, 2, c]");
  }

  @Test
  void testTumbleWindowJoinDifferentWindows() {
    // Left and right read disjoint time ranges: the windows never overlap
    // for the same key, so nothing pairs.
    createSimpleBoundedValuesTable(
        "leftSrc",
        "ts TIMESTAMP(3), k INT, v VARCHAR, " + "WATERMARK FOR ts AS ts - INTERVAL '1' SECOND",
        Arrays.asList(Row.of(LocalDateTime.parse("2024-01-01T00:00:02"), 1, "a")));
    createSimpleBoundedValuesTable(
        "rightSrc",
        "ts TIMESTAMP(3), k INT, v VARCHAR, " + "WATERMARK FOR ts AS ts - INTERVAL '1' SECOND",
        Arrays.asList(Row.of(LocalDateTime.parse("2024-01-01T00:01:02"), 1, "x")));
    String query =
        "SELECT L.k, L.v, R.k, R.v FROM "
            + "(SELECT k, v, window_start, window_end FROM "
            + "  TABLE(TUMBLE(TABLE leftSrc, DESCRIPTOR(ts), INTERVAL '5' SECONDS))) AS L "
            + "JOIN "
            + "(SELECT k, v, window_start, window_end FROM "
            + "  TABLE(TUMBLE(TABLE rightSrc, DESCRIPTOR(ts), INTERVAL '5' SECONDS))) AS R "
            + "ON L.k = R.k AND L.window_start = R.window_start AND L.window_end = R.window_end";
    List<String> rows = runQuery(query);
    assertThat(rows).isEmpty();
  }
}
