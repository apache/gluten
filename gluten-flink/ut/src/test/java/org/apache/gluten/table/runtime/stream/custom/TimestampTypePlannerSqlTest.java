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

import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SQL shapes for TIMESTAMP / TIMESTAMP_LTZ casts and row-time builtins: verifies the Flink planner
 * accepts the query and the physical plan offloads to Gluten (no print-sink execution).
 *
 * <p>Result-level dual-run with native Flink lives beside {@link SessionTimezoneDualRunSqlTest}
 * when the streaming print sink harness is available in CI.
 */
class TimestampTypePlannerSqlTest extends GlutenStreamingTestBase {

  private String previousLocalTimeZone;

  @Override
  @BeforeEach
  public void before() throws Exception {
    super.before();
    previousLocalTimeZone = tEnv().getConfig().get(TableConfigOptions.LOCAL_TIME_ZONE);
  }

  @AfterEach
  void restoreLocalTimeZone() {
    if (previousLocalTimeZone != null) {
      tEnv().getConfig().set(TableConfigOptions.LOCAL_TIME_ZONE, previousLocalTimeZone);
    }
  }

  private void withLocalTimeZone(String zoneId) {
    tEnv().getConfig().set(TableConfigOptions.LOCAL_TIME_ZONE, zoneId);
  }

  private void assertQueryOffloads(String query) {
    String plan = explainExecutionPlan(query);
    assertThat(plan).isNotEmpty();
    assertThat(plan).containsIgnoringCase("gluten");
  }

  @Test
  void castRowTimestampToLtzOffloadsUnderSessionTimeZone() {
    withLocalTimeZone("Asia/Shanghai");
    List<Row> rows = Arrays.asList(Row.of("2026-09-11 10:00:00"));
    createSimpleBoundedValuesTable("tblRowToLtz", "s string", rows);
    assertQueryOffloads(
        "select cast(cast(s as timestamp(3)) as timestamp_ltz(3)) as ltz from tblRowToLtz");
  }

  @Test
  void castLtzToRowTimestampOffloads() {
    withLocalTimeZone("UTC");
    List<Row> rows = Arrays.asList(Row.of("2025-10-09 08:53:20"));
    createSimpleBoundedValuesTable("tblLtzToRow", "s string", rows);
    assertQueryOffloads(
        "select cast(cast(cast(s as timestamp_ltz(3)) as timestamp(3)) as string) as ts "
            + "from tblLtzToRow");
  }

  @Test
  void localTimestampBuiltinOffloads() {
    withLocalTimeZone("UTC");
    List<Row> rows = Arrays.asList(Row.of(1));
    createSimpleBoundedValuesTable("tblLt", "x int", rows);
    assertQueryOffloads(
        "select cast(localtimestamp as timestamp(3)) as ts, localtimestamp as lt from tblLt");
  }

  @Test
  void currentTimestampBuiltinOffloads() {
    withLocalTimeZone("UTC");
    List<Row> rows = Arrays.asList(Row.of(1));
    createSimpleBoundedValuesTable("tblCurTs", "x int", rows);
    assertQueryOffloads("select current_timestamp as ts from tblCurTs");
  }
}
