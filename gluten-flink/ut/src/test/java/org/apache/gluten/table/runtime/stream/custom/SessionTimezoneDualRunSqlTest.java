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

import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.List;

/**
 * End-to-end checks that Flink {@code table.local-time-zone} reaches Velox {@code session_timezone}
 * (see Velox {@code SessionTimezoneCompatibilityTest} for the same goldens).
 */
class SessionTimezoneDualRunSqlTest extends GlutenStreamingTestBase {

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

  @Test
  void testUnixTimestampAsiaShanghai() {
    withLocalTimeZone("Asia/Shanghai");
    List<Row> rows =
        Arrays.asList(
            Row.of("2026-09-11 10:00:00"), Row.of("2025-10-09 08:53:20"), Row.of((Object) null));
    createSimpleBoundedValuesTable("tblUnixTsSh", "s string", rows);
    runAndCheck(
        "select unix_timestamp(s) as ts from tblUnixTsSh",
        Arrays.asList("+I[1789092000]", "+I[1759971200]", "+I[null]"));
  }

  @Test
  void testFromUnixtimeAndUnixTimestampUtc() {
    withLocalTimeZone("UTC");
    List<Row> secRows = Arrays.asList(Row.of(1760000000L), Row.of(0L));
    createSimpleBoundedValuesTable("tblFromUnix", "sec bigint", secRows);
    runAndCheck(
        "select from_unixtime(sec) as s from tblFromUnix",
        Arrays.asList("+I[2025-10-09 08:53:20]", "+I[1970-01-01 00:00:00]"));

    List<Row> strRows = Arrays.asList(Row.of("2025-10-09 08:53:20"));
    createSimpleBoundedValuesTable("tblUnixUtc", "s string", strRows);
    runAndCheck("select unix_timestamp(s) as ts from tblUnixUtc", Arrays.asList("+I[1760000000]"));
  }

  @Test
  void testFromUnixtimeAsiaShanghai() {
    withLocalTimeZone("Asia/Shanghai");
    List<Row> secRows = Arrays.asList(Row.of(1760000000L));
    createSimpleBoundedValuesTable("tblFromUnixSh", "sec bigint", secRows);
    runAndCheck(
        "select from_unixtime(sec) as s from tblFromUnixSh",
        Arrays.asList("+I[2025-10-09 16:53:20]"));
  }

  @Test
  void testCurrentDateFollowsSessionTimeZone() {
    withLocalTimeZone("Asia/Shanghai");
    List<Row> rows = Arrays.asList(Row.of(1));
    createSimpleBoundedValuesTable("tblCurDate", "x int", rows);
    long expectedSh = ZonedDateTime.now(ZoneId.of("Asia/Shanghai")).toLocalDate().toEpochDay();
    runAndCheck(
        "select CAST(CURRENT_DATE AS DATE) as d from tblCurDate",
        Arrays.asList("+I[" + expectedSh + "]"));

    withLocalTimeZone("America/Los_Angeles");
    long expectedLa =
        ZonedDateTime.now(ZoneId.of("America/Los_Angeles")).toLocalDate().toEpochDay();
    runAndCheck(
        "select CAST(CURRENT_DATE AS DATE) as d from tblCurDate",
        Arrays.asList("+I[" + expectedLa + "]"));
  }
}
