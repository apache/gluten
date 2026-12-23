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
package org.apache.gluten.table.runtime.probe;

import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.config.TableConfigOptions;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Batch Flink SQL probe for TIMESTAMP / TIMESTAMP_LTZ goldens (Flink 1.19.x Table API). Run
 * manually:
 *
 * <pre>
 * export JAVA_HOME=/path/to/jdk17
 * cd gluten-flink &amp;&amp; mvn -q -pl ut -Dspotless.check.skip=true -Dtest=FlinkTimestampGoldenProbe test
 * </pre>
 *
 * <p>Stdout is {@code zone_id|case_id|sql|result} lines for paste into {@code
 * gluten_flink_timestamp_golden_matrix.rst}.
 */
public class FlinkTimestampGoldenProbe {

  private static final String LITERAL = "2025-10-09 08:53:20";
  private static final long LITERAL_SEC = 1760000000L;
  private static final String LITERAL_MS = "2025-10-09 08:53:20.123";

  public static void main(String[] args) throws Exception {
    new FlinkTimestampGoldenProbe().runAll();
  }

  /** Maven: {@code FLINK_GOLDEN_PROBE=1 mvn -pl ut -Dtest=FlinkTimestampGoldenProbe test}. */
  @org.junit.jupiter.api.Test
  @org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(
      named = "FLINK_GOLDEN_PROBE",
      matches = "1")
  @org.junit.jupiter.api.Tag("golden-probe")
  void runProbeAsTest() throws Exception {
    runAll();
  }

  void runAll() throws Exception {
    for (String zone : List.of("UTC", "Asia/Shanghai", "America/Los_Angeles")) {
      runZone(zone);
    }
  }

  private void runZone(String zoneId) throws Exception {
    EnvironmentSettings settings = EnvironmentSettings.newInstance().inBatchMode().build();
    TableEnvironment tEnv = TableEnvironment.create(settings);
    tEnv.getConfig().set(TableConfigOptions.LOCAL_TIME_ZONE, zoneId);

    Map<String, String> cases = new LinkedHashMap<>();
    cases.put("unix_timestamp_str", "SELECT UNIX_TIMESTAMP('" + LITERAL + "') AS v");
    cases.put(
        "from_unixtime_sec", "SELECT CAST(FROM_UNIXTIME(" + LITERAL_SEC + ") AS STRING) AS v");
    cases.put(
        "cast_str_to_timestamp3",
        "SELECT CAST(CAST('" + LITERAL + "' AS TIMESTAMP(3)) AS STRING) AS v");
    cases.put(
        "cast_str_to_timestamp_ltz3",
        "SELECT CAST(CAST('" + LITERAL + "' AS TIMESTAMP_LTZ(3)) AS STRING) AS v");
    cases.put(
        "cast_row_to_ltz3",
        "SELECT CAST(CAST(TIMESTAMP '" + LITERAL + "' AS TIMESTAMP_LTZ(3)) AS STRING) AS v");
    cases.put(
        "cast_ltz_to_row3",
        "SELECT CAST(CAST(CAST('"
            + LITERAL
            + "' AS TIMESTAMP_LTZ(3)) AS TIMESTAMP(3)) AS STRING) AS v");
    cases.put(
        "cast_row_to_ltz0",
        "SELECT CAST(CAST(TIMESTAMP '" + LITERAL + "' AS TIMESTAMP_LTZ(0)) AS STRING) AS v");
    cases.put(
        "cast_row_to_ltz3_from_ts6",
        "SELECT CAST(CAST(CAST(TIMESTAMP '"
            + LITERAL_MS
            + "' AS TIMESTAMP(6)) AS TIMESTAMP_LTZ(3)) AS STRING) AS v");
    for (int p : new int[] {0, 1, 2, 3}) {
      cases.put(
          "ts6_to_ts_p" + p,
          "SELECT CAST(CAST(TIMESTAMP '"
              + LITERAL_MS
              + "' AS TIMESTAMP("
              + p
              + ")) AS STRING) AS v");
      cases.put(
          "ts3_to_ltz_p" + p,
          "SELECT CAST(CAST(CAST(TIMESTAMP '"
              + LITERAL_MS
              + "' AS TIMESTAMP(3)) AS TIMESTAMP_LTZ("
              + p
              + ")) AS STRING) AS v");
      cases.put(
          "ltz3_to_ts_p" + p,
          "SELECT CAST(CAST(CAST(TIMESTAMP '"
              + LITERAL_MS
              + "' AS TIMESTAMP_LTZ(3)) AS TIMESTAMP("
              + p
              + ")) AS STRING) AS v");
    }
    cases.put("to_timestamp_str", "SELECT CAST(TO_TIMESTAMP('" + LITERAL + "') AS STRING) AS v");
    cases.put(
        "to_timestamp_ltz_sec_p3",
        "SELECT CAST(TO_TIMESTAMP_LTZ(" + LITERAL_SEC + ", 3) AS STRING) AS v");
    cases.put(
        "to_timestamp_ltz_sec_p0",
        "SELECT CAST(TO_TIMESTAMP_LTZ(" + LITERAL_SEC + ", 0) AS STRING) AS v");
    cases.put("current_timestamp_type", "SELECT CURRENT_TIMESTAMP IS NOT NULL AS v");
    cases.put("localtimestamp_type", "SELECT LOCALTIMESTAMP IS NOT NULL AS v");
    cases.put("now_type", "SELECT NOW() IS NOT NULL AS v");
    // Non-deterministic instants: only type smoke in batch.
    for (Map.Entry<String, String> entry : cases.entrySet()) {
      String caseId = entry.getKey();
      String sql = entry.getValue();
      String result = scalarToString(tEnv, sql);
      System.out.println(zoneId + "|" + caseId + "|" + sql.replace('\n', ' ') + "|" + result);
    }
  }

  private static String scalarToString(TableEnvironment tEnv, String sql) throws Exception {
    TableResult result = tEnv.executeSql(sql);
    List<String> rows = new ArrayList<>();
    try (CloseableIterator<Row> it = result.collect()) {
      while (it.hasNext()) {
        Row row = it.next();
        rows.add(row.getField(0) == null ? "NULL" : row.getField(0).toString());
      }
    }
    return rows.isEmpty() ? "<empty>" : String.join(";", rows);
  }
}
