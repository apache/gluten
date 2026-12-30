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
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ScalarFunctionsTest extends GlutenStreamingTestBase {

  @Override
  @BeforeEach
  public void before() throws Exception {
    super.before();
  }

  @Test
  void testAdd() {
    List<Row> rows = Arrays.asList(Row.of(1, 1L), Row.of(2, 2L), Row.of(3, 3L));
    createSimpleBoundedValuesTable("tblAdd", "a int, b bigint", rows);

    String query1 = "select a + b as x from tblAdd where a > 0";
    runAndCheck(query1, Arrays.asList("+I[2]", "+I[4]", "+I[6]"));

    String query2 = "select a + 1 as x from tblAdd where a > 0";
    runAndCheck(query2, Arrays.asList("+I[2]", "+I[3]", "+I[4]"));
  }

  @Test
  void testSubtract() {
    List<Row> rows = Arrays.asList(Row.of(1, 1L), Row.of(2, 2L), Row.of(3, 3L));
    createSimpleBoundedValuesTable("tblSub", "a int, b bigint", rows);
    String query1 = "select a - b as x from tblSub where a > 0";
    runAndCheck(query1, Arrays.asList("+I[0]", "+I[0]", "+I[0]"));

    String query2 = "select a - 1 as x from tblSub where a > 0";
    runAndCheck(query2, Arrays.asList("+I[0]", "+I[1]", "+I[2]"));
  }

  @Test
  void testMod() {
    List<Row> rows = Arrays.asList(Row.of(1, 100), Row.of(2, 3), Row.of(3, 5));
    createSimpleBoundedValuesTable("tblMod", "a int, d int", rows);
    String query1 = "select d % a as x from tblMod where a > 0";
    runAndCheck(query1, Arrays.asList("+I[0]", "+I[1]", "+I[2]"));

    String query2 = "select d % 3 as x from tblMod where a > 0";
    runAndCheck(query2, Arrays.asList("+I[1]", "+I[0]", "+I[2]"));
  }

  @Test
  void testLargerThen() {
    List<Row> rows =
        Arrays.asList(Row.of(1, 1L, "2", "1"), Row.of(2, 2L, "2", "2"), Row.of(3, 3L, "2", "1"));
    createSimpleBoundedValuesTable("tblLarger", "a int, b bigint, c string, d string", rows);
    String query1 = "select a > 1 as x from tblLarger where a > 0";
    runAndCheck(query1, Arrays.asList("+I[false]", "+I[true]", "+I[true]"));

    String query2 = "select b > 1 as x from tblLarger where a > 0";
    runAndCheck(query2, Arrays.asList("+I[false]", "+I[true]", "+I[true]"));

    String query3 = "select a > c as x from tblLarger where a > 0";
    runAndCheck(query3, Arrays.asList("+I[false]", "+I[false]", "+I[true]"));

    String query4 = "select c > d as x from tblLarger where a > 0";
    runAndCheck(query4, Arrays.asList("+I[true]", "+I[false]", "+I[true]"));
  }

  @Test
  void testLessThen() {
    List<Row> rows =
        Arrays.asList(Row.of(1, 1L, "2", "1"), Row.of(2, 2L, "2", "2"), Row.of(3, 3L, "2", "1"));
    createSimpleBoundedValuesTable("tblLess", "a int, b bigint, c string, d string", rows);

    String query1 = "select a < 2 as x from tblLess where a > 0";
    runAndCheck(query1, Arrays.asList("+I[true]", "+I[false]", "+I[false]"));

    String query2 = "select b < 2 as x from tblLess where a > 0";
    runAndCheck(query2, Arrays.asList("+I[true]", "+I[false]", "+I[false]"));

    String query3 = "select a < c as x from tblLess where a > 0";
    runAndCheck(query3, Arrays.asList("+I[true]", "+I[false]", "+I[false]"));

    String query4 = "select c < d as x from tblLess where a > 0";
    runAndCheck(query4, Arrays.asList("+I[false]", "+I[false]", "+I[false]"));

    String query5 = "select c > '123' from tblLess where a > 0";
    runAndCheck(query5, Arrays.asList("+I[true]", "+I[true]", "+I[true]"));
  }

  @Test
  void testEqual() {
    List<Row> rows =
        Arrays.asList(Row.of(1, 1L, "2", "1"), Row.of(2, 2L, "2", "2"), Row.of(3, 3L, "2", "1"));
    createSimpleBoundedValuesTable("tblEqual", "a int, b bigint, c string, d string", rows);

    String query1 = "select a = 1 as x from tblEqual where a > 0";
    runAndCheck(query1, Arrays.asList("+I[true]", "+I[false]", "+I[false]"));

    String query2 = "select b = 1 as x from tblEqual where a > 0";
    runAndCheck(query2, Arrays.asList("+I[true]", "+I[false]", "+I[false]"));

    String query3 = "select a, c, a = c as x from tblEqual where a > 0";
    runAndCheck(query3, Arrays.asList("+I[1, 2, false]", "+I[2, 2, true]", "+I[3, 2, false]"));

    String query4 = "select c = d as x from tblEqual where a > 0";
    runAndCheck(query4, Arrays.asList("+I[false]", "+I[true]", "+I[false]"));
  }

  @Test
  void testSplitIndex() {
    List<Row> rows =
        Arrays.asList(
            Row.of(1, 1L, "http://testflink/a/b/c"),
            Row.of(2, 2L, "http://testflink/a1/b1/c1"),
            Row.of(3, 3L, "http://testflink/a2/b2/c2"));
    createSimpleBoundedValuesTable("tblSplitIndex", "a int, b bigint, c string", rows);
    String query1 = "select split_index(c, '/', 2) from tblSplitIndex";
    runAndCheck(query1, Arrays.asList("+I[testflink]", "+I[testflink]", "+I[testflink]"));
    String query2 = "select split_index(c, '//', 1) from tblSplitIndex";
    runAndCheck(
        query2,
        Arrays.asList("+I[testflink/a/b/c]", "+I[testflink/a1/b1/c1]", "+I[testflink/a2/b2/c2]"));
    // Add some corner case tests from `ScalarFunctionsTest`#testSplitIndex in flink.
    rows = Arrays.asList(Row.of(1, 1L, "AQIDBA=="));
    createSimpleBoundedValuesTable("tblSplitIndexFlink", "a int, b bigint, c string", rows);
    String queryForInvalidIndex =
        "select split_index(c, 'I', 7), split_index(c, 'I', -1) from tblSplitIndexFlink";
    String queryForNumbericDelimiter =
        "select split_index(c, 73, 0), split_index(c, 12, 0) from tblSplitIndexFlink";
    runAndCheck(queryForInvalidIndex, Arrays.asList("+I[null, null]"));
    runAndCheck(queryForNumbericDelimiter, Arrays.asList("+I[AQ, AQIDBA==]"));
    rows = Arrays.asList(Row.of(2, 2L, null));
    createSimpleBoundedValuesTable("tblSplitIndexNullInput", "a int, b bigint, c string", rows);
    String queryForNullInput = "select split_index(c, 'I', 0) from tblSplitIndexNullInput";
    runAndCheck(queryForNullInput, Arrays.asList("+I[null]"));
    // TODO: The cases when index or delimeter parameters is null can not be supported currently.
    // String queryForIndexNull = "select split_index(c, 'I', cast(null as INT)) from
    // tblSplitIndexFlink";
    // runAndCheck(queryForIndexNull, Arrays.asList("+I[null]"));
    // String queryForDelimiterNull = "select split_index(c, cast(null as VARCHAR), 0) from
    // tblSplitIndexFlink";
    // runAndCheck(queryForDelimiterNull, Arrays.asList("+I[null]"));
  }

  @Disabled
  @Test
  void testReinterpret() {
    List<Row> rows =
        Arrays.asList(
            Row.of(1, 1L, "2025-06-24 10:00:01", "1991-01-01 00:00:01"),
            Row.of(2, 2L, "2025-06-24 10:00:02", "1991-01-01 00:00:01"),
            Row.of(3, 3L, "2025-06-24 10:00:03", "1991-01-01 00:00:01"));
    createSimpleBoundedValuesTable(
        "tblReinterpret",
        "a int, b bigint, c string, d string, "
            + "e as case when a = 1 then cast(c as Timestamp(3)) else cast(d as Timestamp(3)) end, "
            + "WATERMARK FOR e AS e - INTERVAL '1' SECOND",
        rows);
    String query1 = "select e from tblReinterpret where a = 1";
    runAndCheck(query1, Arrays.asList("+I[2025-06-24T10:00:01]"));
    String query2 = "select e from tblReinterpret where a = 2";
    runAndCheck(query2, Arrays.asList("+I[1991-01-01T00:00:01]"));
  }

  @Test
  void testDecimal() {
    List<Row> rows =
        Arrays.asList(
            Row.of(1, new BigDecimal("1.0"), new BigDecimal("1.0"), 2L, 1.0),
            Row.of(2, new BigDecimal("2.0"), new BigDecimal("2.0"), 3L, 3.0),
            Row.of(3, new BigDecimal("3.0"), new BigDecimal("3.0"), 4L, 4.0));
    createSimpleBoundedValuesTable(
        "tblDecimal", "a int, b decimal(11, 2), c decimal(10, 3), d bigint, e double", rows);
    String query = "select b + c as x from tblDecimal where a > 0";
    runAndCheck(query, Arrays.asList("+I[2.000]", "+I[4.000]", "+I[6.000]"));

    query = "select b + a as x from tblDecimal where a > 0";
    runAndCheck(query, Arrays.asList("+I[2.00]", "+I[4.00]", "+I[6.00]"));

    query = "select b + d as x from tblDecimal where a > 0";
    runAndCheck(query, Arrays.asList("+I[3.00]", "+I[5.00]", "+I[7.00]"));

    query = "select b - c as x from tblDecimal where a > 0";
    runAndCheck(query, Arrays.asList("+I[0.000]", "+I[0.000]", "+I[0.000]"));

    query = "select b - a as x from tblDecimal where a > 0";
    runAndCheck(query, Arrays.asList("+I[0.00]", "+I[0.00]", "+I[0.00]"));

    query = "select b * c as x from tblDecimal where a > 0";
    runAndCheck(query, Arrays.asList("+I[1.00000]", "+I[4.00000]", "+I[9.00000]"));

    query = "select b * d as x from tblDecimal where a > 0";
    runAndCheck(query, Arrays.asList("+I[2.00]", "+I[6.00]", "+I[12.00]"));

    query = "select b / c as x from tblDecimal where a > 0";
    runAndCheck(
        query, Arrays.asList("+I[1.0000000000000]", "+I[1.0000000000000]", "+I[1.0000000000000]"));

    query = "select b / a as x from tblDecimal where a > 0";
    runAndCheck(
        query, Arrays.asList("+I[1.0000000000000]", "+I[1.0000000000000]", "+I[1.0000000000000]"));

    query = "select b + e as x from tblDecimal where a > 0";
    runAndCheck(query, Arrays.asList("+I[2.0]", "+I[5.0]", "+I[7.0]"));

    query = "select a from tblDecimal where b > 2";
    runAndCheck(query, Arrays.asList("+I[3]"));

    query = "select a from tblDecimal where b > 2.0";
    runAndCheck(query, Arrays.asList("+I[3]"));

    query = "select a from tblDecimal where b > cast(2.0 as decimal(5,1))";
    runAndCheck(query, Arrays.asList("+I[3]"));

    query = "select a from tblDecimal where b < 2";
    runAndCheck(query, Arrays.asList("+I[1]"));

    query = "select a from tblDecimal where b < 2.0";
    runAndCheck(query, Arrays.asList("+I[1]"));

    query = "select a from tblDecimal where b < cast(2.0 as decimal(5,1))";
    runAndCheck(query, Arrays.asList("+I[1]"));
  }

  @Test
  void testDateFormat() {
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    List<Row> rows =
        Arrays.asList(
            Row.of(1, LocalDateTime.parse("2024-12-31 12:12:12", formatter)),
            Row.of(2, LocalDateTime.parse("2025-02-28 12:12:12", formatter)));
    createSimpleBoundedValuesTable("timestampTable", "a int, b Timestamp(3)", rows);
    String query =
        "select a, DATE_FORMAT(b, 'yyyy-MM-dd'), DATE_FORMAT(b, 'yyyy-MM-dd HH:mm:ss') from timestampTable";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[1, 2024-12-31, 2024-12-31 12:12:12]", "+I[2, 2025-02-28, 2025-02-28 12:12:12]"));
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
    runAndCheck(
        query,
        Arrays.asList(
            "+I[1, 2024-12-31, 2024-12-31 12:12:12]", "+I[2, 2025-02-28, 2025-02-28 12:12:12]"));

    rows =
        Arrays.asList(
            Row.of(
                1, LocalDateTime.parse("2024-12-31 12:12:12", formatter).toInstant(ZoneOffset.UTC)),
            Row.of(
                2,
                LocalDateTime.parse("2025-02-28 12:12:12", formatter).toInstant(ZoneOffset.UTC)));
    createSimpleBoundedValuesTable("timestampLtzTable", "a int, b Timestamp_LTZ(3)", rows);
    query =
        "select a, DATE_FORMAT(b, 'yyyy-MM-dd'), DATE_FORMAT(b, 'yyyy-MM-dd HH:mm:ss') from timestampLtzTable";
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("America/Los_Angeles"));
    runAndCheck(
        query,
        Arrays.asList(
            "+I[1, 2024-12-31, 2024-12-31 04:12:12]", "+I[2, 2025-02-28, 2025-02-28 04:12:12]"));

    tEnv().getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
    runAndCheck(
        query,
        Arrays.asList(
            "+I[1, 2024-12-31, 2024-12-31 20:12:12]", "+I[2, 2025-02-28, 2025-02-28 20:12:12]"));

    rows =
        Arrays.asList(
            Row.of(
                1,
                LocalDateTime.parse("2024-12-31 12:12:12", formatter),
                LocalDateTime.parse("2024-12-31 12:12:12", formatter).toInstant(ZoneOffset.UTC)),
            Row.of(
                2,
                LocalDateTime.parse("2025-02-28 12:12:12", formatter),
                LocalDateTime.parse("2024-02-28 12:12:12", formatter).toInstant(ZoneOffset.UTC)));
    createSimpleBoundedValuesTable(
        "timestampTable0", "a int, b Timestamp(3), c Timestamp_LTZ(3)", rows);
    query =
        "select a, DATE_FORMAT(b, 'yyyy-MM-dd HH:mm:ss'), DATE_FORMAT(c, 'yyyy-MM-dd HH:mm:ss') from timestampTable0";
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
    runAndCheck(
        query,
        Arrays.asList(
            "+I[1, 2024-12-31 12:12:12, 2024-12-31 20:12:12]",
            "+I[2, 2025-02-28 12:12:12, 2024-02-28 20:12:12]"));
  }

  @Test
  void testNotEqual() {
    List<Row> rows =
        Arrays.asList(
            Row.of(new BigDecimal("1.2"), 1L, "2", "1"),
            Row.of(new BigDecimal("2.2"), 2L, "2", "2"),
            Row.of(new BigDecimal("3.2"), 3L, "2", "1"));
    createSimpleBoundedValuesTable("tblLess", "a decimal(4,2), b bigint, c string, d string", rows);
    String query = "select a <> 2.20 as x from tblLess where a > 0";
    runAndCheck(query, Arrays.asList("+I[true]", "+I[false]", "+I[true]"));
  }

  @Test
  void testIn() {
    List<Row> rows =
        Arrays.asList(
            Row.of(1, 1L, "2025-06-24 10:00:01", "1991-01-01 00:00:01"),
            Row.of(2, 2L, "2025-06-24 10:00:02", "1991-01-01 00:00:02"),
            Row.of(3, 3L, "2025-06-24 10:00:03", "1991-01-01 00:00:03"));
    createSimpleBoundedValuesTable("tblIn", "a int, b bigint, c string, d string", rows);
    String query = "select d from tblIn where a in(1,2)";
    runAndCheck(query, Arrays.asList("+I[1991-01-01 00:00:01]", "+I[1991-01-01 00:00:02]"));
    query = "select b from tblIn where c in('2025-06-24 10:00:02', '2025-06-24 10:00:03')";
    runAndCheck(query, Arrays.asList("+I[2]", "+I[3]"));
  }

  @Test
  void testIsNotNull() {
    List<Row> rows = Arrays.asList(Row.of(1, 1L, "abc"), Row.of(2, 2L, null));
    createSimpleBoundedValuesTable("tblIsNotNull", "a int, b bigint, c string", rows);
    String query = "select a from tblIsNotNull where c is not null";
    runAndCheck(query, Arrays.asList("+I[1]"));
  }

  @Test
  void testIsNull() {
    List<Row> rows = Arrays.asList(Row.of(1, "100"), Row.of(2, null), Row.of(3, "5"));
    createSimpleBoundedValuesTable("tblIsNull", "a int, b string NULL", rows);
    String query = "select a from tblIsNull where b is null";
    runAndCheck(query, Arrays.asList("+I[2]"));
  }

  @Test
  void testSubstring() {
    List<Row> rows =
        Arrays.asList(Row.of("hello world"), Row.of("abcdefghij"), Row.of((Object) null));
    createSimpleBoundedValuesTable("tblSubstr", "s varchar NULL", rows);
    // 3-arg and 2-arg forms; start beyond the string length yields an empty
    // string; a zero length is legal on both sides and anchors the rejection
    // threshold at length < 0; NULL input propagates.
    String query =
        "select SUBSTRING(s, 1, 5), SUBSTRING(s, 7), SUBSTRING(s, 20), SUBSTRING(s, 1, 0)"
            + " from tblSubstr";
    runAndCheck(
        query,
        Arrays.asList("+I[hello, world, , ]", "+I[abcde, ghij, , ]", "+I[null, null, null, null]"));
  }

  @Test
  void testSubstringDynamicStart() {
    // A non-literal start cannot be checked at plan time; with runtime values
    // >= 1 the velox results match Flink.
    List<Row> rows = Arrays.asList(Row.of("hello world", 7), Row.of("abcdefghij", 2));
    createSimpleBoundedValuesTable("tblSubstrDyn", "s varchar, p int", rows);
    String query = "select SUBSTRING(s, p), SUBSTRING(s, p, 3) from tblSubstrDyn";
    runAndCheck(query, Arrays.asList("+I[world, wor]", "+I[bcdefghij, bcd]"));
  }

  @Test
  void testSubstringNonPositiveStart() {
    // Flink treats a start of 0 like 1 and counts a negative start from the
    // string end (BinaryStringDataUtil#substringSQL) — the same rules velox
    // substring implements — so these forms convert as-is and match the
    // vanilla Flink results (verified on a local cluster). A start more
    // negative than the string length diverges but depends on row data; see
    // SubstringRexCallConverter.
    List<Row> rows = Arrays.asList(Row.of("hello world"), Row.of("abcdefghij"));
    createSimpleBoundedValuesTable("tblSubstrStart", "s varchar", rows);
    String query =
        "select SUBSTRING(s, 0, 2), SUBSTRING(s, -3, 5), SUBSTRING(s, -3) from tblSubstrStart";
    runAndCheck(query, Arrays.asList("+I[he, rld, rld]", "+I[ab, hij, hij]"));
  }

  @Test
  void testSubstringNegativeLengthRejected() {
    // Flink returns NULL for a negative length while velox returns an empty
    // string; a literal negative length fails fast instead of silently
    // returning the velox result. Stopgap until a Flink-semantics substring
    // in the velox flinksql function set returns NULL.
    List<Row> rows = Arrays.asList(Row.of("hello world"));
    createSimpleBoundedValuesTable("tblSubstrLen", "s varchar", rows);
    tEnv().executeSql("CREATE TABLE printT (s VARCHAR) WITH ('connector' = 'print')");
    assertThatThrownBy(
            () ->
                tEnv()
                    .executeSql("insert into printT select SUBSTRING(s, 1, -3) from tblSubstrLen"))
        .hasStackTraceContaining("SUBSTRING with literal length -3 is not supported");
    tEnv().executeSql("drop table if exists printT");
  }

  @Test
  void testCoalesce() {
    List<Row> rows = Arrays.asList(Row.of("a", "b"), Row.of(null, "b"), Row.of("a", null));
    createSimpleBoundedValuesTable("tblCoalesce", "s1 varchar, s2 varchar", rows);
    String query = "select COALESCE(s1, s2) from tblCoalesce";
    runAndCheck(query, Arrays.asList("+I[a]", "+I[b]", "+I[a]"));

    // Mixed numeric types (common type BIGINT) and an all-NULL row.
    List<Row> numRows = Arrays.asList(Row.of(1, 10L), Row.of(null, 20L), Row.of(null, null));
    createSimpleBoundedValuesTable("tblCoalesceNum", "a int, b bigint", numRows);
    String numQuery = "select COALESCE(a, b) from tblCoalesceNum";
    runAndCheck(numQuery, Arrays.asList("+I[1]", "+I[20]", "+I[null]"));
  }

  @Test
  void testTimestampLiteral() {
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    List<Row> rows =
        Arrays.asList(
            Row.of(1, LocalDateTime.parse("2024-01-15 03:04:05", formatter)), Row.of(2, null));
    createSimpleBoundedValuesTable("tblTsLiteral", "a int, b Timestamp(3) NULL", rows);
    String query =
        "select DATE_FORMAT(COALESCE(b, TIMESTAMP '2024-03-15 10:15:30'), 'yyyy-MM-dd HH:mm:ss') "
            + "from tblTsLiteral";
    runAndCheck(query, Arrays.asList("+I[2024-01-15 03:04:05]", "+I[2024-03-15 10:15:30]"));

    // Project the literal alone: anchors the converted epoch value directly,
    // without the COALESCE + DATE_FORMAT round trip (formatting sensitive).
    String literalQuery = "select TIMESTAMP '2024-03-15 10:15:30' from tblTsLiteral";
    runAndCheck(literalQuery, Arrays.asList("+I[2024-03-15T10:15:30]", "+I[2024-03-15T10:15:30]"));
  }

  @Test
  void testCastLtzAsDate() {
    // The harness renders DATE as days since epoch (2024-03-15 = 19797).
    // Flink takes the session-zone date of a TIMESTAMP_LTZ instant
    // (DateTimeUtils.timestampWithLocalZoneToDate). The planner erases the LTZ
    // type to TIMESTAMP carrying the UTC instant, so the cast is routed to the
    // flinksql date_from_instant entry — with the adjust flag off, velox's own
    // CAST(... AS DATE) would take the UTC date instead.
    // 2024-03-15T06:15:30Z: 03-15 in Asia/Shanghai, still 03-14 in America/Los_Angeles.
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    List<Row> rows =
        Arrays.asList(
            Row.of(
                1,
                LocalDateTime.parse("2024-03-15 06:15:30", formatter).toInstant(ZoneOffset.UTC)));
    createSimpleBoundedValuesTable("tblLtzToDate", "a int, c Timestamp_LTZ(3)", rows);
    String query = "select CAST(c AS DATE) from tblLtzToDate";

    tEnv().getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
    runAndCheck(query, Arrays.asList("+I[19797]")); // 2024-03-15
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("America/Los_Angeles"));
    runAndCheck(query, Arrays.asList("+I[19796]")); // 2024-03-14

    // A no-timezone TIMESTAMP keeps the wall-clock date regardless of the session zone.
    rows =
        Arrays.asList(
            Row.of(1, LocalDateTime.parse("2024-03-15 06:15:30", formatter)), Row.of(2, null));
    createSimpleBoundedValuesTable("tblTsToDate", "a int, b Timestamp(3) NULL", rows);
    String noTzQuery = "select CAST(b AS DATE) from tblTsToDate";
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
    runAndCheck(noTzQuery, Arrays.asList("+I[19797]", "+I[null]")); // 2024-03-15 in both zones
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("America/Los_Angeles"));
    runAndCheck(noTzQuery, Arrays.asList("+I[19797]", "+I[null]"));
  }

  @Test
  void testCastLtzAndString() {
    // CAST(TIMESTAMP_LTZ AS VARCHAR) renders the instant in the session timezone and
    // CAST(VARCHAR AS TIMESTAMP_LTZ) parses the session wall clock into the instant
    // (Flink 1.19 reference values). The planner routes both by Flink source/target
    // type: with adjust_timestamp_to_session_timezone off, velox's generic CAST would
    // use UTC for both. Column operands, non-UTC sessions.
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    // The instant 1970-01-01T00:00:00Z, as a Timestamp_LTZ column.
    List<Row> rows =
        Arrays.asList(
            Row.of(
                1, LocalDateTime.parse("1970-01-01 00:00:00", formatter).toInstant(ZoneOffset.UTC)),
            Row.of(2, null));
    createSimpleBoundedValuesTable("tblLtzToStr", "a int, c Timestamp_LTZ(3) NULL", rows);
    String ltzToString = "select CAST(c AS VARCHAR) from tblLtzToStr";

    tEnv().getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
    runAndCheck(ltzToString, Arrays.asList("+I[1970-01-01 08:00:00.000]", "+I[null]"));
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("America/Los_Angeles"));
    runAndCheck(ltzToString, Arrays.asList("+I[1969-12-31 16:00:00.000]", "+I[null]"));

    // The session wall clock "1970-01-01 08:00:00" parsed into a Timestamp_LTZ column,
    // read back as the instant: 1970-01-01T00:00:00Z renders as 08:00:00 again in Shanghai.
    // The second row is a wall clock that exists in Shanghai but sits in the Los Angeles
    // DST gap (02:00-03:00 skipped on 2024-03-10): under Los Angeles it must land after
    // the transition like Flink's atZone() — 03:30 PDT — rather than fail.
    rows =
        Arrays.asList(
            Row.of(1, "1970-01-01 08:00:00"), Row.of(2, "2024-03-10 02:30:00"), Row.of(3, null));
    createSimpleBoundedValuesTable("tblStrToLtz", "a int, s VARCHAR NULL", rows);
    String strToLtz = "select CAST(CAST(s AS TIMESTAMP_LTZ(3)) AS VARCHAR) from tblStrToLtz";

    tEnv().getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
    runAndCheck(
        strToLtz,
        Arrays.asList("+I[1970-01-01 08:00:00.000]", "+I[2024-03-10 02:30:00.000]", "+I[null]"));
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("America/Los_Angeles"));
    // The same wall clocks denote other instants under this zone and render back in it;
    // the gap row resolves forward to 03:30 PDT.
    runAndCheck(
        strToLtz,
        Arrays.asList("+I[1970-01-01 08:00:00.000]", "+I[2024-03-10 03:30:00.000]", "+I[null]"));

    // Flink's CAST grammar rejects a zone/offset suffix on this route (to_timestamp is the
    // variant that accepts one): both "…Z" and "…+08:00" fail the row.
    createSimpleBoundedValuesTable(
        "tblStrToLtzZ", "a int, s VARCHAR", Arrays.asList(Row.of(1, "1970-01-01 00:00:00Z")));
    assertThatThrownBy(
            () ->
                tEnv()
                    .executeSql("select CAST(s AS TIMESTAMP_LTZ(3)) from tblStrToLtzZ")
                    .collect()
                    .next())
        .hasStackTraceContaining("Cannot parse");
    createSimpleBoundedValuesTable("tblStrToLtzOff", "a int", Arrays.asList(Row.of(1)));
    createSimpleBoundedValuesTable(
        "tblStrToLtzOff2",
        "a int, s VARCHAR",
        Arrays.asList(Row.of(1, "1970-01-01 08:00:00+08:00")));
    assertThatThrownBy(
            () ->
                tEnv()
                    .executeSql("select CAST(s AS TIMESTAMP_LTZ(3)) from tblStrToLtzOff2")
                    .collect()
                    .next())
        .hasStackTraceContaining("Cannot parse");

    // Explicit casts to both precisions: the columns carry instants conforming
    // to their declared precisions, and the strings follow Flink's CAST
    // (DateTimeUtils.formatTimestamp): the fraction keeps trailing zeros up to
    // the declared precision and drops them beyond it — LTZ(0) prints no
    // fraction, a plain TIMESTAMP_LTZ is precision 6.
    createSimpleBoundedValuesTable(
        "tblLtzPrecision",
        "a int, c6 Timestamp_LTZ NULL, c0 Timestamp_LTZ(0) NULL",
        Arrays.asList(
            Row.of(
                1,
                LocalDateTime.parse("1970-01-01 00:00:00", formatter)
                    .toInstant(ZoneOffset.UTC)
                    .plusNanos(123_456_000L),
                LocalDateTime.parse("1970-01-01 00:00:01", formatter).toInstant(ZoneOffset.UTC))));
    // CAST(VARCHAR AS LTZ(0)) truncates to seconds, seen by widening the result back to LTZ(6).
    createSimpleBoundedValuesTable(
        "tblStrToLtzPrecision",
        "a int, s VARCHAR NULL",
        Arrays.asList(Row.of(1, "1970-01-01 08:00:00.789")));
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
    runAndCheck(
        "select CAST(c6 AS VARCHAR) from tblLtzPrecision",
        Arrays.asList("+I[1970-01-01 08:00:00.123456]"));
    runAndCheck(
        "select CAST(c0 AS VARCHAR) from tblLtzPrecision",
        Arrays.asList("+I[1970-01-01 08:00:01]"));
    // LTZ(6) -> LTZ(0) carries a fractional value into the precision-0 cast:
    // truncate_timestamp must floor the .123456 to the second, so the string
    // prints at precision 0 with no fraction (a value that kept its fraction
    // would print .123 under the formatter's significant-digit rule).
    runAndCheck(
        "select CAST(CAST(c6 AS TIMESTAMP_LTZ(0)) AS VARCHAR) from tblLtzPrecision",
        Arrays.asList("+I[1970-01-01 08:00:00]"));
    runAndCheck(
        "select CAST(CAST(CAST(s AS TIMESTAMP_LTZ(0)) AS TIMESTAMP_LTZ(6)) AS VARCHAR) from tblStrToLtzPrecision",
        Arrays.asList("+I[1970-01-01 08:00:00.000000]"));

    // A wall clock that occurs twice at the end of DST takes the earlier offset like Flink's
    // atZone(): 2024-11-03 01:30 in Los Angeles is 08:30Z (PDT), not 09:30Z (PST). Adding seven
    // hours crosses the end of DST, which makes the chosen offset visible in the wall clock again:
    // 08:30Z renders as 07:30 PST, 09:30Z would render as 08:30.
    createSimpleBoundedValuesTable(
        "tblStrToLtzOverlap",
        "a int, s VARCHAR NULL",
        Arrays.asList(Row.of(1, "2024-11-03 01:30:00")));
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("America/Los_Angeles"));
    runAndCheck(
        "select CAST(CAST(s AS TIMESTAMP_LTZ(3)) + INTERVAL '7' HOUR AS VARCHAR) from tblStrToLtzOverlap",
        Arrays.asList("+I[2024-11-03 07:30:00.000]"));

    // A fixed-offset session zone with minutes is applied with its minutes: the instant
    // 1970-01-01T00:00:00Z is 1969-12-31 15:30:00 at GMT-08:30 (00:00 less 8h30m).
    createSimpleBoundedValuesTable(
        "tblLtzGmtMinutes",
        "a int, c Timestamp_LTZ(3) NULL",
        Arrays.asList(
            Row.of(
                1,
                LocalDateTime.parse("1970-01-01 00:00:00", formatter).toInstant(ZoneOffset.UTC))));
    tEnv().getConfig().setLocalTimeZone(ZoneId.of("GMT-08:30"));
    runAndCheck(
        "select CAST(c AS VARCHAR) from tblLtzGmtMinutes",
        Arrays.asList("+I[1969-12-31 15:30:00.000]"));
  }

  @Test
  void testCastLtzToFromTimestamp() {
    // CAST(TIMESTAMP_LTZ AS TIMESTAMP) is the instant's session-timezone wall clock and
    // CAST(TIMESTAMP AS TIMESTAMP_LTZ) is the instant denoted by the session-timezone wall
    // clock (Flink's timestampWithLocalZoneToTimestamp / timestampToTimestampWithLocalZone);
    // both are routed by Flink source/target type. Flink 1.19 reference values.
    DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    List<Row> rows =
        Arrays.asList(
            Row.of(
                LocalDateTime.parse("2024-03-15 06:15:30", formatter),
                LocalDateTime.parse("2024-03-15 06:15:30", formatter).toInstant(ZoneOffset.UTC)));
    createSimpleBoundedValuesTable("tblLtzTs", "ts Timestamp(3), ltz Timestamp_LTZ(3)", rows);

    tEnv().getConfig().setLocalTimeZone(ZoneId.of("Asia/Shanghai"));
    // The instant 06:15:30Z is 14:15:30 on the wall clock in Shanghai.
    runAndCheck(
        "select CAST(ltz AS TIMESTAMP) from tblLtzTs", Arrays.asList("+I[2024-03-15T14:15:30]"));
    // The wall clock 06:15:30 in Shanghai denotes the instant 22:15:30Z of the day before;
    // a TIMESTAMP_LTZ result prints like java.time.Instant.toString().
    runAndCheck(
        "select CAST(ts AS TIMESTAMP_LTZ) from tblLtzTs",
        Arrays.asList("+I[2024-03-14T22:15:30Z]"));
    // Round trips are lossless, and the no-timezone identity cast is untouched. The string form
    // is rendered in the session zone at the target type's precision: a plain TIMESTAMP_LTZ is 6.
    runAndCheck(
        "select CAST(CAST(ts AS TIMESTAMP_LTZ) AS STRING) from tblLtzTs",
        Arrays.asList("+I[2024-03-15 06:15:30.000000]"));
    runAndCheck(
        "select CAST(CAST(ltz AS TIMESTAMP) AS TIMESTAMP_LTZ) from tblLtzTs",
        Arrays.asList("+I[2024-03-15T06:15:30Z]"));
    runAndCheck(
        "select CAST(ts AS TIMESTAMP) from tblLtzTs", Arrays.asList("+I[2024-03-15T06:15:30]"));
    runAndCheck("select CAST(ts AS BIGINT) from tblLtzTs", Arrays.asList("+I[1710483330]"));

    tEnv().getConfig().setLocalTimeZone(ZoneId.of("America/Los_Angeles"));
    // 06:15:30Z is 23:15:30 on 03-14 in Los Angeles (PDT, -7 since 2024-03-10).
    runAndCheck(
        "select CAST(ltz AS TIMESTAMP) from tblLtzTs", Arrays.asList("+I[2024-03-14T23:15:30]"));
    // The wall clock 06:15:30 in Los Angeles denotes 13:15:30Z.
    runAndCheck(
        "select CAST(ts AS TIMESTAMP_LTZ) from tblLtzTs",
        Arrays.asList("+I[2024-03-15T13:15:30Z]"));
  }

  @Test
  void testTimestampAddSubDayOnDate() {
    // Flink: TIMESTAMPADD with sub-day units on a DATE returns a TIMESTAMP;
    // the converter casts DATE -> TIMESTAMP before the plus call. DATE_FORMAT
    // with a second-precision pattern keeps the expectation rendering-stable
    // (the sub-day results are whole seconds by construction).
    // The DATE input is derived via CAST from a string: the values connector
    // round-trips rows through their string form, whose DATE parsing is not
    // implemented in the connector's formatter yet (a pre-existing gap,
    // unrelated to this path; the GFV e2e suite covers real DATE sources).
    List<Row> rows =
        Arrays.asList(Row.of(1, "2017-11-29"), Row.of(2, "2025-01-31"), Row.of(3, "2025-12-31"));
    createSimpleBoundedValuesTable("tblDateSubday", "a int, d string", rows);
    String query =
        "select DATE_FORMAT(TIMESTAMPADD(HOUR, 5, CAST(d AS DATE)), 'yyyy-MM-dd HH:mm:ss'), "
            + "DATE_FORMAT(TIMESTAMPADD(MINUTE, -90, CAST(d AS DATE)), 'yyyy-MM-dd HH:mm:ss'), "
            + "DATE_FORMAT(TIMESTAMPADD(SECOND, 30, CAST(d AS DATE)), 'yyyy-MM-dd HH:mm:ss') "
            + "from tblDateSubday";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[2017-11-29 05:00:00, 2017-11-28 22:30:00, 2017-11-29 00:00:30]",
            "+I[2025-01-31 05:00:00, 2025-01-30 22:30:00, 2025-01-31 00:00:30]",
            "+I[2025-12-31 05:00:00, 2025-12-30 22:30:00, 2025-12-31 00:00:30]"));

    // A handwritten DATE + day-time interval keeps the DATE type in Flink;
    // rendered via CAST to stay independent of raw DATE rendering.
    String handwritten =
        "select CAST(CAST(d AS DATE) + INTERVAL '8' HOUR AS STRING) from tblDateSubday";
    runAndCheck(handwritten, Arrays.asList("+I[2017-11-29]", "+I[2025-01-31]", "+I[2025-12-31]"));
  }
}
