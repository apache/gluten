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

import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HashFunctionsTest extends GlutenStreamingTestBase {

  // MD5/SHA1 digests pinned from Flink's test suite and independently probed
  // (lowercase hex over the string's UTF-8 bytes).
  private static final String MD5_EMPTY = "d41d8cd98f00b204e9800998ecf8427e";
  private static final String MD5_TEST = "098f6bcd4621d373cade4e832627b4f6";
  private static final String MD5_ABC = "900150983cd24fb0d6963f7d28e17f72";
  private static final String MD5_MULTIBYTE = "7eca689f0d3389d9dea66ae112e5cfd7";
  private static final String MD5_LONG = "e9b1713db620f1e3a14b6812de523f4b";
  private static final String SHA1_EMPTY = "da39a3ee5e6b4b0d3255bfef95601890afd80709";
  private static final String SHA1_ABC = "a9993e364706816aba3e25717850c26c9cd0d89d";
  private static final String SHA1_MULTIBYTE = "440ee0853ad1e99f962b63e459ef992d7c211722";
  private static final String SHA1_LONG = "a26704c04fc5f10db5aab58468035531cc542485";

  // MD5/SHA1 are driven by a column so the digest is really computed by the
  // native function at runtime (a literal operand would be constant-folded by
  // the planner). The trailing int column keeps the empty string off the
  // trailing position, and the rows cover empty / ASCII / UTF-8 / long / NULL.
  @Test
  void testMd5() {
    List<Row> rows =
        Arrays.asList(
            Row.of("", 1),
            Row.of("test", 2),
            Row.of("abc", 3),
            Row.of("你好", 4),
            Row.of(LONG_INPUT, 5),
            Row.of(null, 6));
    createSimpleBoundedValuesTable("tblMd5", "s varchar, a int", rows);
    runAndCheck(
        "select MD5(s) from tblMd5 where a > 0",
        Arrays.asList(
            "+I[" + MD5_EMPTY + "]",
            "+I[" + MD5_TEST + "]",
            "+I[" + MD5_ABC + "]",
            "+I[" + MD5_MULTIBYTE + "]",
            "+I[" + MD5_LONG + "]",
            "+I[null]"));
  }

  @Test
  void testSha1() {
    List<Row> rows =
        Arrays.asList(
            Row.of("", 1),
            Row.of("test", 2),
            Row.of("abc", 3),
            Row.of("你好", 4),
            Row.of(LONG_INPUT, 5),
            Row.of(null, 6));
    createSimpleBoundedValuesTable("tblSha1", "s varchar, a int", rows);
    runAndCheck(
        "select SHA1(s) from tblSha1 where a > 0",
        Arrays.asList(
            "+I[" + SHA1_EMPTY + "]",
            "+I[" + SHA1_TEST + "]",
            "+I[" + SHA1_ABC + "]",
            "+I[" + SHA1_MULTIBYTE + "]",
            "+I[" + SHA1_LONG + "]",
            "+I[null]"));
  }

  // BYTES via a column cast (a literal would fold); non-UTF-8 bytes need the
  // source-column test below.
  @Test
  void testMd5Sha1Sha256VarbinaryInput() {
    List<Row> rows =
        Arrays.asList(Row.of("", 1), Row.of("ab", 2), Row.of("你好", 3), Row.of(null, 4));
    createSimpleBoundedValuesTable("tblHashBinary", "s varchar, a int", rows);
    runAndCheck(
        "select MD5(CAST(s AS BYTES)), SHA1(CAST(s AS BYTES)), SHA256(CAST(s AS BYTES))"
            + " from tblHashBinary where a > 0",
        Arrays.asList(
            "+I["
                + MD5_EMPTY
                + ", "
                + SHA1_EMPTY
                + ", e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855]",
            "+I[187ef4436122d1cc2f40dc2b92f0eba0, "
                + "da23614e02469a0d7c7bd1bdab5c9c474b1904dc, "
                + "fb8e20fc2e4c3f248c60c39bd652f3c1347298bb977b8b4d5903b85055620603]",
            "+I[7eca689f0d3389d9dea66ae112e5cfd7, "
                + "440ee0853ad1e99f962b63e459ef992d7c211722, "
                + "670d9743542cae3ea7ebe36af56bd53648b0a1126162e78d81a32934a711302e]",
            "+I[null, null, null]"));
  }

  // A genuine raw-file BYTES column crossing the Flink -> velox boundary;
  // "nonutf8" (a NUL + non-UTF-8 byte) proves the digests come from raw bytes.
  @Test
  void testMd5Sha1BinarySourceColumn(@TempDir File dataDir) throws Exception {
    Files.write(new File(dataDir, "ab").toPath(), new byte[] {0x61, 0x62});
    Files.write(new File(dataDir, "nonutf8").toPath(), new byte[] {0x00, (byte) 0xFF, 0x10});
    Files.write(new File(dataDir, "utf8").toPath(), "你好".getBytes(StandardCharsets.UTF_8));
    tEnv()
        .executeSql(
            "CREATE TABLE binSrc (`value` BYTES) WITH ("
                + "'connector' = 'filesystem',"
                + "'path' = '"
                + dataDir.toURI()
                + "',"
                + "'format' = 'raw')");
    // The print sink prefixes rows with the parallel subtask ("3> +I[...]").
    List<String> rows =
        runQuery("select MD5(`value`), SHA1(`value`) from binSrc").stream()
            .map(row -> row.replaceFirst("^\\d+> ", ""))
            .collect(Collectors.toList());
    String md5Ab = "187ef4436122d1cc2f40dc2b92f0eba0";
    String sha1Ab = "da23614e02469a0d7c7bd1bdab5c9c474b1904dc";
    String md5Raw = "481e4551ec039aada760901cf52b1917";
    String sha1Raw = "a14c2fba17201c1ead45b6c4af4409fbfc16ba8a";
    assertThat(rows)
        .containsExactlyInAnyOrder(
            "+I[" + md5Ab + ", " + sha1Ab + "]",
            "+I[" + md5Raw + ", " + sha1Raw + "]",
            "+I[" + MD5_MULTIBYTE + ", " + SHA1_MULTIBYTE + "]");
  }

  // BINARY(n) casts are rejected at planning: Flink reshapes the value to
  // exactly n bytes while velox has no bounded binary type.
  @Test
  void testMd5CastToBinaryRejectedAtPlanning() {
    List<Row> rows = Arrays.asList(Row.of("ab"));
    createSimpleBoundedValuesTable("tblBinaryCast", "s varchar", rows);
    tEnv().executeSql("CREATE TABLE printT (d VARCHAR) WITH ('connector' = 'print')");
    try {
      assertThatThrownBy(
              () ->
                  tEnv()
                      .executeSql(
                          "insert into printT select MD5(CAST(s AS BINARY(3))) from tblBinaryCast"))
          .hasStackTraceContaining("casts an operand to a length-bounded binary type");
    } finally {
      tEnv().executeSql("drop table if exists printT");
    }
  }

  // VARBINARY(n) casts diverge the same way: Flink truncates longer values
  // and zero-pads shorter binary ones to exactly n, while velox keeps the
  // bytes, so the digests would silently differ.
  @Test
  void testMd5CastToVarbinaryRejectedAtPlanning(@TempDir File dataDir) throws Exception {
    List<Row> rows = Arrays.asList(Row.of("abcdef"));
    createSimpleBoundedValuesTable("tblVarCast", "s varchar", rows);
    Files.write(new File(dataDir, "abcdef").toPath(), "abcdef".getBytes(StandardCharsets.UTF_8));
    tEnv()
        .executeSql(
            "CREATE TABLE binVarCast (`value` BYTES) WITH ("
                + "'connector' = 'filesystem',"
                + "'path' = '"
                + dataDir.toURI()
                + "',"
                + "'format' = 'raw')");
    tEnv().executeSql("CREATE TABLE printT (d VARCHAR) WITH ('connector' = 'print')");
    try {
      assertThatThrownBy(
              () ->
                  tEnv()
                      .executeSql(
                          "insert into printT select MD5(CAST(s AS VARBINARY(3))) from tblVarCast"))
          .hasStackTraceContaining("casts an operand to a length-bounded binary type");
      assertThatThrownBy(
              () ->
                  tEnv()
                      .executeSql(
                          "insert into printT select MD5(CAST(`value` AS VARBINARY(2)))"
                              + " from binVarCast"))
          .hasStackTraceContaining("casts an operand to a length-bounded binary type");
    } finally {
      tEnv().executeSql("drop table if exists printT");
    }
  }

  // CAST(bytes AS STRING) is rejected at planning: velox keeps the raw bytes
  // while Flink decodes UTF-8 with U+FFFD, so the digests diverge. The
  // reverse CAST(s AS BYTES) stays offloaded (identical bytes).
  @Test
  void testCastBytesToStringRejectedAtPlanning(@TempDir File dataDir) throws Exception {
    Files.write(new File(dataDir, "nonutf8").toPath(), new byte[] {0x00, (byte) 0xFF, 0x10});
    tEnv()
        .executeSql(
            "CREATE TABLE binCast (`value` BYTES) WITH ("
                + "'connector' = 'filesystem',"
                + "'path' = '"
                + dataDir.toURI()
                + "',"
                + "'format' = 'raw')");
    tEnv().executeSql("CREATE TABLE printT (d VARCHAR) WITH ('connector' = 'print')");
    try {
      assertThatThrownBy(
              () ->
                  tEnv()
                      .executeSql(
                          "insert into printT select MD5(CAST(`value` AS STRING)) from binCast"))
          .hasStackTraceContaining("casts a binary-typed operand to a string type");
    } finally {
      tEnv().executeSql("drop table if exists printT");
    }
  }

  // The output path: the raw BYTES column and a folded VARBINARY constant,
  // through a collect sink (print cannot carry VARBINARY), come back unchanged.
  @Test
  void testBinaryProjectionCollectsUnchanged(@TempDir File dataDir) throws Exception {
    Files.write(new File(dataDir, "ab").toPath(), new byte[] {0x61, 0x62});
    Files.write(new File(dataDir, "nonutf8").toPath(), new byte[] {0x00, (byte) 0xFF, 0x10});
    Files.write(new File(dataDir, "utf8").toPath(), "你好".getBytes(StandardCharsets.UTF_8));
    tEnv()
        .executeSql(
            "CREATE TABLE binProj (`value` BYTES) WITH ("
                + "'connector' = 'filesystem',"
                + "'path' = '"
                + dataDir.toURI()
                + "',"
                + "'format' = 'raw')");
    List<byte[]> sourceColumns = new ArrayList<>();
    try (CloseableIterator<Row> it =
        tEnv().executeSql("select `value`, CAST('ab' AS BYTES) from binProj").collect()) {
      while (it.hasNext()) {
        Row row = it.next();
        assertThat((byte[]) row.getField(1)).isEqualTo(new byte[] {0x61, 0x62});
        sourceColumns.add((byte[]) row.getField(0));
      }
    }
    assertThat(sourceColumns)
        .containsExactlyInAnyOrder(
            new byte[] {0x61, 0x62},
            new byte[] {0x00, (byte) 0xFF, 0x10},
            "你好".getBytes(StandardCharsets.UTF_8));
  }

  // Comparisons on BYTES fall outside the binary allowlist and are rejected
  // at planning, instead of failing at runtime on an unresolved velox
  // signature.
  @Test
  void testBinaryComparisonRejectedAtPlanning(@TempDir File dataDir) throws Exception {
    Files.write(new File(dataDir, "ab").toPath(), new byte[] {0x61, 0x62});
    tEnv()
        .executeSql(
            "CREATE TABLE binComp (`value` BYTES) WITH ("
                + "'connector' = 'filesystem',"
                + "'path' = '"
                + dataDir.toURI()
                + "',"
                + "'format' = 'raw')");
    tEnv().executeSql("CREATE TABLE printT (d VARCHAR) WITH ('connector' = 'print')");
    try {
      assertThatThrownBy(
              () ->
                  tEnv()
                      .executeSql(
                          "insert into printT select MD5(`value`) from binComp"
                              + " where `value` = X'6162'"))
          .hasStackTraceContaining("not supported for binary-typed operands or results");
    } finally {
      tEnv().executeSql("drop table if exists printT");
    }
  }

  // IS NOT NULL over BYTES stays offloaded: a type-generic predicate within
  // the binary allowlist.
  @Test
  void testBinaryIsNotNullFilter(@TempDir File dataDir) throws Exception {
    Files.write(new File(dataDir, "ab").toPath(), new byte[] {0x61, 0x62});
    Files.write(new File(dataDir, "nonutf8").toPath(), new byte[] {0x00, (byte) 0xFF, 0x10});
    Files.write(new File(dataDir, "utf8").toPath(), "你好".getBytes(StandardCharsets.UTF_8));
    tEnv()
        .executeSql(
            "CREATE TABLE binNn (`value` BYTES) WITH ("
                + "'connector' = 'filesystem',"
                + "'path' = '"
                + dataDir.toURI()
                + "',"
                + "'format' = 'raw')");
    List<String> rows =
        runQuery("select MD5(`value`) from binNn where `value` is not null").stream()
            .map(row -> row.replaceFirst("^\\d+> ", ""))
            .collect(Collectors.toList());
    assertThat(rows)
        .containsExactlyInAnyOrder(
            "+I[187ef4436122d1cc2f40dc2b92f0eba0]",
            "+I[481e4551ec039aada760901cf52b1917]",
            "+I[" + MD5_MULTIBYTE + "]");
  }

  // COALESCE over BYTES stays offloaded: a type-generic operator within the
  // binary allowlist. The fallback must stay BYTES-typed: a bare X'00'
  // branch would give the COALESCE the fixed BINARY(1) result type, which
  // no offload can express.
  @Test
  void testCoalesceBinaryOffloads(@TempDir File dataDir) throws Exception {
    Files.write(new File(dataDir, "ab").toPath(), new byte[] {0x61, 0x62});
    tEnv()
        .executeSql(
            "CREATE TABLE binCoal (`value` BYTES) WITH ("
                + "'connector' = 'filesystem',"
                + "'path' = '"
                + dataDir.toURI()
                + "',"
                + "'format' = 'raw')");
    List<String> rows =
        runQuery("select MD5(COALESCE(`value`, CAST(X'00' AS BYTES))) from binCoal").stream()
            .map(row -> row.replaceFirst("^\\d+> ", ""))
            .collect(Collectors.toList());
    assertThat(rows).containsExactlyInAnyOrder("+I[187ef4436122d1cc2f40dc2b92f0eba0]");
  }

  // A BYTES-typed NULL literal in an unfolded position (a CASE branch over a
  // column condition) is carried as a typed null and digests to NULL.
  @Test
  void testBinaryTypedNullLiteral(@TempDir File dataDir) throws Exception {
    Files.write(new File(dataDir, "ab").toPath(), new byte[] {0x61, 0x62});
    Files.write(new File(dataDir, "utf8").toPath(), "你好".getBytes(StandardCharsets.UTF_8));
    tEnv()
        .executeSql(
            "CREATE TABLE binNull (`value` BYTES) WITH ("
                + "'connector' = 'filesystem',"
                + "'path' = '"
                + dataDir.toURI()
                + "',"
                + "'format' = 'raw')");
    List<String> rows =
        runQuery(
                "select MD5(CASE WHEN MD5(`value`) = '187ef4436122d1cc2f40dc2b92f0eba0'"
                    + " THEN CAST(NULL AS BYTES) ELSE `value` END) from binNull")
            .stream()
            .map(row -> row.replaceFirst("^\\d+> ", ""))
            .collect(Collectors.toList());
    assertThat(rows).containsExactlyInAnyOrder("+I[null]", "+I[" + MD5_MULTIBYTE + "]");
  }

  // Flink applies a nested cast element by element, so the divergences above
  // reappear inside ARRAY: truncation and zero-padding to a bounded element
  // type, and UTF-8 decoding to a string element type. All three are rejected.
  @Test
  void testNestedBinaryCastRejectedAtPlanning() {
    List<Row> rows =
        Arrays.asList(
            Row.of((Object) new byte[][] {{0x61, 0x62, 0x63, 0x64, 0x65, 0x66}}),
            Row.of((Object) new byte[][] {{0x61, 0x62}}),
            Row.of((Object) new byte[][] {{0x00, (byte) 0xFF, 0x10}}));
    createSimpleBoundedValuesTable("tblArrBytes", "a array<bytes>", rows);
    try {
      assertThatThrownBy(
              () -> tEnv().executeSql("select CAST(a AS ARRAY<VARBINARY(3)>) from tblArrBytes"))
          .hasStackTraceContaining("casts an operand to a length-bounded binary type");
      assertThatThrownBy(
              () -> tEnv().executeSql("select CAST(a AS ARRAY<BINARY(3)>) from tblArrBytes"))
          .hasStackTraceContaining("casts an operand to a length-bounded binary type");
      assertThatThrownBy(
              () -> tEnv().executeSql("select CAST(a AS ARRAY<STRING>) from tblArrBytes"))
          .hasStackTraceContaining("casts a binary-typed operand to a string type");
    } finally {
      tEnv().executeSql("drop table if exists tblArrBytes");
    }
  }

  private static final byte[] BYTES_ABCDEF = {0x61, 0x62, 0x63, 0x64, 0x65, 0x66};

  private void assertNestedBinaryCastRejected(String table, String target, String message)
      throws Exception {
    assertThatThrownBy(
            () -> tEnv().executeSql(String.format("select CAST(c AS %s) from %s", target, table)))
        .hasStackTraceContaining(message);
  }

  // The same guards inside MAP: the value component is cast like an array element.
  @Test
  void testNestedBinaryCastInMapRejectedAtPlanning() throws Exception {
    Map<String, byte[]> value = new LinkedHashMap<>();
    value.put("k", BYTES_ABCDEF);
    createSimpleBoundedValuesTable(
        "tblMapBytes", "c map<string, bytes>", Arrays.asList(Row.of(value)));
    try {
      // Flink must accept the map-to-map shape itself, or the guard is never reached.
      // Reading the whole column only: taking one element (ITEM) is itself gated.
      try (CloseableIterator<Row> it = tEnv().executeSql("select c from tblMapBytes").collect()) {
        assertThat(it.hasNext()).isTrue();
      }
      // The target also holds the string key, so the bytes-to-string guard fires first for
      // all three; which guard rejects matters less than the cast being rejected.
      for (String target :
          Arrays.asList(
              "MAP<STRING, VARBINARY(3)>", "MAP<STRING, BINARY(3)>", "MAP<STRING, STRING>")) {
        assertNestedBinaryCastRejected("tblMapBytes", target, "Operator 'CAST' casts");
      }
    } finally {
      tEnv().executeSql("drop table if exists tblMapBytes");
    }
  }

  // The same guards inside ROW: a field is cast on its own.
  @Test
  void testNestedBinaryCastInRowRejectedAtPlanning() throws Exception {
    createSimpleBoundedValuesTable(
        "tblRowBytes", "c row<f bytes>", Arrays.asList(Row.of(Row.of((Object) BYTES_ABCDEF))));
    try {
      try (CloseableIterator<Row> it = tEnv().executeSql("select c from tblRowBytes").collect()) {
        assertThat(it.hasNext()).isTrue();
      }
      assertNestedBinaryCastRejected(
          "tblRowBytes", "ROW<f VARBINARY(3)>", "casts an operand to a length-bounded binary type");
      assertNestedBinaryCastRejected(
          "tblRowBytes", "ROW<f BINARY(3)>", "casts an operand to a length-bounded binary type");
      assertNestedBinaryCastRejected(
          "tblRowBytes", "ROW<f STRING>", "casts a binary-typed operand to a string type");
    } finally {
      tEnv().executeSql("drop table if exists tblRowBytes");
    }
  }

  // Deeper nesting: the binary component sits two containers down.
  @Test
  void testNestedBinaryCastDeeplyNestedRejectedAtPlanning() throws Exception {
    Row inner = Row.of((Object) BYTES_ABCDEF);
    createSimpleBoundedValuesTable(
        "tblDeepBytes", "c array<row<f bytes>>", Arrays.asList(Row.of((Object) new Row[] {inner})));
    try {
      try (CloseableIterator<Row> it = tEnv().executeSql("select c from tblDeepBytes").collect()) {
        assertThat(it.hasNext()).isTrue();
      }
      assertNestedBinaryCastRejected(
          "tblDeepBytes",
          "ARRAY<ROW<f VARBINARY(3)>>",
          "casts an operand to a length-bounded binary type");
      assertNestedBinaryCastRejected(
          "tblDeepBytes", "ARRAY<ROW<f STRING>>", "casts a binary-typed operand to a string type");
    } finally {
      tEnv().executeSql("drop table if exists tblDeepBytes");
    }
  }

  // Binary literals that survive folding (CASE branches over a column
  // condition) travel as VARBINARY constants and digest the raw bytes.
  @Test
  void testMd5BinaryLiteralBranches() {
    List<Row> rows = Arrays.asList(Row.of(true), Row.of(false));
    createSimpleBoundedValuesTable("tblBinaryLiteral", "b boolean", rows);
    runAndCheck(
        "select MD5(CASE WHEN b THEN X'00FF10' ELSE X'6162' END) from tblBinaryLiteral",
        Arrays.asList(
            "+I[481e4551ec039aada760901cf52b1917]", "+I[187ef4436122d1cc2f40dc2b92f0eba0]"));
  }

  @Test
  void testMd5Nested() {
    List<Row> rows = Arrays.asList(Row.of(1, "Hello"));
    createSimpleBoundedValuesTable("tblMd5Nested", "a int, s string", rows);
    // MD5 over the output of another scalar function (LOWER is offloaded).
    String query = "select MD5(LOWER(s)) from tblMd5Nested";
    runAndCheck(query, Arrays.asList("+I[5d41402abc4b2a76b9719d911017c592]"));
  }

  @Test
  void testSha1Nested() {
    List<Row> rows = Arrays.asList(Row.of(1, "Hello"));
    createSimpleBoundedValuesTable("tblSha1Nested", "a int, s string", rows);
    String query = "select SHA1(LOWER(s)) from tblSha1Nested";
    runAndCheck(query, Arrays.asList("+I[aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d]"));
  }

  @Test
  void testMd5NonStringInput() {
    List<Row> rows = Arrays.asList(Row.of(1, 123), Row.of(2, 456));
    createSimpleBoundedValuesTable("tblMd5Int", "a int, n int", rows);
    // An explicit cast stringifies the int before hashing (column-driven, so
    // this exercises the native function).
    runAndCheck(
        "select MD5(CAST(n AS STRING)) from tblMd5Int",
        Arrays.asList(
            "+I[202cb962ac59075b964b07152d234b70]", "+I[250cf8b51c773f3f8dc8b4be867a9a02]"));
    // A bare int argument is rejected by Flink's own validator at planning
    // (there is no varchar signature) before any offload decision, so this is a
    // regression check on Flink behavior rather than on velox.
    tEnv().executeSql("CREATE TABLE printT (s VARCHAR) WITH ('connector' = 'print')");
    try {
      assertThatThrownBy(() -> tEnv().executeSql("insert into printT select MD5(n) from tblMd5Int"))
          .hasStackTraceContaining("Cannot apply 'MD5'");
    } finally {
      tEnv().executeSql("drop table if exists printT");
    }
  }

  @Test
  void testSha1NonStringInput() {
    List<Row> rows = Arrays.asList(Row.of(1, 123), Row.of(2, 456));
    createSimpleBoundedValuesTable("tblSha1Int", "a int, n int", rows);
    runAndCheck(
        "select SHA1(CAST(n AS STRING)) from tblSha1Int",
        Arrays.asList(
            "+I[40bd001563085fc35165329ea1ff5c5ecbdbbeef]",
            "+I[51eac6b471a284d3341d8c0c63d0f1a286262a18]"));
    // Same as testMd5NonStringInput: the rejection comes from Flink's validator.
    tEnv().executeSql("CREATE TABLE printT (s VARCHAR) WITH ('connector' = 'print')");
    try {
      assertThatThrownBy(
              () -> tEnv().executeSql("insert into printT select SHA1(n) from tblSha1Int"))
          .hasStackTraceContaining("Cannot apply 'SHA1'");
    } finally {
      tEnv().executeSql("drop table if exists printT");
    }
  }

  // Digests pinned from Flink's own test suite for "" and "test" (lowercase hex
  // over the string's UTF-8 bytes); the multi-byte row pins the encoding and the
  // long row pins inputs past one digest block.
  private static final String SHA224_EMPTY =
      "d14a028c2a3a2bc9476102bb288234c415a2b01f828ea62ac5b3e42f";
  private static final String SHA256_EMPTY =
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
  private static final String SHA384_EMPTY =
      "38b060a751ac96384cd9327eb1b1e36a21fdb71114be07434c0cc"
          + "7bf63f6e1da274edebfe76f65fbd51ad2f14898b95b";
  private static final String SHA512_EMPTY =
      "cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d"
          + "0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e";
  private static final String SHA224_TEST =
      "90a3ed9e32b2aaf4c61c410eb925426119e1a9dc53d4286ade99a809";
  private static final String SHA256_TEST =
      "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
  private static final String SHA384_TEST =
      "768412320f7b0aa5812fce428dc4706b3cae50e02a64caa16a782249bfe8efc"
          + "4b7ef1ccb126255d196047dfedf17a0a9";
  private static final String SHA512_TEST =
      "ee26b0dd4af7e749aa1a8ee3c10ae9923f618980772e473f8819a5d4940e0db"
          + "27ac185f8a0e1d5f84f88bc887fd67b143732c304cc5fa9ad8e6f57f50028a8ff";
  private static final String SHA224_UTF8 =
      "b3f5c93d7b531d7e29266412f2c842f8a4b7286871f87d259c6eaf07";
  private static final String SHA256_UTF8 =
      "beca6335b20ff57ccc47403ef4d9e0b8fccb4442b3151c2e7d50050673d43172";
  private static final String SHA384_UTF8 =
      "5621250177cc297c02d4c7c2a950d541a52b5c478e1fa16ca5022316de898d7be5c"
          + "66b16ad735295b48b84a47e986144";
  private static final String SHA512_UTF8 =
      "4b28a152c8e203ebb52e099301041e3cf704a56190d3097ec8b086a0f9bfb4b9d533"
          + "ce71fc3bcf374359e506dc5f17322ec3911eac8dd8f5b35308d938ba0c26";
  private static final String SHA224_LONG =
      "e6e4a6be069cc9bead8b6050856d2b26da6b3f7efa0951e5fb3a54dd";
  private static final String SHA256_LONG =
      "74e7e5bb9d22d6db26bf76946d40fff3ea9f0346b884fd0694920fccfad15e33";
  private static final String SHA384_LONG =
      "ce6d4ea5442bc6c830bea1942d4860db9f7b96f0e9d2c3073ffe47a0e1166d95612d"
          + "840ff15e5efdd23c1f273096da32";
  private static final String SHA512_LONG =
      "95cadc34aa46b9fdef432f62fe5bad8d9f475bfbecf797d5802bb5f2937a85d93ce48"
          + "57a6262b03834c01c610d74cd1215f9a466dc6ad3dd15078e3309a03a6d";
  private static final String SHA1_TEST = "a94a8fe5ccb19ba61c4c0873d391e987982fbbd3";
  private static final String SHA1_UTF8 = "dabaa5fe7c47fb21be902480a13013f16a1ab6eb";
  private static final String LONG_INPUT = "0123456789abcdefghijklmnopqrstuvwxyz";

  @Test
  void testSha2ColumnLength() {
    List<Row> rows =
        Arrays.asList(
            Row.of("", 224), Row.of("test", 256), Row.of("你好世界", 384), Row.of(LONG_INPUT, 512));
    createSimpleBoundedValuesTable("tblSha2", "s varchar, n int", rows);

    String query = "select SHA2(s, n) from tblSha2";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[" + SHA224_EMPTY + "]",
            "+I[" + SHA256_TEST + "]",
            "+I[" + SHA384_UTF8 + "]",
            "+I[" + SHA512_LONG + "]"));
  }

  @Test
  void testSha2UnsupportedLengthFails() {
    // Flink rejects unsupported hash lengths; the velox flinksql function set
    // fails the job with the same channel. 0 included (Flink 1.19.2 rejects 0
    // outright, no Hive-style 0-means-256); 385 is a non-algorithm.
    for (int length : new int[] {0, 385}) {
      List<Row> rows = Arrays.asList(Row.of("test", length));
      String tableName = "tblSha2Bad" + length;
      createSimpleBoundedValuesTable(tableName, "s varchar, n int", rows);
      tEnv().executeSql("CREATE TABLE printT (d VARCHAR) WITH ('connector' = 'print')");
      TableResult result =
          tEnv().executeSql("insert into printT select SHA2(s, n) from " + tableName);
      assertThat(result.getJobClient()).isPresent();
      assertThatThrownBy(() -> result.getJobClient().get().getJobExecutionResult().get())
          .hasStackTraceContaining("Unsupported SHA-2 hash length: " + length);
      tEnv().executeSql("drop table if exists printT");
    }
  }

  @Test
  void testSha2ConstantLength() {
    // Planner-folded INT and BIGINT literals route through the int32 and int64
    // sha2 signatures.
    List<Row> rows = Arrays.asList(Row.of("test"), Row.of("你好世界"));
    createSimpleBoundedValuesTable("tblSha2Const", "s varchar", rows);

    String query = "select SHA2(s, 256), SHA2(s, CAST(512 AS BIGINT)) from tblSha2Const";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[" + SHA256_TEST + ", " + SHA512_TEST + "]",
            "+I[" + SHA256_UTF8 + ", " + SHA512_UTF8 + "]"));
  }

  @Test
  void testSha2ConstantInvalidLengthRejectedAtConversion() {
    // Flink fails a job with a bad constant hashLength in the generated
    // operator's constructor — even on empty input, since the check is
    // input-independent; the conversion rejects it the same way, while the
    // column form keeps the per-row runtime rejection.
    List<Row> rows = Arrays.asList(Row.of("test"));
    createSimpleBoundedValuesTable("tblSha2ConstBad", "s varchar", rows);
    tEnv().executeSql("CREATE TABLE printT (d VARCHAR) WITH ('connector' = 'print')");
    assertThatThrownBy(
            () -> tEnv().executeSql("insert into printT select SHA2(s, 0) from tblSha2ConstBad"))
        .hasStackTraceContaining("SHA2 with literal hashLength 0 is not supported");
    assertThatThrownBy(
            () -> tEnv().executeSql("insert into printT select SHA2(s, 385) from tblSha2ConstBad"))
        .hasStackTraceContaining("SHA2 with literal hashLength 385 is not supported");
    // Literal 1 is rejected here even though a column length of 1 yields the
    // SHA-1 digest (testSha2ColumnLengthOneIsSha1): Flink's literal gate
    // rejects 1 at operator init while its column path accepts "SHA-1".
    assertThatThrownBy(
            () -> tEnv().executeSql("insert into printT select SHA2(s, 1) from tblSha2ConstBad"))
        .hasStackTraceContaining("SHA2 with literal hashLength 1 is not supported");
    tEnv().executeSql("drop table if exists printT");
  }

  @Test
  void testSha2ColumnLengthOneIsSha1() {
    // Flink's column path builds "SHA-" + length and "SHA-1" is a valid
    // algorithm name there, so a column length of 1 yields the 20-byte SHA-1
    // digest — while the literal form of 1 is rejected at conversion time
    // (testSha2ConstantInvalidLengthRejectedAtConversion).
    List<Row> rows = Arrays.asList(Row.of("test", 1), Row.of("你好世界", 1));
    createSimpleBoundedValuesTable("tblSha2One", "s varchar, n int", rows);

    String query = "select SHA2(s, n) from tblSha2One";
    runAndCheck(query, Arrays.asList("+I[" + SHA1_TEST + "]", "+I[" + SHA1_UTF8 + "]"));
  }

  @Test
  void testSha224() {
    List<Row> rows = Arrays.asList(Row.of(""), Row.of("test"), Row.of("你好世界"), Row.of(LONG_INPUT));
    createSimpleBoundedValuesTable("tblSha224", "s varchar", rows);

    String query = "select SHA224(s) from tblSha224";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[" + SHA224_EMPTY + "]",
            "+I[" + SHA224_TEST + "]",
            "+I[" + SHA224_UTF8 + "]",
            "+I[" + SHA224_LONG + "]"));
  }

  @Test
  void testSha256() {
    List<Row> rows = Arrays.asList(Row.of(""), Row.of("test"), Row.of("你好世界"), Row.of(LONG_INPUT));
    createSimpleBoundedValuesTable("tblSha256", "s varchar", rows);

    String query = "select SHA256(s) from tblSha256";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[" + SHA256_EMPTY + "]",
            "+I[" + SHA256_TEST + "]",
            "+I[" + SHA256_UTF8 + "]",
            "+I[" + SHA256_LONG + "]"));
  }

  @Test
  void testSha384() {
    List<Row> rows = Arrays.asList(Row.of(""), Row.of("test"), Row.of("你好世界"), Row.of(LONG_INPUT));
    createSimpleBoundedValuesTable("tblSha384", "s varchar", rows);

    String query = "select SHA384(s) from tblSha384";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[" + SHA384_EMPTY + "]",
            "+I[" + SHA384_TEST + "]",
            "+I[" + SHA384_UTF8 + "]",
            "+I[" + SHA384_LONG + "]"));
  }

  @Test
  void testSha512() {
    List<Row> rows = Arrays.asList(Row.of(""), Row.of("test"), Row.of("你好世界"), Row.of(LONG_INPUT));
    createSimpleBoundedValuesTable("tblSha512", "s varchar", rows);

    String query = "select SHA512(s) from tblSha512";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[" + SHA512_EMPTY + "]",
            "+I[" + SHA512_TEST + "]",
            "+I[" + SHA512_UTF8 + "]",
            "+I[" + SHA512_LONG + "]"));
  }

  @Test
  void testNullPropagation() {
    List<Row> rows = Arrays.asList(Row.of("test", null), Row.of(null, 256), Row.of(null, null));
    createSimpleBoundedValuesTable("tblSha2Null", "s varchar, n int", rows);

    String query1 = "select SHA2(s, n) from tblSha2Null";
    runAndCheck(query1, Arrays.asList("+I[null]", "+I[null]", "+I[null]"));

    String query2 = "select SHA256(s) from tblSha2Null";
    runAndCheck(query2, Arrays.asList("+I[" + SHA256_TEST + "]", "+I[null]", "+I[null]"));
  }
}
