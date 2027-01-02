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
package org.apache.gluten.table.runtime.lookup;

import org.apache.flink.table.api.TableException;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.Row;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The Java CSV reader of the lookup-csv table, for the shapes the Flink translation serves. It
 * follows the native reader's layout: a quoted field may span lines and may contain a doubled
 * quote, an empty numeric field is null while an empty VARCHAR is the empty string, a header line
 * is skipped, and an INTEGER field out of range is rejected rather than wrapped.
 */
class LookupCsvFormatTest {

  @TempDir Path tempDir;

  private static final RowType TABLE =
      RowType.of(
          new LogicalType[] {new BigIntType(), new IntType(), new VarCharType()},
          new String[] {"key", "qty", "name"});

  private Path write(String content) throws Exception {
    final Path file = tempDir.resolve("side.csv");
    Files.write(file, content.getBytes(StandardCharsets.UTF_8));
    return file;
  }

  private static String string(Row row, int index) {
    final Object value = row.getField(index);
    return value == null ? null : value.toString();
  }

  @Test
  void testQuotedFieldMaySpanLinesAndHoldDoubledQuotes() throws Exception {
    // The record separator inside the quotes is part of the value; the doubled quote is a
    // literal quote; CRLF line endings are dropped.
    final Path file =
        write(
            "key,qty,name\r\n1,10,\"line one\nline two\"\r\n2,,\"say \"\"hi\"\", ok\"\n3,-1,plain\n");
    final List<Row> rows = LookupCsvFormat.readRows(file, true, TABLE);
    assertThat(rows).hasSize(3);
    assertThat(rows.get(0).getField(0)).isEqualTo(1L);
    assertThat(rows.get(0).getField(1)).isEqualTo(10);
    assertThat(string(rows.get(0), 2)).isEqualTo("line one\nline two");
    assertThat(rows.get(1).getField(1)).isNull();
    assertThat(string(rows.get(1), 2)).isEqualTo("say \"hi\", ok");
    assertThat(rows.get(2).getField(1)).isEqualTo(-1);
    assertThat(string(rows.get(2), 2)).isEqualTo("plain");
  }

  @Test
  void testCrlfWithoutFinalLineBreak() throws Exception {
    // CRLF line endings and no line break after the last record: the trailing
    // '\r' of that record is part of the line ending, not of the value.
    final Path file =
        write(
            "key,qty,name\r\n1,10,\"line one\nline two\"\r\n2,20,\"say \"\"hi\"\", ok\"\r\n3,30,last\r");
    final List<Row> rows = LookupCsvFormat.readRows(file, true, TABLE);
    assertThat(rows).hasSize(3);
    assertThat(string(rows.get(0), 2)).isEqualTo("line one\nline two");
    assertThat(string(rows.get(1), 2)).isEqualTo("say \"hi\", ok");
    assertThat(rows.get(2).getField(1)).isEqualTo(30);
    assertThat(string(rows.get(2), 2)).isEqualTo("last");

    // A numeric field at the end of the last record would not parse with the
    // carriage return kept.
    final Path numeric = write("1,10\r\n2,20\r");
    final RowType two =
        RowType.of(
            new LogicalType[] {new BigIntType(), new BigIntType()}, new String[] {"key", "qty"});
    final List<Row> numericRows = LookupCsvFormat.readRows(numeric, false, two);
    assertThat(numericRows).hasSize(2);
    assertThat(numericRows.get(1).getField(1)).isEqualTo(20L);
  }

  @Test
  void testEmptyFieldsNullsForNumericsAndEmptyStringForVarchar() throws Exception {
    final Path file = write("1,,\n,7,x\n");
    final List<Row> rows = LookupCsvFormat.readRows(file, false, TABLE);
    assertThat(rows).hasSize(2);
    assertThat(rows.get(0).getField(1)).isNull();
    assertThat(string(rows.get(0), 2)).isEmpty();
    assertThat(rows.get(1).getField(0)).isNull();
    assertThat(rows.get(1).getField(1)).isEqualTo(7);
  }

  @Test
  void testIntegerOutOfRangeIsRejected() throws Exception {
    final Path tooLarge = write("1,2147483648,x\n");
    assertThatThrownBy(() -> LookupCsvFormat.readRows(tooLarge, false, TABLE))
        .isInstanceOf(TableException.class)
        .hasMessageContaining("as INTEGER")
        .hasMessageContaining("out of range");
    final Path tooSmall = write("1,-2147483649,x\n");
    assertThatThrownBy(() -> LookupCsvFormat.readRows(tooSmall, false, TABLE))
        .isInstanceOf(TableException.class)
        .hasMessageContaining("out of range");
  }

  @Test
  void testFieldCountMismatchAndUnterminatedQuoteAreRejected() throws Exception {
    final Path shortRow = write("1,10\n");
    assertThatThrownBy(() -> LookupCsvFormat.readRows(shortRow, false, TABLE))
        .isInstanceOf(TableException.class)
        .hasMessageContaining("has 2 fields, the table declares 3");
    final Path unterminated = write("1,10,\"open\n");
    assertThatThrownBy(() -> LookupCsvFormat.readRows(unterminated, false, TABLE))
        .isInstanceOf(TableException.class)
        .hasMessageContaining("Unterminated quoted field");
  }

  @Test
  void testIndexKeepsFileOrderAndSkipsNullKeys() throws Exception {
    final Path file = write("1,a\n2,b\n1,c\n,d\n");
    final RowType two =
        RowType.of(
            new LogicalType[] {new BigIntType(), new VarCharType()}, new String[] {"key", "v"});
    final List<Row> rows = LookupCsvFormat.readRows(file, false, two);
    final Map<Object, List<Row>> index = LookupCsvFormat.indexBy(rows, 0);
    assertThat(index).hasSize(2);
    assertThat(index.get(1L)).hasSize(2);
    assertThat(string(index.get(1L).get(0), 1)).isEqualTo("a");
    assertThat(string(index.get(1L).get(1), 1)).isEqualTo("c");
    assertThat(index.get(2L)).hasSize(1);
  }
}
