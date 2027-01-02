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
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The CSV layout of a lookup table, the same one the native index source reads: one record per
 * line, fields separated by commas, a field may be quoted with double quotes (a doubled quote
 * inside a quoted field is a literal quote), and an optional header line. An empty field is null
 * for the numeric columns and the empty string for VARCHAR. Supported column types are BIGINT,
 * INTEGER, DOUBLE and VARCHAR.
 */
final class LookupCsvFormat {

  private LookupCsvFormat() {}

  /**
   * Whether the native index source and the Java lookup function both serve the column type:
   * BIGINT, INTEGER, DOUBLE or VARCHAR.
   */
  static boolean isSupportedColumnType(LogicalType type) {
    switch (type.getTypeRoot()) {
      case BIGINT:
      case INTEGER:
      case DOUBLE:
      case VARCHAR:
        return true;
      default:
        return false;
    }
  }

  /** Whether the column type can be the key the file is indexed by: BIGINT or INTEGER. */
  static boolean isSupportedKeyType(LogicalType type) {
    switch (type.getTypeRoot()) {
      case BIGINT:
      case INTEGER:
        return true;
      default:
        return false;
    }
  }

  /** Reads the file into rows of 'rowType' in file order. */
  static List<Row> readRows(Path file, boolean hasHeader, RowType rowType) {
    final List<Row> rows = new ArrayList<>();
    final String content;
    try {
      content = new String(Files.readAllBytes(file), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new TableException("Cannot read CSV lookup table file " + file, e);
    }
    // The records are split like the native reader does: a line break ends a
    // record only outside quotes, so a quoted field may span lines.
    boolean headerPending = hasHeader;
    int lineNumber = 0;
    for (String record : splitRecords(content)) {
      lineNumber++;
      if (record.isEmpty()) {
        continue;
      }
      if (headerPending) {
        headerPending = false;
        continue;
      }
      final List<String> fields = parseLine(record);
      if (fields.size() != rowType.getFieldCount()) {
        throw new TableException(
            String.format(
                "CSV lookup table %s line %d has %d fields, the table declares %d",
                file, lineNumber, fields.size(), rowType.getFieldCount()));
      }
      rows.add(toRow(file, lineNumber, fields, rowType));
    }
    return rows;
  }

  // Splits the file content into records; the layout is the one of the native
  // index source. The trailing '\r' of a CRLF ending is dropped from every
  // record, including the last one when the file does not end with a line
  // break.
  static List<String> splitRecords(String content) {
    final List<String> records = new ArrayList<>();
    boolean inQuotes = false;
    int start = 0;
    for (int i = 0; i < content.length(); i++) {
      final char c = content.charAt(i);
      if (inQuotes) {
        if (c == '"') {
          if (i + 1 < content.length() && content.charAt(i + 1) == '"') {
            i++;
          } else {
            inQuotes = false;
          }
        }
      } else if (c == '"') {
        inQuotes = true;
      } else if (c == '\n') {
        records.add(withoutCarriageReturn(content.substring(start, i)));
        start = i + 1;
      }
    }
    if (inQuotes) {
      throw new TableException("Unterminated quoted field in CSV lookup table");
    }
    if (start < content.length()) {
      records.add(withoutCarriageReturn(content.substring(start)));
    }
    return records;
  }

  // Drops the carriage return of a CRLF line ending.
  private static String withoutCarriageReturn(String record) {
    return record.endsWith("\r") ? record.substring(0, record.length() - 1) : record;
  }

  /**
   * Indexes 'rows' by the value of 'keyIndex'. A null key is left out: SQL null equality never
   * holds, so it can never match. The rows of one key keep the file order.
   */
  static Map<Object, List<Row>> indexBy(List<Row> rows, int keyIndex) {
    final Map<Object, List<Row>> index = new HashMap<>();
    for (Row row : rows) {
      final Object key = row.getField(keyIndex);
      if (key == null) {
        continue;
      }
      index.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
    }
    return index;
  }

  /**
   * Splits one CSV record into fields; the layout is the one of the native index source. A line
   * break inside a quoted field is part of the value.
   */
  static List<String> parseLine(String line) {
    final List<String> fields = new ArrayList<>();
    final StringBuilder field = new StringBuilder();
    boolean inQuotes = false;
    for (int i = 0; i < line.length(); i++) {
      final char c = line.charAt(i);
      if (inQuotes) {
        if (c == '"') {
          if (i + 1 < line.length() && line.charAt(i + 1) == '"') {
            field.append('"');
            i++;
          } else {
            inQuotes = false;
          }
        } else {
          field.append(c);
        }
      } else if (c == '"') {
        inQuotes = true;
      } else if (c == ',') {
        fields.add(field.toString());
        field.setLength(0);
      } else {
        field.append(c);
      }
    }
    if (inQuotes) {
      throw new TableException("Unterminated quoted field in CSV lookup table line: " + line);
    }
    fields.add(field.toString());
    return fields;
  }

  private static Row toRow(Path file, int lineNumber, List<String> fields, RowType rowType) {
    final Row row = new Row(rowType.getFieldCount());
    for (int i = 0; i < rowType.getFieldCount(); i++) {
      final LogicalType type = rowType.getTypeAt(i);
      final String value = fields.get(i);
      switch (type.getTypeRoot()) {
        case BIGINT:
          row.setField(i, value.isEmpty() ? null : parseLong(file, lineNumber, i, value));
          break;
        case INTEGER:
          row.setField(i, value.isEmpty() ? null : parseInt(file, lineNumber, i, value));
          break;
        case DOUBLE:
          row.setField(i, value.isEmpty() ? null : parseDouble(file, lineNumber, i, value));
          break;
        case VARCHAR:
          row.setField(i, value);
          break;
        default:
          throw new TableException(
              String.format(
                  "The CSV lookup table does not support column %s of type %s; "
                      + "supported: BIGINT, INTEGER, DOUBLE, VARCHAR",
                  rowType.getFieldNames().get(i), type.asSummaryString()));
      }
    }
    return row;
  }

  // An INTEGER field is parsed as a long and range-checked, so an out-of-range
  // value is rejected like the native reader rejects it instead of wrapping.
  private static int parseInt(Path file, int lineNumber, int field, String value) {
    final long parsed = parseLong(file, lineNumber, field, value);
    if (parsed < Integer.MIN_VALUE || parsed > Integer.MAX_VALUE) {
      throw new TableException(
          String.format(
              "Cannot parse field %d of CSV lookup table %s line %d as INTEGER: '%s' is out of range",
              field, file, lineNumber, value));
    }
    return (int) parsed;
  }

  private static long parseLong(Path file, int lineNumber, int field, String value) {
    try {
      return Long.parseLong(value);
    } catch (NumberFormatException e) {
      throw new TableException(
          String.format(
              "Cannot parse field %d of CSV lookup table %s line %d as an integer: '%s'",
              field, file, lineNumber, value));
    }
  }

  private static double parseDouble(Path file, int lineNumber, int field, String value) {
    try {
      return Double.parseDouble(value);
    } catch (NumberFormatException e) {
      throw new TableException(
          String.format(
              "Cannot parse field %d of CSV lookup table %s line %d as DOUBLE: '%s'",
              field, file, lineNumber, value));
    }
  }
}
