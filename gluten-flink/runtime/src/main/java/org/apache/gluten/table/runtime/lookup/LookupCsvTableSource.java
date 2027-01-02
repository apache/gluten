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

import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.LookupTableSource.LookupContext;
import org.apache.flink.table.connector.source.TableFunctionProvider;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

import java.util.Arrays;

/**
 * The lookup-csv table: a bounded CSV file every probe row queries by key. A lookup join over this
 * table runs natively when the join shape allows (see the planner's StreamExecLookupJoin); the
 * lookup function of this source serves the Flink path the other shapes fall back to.
 */
public final class LookupCsvTableSource implements LookupTableSource {

  private final String path;
  private final boolean hasHeader;
  private final DataType rowDataType;

  public LookupCsvTableSource(String path, boolean hasHeader, DataType rowDataType) {
    this.path = path;
    this.hasHeader = hasHeader;
    this.rowDataType = rowDataType;
  }

  public String getPath() {
    return path;
  }

  public boolean hasHeader() {
    return hasHeader;
  }

  /** The physical row type of the table, in file order. */
  public RowType getRowType() {
    return (RowType) rowDataType.getLogicalType();
  }

  /** Whether the file reader serves a table column of 'type' (both read paths). */
  public static boolean isSupportedColumnType(LogicalType type) {
    return LookupCsvFormat.isSupportedColumnType(type);
  }

  /** Whether the file can be indexed by a column of 'type' (BIGINT or INTEGER). */
  public static boolean isSupportedKeyType(LogicalType type) {
    return LookupCsvFormat.isSupportedKeyType(type);
  }

  @Override
  public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
    // The planner hands one top-level field index per lookup key.
    final int[] keyIndices = Arrays.stream(context.getKeys()).mapToInt(keys -> keys[0]).toArray();
    return TableFunctionProvider.of(
        new LookupCsvFunction(path, hasHeader, rowDataType, keyIndices));
  }

  @Override
  public DynamicTableSource copy() {
    return this;
  }

  @Override
  public String asSummaryString() {
    return "LookupCsvTableSource";
  }
}
