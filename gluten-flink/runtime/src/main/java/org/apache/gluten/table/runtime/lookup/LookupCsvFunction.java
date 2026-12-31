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

import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.DataTypeFactory;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.inference.TypeInference;
import org.apache.flink.table.types.inference.TypeStrategies;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.Row;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

/**
 * The Flink lookup function of the lookup-csv table, for the join shapes the native path does not
 * serve. The file is read once at open and indexed by the key; a lookup emits the rows of the key
 * in file order, and a null key emits nothing.
 */
public final class LookupCsvFunction extends TableFunction<Row> {

  private final String path;
  private final boolean hasHeader;
  private final RowType rowType;
  private final DataType rowDataType;
  private final int[] keyIndices;

  private transient Map<Object, List<Row>> index;

  public LookupCsvFunction(String path, boolean hasHeader, DataType rowDataType, int[] keyIndices) {
    if (keyIndices.length != 1) {
      throw new ValidationException(
          "The lookup-csv table serves exactly one lookup key, got " + keyIndices.length);
    }
    this.path = path;
    this.hasHeader = hasHeader;
    this.rowDataType = rowDataType;
    this.rowType = (RowType) rowDataType.getLogicalType();
    this.keyIndices = keyIndices;
  }

  @Override
  public void open(FunctionContext context) throws Exception {
    final Path file = Paths.get(path);
    index =
        LookupCsvFormat.indexBy(LookupCsvFormat.readRows(file, hasHeader, rowType), keyIndices[0]);
  }

  public void eval(Object key) {
    if (key == null) {
      // SQL null = null never holds: a null lookup key matches nothing.
      return;
    }
    for (Row row : index.getOrDefault(key, Collections.emptyList())) {
      collect(row);
    }
  }

  // The lookup runner converts the collected rows with the declared output type, which is the
  // physical type of the table.
  @Override
  public TypeInference getTypeInference(DataTypeFactory typeFactory) {
    return TypeInference.newBuilder()
        .typedArguments(
            IntStream.of(keyIndices)
                .mapToObj(i -> rowDataType.getChildren().get(i))
                .toArray(DataType[]::new))
        .outputTypeStrategy(TypeStrategies.explicit(rowDataType))
        .build();
  }
}
