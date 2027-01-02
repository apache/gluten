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

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.table.factories.DynamicTableSourceFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.DataType;

import java.util.HashSet;
import java.util.Set;

/** The factory of the 'lookup-csv' connector: a bounded CSV file keyed by one column. */
public final class LookupCsvTableFactory implements DynamicTableSourceFactory {

  public static final String IDENTIFIER = "lookup-csv";

  public static final ConfigOption<String> PATH =
      ConfigOptions.key("path")
          .stringType()
          .noDefaultValue()
          .withDescription("The CSV file of the bounded lookup table.");

  public static final ConfigOption<Boolean> HEADER =
      ConfigOptions.key("header")
          .booleanType()
          .defaultValue(false)
          .withDescription("Whether the file starts with a header line.");

  @Override
  public String factoryIdentifier() {
    return IDENTIFIER;
  }

  @Override
  public Set<ConfigOption<?>> requiredOptions() {
    final Set<ConfigOption<?>> options = new HashSet<>();
    options.add(PATH);
    return options;
  }

  @Override
  public Set<ConfigOption<?>> optionalOptions() {
    final Set<ConfigOption<?>> options = new HashSet<>();
    options.add(HEADER);
    return options;
  }

  @Override
  public LookupCsvTableSource createDynamicTableSource(Context context) {
    final FactoryUtil.FactoryHelper factoryHelper =
        FactoryUtil.createTableFactoryHelper(this, context);
    factoryHelper.validate();
    final DataType rowDataType = context.getPhysicalRowDataType();
    return new LookupCsvTableSource(
        factoryHelper.getOptions().get(PATH), factoryHelper.getOptions().get(HEADER), rowDataType);
  }
}
