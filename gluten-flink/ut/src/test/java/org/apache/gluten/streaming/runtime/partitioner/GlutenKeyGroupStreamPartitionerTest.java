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
package org.apache.gluten.streaming.runtime.partitioner;

import org.apache.gluten.table.runtime.keyselector.GlutenKeySelector;

import io.github.zhztheplayer.velox4j.stateful.StatefulRecord;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.streaming.runtime.partitioner.KeyGroupStreamPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamElement;
import org.apache.flink.streaming.runtime.streamrecord.StreamElementSerializer;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.planner.plan.utils.KeySelectorUtil;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class GlutenKeyGroupStreamPartitionerTest {
  private static final int MAX_PARALLELISM = 128;

  private final InternalTypeInfo<RowData> rowType =
      InternalTypeInfo.ofFields(new IntType(), new VarCharType());
  private final TypeSerializer<RowData> rowSerializer =
      rowType.createSerializer(new ExecutionConfig());
  private final SerializationDelegate<StreamElement> delegate =
      new SerializationDelegate<>(new StreamElementSerializer<>(rowSerializer));

  @Test
  void routesRowDataLikeTheFlinkKeyGroupPartitioner() throws Exception {
    KeySelector<RowData, RowData> rowDataKeySelector = rowDataKeySelector();
    int parallelism = 4;
    GlutenKeyGroupStreamPartitioner glutenPartitioner =
        new GlutenKeyGroupStreamPartitioner(
            new GlutenKeySelector(), rowDataKeySelector, MAX_PARALLELISM);
    KeyGroupStreamPartitioner<RowData, RowData> flinkPartitioner =
        new KeyGroupStreamPartitioner<>(rowDataKeySelector, MAX_PARALLELISM);
    glutenPartitioner.setup(parallelism);
    flinkPartitioner.setup(parallelism);
    @SuppressWarnings("unchecked")
    SerializationDelegate<StreamRecord<RowData>> rowDataDelegate =
        (SerializationDelegate<StreamRecord<RowData>>) (SerializationDelegate<?>) delegate;
    @SuppressWarnings("unchecked")
    SerializationDelegate<StreamRecord<StatefulRecord>> statefulDelegate = statefulDelegate();

    for (int i = 0; i < 100; i++) {
      GenericRowData row = new GenericRowData(2);
      row.setField(0, i);
      row.setField(1, StringData.fromString("key" + i));
      delegate.setInstance(new StreamRecord<>(row));
      assertThat(glutenPartitioner.selectChannel(statefulDelegate))
          .isEqualTo(flinkPartitioner.selectChannel(rowDataDelegate));
    }
  }

  @Test
  void routesStatefulRecordByItsNativeKey() throws Exception {
    GlutenKeyGroupStreamPartitioner partitioner =
        new GlutenKeyGroupStreamPartitioner(
            new GlutenKeySelector(), rowDataKeySelector(), MAX_PARALLELISM);
    SerializationDelegate<StreamRecord<StatefulRecord>> statefulDelegate = statefulDelegate();

    for (int keyGroup : new int[] {0, 7, 127}) {
      delegate.setInstance(
          new StreamRecord<>(new StatefulRecord("exchange", 0L, 0L, false, keyGroup)));
      assertThat(partitioner.selectChannel(statefulDelegate)).isEqualTo(keyGroup);
    }
  }

  private KeySelector<RowData, RowData> rowDataKeySelector() {
    return KeySelectorUtil.getRowDataSelector(getClass().getClassLoader(), new int[] {1}, rowType);
  }

  @SuppressWarnings("unchecked")
  private SerializationDelegate<StreamRecord<StatefulRecord>> statefulDelegate() {
    return (SerializationDelegate<StreamRecord<StatefulRecord>>)
        (SerializationDelegate<?>) delegate;
  }
}
