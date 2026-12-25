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

import io.github.zhztheplayer.velox4j.stateful.StatefulRecord;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.runtime.io.network.api.writer.SubtaskStateMapper;
import org.apache.flink.runtime.plugable.SerializationDelegate;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.runtime.partitioner.ConfigurableStreamPartitioner;
import org.apache.flink.streaming.runtime.partitioner.StreamPartitioner;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Preconditions;

import java.util.Objects;

/**
 * Partitioner selects the target channel based on the key group index.
 *
 * @param <T> Type of the elements in the Stream being partitioned
 */
@Internal
public class GlutenKeyGroupStreamPartitioner extends StreamPartitioner<StatefulRecord>
    implements ConfigurableStreamPartitioner {
  private static final long serialVersionUID = 1L;

  private final KeySelector<StatefulRecord, Integer> keySelector;

  // An exchange carries RowData instead of StatefulRecord when the consuming vertex does not
  // start with a gluten operator; those records are routed exactly as Flink's own partitioner
  // does, so that downstream keyed state finds its key groups.
  private final KeySelector<RowData, ?> rowDataKeySelector;

  private int maxParallelism;

  public GlutenKeyGroupStreamPartitioner(
      KeySelector<StatefulRecord, Integer> keySelector,
      KeySelector<RowData, ?> rowDataKeySelector,
      int maxParallelism) {
    Preconditions.checkArgument(maxParallelism > 0, "Number of key-groups must be > 0!");
    this.keySelector = Preconditions.checkNotNull(keySelector);
    this.rowDataKeySelector = Preconditions.checkNotNull(rowDataKeySelector);
    this.maxParallelism = maxParallelism;
  }

  public int getMaxParallelism() {
    return maxParallelism;
  }

  @Override
  public int selectChannel(SerializationDelegate<StreamRecord<StatefulRecord>> record) {
    try {
      Object value = record.getInstance().getValue();
      if (value instanceof StatefulRecord) {
        return keySelector.getKey((StatefulRecord) value);
      }
      return KeyGroupRangeAssignment.assignKeyToParallelOperator(
          rowDataKeySelector.getKey((RowData) value), maxParallelism, numberOfChannels);
    } catch (Exception e) {
      throw new RuntimeException(
          "Could not extract key from " + record.getInstance().getValue(), e);
    }
  }

  @Override
  public SubtaskStateMapper getDownstreamSubtaskStateMapper() {
    return SubtaskStateMapper.RANGE;
  }

  @Override
  public StreamPartitioner<StatefulRecord> copy() {
    return this;
  }

  @Override
  public boolean isPointwise() {
    return false;
  }

  @Override
  public String toString() {
    return "GlutenHASH";
  }

  @Override
  public void configure(int maxParallelism) {
    KeyGroupRangeAssignment.checkParallelismPreconditions(maxParallelism);
    this.maxParallelism = maxParallelism;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    if (!super.equals(o)) {
      return false;
    }
    final GlutenKeyGroupStreamPartitioner that = (GlutenKeyGroupStreamPartitioner) o;
    return maxParallelism == that.maxParallelism
        && keySelector.equals(that.keySelector)
        && rowDataKeySelector.equals(that.rowDataKeySelector);
  }

  @Override
  public int hashCode() {
    return Objects.hash(super.hashCode(), keySelector, rowDataKeySelector, maxParallelism);
  }
}
