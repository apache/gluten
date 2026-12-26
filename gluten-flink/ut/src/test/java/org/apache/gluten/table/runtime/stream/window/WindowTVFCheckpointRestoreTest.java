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
package org.apache.gluten.table.runtime.stream.window;

import org.apache.gluten.table.runtime.operators.WindowAggOperator;
import org.apache.gluten.table.runtime.stream.common.GlutenStreamingTestBase;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.operators.StreamOperatorFactory;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.api.Table;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.FlinkRuntimeException;

import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.flink.table.api.Expressions.$;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A keyed TUMBLE aggregate that runs in a vertex of its own (after the key-by shuffle) restores its
 * state when the job restarts from a checkpoint, as Flink's own window operator does: the
 * accumulators of the windows that have not fired yet, and the event-time progress that tells a
 * late row of a window that already fired.
 */
class WindowTVFCheckpointRestoreTest extends GlutenStreamingTestBase {

  /** One input row of the window aggregate. */
  public static class Event implements Serializable {
    private static final long serialVersionUID = 1L;

    public int k;
    public Timestamp ts;
    public long v;

    public Event() {}

    Event(int k, long tsMillis, long v) {
      this.k = k;
      this.ts = new Timestamp(tsMillis);
      this.v = v;
    }
  }

  /**
   * A scripted source of rows and watermarks (a {@link Long} item is a watermark). It emits the
   * first part of the script, waits for a checkpoint whose snapshot saw that part and that
   * completed, and then fails once. The restarted source resumes right after that part: the offset
   * is checkpointed with the same snapshot, so every item is emitted exactly once.
   */
  public static class FailOnceSource
      implements SourceFunction<Event>, CheckpointedFunction, CheckpointListener {
    private static final long serialVersionUID = 1L;

    /** The first run fails at the planned point; the restarted run does not. */
    static final AtomicBoolean FAIL_ONCE = new AtomicBoolean(true);

    /** How many times a source was restored from a checkpoint. */
    static final AtomicInteger RESTORED = new AtomicInteger();

    private final List<Object> script;
    private final int failAfter;

    // Set in initializeState(): a transient field initializer does not run when the source
    // is deserialized in the task.
    private transient volatile long offset;
    private transient volatile long snapshotWithFirstPart;
    private transient volatile long completedCheckpoint;
    private transient ListState<Long> offsetState;
    private volatile boolean running = true;

    FailOnceSource(List<Object> script, int failAfter) {
      this.script = script;
      this.failAfter = failAfter;
    }

    @Override
    public void run(SourceContext<Event> ctx) throws Exception {
      while (running && offset < failAfter) {
        emit(ctx);
      }
      // The checkpoint must see the first part in every operator, source and window aggregate
      // alike: the barrier reaches the window aggregate after the rows before it.
      long deadline = System.currentTimeMillis() + 60_000;
      while (completedCheckpoint < snapshotWithFirstPart) {
        if (System.currentTimeMillis() > deadline) {
          throw new FlinkRuntimeException("no checkpoint completed after the first part");
        }
        Thread.sleep(10);
      }
      if (FAIL_ONCE.compareAndSet(true, false)) {
        throw new FlinkRuntimeException("the planned failover of the checkpoint restore test");
      }
      while (running && offset < script.size()) {
        emit(ctx);
      }
    }

    private void emit(SourceContext<Event> ctx) throws Exception {
      Object item = script.get((int) offset);
      // The offset and the emitted item change together under the checkpoint lock, so a
      // snapshot never records an offset the downstream has not reached.
      synchronized (ctx.getCheckpointLock()) {
        if (item instanceof Event) {
          Event event = (Event) item;
          ctx.collectWithTimestamp(event, event.ts.getTime());
        } else {
          ctx.emitWatermark(new Watermark((Long) item));
        }
        offset++;
      }
    }

    @Override
    public void cancel() {
      running = false;
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
      if (offset >= failAfter && snapshotWithFirstPart == Long.MAX_VALUE) {
        snapshotWithFirstPart = context.getCheckpointId();
      }
      offsetState.update(Collections.singletonList(offset));
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
      offsetState =
          context
              .getOperatorStateStore()
              .getListState(new ListStateDescriptor<>("fail-once-source-offset", Long.class));
      offset = 0;
      snapshotWithFirstPart = Long.MAX_VALUE;
      completedCheckpoint = -1;
      if (context.isRestored()) {
        for (Long restored : offsetState.get()) {
          offset = restored;
        }
        RESTORED.incrementAndGet();
      }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
      completedCheckpoint = Math.max(completedCheckpoint, checkpointId);
    }
  }

  private static int countGlutenWindowAggregates(
      org.apache.flink.api.dag.Transformation<?> transformation, Set<Integer> visited) {
    if (!visited.add(transformation.getId())) {
      return 0;
    }
    int count = 0;
    if (transformation instanceof OneInputTransformation) {
      StreamOperatorFactory<?> factory =
          ((OneInputTransformation<?, ?>) transformation).getOperatorFactory();
      if (factory instanceof SimpleOperatorFactory
          && ((SimpleOperatorFactory<?>) factory).getOperator() instanceof WindowAggOperator) {
        count++;
      }
    }
    for (org.apache.flink.api.dag.Transformation<?> input : transformation.getInputs()) {
      count += countGlutenWindowAggregates(input, visited);
    }
    return count;
  }

  /** Collects the result rows in a static list, which outlives the failover. */
  public static class CollectSink extends RichSinkFunction<Row> {
    private static final long serialVersionUID = 1L;

    static final List<String> ROWS = Collections.synchronizedList(new ArrayList<>());

    @Override
    public void invoke(Row value, SinkFunction.Context context) {
      ROWS.add(value.toString());
    }
  }

  @Test
  void keyedTumbleRestoresAccumulatorsAndProgressAfterAFailover() throws Exception {
    StreamExecutionEnvironment env = env().getJavaEnv();
    env.setParallelism(2);
    env.enableCheckpointing(100L);
    env.setRestartStrategy(RestartStrategies.fixedDelayRestart(1, Duration.ZERO));
    StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
    tEnv.getConfig().getConfiguration().setString("table.local-time-zone", "UTC");
    tEnv.getConfig()
        .getConfiguration()
        .setString("table.optimizer.agg-phase-strategy", "ONE_PHASE");

    List<Object> script = new ArrayList<>();
    // Before the checkpoint: [0, 5000) fires with 10 + 20, and 40 lands in [5000, 10000).
    script.add(new Event(1, 1000, 10));
    script.add(new Event(1, 2000, 20));
    script.add(5000L);
    script.add(new Event(1, 6000, 40));
    int failAfter = script.size();
    // After the restart: 5 is late for the fired [0, 5000), and 50 joins 40 in [5000, 10000).
    script.add(new Event(1, 1500, 5));
    script.add(new Event(1, 7000, 50));
    script.add(10000L);

    DataStream<Event> stream =
        env.addSource(new FailOnceSource(script, failAfter)).setParallelism(1);
    Table src = tEnv.fromDataStream(stream, $("k"), $("ts").rowtime(), $("v"));
    tEnv.createTemporaryView("src", src);
    Table result =
        tEnv.sqlQuery(
            "SELECT k, window_start, window_end, SUM(v) AS s, COUNT(*) AS c "
                + "FROM TABLE(TUMBLE(TABLE src, DESCRIPTOR(ts), INTERVAL '5' SECOND)) "
                + "GROUP BY k, window_start, window_end");

    DataStream<Row> sinkInput = tEnv.toDataStream(result);
    // The aggregate under test is the gluten operator, not Flink's own window operator.
    assertThat(countGlutenWindowAggregates(sinkInput.getTransformation(), new HashSet<>()))
        .isEqualTo(1);

    CollectSink.ROWS.clear();
    FailOnceSource.FAIL_ONCE.set(true);
    FailOnceSource.RESTORED.set(0);
    sinkInput.addSink(new CollectSink());
    env.execute("keyed-tumble-failover");

    List<String> rows = new ArrayList<>(CollectSink.ROWS);
    Collections.sort(rows);
    assertThat(FailOnceSource.FAIL_ONCE).isFalse();
    assertThat(FailOnceSource.RESTORED.get()).isEqualTo(1);
    // The same rows a run without the failover produces: [0, 5000) once, with the two rows it
    // had when it fired; [5000, 10000) with the row from before and the row from after the
    // restart. A restored operator without its accumulators sums 50 here, without its progress
    // it emits [0, 5000) a second time with the late row.
    assertThat(rows)
        .withFailMessage(() -> "collected rows: " + rows)
        .containsExactly(
            "+I[1, 1970-01-01T00:00, 1970-01-01T00:00:05, 30, 2]",
            "+I[1, 1970-01-01T00:00:05, 1970-01-01T00:00:10, 90, 2]");
  }
}
