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
package org.apache.gluten.table.runtime.operators;

import org.apache.gluten.table.runtime.config.VeloxConnectorConfig;
import org.apache.gluten.table.runtime.config.VeloxQueryConfig;
import org.apache.gluten.table.runtime.metrics.SourceOperatorMetrics;
import org.apache.gluten.vectorized.FlinkRowToVLVectorConvertor;

import io.github.zhztheplayer.velox4j.connector.ConnectorSplit;
import io.github.zhztheplayer.velox4j.connector.ParallelSplit;
import io.github.zhztheplayer.velox4j.iterator.UpIterator;
import io.github.zhztheplayer.velox4j.plan.StatefulPlanNode;
import io.github.zhztheplayer.velox4j.query.Query;
import io.github.zhztheplayer.velox4j.query.SerialTask;
import io.github.zhztheplayer.velox4j.session.Session;
import io.github.zhztheplayer.velox4j.stateful.NativeCallbackTarget;
import io.github.zhztheplayer.velox4j.stateful.StatefulElement;
import io.github.zhztheplayer.velox4j.stateful.StatefulRecord;
import io.github.zhztheplayer.velox4j.stateful.StatefulWatermark;
import io.github.zhztheplayer.velox4j.stateful.StatefulWatermarkStatus;
import io.github.zhztheplayer.velox4j.type.RowType;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.table.data.RowData;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Gluten legacy source function, call velox plan to execute. It sends RowVector to downstream
 * instead of RowData to avoid data conversion.
 *
 * <p><b>Threading vs {@link GlutenOneInputOperator}:</b> Stream operators drain Velox on the Flink
 * task mailbox thread ({@code MailboxExecutor}). Legacy {@code SourceFunction} must drive {@link
 * SerialTask} and {@link SourceContext} on the dedicated source {@code run()} thread only. Native
 * {@link #onProcessingTime(long)} wakes that thread to check native timers.
 *
 * <p>Each native scan step and all output it produces share the Flink checkpoint lock so a
 * checkpoint cannot save connector offsets ahead of the records sent downstream.
 */
public class GlutenSourceFunction<OUT> extends RichParallelSourceFunction<OUT>
    implements CheckpointedFunction, NativeCallbackTarget {
  private static final Logger LOG = LoggerFactory.getLogger(GlutenSourceFunction.class);
  private static final long EMPTY_POLL_DELAY_NANOS = TimeUnit.MILLISECONDS.toNanos(1);

  private final StatefulPlanNode planNode;
  private final Map<String, RowType> outputTypes;
  private final String id;
  private final ConnectorSplit split;
  private volatile boolean isRunning = true;

  private GlutenSessionResource sessionResource;
  private Query query;
  private SerialTask task;
  private SourceOperatorMetrics metrics;
  private final Class<OUT> outClass;
  private transient ListState<String> checkpointState;
  private transient String[] restoredCheckpointRecords = new String[0];

  private transient volatile Thread sourceThread;
  // Written and checked under the SourceContext checkpoint lock.
  private transient boolean sourceFailed;

  public GlutenSourceFunction(
      StatefulPlanNode planNode,
      Map<String, RowType> outputTypes,
      String id,
      ConnectorSplit split,
      Class<OUT> outClass) {
    this.planNode = planNode;
    this.outputTypes = outputTypes;
    this.id = id;
    this.split = split;
    this.outClass = outClass;
  }

  public StatefulPlanNode getPlanNode() {
    return planNode;
  }

  public Map<String, RowType> getOutputTypes() {
    return outputTypes;
  }

  public String getId() {
    return id;
  }

  public ConnectorSplit getConnectorSplit() {
    return split;
  }

  @Override
  public void open(Configuration parameters) throws Exception {
    initSession();
  }

  @Override
  public void run(SourceContext<OUT> sourceContext) throws Exception {
    Thread currentThread = Thread.currentThread();
    sourceThread = currentThread;
    try {
      while (isRunning && !currentThread.isInterrupted()) {
        boolean emitted = false;
        synchronized (sourceContext.getCheckpointLock()) {
          if (!isRunning) {
            return;
          }
          try {
            UpIterator.State state = task.advance();
            while (state == UpIterator.State.AVAILABLE) {
              processAvailableElement(sourceContext);
              emitted = true;
              state = task.advance();
            }
            if (state == UpIterator.State.FINISHED) {
              return;
            }
          } catch (RuntimeException | Error failure) {
            sourceFailed = true;
            throw failure;
          }
        }
        metrics.updateMetrics(task, id);
        if (!emitted && isRunning) {
          // The JNI waitFor() call can advance the scan, so only advance under the lock.
          LockSupport.parkNanos(this, EMPTY_POLL_DELAY_NANOS);
        }
      }
    } finally {
      sourceThread = null;
    }
  }

  @Override
  public void onProcessingTime(long timestamp) {
    LockSupport.unpark(sourceThread);
  }

  /** Processes an available element from the task, handling records and watermarks. */
  private void processAvailableElement(SourceContext<OUT> sourceContext) {
    StatefulElement element = task.statefulGet();
    try {
      if (element.isRecord()) {
        processRecord(sourceContext, element.asRecord());
      } else if (element.isWatermark()) {
        processWatermark(sourceContext, element.asWatermark());
      } else if (element.isWatermarkStatus()) {
        processWatermarkStatus(sourceContext, element.asWatermarkStatus());
      } else {
        LOG.debug("Ignoring element that is neither record, watermark, nor watermark status");
      }
    } finally {
      element.close();
    }
  }

  /** Strategy for collecting a StatefulRecord into the source context. */
  private interface OutputHandler<OUT> {
    void collect(SourceContext<OUT> sourceContext, StatefulRecord record);
  }
  /** Returns the appropriate OutputHandler based on the configured output class. */
  private OutputHandler<OUT> getOutputHandler() {
    if (isRowDataOutput()) {
      return this::collectAsRowData;
    }
    if (isStatefulRecordOutput()) {
      return this::collectAsStatefulRecord;
    }
    throw unsupportedOutputException();
  }
  /** Creates an exception for unsupported output class configurations. */
  private UnsupportedOperationException unsupportedOutputException() {
    return new UnsupportedOperationException("Unsupported output class: " + outClass.getName());
  }
  /** Processes a StatefulRecord and collects it to the source context. */
  private void processRecord(SourceContext<OUT> sourceContext, StatefulRecord record) {
    OutputHandler handler = getOutputHandler();
    handler.collect(sourceContext, record);
  }

  /** Processes a watermark and emits it to the source context. */
  private void processWatermark(SourceContext<OUT> sourceContext, StatefulWatermark watermark) {
    sourceContext.emitWatermark(new Watermark(watermark.getTimestamp()));
  }

  /** Processes a watermark status and notifies the source context about idleness. */
  private void processWatermarkStatus(
      SourceContext<OUT> sourceContext, StatefulWatermarkStatus status) {
    if (status.isIdle()) {
      sourceContext.markAsTemporarilyIdle();
    }
    // ACTIVE: no explicit action needed; the source context will resume
    // activity tracking when the next record or watermark is emitted.
  }

  /** Collects a StatefulRecord as RowData by converting the RowVector. */
  private void collectAsRowData(SourceContext<OUT> sourceContext, StatefulRecord record) {
    List<RowData> rows =
        FlinkRowToVLVectorConvertor.toRowData(
            record.getRowVector(), sessionResource.getAllocator(), outputTypes.get(id));
    for (RowData row : rows) {
      sourceContext.collect((OUT) row);
    }
  }

  /** Collects a StatefulRecord directly without conversion. */
  private void collectAsStatefulRecord(SourceContext<OUT> sourceContext, StatefulRecord record) {
    sourceContext.collect((OUT) record);
  }

  private boolean isRowDataOutput() {
    return outClass.isAssignableFrom(RowData.class);
  }

  private boolean isStatefulRecordOutput() {
    return outClass.isAssignableFrom(StatefulRecord.class);
  }

  @Override
  public void cancel() {
    isRunning = false;
    LockSupport.unpark(sourceThread);
  }

  @Override
  public void close() throws Exception {
    isRunning = false;
    GlutenCloseables.runWithCleanup(
        () -> {
          if (task != null) {
            task.unbindNativeCallbackTarget();
          }
        },
        () -> {
          if (task != null) {
            task.close();
            task = null;
          }
        },
        () -> {
          if (sessionResource != null) {
            GlutenTaskSessionContext.unregisterSessionResource(id);
            sessionResource.close();
            sessionResource = null;
          }
        });
  }

  @Override
  public void snapshotState(FunctionSnapshotContext context) throws Exception {
    if (sourceFailed) {
      throw new IllegalStateException("Cannot checkpoint a failed native source batch");
    }
    checkpointState.clear();
    String[] checkpointRecords = this.task.snapshotState(context.getCheckpointId());
    for (String checkpointRecord : checkpointRecords) {
      checkpointState.add(checkpointRecord);
    }
  }

  @Override
  public void initializeState(FunctionInitializationContext context) throws Exception {
    checkpointState =
        context
            .getOperatorStateStore()
            .getListState(
                new ListStateDescriptor<>("gluten-native-source-checkpoint", String.class));
    if (context.isRestored()) {
      List<String> records = new ArrayList<>();
      for (String checkpointRecord : checkpointState.get()) {
        records.add(checkpointRecord);
      }
      restoredCheckpointRecords = records.toArray(new String[0]);
    }
    initSession();
    this.task.initializeState(0, null, restoredCheckpointRecords);
  }

  public String[] notifyCheckpointComplete(long checkpointId) throws Exception {
    // TODO: notify velox
    return this.task.notifyCheckpointComplete(checkpointId);
  }

  public void notifyCheckpointAborted(long checkpointId) throws Exception {
    // TODO: notify velox
    this.task.notifyCheckpointAborted(checkpointId);
  }

  private void initSession() {
    if (sessionResource != null) {
      return;
    }

    ConnectorSplit activeSplit = split;
    int totalParallelism = getRuntimeContext().getNumberOfParallelSubtasks();
    int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();
    if (split instanceof ParallelSplit) {
      activeSplit = ((ParallelSplit) split).getSubtaskSplit(subtaskIndex, totalParallelism);
    }

    sessionResource = new GlutenSessionResource();
    GlutenTaskSessionContext.addSessionResource(id, sessionResource);
    Session session = sessionResource.getSession();
    query =
        new Query(
            planNode,
            VeloxQueryConfig.getSourceConfig(getRuntimeContext()),
            VeloxConnectorConfig.getConfig(getRuntimeContext()));
    task = session.queryOps().execute(query);
    task.bindNativeCallbackTarget(this);
    task.addSplit(id, activeSplit);
    task.noMoreSplits(id);
    metrics = new SourceOperatorMetrics(getRuntimeContext().getMetricGroup());
  }
}
