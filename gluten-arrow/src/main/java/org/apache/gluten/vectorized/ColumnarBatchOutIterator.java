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
package org.apache.gluten.vectorized;

import org.apache.gluten.backendsapi.BackendsApiManager;
import org.apache.gluten.columnarbatch.ColumnarBatches;
import org.apache.gluten.exception.GlutenException;
import org.apache.gluten.iterator.ClosableIterator;
import org.apache.gluten.runtime.Runtime;
import org.apache.gluten.runtime.RuntimeAware;
import org.apache.gluten.sql.shims.SparkShimLoader;

import org.apache.spark.SparkThrowable;
import org.apache.spark.sql.errors.NativeErrorTranslator;
import org.apache.spark.sql.errors.NativeQueryContexts;
import org.apache.spark.sql.vectorized.ColumnarBatch;

import java.io.IOException;

public class ColumnarBatchOutIterator extends ClosableIterator<ColumnarBatch>
    implements RuntimeAware {
  private final Runtime runtime;
  private final long iterHandle;
  private final NativeQueryContexts queryContexts;

  public ColumnarBatchOutIterator(Runtime runtime, long iterHandle) {
    this(runtime, iterHandle, null);
  }

  public ColumnarBatchOutIterator(
      Runtime runtime, long iterHandle, NativeQueryContexts queryContexts) {
    super();
    this.runtime = runtime;
    this.iterHandle = iterHandle;
    this.queryContexts = queryContexts;
  }

  @Override
  public long rtHandle() {
    return runtime.getHandle();
  }

  public long itrHandle() {
    return iterHandle;
  }

  private native boolean nativeHasNext(long iterHandle);

  private native long nativeNext(long iterHandle);

  private native long nativeSpill(long iterHandle, long size);

  private native void nativeClose(long iterHandle);

  private native boolean nativeAddIteratorSplits(
      long iterHandle, ColumnarBatchInIterator[] batchItr);

  private native void nativeNoMoreSplits(long iterHandle);

  private native void nativeRequestBarrier(long iterHandle);

  @Override
  public boolean hasNext0() throws IOException {
    return nativeHasNext(iterHandle);
  }

  @Override
  public ColumnarBatch next0() throws IOException {
    long batchHandle = nativeNext(iterHandle);
    if (batchHandle == -1L) {
      return null; // stream ended
    }
    return ColumnarBatches.create(batchHandle);
  }

  public long spill(long size) {
    if (!closed.get()) {
      return nativeSpill(iterHandle, size);
    } else {
      return 0L;
    }
  }

  /**
   * Add new iterator splits to the iterator as new inputs for processing. Note: File-based splits
   * are not supported.
   *
   * @param batchItr Array of iterators to add as splits
   * @return true if splits were added successfully, false otherwise
   * @throws IllegalStateException if the iterator is closed
   */
  public boolean addIteratorSplits(ColumnarBatchInIterator[] batchItr) {
    if (closed.get()) {
      throw new IllegalStateException("Cannot add splits to a closed iterator");
    }
    return nativeAddIteratorSplits(iterHandle, batchItr);
  }

  /**
   * Signal that no more splits will be added to the iterator. This is required for proper task
   * completion.
   *
   * @throws IllegalStateException if the iterator is closed
   */
  public void noMoreSplits() {
    if (closed.get()) {
      throw new IllegalStateException("Cannot call noMoreSplits on a closed iterator");
    }
    nativeNoMoreSplits(iterHandle);
  }

  /**
   * Request a barrier in the task execution. This signals the task to finish processing all
   * currently queued splits and drain all stateful operators before continuing. After calling this
   * method, continue calling next() to fetch results. When next() returns null and hasNext()
   * returns false, the barrier has been reached.
   *
   * <p>This enables task reuse and deterministic execution for workloads like AI training data
   * loading and real-time streaming processing.
   *
   * @throws IllegalStateException if the iterator is closed
   * @see <a href="https://facebookincubator.github.io/velox/develop/task-barrier.html">Velox Task
   *     Barrier Documentation</a>
   */
  public void requestBarrier() {
    if (closed.get()) {
      throw new IllegalStateException("Cannot call requestBarrier on a closed iterator");
    }
    nativeRequestBarrier(iterHandle);
  }

  @Override
  protected RuntimeException translateException(Exception e) {
    // A Spark exception whose cause is a native error was translated by a nested iterator, such as
    // the input of a shuffle, so it is returned as-is rather than nested in a GlutenException. Any
    // other Spark exception, such as one thrown by a Java input callback, is wrapped below.
    if (e instanceof SparkThrowable
        && e instanceof RuntimeException
        && e.getCause() instanceof GlutenException) {
      return (RuntimeException) e;
    }
    // The summary of the query context is rendered only here, when an error is translated.
    RuntimeException translated =
        NativeErrorTranslator.translate(
            e, queryContexts, SparkShimLoader.getSparkShims()::getQueryContextSummary);
    if (translated == null) {
      translated = BackendsApiManager.getIteratorApiInstance().translateNativeError(e);
    }
    if (translated != null) {
      return translated;
    }
    // A GlutenException raised by native/nested code is already translated; return it
    // as-is rather than nesting it in another GlutenException. Keep this after every more
    // specific translation: a GlutenException subclass that needs its own translation must
    // be matched above, or this check returns it untranslated.
    if (e instanceof GlutenException) {
      return (GlutenException) e;
    }
    return new GlutenException(e);
  }

  @Override
  public void close0() {
    // To make sure the outputted batches are still accessible after the iterator is closed.
    // TODO: Remove this API if we have other choice, e.g., hold the pools in native code.
    runtime.memoryManager().hold();
    nativeClose(iterHandle);
  }
}
