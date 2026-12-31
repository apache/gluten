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

import org.apache.gluten.columnarbatch.ColumnarBatchJniWrapper;
import org.apache.gluten.columnarbatch.ColumnarBatches;
import org.apache.gluten.columnarbatch.VeloxColumnarBatches;
import org.apache.gluten.runtime.Runtime;
import org.apache.gluten.runtime.RuntimeAware;

import com.google.common.base.Preconditions;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarBatch;

import java.util.Objects;
import java.util.function.LongUnaryOperator;

/**
 * Compiles one serialized Substrait ExtendedExpression using a Velox runtime's session settings.
 *
 * <p>Not thread-safe. Use only within the runtime's task-resource scope. Close the evaluator,
 * prepared inputs and all returned batches before that scope ends; the runtime also reclaims
 * unclosed native handles. Inputs are borrowed and are never closed or converted by this class.
 * Velox may retain input buffers during evaluation. If an input batch comes from another runtime,
 * close this evaluator, prepared inputs and returned batches before the source runtime releases its
 * memory pools. Returned batches are independently closeable and remain valid after later
 * evaluations or evaluator closure while their runtime and input memory pools remain alive.
 */
public final class VeloxExpressionEvaluator implements AutoCloseable, RuntimeAware {
  private static final long CLOSED = -1L;

  /**
   * Owns validated native input independently of its source batch and evaluator.
   *
   * <p>May be reused by schema-compatible evaluators in the same runtime, including after the
   * creating evaluator is closed. Do not mutate the source vectors, buffers, schema or row count
   * while reusing this handle. The source memory pools and runtime must remain alive. Closing the
   * handle does not close previously returned result batches.
   */
  public static final class PreparedInput implements AutoCloseable {
    private final VeloxExpressionEvaluator owner;
    private long handle;

    private PreparedInput(VeloxExpressionEvaluator owner, long handle) {
      this.owner = owner;
      this.handle = handle;
    }

    @Override
    public void close() {
      if (handle == CLOSED) {
        return;
      }
      owner.nativeClose(handle);
      handle = CLOSED;
    }

    private void checkOpen() {
      Preconditions.checkState(handle != CLOSED, "Prepared input is closed");
    }
  }

  private final Runtime runtime;
  private long handle;

  private VeloxExpressionEvaluator(Runtime runtime, byte[] expression) {
    this.runtime = Objects.requireNonNull(runtime, "Runtime must not be null");
    Objects.requireNonNull(expression, "ExtendedExpression must not be null");
    Preconditions.checkArgument(expression.length > 0, "ExtendedExpression must not be empty");
    handle = nativeCreate(expression);
  }

  public static VeloxExpressionEvaluator create(Runtime runtime, byte[] expression) {
    return new VeloxExpressionEvaluator(runtime, expression);
  }

  @Override
  public long rtHandle() {
    return runtime.getHandle();
  }

  /**
   * Validates and prepares all logical input rows. Unloaded lazy vectors are rejected; callers must
   * materialize them before preparing the input.
   *
   * <p>Differing nested names may require a copy. The returned batch must be closed independently,
   * even when preparation can reuse the input's native vectors. Evaluating this batch repeats
   * validation. Use {@link #prepare(ColumnarBatch)} to exclude validation from repeated evaluation.
   */
  public ColumnarBatch prepareInput(ColumnarBatch input) {
    checkOpen();
    final long prepared = withInput(input, batch -> nativePrepareInput(handle, batch));
    if (input.numCols() == 0) {
      // Zero-column Java batches have no indicator vector to own the native handle.
      ColumnarBatchJniWrapper.close(prepared);
      return new ColumnarBatch(new ColumnVector[0], input.numRows());
    }
    return ColumnarBatches.create(prepared);
  }

  /**
   * Validates and normalizes input once, outside benchmark timing. Unloaded lazy vectors are
   * rejected; callers must materialize them before preparing the input.
   *
   * <p>Pass the returned handle to {@link #evaluate(PreparedInput)} to skip repeated preparation.
   * This does not disable expression-result memoization; function-execution benchmarks must disable
   * dictionary memoization in the runtime's query settings.
   */
  public PreparedInput prepare(ColumnarBatch input) {
    checkOpen();
    return new PreparedInput(this, withInput(input, batch -> nativePrepare(handle, batch)));
  }

  /** Evaluates the compiled expression, preparing the input on demand if necessary. */
  public ColumnarBatch evaluate(ColumnarBatch input) {
    checkOpen();
    return ColumnarBatches.create(withInput(input, batch -> nativeEvaluate(handle, batch)));
  }

  /**
   * Clears cached string-encoding metadata on a prepared input's top-level string columns and their
   * backing vectors.
   *
   * <p>This does not modify input values and makes string expressions recompute encoding metadata
   * on the next evaluation. Returns true only if every row of every top-level string column had
   * cached metadata before invalidation.
   */
  public boolean invalidateStringEncodingForBenchmark(PreparedInput input) {
    checkOpen();
    Objects.requireNonNull(input, "Prepared input must not be null");
    input.checkOpen();
    Preconditions.checkArgument(
        rtHandle() == input.owner.rtHandle(), "Prepared input belongs to a different runtime");
    return nativeInvalidatePreparedStringEncoding(handle, input.handle);
  }

  /** Evaluates compatible input from the same runtime without repeating preparation. */
  public ColumnarBatch evaluate(PreparedInput input) {
    checkOpen();
    Objects.requireNonNull(input, "Prepared input must not be null");
    input.checkOpen();
    Preconditions.checkArgument(
        rtHandle() == input.owner.rtHandle(), "Prepared input belongs to a different runtime");
    return ColumnarBatches.create(nativeEvaluatePrepared(handle, input.handle));
  }

  @Override
  public void close() {
    if (handle == CLOSED) {
      return;
    }
    nativeClose(handle);
    handle = CLOSED;
  }

  private void checkOpen() {
    Preconditions.checkState(handle != CLOSED, "Expression evaluator is closed");
  }

  private long withInput(ColumnarBatch input, LongUnaryOperator action) {
    Objects.requireNonNull(input, "Input batch must not be null");
    ColumnarBatches.checkOffloaded(input);
    VeloxColumnarBatches.checkVeloxBatch(input);
    if (input.numCols() != 0) {
      return action.applyAsLong(ColumnarBatches.getNativeHandle("velox", input));
    }
    final long batch = ColumnarBatchJniWrapper.create(runtime).getForEmptySchema(input.numRows());
    try {
      return action.applyAsLong(batch);
    } finally {
      ColumnarBatchJniWrapper.close(batch);
    }
  }

  private native long nativeCreate(byte[] expression);

  private native long nativePrepareInput(long evaluatorHandle, long batchHandle);

  private native long nativePrepare(long evaluatorHandle, long batchHandle);

  private native long nativeEvaluate(long evaluatorHandle, long batchHandle);

  private native long nativeEvaluatePrepared(long evaluatorHandle, long preparedHandle);

  private native boolean nativeInvalidatePreparedStringEncoding(
      long evaluatorHandle, long preparedHandle);

  private native void nativeClose(long evaluatorHandle);
}
