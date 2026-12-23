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

import org.apache.gluten.columnarbatch.ColumnarBatches;
import org.apache.gluten.columnarbatch.VeloxColumnarBatches;
import org.apache.gluten.exception.GlutenException;
import org.apache.gluten.execution.RowToVeloxColumnarExec;
import org.apache.gluten.memory.arrow.alloc.ArrowBufferAllocators;
import org.apache.gluten.runtime.Runtime;
import org.apache.gluten.runtime.Runtimes;
import org.apache.gluten.test.VeloxBackendTestBase;

import io.substrait.proto.Expression;
import io.substrait.proto.ExtendedExpression;
import io.substrait.proto.Type;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.vectorized.ColumnVector;
import org.apache.spark.sql.vectorized.ColumnarBatch;
import org.apache.spark.task.TaskResources$;
import org.apache.spark.unsafe.types.UTF8String;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import scala.collection.JavaConverters;

@RunWith(Parameterized.class)
public class VeloxExpressionEvaluatorTest extends VeloxBackendTestBase {
  @Parameterized.Parameters(name = "simplified={0}")
  public static Collection<Object[]> modes() {
    return Arrays.asList(new Object[][] {{false}, {true}});
  }

  private final boolean simplified;

  public VeloxExpressionEvaluatorTest(boolean simplified) {
    this.simplified = simplified;
  }

  @Test
  public void repeatedEvaluationKeepsIndependentOutputs() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          try (ColumnarBatch input = stringInput("first  ", null, "", "second ");
              VeloxExpressionEvaluator evaluator =
                  VeloxExpressionEvaluator.create(runtime("repeat"), rtrimExpression());
              ColumnarBatch prepared = evaluator.prepareInput(input);
              ColumnarBatch first = evaluator.evaluate(prepared);
              ColumnarBatch second = evaluator.evaluate(prepared)) {
            Assert.assertNotEquals(
                ColumnarBatches.getNativeHandle("velox", input),
                ColumnarBatches.getNativeHandle("velox", prepared));
            Assert.assertNotEquals(
                ColumnarBatches.getNativeHandle("velox", first),
                ColumnarBatches.getNativeHandle("velox", second));
            try (ColumnarBatch otherInput = stringInput("different", "rows", null);
                ColumnarBatch otherOutput = evaluator.evaluate(otherInput)) {
              assertStrings(otherOutput, "different", "rows", null);
            }
            evaluator.close();
            evaluator.close();
            assertStrings(first, "first", null, "", "second");
            assertStrings(second, "first", null, "", "second");
            assertStrings(input, "first  ", null, "", "second ");
          }
          return null;
        });
  }

  @Test
  public void invalidatesStringEncodingBeforeRepeatedEvaluation() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          try (ColumnarBatch input = stringInput("ascii", "again");
              VeloxExpressionEvaluator evaluator =
                  VeloxExpressionEvaluator.create(runtime("ascii"), upperExpression())) {
            try (VeloxExpressionEvaluator.PreparedInput prepared = evaluator.prepare(input)) {
              if (!simplified) {
                Assert.assertFalse(evaluator.invalidateStringEncodingForBenchmark(prepared));
              }
              try (ColumnarBatch first = evaluator.evaluate(prepared)) {
                assertStrings(first, "ASCII", "AGAIN");
              }
              Assert.assertEquals(
                  !simplified, evaluator.invalidateStringEncodingForBenchmark(prepared));
              Assert.assertFalse(evaluator.invalidateStringEncodingForBenchmark(prepared));
              try (ColumnarBatch second = evaluator.evaluate(prepared)) {
                assertStrings(second, "ASCII", "AGAIN");
              }
            }
          }
          return null;
        });
  }

  @Test
  public void preparedBatchSurvivesInputClosure() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          try (VeloxExpressionEvaluator evaluator =
              VeloxExpressionEvaluator.create(runtime("prepare"), rtrimExpression())) {
            final ColumnarBatch prepared;
            try (ColumnarBatch input = stringInput("kept ", null)) {
              prepared = evaluator.prepareInput(input);
            }
            try (ColumnarBatch owned = prepared;
                ColumnarBatch output = evaluator.evaluate(owned)) {
              assertStrings(output, "kept", null);
            }
            try (ColumnarBatch input = stringInput("again ");
                ColumnarBatch output = evaluator.evaluate(input)) {
              assertStrings(output, "again");
            }
          }
          return null;
        });
  }

  @Test
  public void preparedHandlesOutliveSourceBatchAndCreatingEvaluator() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          final Runtime runtime = runtime("prepared-handle");
          final ExtendedExpression.Builder selection = rtrimExpressionBuilder().clearExtensions();
          selection
              .getReferredExprBuilder(0)
              .getExpressionBuilder()
              .getSelectionBuilder()
              .getDirectReferenceBuilder()
              .getStructFieldBuilder()
              .setField(0);
          try (VeloxExpressionEvaluator creator =
                  VeloxExpressionEvaluator.create(runtime, rtrimExpression());
              VeloxExpressionEvaluator reader =
                  VeloxExpressionEvaluator.create(runtime, selection.build().toByteArray())) {
            final VeloxExpressionEvaluator.PreparedInput prepared;
            try (ColumnarBatch input = stringInput("first  ", null, "second ")) {
              prepared = creator.prepare(input);
            }
            try (VeloxExpressionEvaluator.PreparedInput owned = prepared;
                ColumnarBatch first = creator.evaluate(owned)) {
              creator.close();
              try (ColumnarBatch second = reader.evaluate(owned)) {
                Assert.assertNotEquals(
                    ColumnarBatches.getNativeHandle("velox", first),
                    ColumnarBatches.getNativeHandle("velox", second));
                reader.close();
                owned.close();
                owned.close();
                ColumnarBatches.checkOffloaded(first);
                ColumnarBatches.checkOffloaded(second);
                assertStrings(first, "first", null, "second");
                assertStrings(second, "first  ", null, "second ");
              }
            }
          }
          return null;
        });
  }

  @Test
  public void preparedHandlesRejectForeignRuntimesAndIncompatibleSchemas() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          final Runtime runtime = runtime("prepared-validation");
          final ExtendedExpression.Builder integerSelection =
              rtrimExpressionBuilder().clearExtensions();
          integerSelection
              .getBaseSchemaBuilder()
              .getStructBuilder()
              .getTypesBuilder(0)
              .setI32(Type.I32.getDefaultInstance());
          integerSelection
              .getReferredExprBuilder(0)
              .getExpressionBuilder()
              .getSelectionBuilder()
              .getDirectReferenceBuilder()
              .getStructFieldBuilder()
              .setField(0);
          try (VeloxExpressionEvaluator evaluator =
                  VeloxExpressionEvaluator.create(runtime, rtrimExpression());
              VeloxExpressionEvaluator foreign =
                  VeloxExpressionEvaluator.create(runtime("foreign-runtime"), rtrimExpression());
              VeloxExpressionEvaluator incompatible =
                  VeloxExpressionEvaluator.create(runtime, integerSelection.build().toByteArray());
              ColumnarBatch input = stringInput("healthy ");
              VeloxExpressionEvaluator.PreparedInput prepared = evaluator.prepare(input)) {
            Assert.assertThrows(IllegalArgumentException.class, () -> foreign.evaluate(prepared));
            assertNativeError(
                () -> incompatible.evaluate(prepared), "Prepared input schema mismatch");
            try (ColumnarBatch output = evaluator.evaluate(prepared)) {
              assertStrings(output, "healthy");
            }
            prepared.close();
            prepared.close();
            Assert.assertThrows(IllegalStateException.class, () -> evaluator.evaluate(prepared));
            try (ColumnarBatch output = evaluator.evaluate(input)) {
              assertStrings(output, "healthy");
            }
          }
          return null;
        });
  }

  @Test
  public void emptyTypedBatchesSupportBothPreparationApis() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          try (ColumnarBatch source = stringInput("unused");
              ColumnarBatch empty = VeloxColumnarBatches.slice(source, 0, 0);
              VeloxExpressionEvaluator evaluator =
                  VeloxExpressionEvaluator.create(runtime("empty"), rtrimExpression());
              ColumnarBatch legacy = evaluator.prepareInput(empty);
              VeloxExpressionEvaluator.PreparedInput prepared = evaluator.prepare(empty);
              ColumnarBatch first = evaluator.evaluate(legacy);
              ColumnarBatch second = evaluator.evaluate(prepared)) {
            Assert.assertEquals(0, first.numRows());
            Assert.assertEquals(1, first.numCols());
            Assert.assertEquals(0, second.numRows());
            Assert.assertEquals(1, second.numCols());
          }
          return null;
        });
  }

  @Test
  public void malformedExpressionsFailWithoutPoisoningRuntime() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          final Runtime runtime = runtime("invalid-expression");
          Assert.assertThrows(
              NullPointerException.class,
              () -> VeloxExpressionEvaluator.create(null, rtrimExpression()));
          Assert.assertThrows(
              NullPointerException.class, () -> VeloxExpressionEvaluator.create(runtime, null));
          Assert.assertThrows(
              IllegalArgumentException.class,
              () -> VeloxExpressionEvaluator.create(runtime, new byte[0]));
          assertNativeError(
              () -> VeloxExpressionEvaluator.create(runtime, new byte[] {(byte) 0x80}),
              "Invalid ExtendedExpression");
          assertNativeError(
              () ->
                  VeloxExpressionEvaluator.create(
                      runtime,
                      ExtendedExpression.newBuilder()
                          .setBaseSchema(io.substrait.proto.NamedStruct.getDefaultInstance())
                          .build()
                          .toByteArray()),
              "requires base_schema");
          final ExtendedExpression.Builder unsupported = rtrimExpressionBuilder();
          unsupported
              .getReferredExprBuilder(0)
              .getExpressionBuilder()
              .setWindowFunction(Expression.WindowFunction.getDefaultInstance());
          assertNativeError(
              () -> VeloxExpressionEvaluator.create(runtime, unsupported.build().toByteArray()),
              "Unsupported scalar expression");
          try (VeloxExpressionEvaluator evaluator =
                  VeloxExpressionEvaluator.create(runtime, rtrimExpression());
              ColumnarBatch input = stringInput("healthy ");
              ColumnarBatch output = evaluator.evaluate(input)) {
            assertStrings(output, "healthy");
          }
          return null;
        });
  }

  @Test
  public void inputFailuresAreRecoverableAndDoNotConsumeBatches() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          try (VeloxExpressionEvaluator evaluator =
              VeloxExpressionEvaluator.create(runtime("invalid-input"), rtrimExpression())) {
            Assert.assertThrows(
                NullPointerException.class, () -> evaluator.evaluate((ColumnarBatch) null));
            Assert.assertThrows(NullPointerException.class, () -> evaluator.prepareInput(null));
            Assert.assertThrows(NullPointerException.class, () -> evaluator.prepare(null));
            Assert.assertThrows(
                NullPointerException.class,
                () -> evaluator.evaluate((VeloxExpressionEvaluator.PreparedInput) null));
            try (ColumnarBatch emptySchema = new ColumnarBatch(new ColumnVector[0], 3)) {
              assertNativeError(() -> evaluator.prepareInput(emptySchema), "schema mismatch");
              assertNativeError(() -> evaluator.prepare(emptySchema), "schema mismatch");
              assertNativeError(() -> evaluator.evaluate(emptySchema), "schema mismatch");
            }
            final List<InternalRow> rows =
                Arrays.asList(
                    new GenericInternalRow(new Object[] {UTF8String.fromString("arrow ")}));
            try (ColumnarBatch arrow =
                ArrowColumnVectors.fromRows(
                    StructType.fromDDL("value string"),
                    JavaConverters.asScalaIterator(rows.iterator()),
                    ArrowBufferAllocators.contextInstance())) {
              Assert.assertThrows(
                  IllegalArgumentException.class, () -> evaluator.prepareInput(arrow));
              Assert.assertThrows(IllegalArgumentException.class, () -> evaluator.evaluate(arrow));
              Assert.assertThrows(IllegalArgumentException.class, () -> evaluator.prepare(arrow));
              Assert.assertEquals("arrow ", arrow.column(0).getUTF8String(0).toString());
              ColumnarBatches.offload(ArrowBufferAllocators.contextInstance(), arrow);
              Assert.assertThrows(
                  IllegalArgumentException.class, () -> evaluator.prepareInput(arrow));
              Assert.assertThrows(IllegalArgumentException.class, () -> evaluator.evaluate(arrow));
              Assert.assertThrows(IllegalArgumentException.class, () -> evaluator.prepare(arrow));
              assertStrings(arrow, "arrow ");
            }
            try (ColumnarBatch wrong =
                RowToVeloxColumnarExec.toColumnarBatchIterator(
                        JavaConverters.asScalaIterator(
                            Arrays.<InternalRow>asList(new GenericInternalRow(new Object[] {7}))
                                .iterator()),
                        StructType.fromDDL("value int"),
                        1,
                        Long.MAX_VALUE)
                    .next()) {
              assertNativeError(() -> evaluator.prepareInput(wrong), "schema mismatch");
              assertNativeError(() -> evaluator.evaluate(wrong), "schema mismatch");
              assertNativeError(() -> evaluator.prepare(wrong), "schema mismatch");
            }
            try (ColumnarBatch input = stringInput("still healthy ");
                ColumnarBatch output = evaluator.evaluate(input)) {
              assertStrings(output, "still healthy");
            }
          }
          return null;
        });
  }

  @Test
  public void nativeEvaluationFailureDoesNotPoisonEvaluator() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          final ExtendedExpression.Builder expression = rtrimExpressionBuilder().clearExtensions();
          final Expression.Builder value =
              expression.getReferredExprBuilder(0).getExpressionBuilder();
          final Expression input = value.getScalarFunction().getArguments(0).getValue();
          final Expression.Cast.Builder cast = value.getCastBuilder();
          cast.setInput(input);
          cast.getTypeBuilder().setI32(Type.I32.getDefaultInstance());
          cast.setFailureBehavior(Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION);
          try (VeloxExpressionEvaluator evaluator =
                  VeloxExpressionEvaluator.create(
                      runtime("cast"), expression.build().toByteArray());
              ColumnarBatch invalid = stringInput("not-an-integer");
              ColumnarBatch valid = stringInput("42");
              VeloxExpressionEvaluator.PreparedInput preparedInvalid = evaluator.prepare(invalid);
              VeloxExpressionEvaluator.PreparedInput preparedValid = evaluator.prepare(valid)) {
            assertNativeError(() -> evaluator.evaluate(invalid), "Cannot cast");
            assertNativeError(() -> evaluator.evaluate(preparedInvalid), "Cannot cast");
            assertNativeError(() -> evaluator.evaluate(preparedInvalid), "Cannot cast");
            try (ColumnarBatch output = evaluator.evaluate(valid)) {
              ColumnarBatches.load(ArrowBufferAllocators.contextInstance(), output);
              Assert.assertEquals(42, output.column(0).getInt(0));
            }
            try (ColumnarBatch output = evaluator.evaluate(preparedValid)) {
              ColumnarBatches.load(ArrowBufferAllocators.contextInstance(), output);
              Assert.assertEquals(42, output.column(0).getInt(0));
            }
          }
          return null;
        });
  }

  @Test
  public void closedEvaluatorRejectsFurtherWork() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          try (VeloxExpressionEvaluator evaluator =
                  VeloxExpressionEvaluator.create(runtime("closed"), rtrimExpression());
              ColumnarBatch input = stringInput("borrowed ");
              VeloxExpressionEvaluator.PreparedInput prepared = evaluator.prepare(input)) {
            evaluator.close();
            Assert.assertThrows(IllegalStateException.class, () -> evaluator.prepareInput(input));
            Assert.assertThrows(IllegalStateException.class, () -> evaluator.evaluate(input));
            Assert.assertThrows(IllegalStateException.class, () -> evaluator.prepare(input));
            Assert.assertThrows(IllegalStateException.class, () -> evaluator.evaluate(prepared));
            assertStrings(input, "borrowed ");
          }
          return null;
        });
  }

  @Test
  public void constantExpressionsAcceptEmptyAndZeroColumnBatches() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          final ExtendedExpression.Builder expression = ExtendedExpression.newBuilder();
          expression.getBaseSchemaBuilder().setStruct(Type.Struct.getDefaultInstance());
          expression
              .addReferredExprBuilder()
              .addOutputNames("result")
              .getExpressionBuilder()
              .getLiteralBuilder()
              .setString("constant");
          try (VeloxExpressionEvaluator evaluator =
              VeloxExpressionEvaluator.create(
                  runtime("constant"), expression.build().toByteArray())) {
            for (int rows : new int[] {0, 3}) {
              try (ColumnarBatch input = new ColumnarBatch(new ColumnVector[0], rows);
                  ColumnarBatch prepared = evaluator.prepareInput(input);
                  VeloxExpressionEvaluator.PreparedInput handle = evaluator.prepare(input);
                  ColumnarBatch direct = evaluator.evaluate(input);
                  ColumnarBatch fromBatch = evaluator.evaluate(prepared);
                  ColumnarBatch fromHandle = evaluator.evaluate(handle)) {
                Assert.assertEquals(0, prepared.numCols());
                Assert.assertEquals(rows, prepared.numRows());
                final String[] expected = new String[rows];
                Arrays.fill(expected, "constant");
                assertStrings(direct, expected);
                assertStrings(fromBatch, expected);
                assertStrings(fromHandle, expected);
              }
            }
          }
          return null;
        });
  }

  @Test
  public void usesEachRuntimesSessionTimezone() {
    TaskResources$.MODULE$.runUnsafe(
        () -> {
          final ExtendedExpression.Builder expression = rtrimExpressionBuilder().clearExtensions();
          final Expression.Cast.Builder cast =
              expression.getReferredExprBuilder(0).getExpressionBuilder().getCastBuilder();
          cast.getInputBuilder().getLiteralBuilder().setString("1970-01-01 00:00:00");
          cast.getTypeBuilder()
              .setPrecisionTimestampTz(Type.PrecisionTimestampTZ.newBuilder().setPrecision(6));
          cast.setFailureBehavior(Expression.Cast.FailureBehavior.FAILURE_BEHAVIOR_THROW_EXCEPTION);
          for (String timezone : new String[] {"UTC", "America/Los_Angeles"}) {
            final Map<String, String> conf = configs();
            conf.put("spark.sql.session.timeZone", timezone);
            final Runtime runtime =
                Runtimes.contextInstance("velox", "expression-timezone-" + timezone, conf);
            try (VeloxExpressionEvaluator evaluator =
                    VeloxExpressionEvaluator.create(runtime, expression.build().toByteArray());
                ColumnarBatch input = stringInput("unused");
                ColumnarBatch output = evaluator.evaluate(input)) {
              ColumnarBatches.load(ArrowBufferAllocators.contextInstance(), output);
              Assert.assertEquals(
                  timezone.equals("UTC") ? 0L : 28_800_000_000L, output.column(0).getLong(0));
            }
          }
          return null;
        });
  }

  private Runtime runtime(String name) {
    return Runtimes.contextInstance("velox", "expression-" + name, configs());
  }

  private Map<String, String> configs() {
    final Map<String, String> conf = new HashMap<>();
    conf.put(
        "spark.gluten.sql.columnar.backend.velox.expression.eval_simplified",
        Boolean.toString(simplified));
    return conf;
  }

  private static byte[] rtrimExpression() {
    return rtrimExpressionBuilder().build().toByteArray();
  }

  private static byte[] upperExpression() {
    final ExtendedExpression.Builder expression = rtrimExpressionBuilder();
    expression.getExtensionsBuilder(0).getExtensionFunctionBuilder().setName("upper:str");
    return expression.build().toByteArray();
  }

  private static ExtendedExpression.Builder rtrimExpressionBuilder() {
    final ExtendedExpression.Builder expression = ExtendedExpression.newBuilder();
    expression
        .getBaseSchemaBuilder()
        .addNames("source")
        .getStructBuilder()
        .addTypesBuilder()
        .setString(Type.String.getDefaultInstance());
    expression
        .addExtensionsBuilder()
        .getExtensionFunctionBuilder()
        .setFunctionAnchor(1)
        .setName("rtrim:str");
    final Expression.ScalarFunction.Builder function =
        expression
            .addReferredExprBuilder()
            .addOutputNames("result")
            .getExpressionBuilder()
            .getScalarFunctionBuilder()
            .setFunctionReference(1);
    function.getOutputTypeBuilder().setString(Type.String.getDefaultInstance());
    function
        .addArgumentsBuilder()
        .getValueBuilder()
        .getSelectionBuilder()
        .getDirectReferenceBuilder()
        .getStructFieldBuilder()
        .setField(0);
    return expression;
  }

  private static ColumnarBatch stringInput(String... values) {
    final List<InternalRow> rows = new ArrayList<>();
    for (String value : values) {
      rows.add(
          new GenericInternalRow(
              new Object[] {value == null ? null : UTF8String.fromString(value)}));
    }
    return RowToVeloxColumnarExec.toColumnarBatchIterator(
            JavaConverters.asScalaIterator(rows.iterator()),
            StructType.fromDDL("value string"),
            rows.size(),
            Long.MAX_VALUE)
        .next();
  }

  private static void assertStrings(ColumnarBatch batch, String... expected) {
    ColumnarBatches.load(ArrowBufferAllocators.contextInstance(), batch);
    Assert.assertEquals(expected.length, batch.numRows());
    for (int i = 0; i < expected.length; i++) {
      if (expected[i] == null) {
        Assert.assertTrue(batch.column(0).isNullAt(i));
      } else {
        Assert.assertEquals(expected[i], batch.column(0).getUTF8String(i).toString());
      }
    }
  }

  private static void assertNativeError(Runnable action, String message) {
    final GlutenException error = Assert.assertThrows(GlutenException.class, action::run);
    Assert.assertTrue(error.getMessage(), error.getMessage().contains(message));
  }
}
