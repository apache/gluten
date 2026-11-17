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
package org.apache.gluten.velox;

import org.apache.flink.api.dag.Transformation;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.transformations.LegacySinkTransformation;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.operators.sink.SinkOperator;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.MultisetType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Constructor;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PrintSinkFactoryTest {

  private static final String ROWDATA_PRINT_FUNCTION_CN =
      "org.apache.flink.connector.print.table.PrintTableSinkFactory$RowDataPrintFunction";

  @SuppressWarnings("unchecked")
  private static SinkFunction<RowData> newRowDataPrintFunction(String identifier, boolean isStdErr)
      throws Exception {
    Class<?> cls = Class.forName(ROWDATA_PRINT_FUNCTION_CN);
    Constructor<?> ctor =
        cls.getDeclaredConstructor(
            org.apache.flink.table.connector.sink.DynamicTableSink.DataStructureConverter.class,
            String.class,
            boolean.class);
    ctor.setAccessible(true);
    return (SinkFunction<RowData>) ctor.newInstance(null, identifier, isStdErr);
  }

  private static LegacySinkTransformation<RowData> buildSinkTransformation(
      SinkFunction<RowData> userFunction) {
    SinkOperator sinkOp = new SinkOperator(userFunction, -1);
    SimpleOperatorFactory<Object> factory = SimpleOperatorFactory.of(sinkOp);
    Transformation<RowData> input = new StubTransformation();
    return new LegacySinkTransformation<>(input, "print-sink", factory, 1);
  }

  private static final class StubTransformation extends Transformation<RowData> {
    StubTransformation() {
      this(InternalTypeInfo.of(RowType.of(new IntType())));
    }

    StubTransformation(InternalTypeInfo<RowData> outputType) {
      super("stub", outputType, 1);
    }

    @Override
    public List<Transformation<?>> getInputs() {
      return Collections.emptyList();
    }

    @Override
    protected List<Transformation<?>> getTransitivePredecessorsInternal() {
      return Collections.emptyList();
    }
  }

  private static final class OtherSinkFunction extends RichSinkFunction<RowData> {}

  @Test
  void testMatchAcceptsRowDataPrintFunction() throws Exception {
    PrintSinkFactory factory = new PrintSinkFactory();
    assertTrue(factory.match(buildSinkTransformation(newRowDataPrintFunction("foo", false))));
  }

  @Test
  void testMatchRejectsNonPrintSinkFunction() {
    PrintSinkFactory factory = new PrintSinkFactory();
    assertFalse(factory.match(buildSinkTransformation(new OtherSinkFunction())));
  }

  @Test
  void testMatchRejectsNonLegacySinkTransformation() {
    PrintSinkFactory factory = new PrintSinkFactory();
    assertFalse(factory.match(new StubTransformation()));
  }

  @Test
  void testExtractPrintOptionsReadsIdentifierAndStderr() throws Exception {
    LegacySinkTransformation<RowData> tx =
        buildSinkTransformation(newRowDataPrintFunction("foo", true));
    PrintSinkFactory.PrintOptions opts = PrintSinkFactory.extractPrintOptions(tx);
    assertEquals("foo", opts.getPrintIdentifier());
    assertTrue(opts.isStdErr());
  }

  @Test
  void testExtractPrintOptionsDefaultsWhenUnset() throws Exception {
    LegacySinkTransformation<RowData> tx =
        buildSinkTransformation(newRowDataPrintFunction(null, false));
    PrintSinkFactory.PrintOptions opts = PrintSinkFactory.extractPrintOptions(tx);
    assertEquals("", opts.getPrintIdentifier());
    assertFalse(opts.isStdErr());
  }

  // A sink whose row carries a BYTES column is left to Flink: the velox print
  // connector rejects VARBINARY, so offloading it would fail at runtime.
  @Test
  void testBuildSinkFallsBackToFlinkForBinaryColumn() throws Exception {
    LegacySinkTransformation<RowData> bytesTx =
        buildSinkTransformation(
            newRowDataPrintFunction("foo", false),
            RowType.of(new BigIntType(), new VarBinaryType(VarBinaryType.MAX_LENGTH)));
    assertSame(bytesTx, VeloxSourceSinkFactory.buildSink(bytesTx, Collections.emptyMap()));
  }

  // The dispatcher's column check runs on every table, so container columns that hold
  // no binary value at all must pass through it without an error. MULTISET is not an
  // ArrayType, so it needs a branch of its own in that check.
  @Test
  void testBuildSinkLeavesNonVeloxSinkWithContainerColumnsToFlink() {
    LegacySinkTransformation<RowData> tx =
        buildSinkTransformation(
            new OtherSinkFunction(),
            RowType.of(
                new ArrayType(new IntType()),
                new MultisetType(new IntType()),
                new MapType(new VarCharType(), new IntType()),
                RowType.of(new IntType())));
    assertFalse(VeloxSourceSinkFactory.hasBinaryColumn(tx));
    assertSame(tx, VeloxSourceSinkFactory.buildSink(tx, Collections.emptyMap()));
  }

  @Test
  void testBuildSinkFallsBackToFlinkForBinaryInMultiset() throws Exception {
    LegacySinkTransformation<RowData> tx =
        buildSinkTransformation(
            newRowDataPrintFunction("foo", false),
            RowType.of(new MultisetType(new VarBinaryType(VarBinaryType.MAX_LENGTH))));
    assertTrue(VeloxSourceSinkFactory.hasBinaryColumn(tx));
    assertSame(tx, VeloxSourceSinkFactory.buildSink(tx, Collections.emptyMap()));
  }

  @Test
  void testBuildSinkOffloadsPrintSinkWithoutBinaryColumn() throws Exception {
    LegacySinkTransformation<RowData> intTx =
        buildSinkTransformation(newRowDataPrintFunction("foo", false));
    assertNotSame(intTx, VeloxSourceSinkFactory.buildSink(intTx, Collections.emptyMap()));
  }

  private static LegacySinkTransformation<RowData> buildSinkTransformation(
      SinkFunction<RowData> userFunction, RowType rowType) {
    SinkOperator sinkOp = new SinkOperator(userFunction, -1);
    SimpleOperatorFactory<Object> factory = SimpleOperatorFactory.of(sinkOp);
    Transformation<RowData> input = new StubTransformation(InternalTypeInfo.of(rowType));
    // The sink's output type follows its input, so the BYTES column arrives via the input.
    return new LegacySinkTransformation<>(input, "print-sink", factory, 1);
  }
}
