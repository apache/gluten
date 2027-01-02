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

import org.apache.gluten.util.LogicalTypeConverter;

import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.ArrayDataSerializer;
import org.apache.flink.table.runtime.typeutils.RowDataSerializer;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ArrowVectorWriterTest {
  private static final RowType ROW_TYPE =
      RowType.of(
          new LogicalType[] {new IntType(), new VarCharType(VarCharType.MAX_LENGTH)},
          new String[] {"x", "y"});

  private BufferAllocator allocator;

  @BeforeEach
  public void setUp() {
    allocator = new RootAllocator(Long.MAX_VALUE);
  }

  @AfterEach
  public void tearDown() {
    allocator.close();
  }

  // Writes `value` as the only row of a column of `type` and reads it back from the vector.
  private Object writeAndRead(LogicalType type, Object value) {
    return writeAndRead(GenericRowData.of(value), type, 0);
  }

  // Writes one field of an existing row (e.g. a binary row) into a column of
  // `type` and reads it back from the vector.
  private Object writeAndRead(RowData row, LogicalType type, int fieldIndex) {
    ArrowVectorWriter writer =
        ArrowVectorWriter.create("c", LogicalTypeConverter.toVLType(type), allocator);
    writer.write(fieldIndex, row);
    writer.finish();
    try (FieldVector vector = writer.getVector()) {
      return ArrowVectorAccessor.create(vector).get(0);
    }
  }

  private static RowData row(int x, String y) {
    return GenericRowData.of(x, StringData.fromString(y));
  }

  private static void assertRow(RowData actual, int x, String y) {
    assertThat(actual).isNotNull();
    assertThat(actual.isNullAt(0)).isFalse();
    assertThat(actual.getInt(0)).isEqualTo(x);
    assertThat(actual.isNullAt(1)).isFalse();
    assertThat(actual.getString(1).toString()).isEqualTo(y);
  }

  @Test
  public void testArrayWithNullRowElement() {
    Object[] elements = {row(1, "a"), null, row(2, "b"), row(3, "c")};
    ArrayData array =
        (ArrayData) writeAndRead(new ArrayType(ROW_TYPE), new GenericArrayData(elements));

    assertThat(array.size()).isEqualTo(4);
    assertRow(array.getRow(0, 2), 1, "a");
    assertThat(array.isNullAt(1)).isTrue();
    assertRow(array.getRow(2, 2), 2, "b");
    assertRow(array.getRow(3, 2), 3, "c");
  }

  @Test
  public void testMapWithNullRowValue() {
    Map<Object, Object> entries = new LinkedHashMap<>();
    entries.put(1, row(1, "a"));
    entries.put(2, null);
    entries.put(3, row(3, "c"));
    MapData map =
        (MapData) writeAndRead(new MapType(new IntType(), ROW_TYPE), new GenericMapData(entries));

    ArrayData keys = map.keyArray();
    ArrayData values = map.valueArray();
    assertThat(map.size()).isEqualTo(3);
    assertThat(keys.getInt(2)).isEqualTo(3);
    assertRow(values.getRow(0, 2), 1, "a");
    assertThat(values.isNullAt(1)).isTrue();
    assertRow(values.getRow(2, 2), 3, "c");
  }

  @Test
  public void testArrayWithNullRowElementOfNestedFields() {
    RowType nested =
        RowType.of(
            new LogicalType[] {
              new ArrayType(new IntType()), RowType.of(new LogicalType[] {new IntType()})
            },
            new String[] {"a", "r"});
    Object[] elements = {
      GenericRowData.of(new GenericArrayData(new Object[] {1, 2}), GenericRowData.of(10)),
      null,
      GenericRowData.of(new GenericArrayData(new Object[] {3}), GenericRowData.of(30))
    };
    ArrayData array =
        (ArrayData) writeAndRead(new ArrayType(nested), new GenericArrayData(elements));

    assertThat(array.getRow(0, 2).getRow(1, 1).getInt(0)).isEqualTo(10);
    assertThat(array.isNullAt(1)).isTrue();
    RowData last = array.getRow(2, 2);
    assertThat(last.getArray(0).size()).isEqualTo(1);
    assertThat(last.getArray(0).getInt(0)).isEqualTo(3);
    assertThat(last.getRow(1, 1).getInt(0)).isEqualTo(30);
  }

  @Test
  public void testArrayWithNullRowFieldInElement() {
    RowType inner = RowType.of(new LogicalType[] {new IntType()}, new String[] {"x"});
    RowType element = RowType.of(new LogicalType[] {inner}, new String[] {"r"});
    Object[] elements = {GenericRowData.of((Object) null), GenericRowData.of(GenericRowData.of(5))};
    ArrayData array =
        (ArrayData) writeAndRead(new ArrayType(element), new GenericArrayData(elements));

    assertThat(array.getRow(0, 1).isNullAt(0)).isTrue();
    assertThat(array.getRow(1, 1).getRow(0, 1).getInt(0)).isEqualTo(5);
  }

  @Test
  public void testNullRowKeepsFieldsAsLongAsTheRow() {
    ArrowVectorWriter writer =
        ArrowVectorWriter.create("c", LogicalTypeConverter.toVLType(ROW_TYPE), allocator);
    writer.write(0, GenericRowData.of((Object) null));
    writer.finish();
    try (FieldVector vector = writer.getVector()) {
      assertThat(vector.getValueCount()).isEqualTo(1);
      for (FieldVector field : vector.getChildrenFromFields()) {
        assertThat(field.getValueCount()).isEqualTo(1);
      }
    }
  }

  @Test
  public void testFloatRoundTrips() {
    assertThat(writeAndRead(new FloatType(), 1.5f)).isEqualTo(1.5f);
    ArrayData array =
        (ArrayData)
            writeAndRead(
                new ArrayType(new FloatType()), new GenericArrayData(new Object[] {1.5f, null}));
    assertThat(array.getFloat(0)).isEqualTo(1.5f);
    assertThat(array.isNullAt(1)).isTrue();
  }

  @Test
  public void testTimestampKeepsNanoseconds() {
    TimestampData in = TimestampData.fromEpochMillis(1704170096123L, 456789);
    assertThat(writeAndRead(new TimestampType(9), in)).isEqualTo(in);
  }

  @Test
  public void testTimestampArrowTimezoneFollowsLogicalType() {
    ArrowVectorWriter rowWriter =
        ArrowVectorWriter.create(
            "row_time",
            LogicalTypeConverter.toVLType(new TimestampType(3)),
            allocator,
            "Asia/Shanghai");
    ArrowVectorWriter ltzWriter =
        ArrowVectorWriter.create(
            "ltz_time",
            LogicalTypeConverter.toVLType(new LocalZonedTimestampType(3)),
            allocator,
            "Asia/Shanghai");
    try (FieldVector rowVector = rowWriter.getVector();
        FieldVector ltzVector = ltzWriter.getVector()) {
      assertThat(((ArrowType.Timestamp) rowVector.getField().getType()).getTimezone())
          .isEqualTo("UTC");
      assertThat(((ArrowType.Timestamp) ltzVector.getField().getType()).getTimezone())
          .isEqualTo("Asia/Shanghai");
    }
  }

  @Test
  public void testNegativeTimestampKeepsNanoseconds() {
    TimestampData in = TimestampData.fromEpochMillis(-1704170096123L, 456789);
    assertThat(writeAndRead(new TimestampType(9), in)).isEqualTo(in);
  }

  @Test
  public void testTimestampInArrayKeepsNanoseconds() {
    TimestampData in = TimestampData.fromEpochMillis(1704170096123L, 456789);
    ArrayData array =
        (ArrayData)
            writeAndRead(
                new ArrayType(new TimestampType(9)), new GenericArrayData(new Object[] {in, null}));

    assertThat(array.getTimestamp(0, 9)).isEqualTo(in);
    assertThat(array.isNullAt(1)).isTrue();
  }

  @Test
  public void testTimestampUpToPrecisionSixKeepsMicrosecondsAndRange() {
    // 9999-12-31 23:59:59.999999 is within Flink's range but beyond what
    // nanoseconds can hold; a precision up to 6 travels as microseconds.
    TimestampData in = TimestampData.fromEpochMillis(253402300799999L, 999_000);
    assertThat(writeAndRead(new TimestampType(6), in)).isEqualTo(in);
    assertThat(writeAndRead(new TimestampType(3), in)).isEqualTo(in);
  }

  @Test
  public void testTimestampOutsideArrowNanosecondRangeIsRejected() {
    TimestampData far = TimestampData.fromEpochMillis(10_000_000_000_000L);
    assertThatThrownBy(() -> writeAndRead(new TimestampType(9), far))
        .isInstanceOf(ArithmeticException.class);
  }

  // velox4j exports a batch in the finest int64 unit its timestamps fit in;
  // the timestamps beyond the microsecond range arrive as milliseconds.
  @Test
  void testTimestampMilliUnitIsRead() {
    final long millis = 9_223_372_036_854_775L;
    try (TimeStampMilliVector vector = new TimeStampMilliVector("c", allocator)) {
      vector.allocateNew(1);
      vector.setSafe(0, millis);
      vector.setValueCount(1);
      TimestampData timestamp = (TimestampData) ArrowVectorAccessor.create(vector).get(0);
      assertThat(timestamp.getMillisecond()).isEqualTo(millis);
      assertThat(timestamp.getNanoOfMillisecond()).isZero();
    }
  }

  @Test
  public void testBinaryRowTimestampAtTheDeclaredPrecision() {
    // A binary row encodes a timestamp by its declared precision (compact
    // epoch millis up to 3, a nanos-plus-pointer form above), so the writer
    // must read at that precision; a fixed one decodes garbage.
    TimestampData ts3 = TimestampData.fromEpochMillis(1704170096123L);
    TimestampData ts6 = TimestampData.fromEpochMillis(1704170096123L, 456_000);
    RowDataSerializer serializer =
        new RowDataSerializer(new TimestampType(3), new TimestampType(6));
    RowData binaryRow = serializer.toBinaryRow(GenericRowData.of(ts3, ts6));

    assertThat(writeAndRead(binaryRow, new TimestampType(3), 0)).isEqualTo(ts3);
    assertThat(writeAndRead(binaryRow, new TimestampType(6), 1)).isEqualTo(ts6);
  }

  @Test
  public void testBinaryArrayTimestampAtTheDeclaredPrecision() {
    TimestampData ts3 = TimestampData.fromEpochMillis(1704170096123L);
    TimestampData ts6 = TimestampData.fromEpochMillis(1704170096123L, 456_000);
    ArrayDataSerializer serializer = new ArrayDataSerializer(new TimestampType(3));
    ArrayData binaryArray =
        serializer.toBinaryArray(new GenericArrayData(new Object[] {ts3, null}));

    ArrayData array = (ArrayData) writeAndRead(new ArrayType(new TimestampType(3)), binaryArray);
    assertThat(array.getTimestamp(0, 3)).isEqualTo(ts3);
    assertThat(array.isNullAt(1)).isTrue();

    serializer = new ArrayDataSerializer(new TimestampType(6));
    binaryArray = serializer.toBinaryArray(new GenericArrayData(new Object[] {ts6, null}));
    array = (ArrayData) writeAndRead(new ArrayType(new TimestampType(6)), binaryArray);
    assertThat(array.getTimestamp(0, 6)).isEqualTo(ts6);
  }

  @Test
  public void testTimestampNanosecondLowerBoundRoundTrips() {
    // The last nanoseconds before Long.MIN_VALUE: the product with the unit
    // factor overflows first, so the total must be composed exactly. One step
    // below is out of the nanosecond range and stays rejected.
    TimestampData min = TimestampData.fromEpochMillis(-9223372036855L, 224192);
    TimestampData minPlusOne = TimestampData.fromEpochMillis(-9223372036855L, 224193);
    assertThat(writeAndRead(new TimestampType(9), min)).isEqualTo(min);
    assertThat(writeAndRead(new TimestampType(9), minPlusOne)).isEqualTo(minPlusOne);

    TimestampData below = TimestampData.fromEpochMillis(-9223372036855L, 224191);
    assertThatThrownBy(() -> writeAndRead(new TimestampType(9), below))
        .isInstanceOf(ArithmeticException.class);
  }
}
