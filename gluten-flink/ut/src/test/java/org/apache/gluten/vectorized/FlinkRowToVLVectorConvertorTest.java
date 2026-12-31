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

import org.apache.gluten.table.runtime.stream.common.Velox4jEnvironment;

import io.github.zhztheplayer.velox4j.Velox4j;
import io.github.zhztheplayer.velox4j.data.RowVector;
import io.github.zhztheplayer.velox4j.memory.AllocationListener;
import io.github.zhztheplayer.velox4j.memory.MemoryManager;
import io.github.zhztheplayer.velox4j.session.Session;
import io.github.zhztheplayer.velox4j.type.Type;

import org.apache.flink.table.data.ArrayData;
import org.apache.flink.table.data.GenericArrayData;
import org.apache.flink.table.data.GenericMapData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.MapData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.types.RowKind;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.table.Table;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

public class FlinkRowToVLVectorConvertorTest {
  private static MemoryManager memoryManager;
  private static Session session;
  private static BufferAllocator allocator;
  private static RowType flinkRowType;
  private static io.github.zhztheplayer.velox4j.type.RowType veloxRowType;

  @BeforeAll
  public static void initializeVelox() {
    Velox4jEnvironment.initializeOnce();
    memoryManager = MemoryManager.create(AllocationListener.NOOP);
    session = Velox4j.newSession(memoryManager);
    allocator = new RootAllocator(Long.MAX_VALUE);
    flinkRowType =
        RowType.of(
            new LogicalType[] {new IntType(), new VarCharType(VarCharType.MAX_LENGTH)},
            new String[] {"id", "name"});
    veloxRowType =
        (io.github.zhztheplayer.velox4j.type.RowType)
            org.apache.gluten.util.LogicalTypeConverter.toVLType(flinkRowType);
  }

  @AfterAll
  public static void tearDownVelox() {
    if (allocator != null) {
      allocator.close();
      allocator = null;
    }
    if (session != null) {
      session.close();
      session = null;
    }
    if (memoryManager != null) {
      memoryManager.close();
      memoryManager = null;
    }
  }

  @Test
  public void testToRowDataReadsRowKindFromMergedRowVector() {
    RowKind[] kinds = {
      RowKind.INSERT, RowKind.UPDATE_BEFORE, RowKind.UPDATE_AFTER, RowKind.DELETE,
    };
    List<FieldVector> arrowVectors = new ArrayList<>(3);
    IntVector idVec = new IntVector("id", allocator);
    idVec.allocateNew(4);
    VarCharVector nameVec = new VarCharVector("name", allocator);
    nameVec.allocateNew(4);
    TinyIntVector rowKindVec =
        new TinyIntVector(
            FlinkRowToVLVectorConvertor.ROW_KIND_COLUMN_NAME,
            new FieldType(false, new ArrowType.Int(8, true), null),
            allocator);
    rowKindVec.allocateNew(4);
    for (int i = 0; i < kinds.length; i++) {
      idVec.setSafe(i, 100 + i);
      nameVec.setSafe(i, ("u" + i).getBytes(java.nio.charset.StandardCharsets.UTF_8));
      rowKindVec.setSafe(i, kinds[i].toByteValue());
    }
    idVec.setValueCount(4);
    nameVec.setValueCount(4);
    rowKindVec.setValueCount(4);
    arrowVectors.add(idVec);
    arrowVectors.add(nameVec);
    arrowVectors.add(rowKindVec);
    RowVector rv = session.arrowOps().fromArrowTable(allocator, new Table(arrowVectors));
    try {
      List<RowData> rows = FlinkRowToVLVectorConvertor.toRowData(rv, allocator, veloxRowType);
      assertThat(rows).hasSize(kinds.length);
      for (int i = 0; i < kinds.length; i++) {
        assertThat(rows.get(i).getRowKind()).isEqualTo(kinds[i]);
        assertThat(rows.get(i).getInt(0)).isEqualTo(100 + i);
        assertThat(rows.get(i).getString(1)).isEqualTo(StringData.fromString("u" + i));
      }
    } finally {
      rv.close();
      idVec.close();
      nameVec.close();
      rowKindVec.close();
    }
  }

  @Test
  public void testToRowDataFallsBackToInsertWhenNoRowKindColumn() {
    RowData input = GenericRowData.of(42, StringData.fromString("alice"));
    RowVector rv = FlinkRowToVLVectorConvertor.fromRowData(input, allocator, session, veloxRowType);
    try {
      List<RowData> rows = FlinkRowToVLVectorConvertor.toRowData(rv, allocator, veloxRowType);
      assertThat(rows).hasSize(1);
      assertThat(rows.get(0).getRowKind()).isEqualTo(RowKind.INSERT);
      assertThat(rows.get(0).getInt(0)).isEqualTo(42);
      assertThat(rows.get(0).getString(1)).isEqualTo(StringData.fromString("alice"));
    } finally {
      rv.close();
    }
  }

  @Test
  public void testTimestampKeepsNanosecondsThroughVelox() {
    org.apache.flink.table.types.logical.RowType tsFlinkType =
        RowType.of(new LogicalType[] {new TimestampType(9)}, new String[] {"ts"});
    io.github.zhztheplayer.velox4j.type.RowType tsVeloxType =
        (io.github.zhztheplayer.velox4j.type.RowType)
            org.apache.gluten.util.LogicalTypeConverter.toVLType(tsFlinkType);
    TimestampData in = TimestampData.fromEpochMillis(1704170096123L, 456789);
    RowVector rv =
        FlinkRowToVLVectorConvertor.fromRowData(
            GenericRowData.of(in), allocator, session, tsVeloxType);
    try {
      List<RowData> rows = FlinkRowToVLVectorConvertor.toRowData(rv, allocator, tsVeloxType);
      assertThat(rows).hasSize(1);
      assertThat(rows.get(0).getTimestamp(0, 9)).isEqualTo(in);
    } finally {
      rv.close();
    }
  }

  @Test
  public void testFromRowDataAppendsRowKindColumnForAllKinds() {
    RowKind[] kinds = {
      RowKind.INSERT, RowKind.UPDATE_BEFORE, RowKind.UPDATE_AFTER, RowKind.DELETE,
    };
    for (RowKind kind : kinds) {
      RowData input =
          GenericRowData.ofKind(kind, 7, StringData.fromString("row-" + kind.shortString()));
      RowVector rv =
          FlinkRowToVLVectorConvertor.fromRowData(input, allocator, session, veloxRowType);
      try {
        List<RowData> rows = FlinkRowToVLVectorConvertor.toRowData(rv, allocator, veloxRowType);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getRowKind()).isEqualTo(kind);
        assertThat(rows.get(0).getInt(0)).isEqualTo(7);
        assertThat(rows.get(0).getString(1))
            .isEqualTo(StringData.fromString("row-" + kind.shortString()));
      } finally {
        rv.close();
      }
    }
  }

  @Test
  public void testRoundTripArrayWithNullRowElement() {
    RowType elementType =
        RowType.of(
            new LogicalType[] {new IntType(), new VarCharType(VarCharType.MAX_LENGTH)},
            new String[] {"x", "y"});
    io.github.zhztheplayer.velox4j.type.RowType type =
        (io.github.zhztheplayer.velox4j.type.RowType)
            org.apache.gluten.util.LogicalTypeConverter.toVLType(
                RowType.of(
                    new LogicalType[] {new IntType(), new ArrayType(elementType)},
                    new String[] {"id", "items"}));
    Object[] elements = {
      GenericRowData.of(1, StringData.fromString("a")),
      null,
      GenericRowData.of(2, StringData.fromString("b")),
      GenericRowData.of(3, StringData.fromString("c"))
    };
    RowData input = GenericRowData.of(7, new GenericArrayData(elements));
    RowVector rv = FlinkRowToVLVectorConvertor.fromRowData(input, allocator, session, type);
    try {
      List<RowData> rows = FlinkRowToVLVectorConvertor.toRowData(rv, allocator, type);
      assertThat(rows).hasSize(1);
      ArrayData items = rows.get(0).getArray(1);
      assertThat(items.size()).isEqualTo(4);
      assertThat(items.isNullAt(1)).isTrue();
      for (int i : new int[] {0, 2, 3}) {
        RowData item = items.getRow(i, 2);
        assertThat(item.getInt(0)).isEqualTo(((RowData) elements[i]).getInt(0));
        assertThat(item.getString(1)).isEqualTo(((RowData) elements[i]).getString(1));
      }
    } finally {
      rv.close();
    }
  }

  @Test
  public void testFromRowDataSessionTimeZoneOnNestedAndArrayLtz() {
    String sessionTz = "Asia/Shanghai";
    long epochMs = 1_700_000_000_123L;
    TimestampData ts = TimestampData.fromEpochMillis(epochMs);

    RowType innerFlink =
        RowType.of(
            new LogicalType[] {new TimestampType(3), new LocalZonedTimestampType(3)},
            new String[] {"row_time", "ltz_time"});
    io.github.zhztheplayer.velox4j.type.RowType structVeloxType =
        (io.github.zhztheplayer.velox4j.type.RowType)
            org.apache.gluten.util.LogicalTypeConverter.toVLType(
                RowType.of(
                    new LogicalType[] {new IntType(), innerFlink, new ArrayType(innerFlink)},
                    new String[] {"id", "nested", "nested_arr"}));

    RowData innerRow = GenericRowData.of(ts, ts);
    Object[] arrayElements = {innerRow, innerRow};
    RowData input = GenericRowData.of(1, innerRow, new GenericArrayData(arrayElements));

    // Inspect Arrow column metadata on the Java write path (before fromArrowTable), matching
    // FlinkRowToVLVectorConvertor.fromRowData(..., sessionTimeZoneId).
    List<FieldVector> withSessionTzColumns =
        writeRowToArrowColumns(input, structVeloxType, sessionTz);
    try {
      StructVector nested = (StructVector) withSessionTzColumns.get(1);
      assertTimestampArrowZoneOnWrite(nested.getChild("row_time"), "UTC");
      assertTimestampArrowZoneOnWrite(nested.getChild("ltz_time"), sessionTz);
      ListVector nestedArr = (ListVector) withSessionTzColumns.get(2);
      StructVector elements = (StructVector) nestedArr.getDataVector();
      assertTimestampArrowZoneOnWrite(elements.getChild("ltz_time"), sessionTz);
    } finally {
      withSessionTzColumns.forEach(FieldVector::close);
    }

    List<FieldVector> withoutSessionTzColumns =
        writeRowToArrowColumns(input, structVeloxType, null);
    try {
      StructVector nested = (StructVector) withoutSessionTzColumns.get(1);
      assertTimestampArrowZoneOnWrite(nested.getChild("ltz_time"), "UTC");
    } finally {
      withoutSessionTzColumns.forEach(FieldVector::close);
    }

    RowVector rowVector =
        FlinkRowToVLVectorConvertor.fromRowData(
            input, allocator, session, structVeloxType, sessionTz);
    try {
      List<RowData> roundTrip =
          FlinkRowToVLVectorConvertor.toRowData(rowVector, allocator, structVeloxType);
      assertThat(roundTrip).hasSize(1);
      assertThat(roundTrip.get(0).getInt(0)).isEqualTo(1);
      assertThat(roundTrip.get(0).getRow(1, 2).getTimestamp(1, 3).getMillisecond())
          .isEqualTo(epochMs);
    } finally {
      rowVector.close();
    }
  }

  /** Same column build as {@link FlinkRowToVLVectorConvertor#fromRowData} (without $row_kind). */
  private List<FieldVector> writeRowToArrowColumns(
      RowData row, io.github.zhztheplayer.velox4j.type.RowType rowType, String sessionTimeZoneId) {
    List<Type> fieldTypes = rowType.getChildren();
    List<String> fieldNames = rowType.getNames();
    List<FieldVector> arrowVectors = new ArrayList<>(rowType.size());
    for (int i = 0; i < rowType.size(); i++) {
      ArrowVectorWriter writer =
          ArrowVectorWriter.create(
              fieldNames.get(i), fieldTypes.get(i), allocator, sessionTimeZoneId);
      writer.write(i, row);
      writer.finish();
      arrowVectors.add(writer.getVector());
    }
    return arrowVectors;
  }

  private static void assertTimestampArrowZoneOnWrite(FieldVector vector, String expectedZone) {
    ArrowType arrowType = vector.getField().getType();
    assertThat(arrowType.getTypeID()).isEqualTo(ArrowType.ArrowTypeID.Timestamp);
    assertThat(((ArrowType.Timestamp) arrowType).getTimezone()).isEqualTo(expectedZone);
  }

  @Test
  public void testRoundTripMapWithNullRowValue() {
    RowType valueType =
        RowType.of(
            new LogicalType[] {new IntType(), new VarCharType(VarCharType.MAX_LENGTH)},
            new String[] {"x", "y"});
    io.github.zhztheplayer.velox4j.type.RowType type =
        (io.github.zhztheplayer.velox4j.type.RowType)
            org.apache.gluten.util.LogicalTypeConverter.toVLType(
                RowType.of(
                    new LogicalType[] {new IntType(), new MapType(new IntType(), valueType)},
                    new String[] {"id", "entries"}));
    Map<Object, Object> entries = new LinkedHashMap<>();
    entries.put(1, GenericRowData.of(1, StringData.fromString("a")));
    entries.put(2, null);
    entries.put(3, GenericRowData.of(3, StringData.fromString("c")));
    RowData input = GenericRowData.of(7, new GenericMapData(entries));
    RowVector rv = FlinkRowToVLVectorConvertor.fromRowData(input, allocator, session, type);
    try {
      List<RowData> rows = FlinkRowToVLVectorConvertor.toRowData(rv, allocator, type);
      assertThat(rows).hasSize(1);
      MapData map = rows.get(0).getMap(1);
      assertThat(map.size()).isEqualTo(3);
      ArrayData keys = map.keyArray();
      ArrayData values = map.valueArray();
      assertThat(values.isNullAt(1)).isTrue();
      for (int i : new int[] {0, 2}) {
        RowData expected = (RowData) entries.get(keys.getInt(i));
        RowData value = values.getRow(i, 2);
        assertThat(value.getInt(0)).isEqualTo(expected.getInt(0));
        assertThat(value.getString(1)).isEqualTo(expected.getString(1));
      }
    } finally {
      rv.close();
    }
  }
}
