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
package org.apache.gluten.execution

import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualNullSafe, EqualTo, Literal, Not, Or}
import org.apache.spark.sql.types.{BinaryType, IntegerType, StringType, StructType}

import io.substrait.proto.ReadRel.LocalFiles.PaimonScanSpec
import org.apache.paimon.CoreOptions
import org.apache.paimon.data.BinaryRow
import org.apache.paimon.io.DataFileMeta
import org.apache.paimon.predicate.PredicateBuilder
import org.apache.paimon.schema.{SchemaManager, TableSchema}
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.{DataSplit, DeletionFile}
import org.apache.paimon.types.{CharType, DataField, DataType, DataTypes, IntType, MapType}
import org.mockito.Mockito.{mock, times, verify, when}
import org.scalatest.funsuite.AnyFunSuite

import java.util.Optional

import scala.collection.JavaConverters._

class PaimonReadPlannerSuite extends AnyFunSuite {
  test("binary comparison hints preserve null-safe negation and complete disjunctions") {
    val b = AttributeReference("b", BinaryType)()
    val i = AttributeReference("i", IntegerType)()
    val literal = Literal(Array[Byte](0, -1))
    val indices = Map("b" -> 2)
    val eq = PaimonPredicateConverter.binaryFilter(EqualTo(b, literal), indices).get
    assert(eq.getFunction == "EQUAL" && eq.getFieldIndex == 2)
    assert(eq.getLiterals(0).getBytesValue.toByteArray.toSeq == Seq[Byte](0, -1))
    val negated =
      PaimonPredicateConverter.binaryFilter(Not(EqualNullSafe(b, literal)), indices).get
    assert(negated.getFunction == "OR")
    assert(negated.getChildrenList.asScala.map(_.getFunction) == Seq("NOT_EQUAL", "IS_NULL"))
    val mixed = Or(EqualTo(b, literal), EqualTo(i, Literal(42)))
    assert(PaimonPredicateConverter.binaryFilter(mixed, indices).isEmpty)
  }

  test("SDK predicate field indices follow Spark's read projection") {
    val schema = DataTypes.ROW(
      DataTypes.FIELD(0, "id", DataTypes.INT()),
      DataTypes.FIELD(1, "skip", DataTypes.STRING()),
      DataTypes.FIELD(2, "amount", DataTypes.DECIMAL(22, 2)))
    val filters = new PredicateBuilder(schema)
    val planner = VeloxPaimonReadPlanner(enableSdk = false, enableOrc = false)
    val spec = PaimonScanSpec.newBuilder()
    Seq("amount", "id").foreach(
      name => spec.addReadFields(planner.readField(name, schema.getField(name).`type`())))
    PaimonPredicateConverter.addPredicates(
      spec,
      Seq(filters.equal(0, Int.box(7)), filters.isNull(1)),
      Nil)
    assert(spec.getReadFieldsList.asScala.map(_.getTypeRoot) == Seq("DECIMAL", "INTEGER"))
    assert(
      spec.getReadFields(0).getPrecision == 22 && spec.getReadFields(0).getScale == 2)
    assert(spec.getPredicatesCount == 1 && spec.getPredicates(0).getFieldIndex == 1)
  }

  test("direct PK files require known zero row-kind deletes and supported positional deletes") {
    val table = mock(classOf[FileStoreTable])
    val options = Map(
      "file.format" -> "parquet",
      "merge-engine" -> "aggregation",
      "fields.v.aggregate-function" -> "first_not_null_value").asJava
    when(table.coreOptions()).thenReturn(new CoreOptions(options))
    when(table.schema()).thenReturn(new TableSchema(
      0L,
      Seq(new DataField(0, "id", new IntType()), new DataField(1, "v", new IntType())).asJava,
      1,
      Seq.empty[String].asJava,
      Seq("id").asJava,
      options,
      null))
    val file = mock(classOf[DataFileMeta])
    when(file.fileFormat()).thenReturn("parquet")
    val builder = DataSplit.builder().withBucket(0).withBucketPath("/bucket-0")
      .withPartition(BinaryRow.EMPTY_ROW).withDataFiles(Seq(file).asJava).rawConvertible(true)
    val planner = new VeloxPaimonReaderCapabilities(
      table,
      new StructType().add("id", IntegerType).add("v", IntegerType),
      ReadFileFormat.ParquetReadFormat)
    when(file.deleteRowCount()).thenReturn(Optional.empty[java.lang.Long]())
    assert(!planner.canReadRaw(builder.build()))
    assert(planner.sdkFallbackReason(builder.build(), Set("parquet"))
      .exists(_.contains("first_not_null_value")))
    when(file.deleteRowCount()).thenReturn(Optional.of(Long.box(0)))
    assert(planner.canReadRaw(builder.build()))
    assert(planner.sdkFallbackReason(builder.build(), Set("parquet")).isEmpty)
    val withDv =
      builder.withDataDeletionFiles(Seq(new DeletionFile("/dv", 0, 10, Long.box(1))).asJava).build()
    assert(!planner.canReadRaw(withDv))
    assert(planner.canReadRaw(withDv, supportsDeletionVectors = true))
    Seq(null, Long.box(0), Long.box(10000000001L)).foreach {
      cardinality =>
        val split = builder.withDataDeletionFiles(Seq(new DeletionFile(
          "/dv",
          0,
          10,
          cardinality)).asJava).build()
        assert(planner.canReadRaw(split, supportsDeletionVectors = true) == (cardinality == null))
    }
    when(file.deleteRowCount()).thenReturn(Optional.of(Long.box(1)))
    assert(!planner.canReadRaw(withDv, supportsDeletionVectors = true))
    when(file.deleteRowCount()).thenReturn(Optional.empty[java.lang.Long]())
    assert(!planner.canReadRaw(withDv, supportsDeletionVectors = true))
  }

  test("runtime pruning only selects previously planned split objects") {
    val first = new DataSplit()
    val second = new DataSplit()
    var calls = 0
    val result = PaimonReadPlan.build(Seq(first, second)) {
      split =>
        calls += 1
        if (split eq first) Right(PaimonReadPlan.Raw(java.util.Collections.emptyMap()))
        else Right(PaimonReadPlan.Sdk(PaimonScanSpec.getDefaultInstance))
    }
    val plan = result.fold(reason => fail(reason), identity)
    assert(plan.reader(second).isInstanceOf[PaimonReadPlan.Sdk])
    assert(plan.reader(first).isInstanceOf[PaimonReadPlan.Raw])
    assert(calls == 2)
    intercept[IllegalArgumentException](plan.reader(new DataSplit()))
    assert(PaimonReadPlan.build(Seq(first, second)) {
      split =>
        if (split eq first) Right(PaimonReadPlan.Raw(java.util.Collections.emptyMap()))
        else Left("unsupported")
    } == Left("unsupported"))
  }

  test("nested_update checks the options of the field being merged") {
    val row = DataTypes.ROW(DataTypes.FIELD(0, "k", DataTypes.INT()))
    val field = new DataField(1, "items", DataTypes.ARRAY(row))
    def supported(opts: (String, String)*): Boolean =
      VeloxPaimonReaderCapabilities.supportsSdkAggregate(
        "nested_update",
        field,
        new CoreOptions(opts.toMap.asJava))
    val key = "fields.items.nested-key" -> "k"
    val limit = "fields.items.count-limit" -> "2"
    assert(supported(key))
    assert(supported(limit))
    assert(supported(key, "fields.other.count-limit" -> "2"))
    assert(!supported(key, limit))
    assert(!supported(key, "fields.items.nested-sequence-field" -> "k"))
    assert(!supported(key, "fields.items.nested-key-null-strategy" -> "ignore"))
  }

  test("SDK affinity follows the physical file while the table path stays shared") {
    def path(name: String, external: Option[String] = None): String = {
      val file = mock(classOf[DataFileMeta])
      when(file.fileName()).thenReturn(name)
      when(file.externalPath()).thenReturn(Optional.ofNullable(external.orNull))
      val split = DataSplit.builder().withBucket(0).withBucketPath("file:///table/bucket-0")
        .withPartition(BinaryRow.EMPTY_ROW).withDataFiles(Seq(file).asJava).build()
      PaimonScanTransformer.affinityPath(split)
    }
    assert(path("one.parquet") == "file:///table/bucket-0/one.parquet")
    assert(path("two.parquet") != path("one.parquet"))
    assert(path("one.parquet", Some("ext://data/one.parquet")) == "ext://data/one.parquet")
  }

  test("raw and SDK checks share historical schemas only within a planning pass") {
    val options = Map("file.format" -> "parquet").asJava
    def schema(id: Long, t: DataType): TableSchema =
      new TableSchema(
        id,
        Seq(new DataField(0, "v", t)).asJava,
        0,
        Seq.empty[String].asJava,
        Seq.empty[String].asJava,
        options,
        null)
    val file = mock(classOf[DataFileMeta])
    when(file.fileFormat()).thenReturn("parquet")
    when(file.schemaId()).thenReturn(1L)
    val split = DataSplit.builder().withBucket(0).withBucketPath("/bucket-0")
      .withPartition(BinaryRow.EMPTY_ROW).withDataFiles(Seq(
        file).asJava).rawConvertible(true).build()
    Seq(DataTypes.VARCHAR(8), DataTypes.STRING()).foreach {
      target =>
        val table = mock(classOf[FileStoreTable])
        val manager = mock(classOf[SchemaManager])
        when(table.schemaManager()).thenReturn(manager)
        when(table.schema()).thenReturn(schema(2L, target))
        when(table.coreOptions()).thenReturn(new CoreOptions(options))
        when(manager.schema(1L)).thenReturn(schema(1L, DataTypes.VARCHAR(4)))
        for (pass <- 1 to 2) {
          val planner = new VeloxPaimonReaderCapabilities(
            table,
            new StructType().add("v", StringType),
            ReadFileFormat.ParquetReadFormat)
          val unbounded = target == DataTypes.STRING()
          assert(planner.canReadRaw(split) == unbounded)
          assert(planner.sdkFallbackReason(split, Set("parquet")).isEmpty == unbounded)
          verify(manager, times(pass)).schema(1L)
        }
    }
  }

  test("scheme validation includes external data and deletion files") {
    val file = mock(classOf[DataFileMeta])
    when(file.externalPath()).thenReturn(Optional.of("ext://data/one.parquet"))
    val split = DataSplit.builder().withBucket(0).withBucketPath("file:///table/bucket-0")
      .withPartition(BinaryRow.EMPTY_ROW).withDataFiles(Seq(file).asJava)
      .withDataDeletionFiles(Seq(new DeletionFile("dv://index/part", 0, 10, Long.box(1))).asJava)
      .build()
    assert(VeloxPaimonReaderCapabilities.fileSystemPaths("file:///table", Seq(split, split)) ==
      Seq("file:///table", "ext://data/one.parquet", "dv://index/part"))
  }

  test("a pushdown that rewrites a map to a struct requires the Paimon Java reader") {
    val table = mock(classOf[FileStoreTable])
    val options = Map("file.format" -> "parquet").asJava
    when(table.coreOptions()).thenReturn(new CoreOptions(options))
    val fields = Seq(new DataField(0, "m", new MapType(new IntType(), new IntType())))
    when(table.schema()).thenReturn(new TableSchema(
      0L,
      fields.asJava,
      0,
      Seq.empty[String].asJava,
      Seq.empty[String].asJava,
      options,
      null))
    val projection = new StructType().add("m", new StructType().add("0", IntegerType))
    val planner =
      new VeloxPaimonReaderCapabilities(table, projection, ReadFileFormat.ParquetReadFormat)
    assert(!planner.supportsProjection)
  }

  test("a pruned CHAR field still makes the ORC footer unreadable by the direct reader") {
    val table = mock(classOf[FileStoreTable])
    val options = Map("file.format" -> "orc").asJava
    when(table.coreOptions()).thenReturn(new CoreOptions(options))
    val fields =
      Seq(new DataField(0, "id", new IntType()), new DataField(1, "padded", new CharType(3)))
    when(table.schema()).thenReturn(new TableSchema(
      0L,
      fields.asJava,
      1,
      Seq.empty[String].asJava,
      Seq.empty[String].asJava,
      options,
      null))
    val file = mock(classOf[DataFileMeta])
    when(file.fileFormat()).thenReturn("orc")
    val split = DataSplit.builder().withBucket(0).withBucketPath("/bucket-0")
      .withPartition(BinaryRow.EMPTY_ROW).withDataFiles(Seq(
        file).asJava).rawConvertible(true).build()
    val planner = new VeloxPaimonReaderCapabilities(
      table,
      new StructType().add("id", IntegerType),
      ReadFileFormat.OrcReadFormat)
    assert(!planner.canReadRaw(split))
  }

}
