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

import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.expression.ConverterUtils

import io.substrait.proto.{NamedStruct, ReadRel, Type}
import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions.{NativeDataFile, NativeDeletionFile, NativeReadSpec, NativeTableSpec}
import org.apache.paimon.spark.SparkTypeUtils
import org.apache.paimon.table.FileStoreTable
import org.apache.paimon.table.source.DataSplit

import java.util.{Map => JMap}

import scala.collection.JavaConverters._

/** Converts Java-planned splits without flattening their merge or deletion boundaries. */
private[gluten] object PaimonNativeScan {
  private val readOptions = Set(
    "merge-engine",
    "ignore-delete",
    "deduplicate.ignore-delete",
    "first-row.ignore-delete",
    "partial-update.ignore-delete",
    "changelog-producer",
    "deletion-vectors.enabled",
    "force-lookup",
    "sequence.field",
    "sequence.field.sort-order",
    "sequence.snapshot-ordering"
  )

  def validate(table: FileStoreTable): Option[String] = {
    val options = table.options().asScala
    val schema = SparkTypeUtils.fromPaimonRowType(table.rowType())
    if (
      schema.fields.exists(
        f =>
          f.dataType.isInstanceOf[org.apache.spark.sql.types.StructType] ||
            f.dataType.isInstanceOf[org.apache.spark.sql.types.ArrayType] ||
            f.dataType.isInstanceOf[org.apache.spark.sql.types.MapType])
    ) {
      return Some("Native Paimon reader initially supports only atomic column types")
    }
    if (!table.primaryKeys().isEmpty) {
      if (options.getOrElse("merge-engine", "deduplicate") != "deduplicate") {
        return Some("Native Paimon PK reader initially supports only deduplicate")
      }
      if (
        options.get("sequence.field").exists(_.nonEmpty) ||
        options.get("sequence.snapshot-ordering").exists(_.equalsIgnoreCase("true"))
      ) {
        return Some("Native Paimon sequence options require separate qualification")
      }
      val allowedKeys = Set("byte", "short", "integer", "long", "string")
      if (table.primaryKeys().asScala.exists(k => !allowedKeys(schema(k).dataType.typeName))) {
        return Some("Native Paimon PK reader requires integer or string primary keys")
      }
    }
    None
  }

  def tableSpec(table: FileStoreTable): NativeTableSpec = {
    validate(table).foreach(reason => throw new GlutenNotSupportException(reason))
    val schema = SparkTypeUtils.fromPaimonRowType(table.rowType())
    val struct = Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
    schema.fields.foreach(
      f => struct.addTypes(ConverterUtils.getTypeNode(f.dataType, f.nullable).toProtobuf))
    NativeTableSpec.newBuilder().setVersion(1).setTableName(table.location().toString)
      .setSchemaId(table.schema().id())
      .setSchema(NamedStruct.newBuilder().addAllNames(
        schema.fieldNames.toList.asJava).setStruct(struct))
      .addAllFieldIds(table.schema().fields().asScala.map(f => Int.box(f.id())).asJava)
      .addAllPrimaryKeys(table.primaryKeys()).addAllPartitionKeys(table.partitionKeys())
      .putAllOptions(table.options().asScala.filter {
        case (k, _) => readOptions(k)
      }.asJava).build()
  }

  def readSpec(
      table: NativeTableSpec,
      split: DataSplit,
      partitions: JMap[String, String]): NativeReadSpec = {
    require(!split.isStreaming(), "Native Paimon reader requires a batch DataSplit")
    require(split.snapshotId() > 0, "Native Paimon reader requires a fixed snapshot")
    val result = NativeReadSpec.newBuilder().setTable(table).setSnapshotId(split.snapshotId())
      .setRawConvertible(split.rawConvertible()).setBucket(split.bucket())
    partitions.asScala.foreach {
      case (key, null) => result.addNullPartitionKeys(key)
      case (key, value) => result.putPartitionValues(key, value)
    }
    table.getPartitionKeysList.asScala.zipWithIndex.foreach {
      case (key, index) =>
        if (split.partition().isNullAt(index)) {
          result.removePartitionValues(key)
          if (!result.getNullPartitionKeysList.contains(key)) result.addNullPartitionKeys(key)
        }
    }
    val deletions = split.deletionFiles().orElse(null)
    require(
      deletions == null || deletions.size() == split.dataFiles().size(),
      "Paimon deletion files must align with data files")
    split.dataFiles().asScala.zipWithIndex.foreach {
      case (file, index) =>
        require(
          file.schemaId() == table.getSchemaId,
          "Mixed-schema Paimon splits require field-ID evolution support")
        val format = file.fileFormat().toLowerCase(java.util.Locale.ROOT)
        require(format == "orc" || format == "parquet", "Unsupported native Paimon file format")
        val meta = NativeDataFile.newBuilder()
          .setPath(file.externalPath().orElse(split.bucketPath() + "/" + file.fileName()))
          .setFormat(format).setSize(file.fileSize()).setRowCount(file.rowCount())
          .setLevel(file.level()).setMinSequenceNumber(file.minSequenceNumber())
          .setMaxSequenceNumber(file.maxSequenceNumber()).setSchemaId(file.schemaId())
          .setCreationTimeMs(file.creationTimeEpochMillis())
          .setSource(if (file.fileSource().isPresent) file.fileSource().get().name() else "APPEND")
        // Absence is meaningful: older files may contain deletes despite rawConvertible=true.
        if (file.deleteRowCount().isPresent) meta.setDeleteRowCount(file.deleteRowCount().get())
        if (deletions != null && deletions.get(index) != null) {
          val deletion = deletions.get(index)
          val dv = NativeDeletionFile.newBuilder().setPath(deletion.path())
            .setOffset(deletion.offset()).setLength(deletion.length())
          if (deletion.cardinality() != null) dv.setCardinality(deletion.cardinality())
          meta.setDeletionFile(dv)
        }
        result.addDataFiles(meta)
    }
    require(result.getDataFilesCount > 0, "Native Paimon split must contain data files")
    result.build()
  }
}
