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

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.types.{ArrayType => SparkArray, DataType => SparkType, MapType => SparkMap, StructType}

import io.substrait.proto.ReadRel.LocalFiles.PaimonScanSpec
import io.substrait.proto.ReadRel.LocalFiles.PaimonScanSpec.ReadField
import org.apache.paimon.CoreOptions
import org.apache.paimon.catalog.Identifier.DEFAULT_MAIN_BRANCH
import org.apache.paimon.spark.PaimonScan
import org.apache.paimon.table.{FallbackReadFileStoreTable, FileStoreTable}
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.{DataType, DecimalType, LocalZonedTimestampType, TimestampType}

import scala.collection.JavaConverters._

/** Choose a reader once, before runtime pruning. Only SDK splits need the JNI validation. */
final private[gluten] case class VeloxPaimonReadPlanner(enableSdk: Boolean, enableOrc: Boolean)
  extends PaimonReadPlanner {
  private lazy val formats = {
    if (!enableSdk) Set.empty[String]
    else if (enableOrc) VeloxPaimonReadPlanner.registeredFormats
    else VeloxPaimonReadPlanner.registeredFormats - "orc"
  }

  override def sdkEnabled: Boolean = formats.nonEmpty

  override def plan(
      scan: PaimonScan,
      splits: Seq[DataSplit],
      rawFormat: ReadFileFormat,
      filters: Seq[Expression]): Either[String, PaimonReadPlan] = {
    val table = scan.table.asInstanceOf[FileStoreTable]
    // The other branch has its own schema IDs and merge options. SDK 0.4 also
    // cannot unwrap splits produced by scan.primary-branch.
    if (table.isInstanceOf[FallbackReadFileStoreTable]) {
      return Left("Paimon cross-branch scans require the Paimon Java reader.")
    }
    val options = table.coreOptions()
    val descriptors = options.blobDescriptorField().asScala.toSet
    if (
      descriptors.nonEmpty && !options.blobAsDescriptor() && (
        scan.readSchema().fieldNames.exists(descriptors.contains) ||
          filters.iterator.flatMap(_.references.iterator).exists(
            a => descriptors.contains(a.name)) ||
          scan.pushedDataFilters.exists(PaimonPredicateConverter.referencesAny(_, descriptors)))
    ) {
      return Left(
        "Reading the contents of inline BLOB descriptors requires the Paimon Java reader.")
    }
    val capabilities = new VeloxPaimonReaderCapabilities(table, scan.readSchema(), rawFormat)
    if (!capabilities.supportsProjection) {
      return Left("Native Paimon scan cannot supply metadata or rewritten fields.")
    }
    if (GlutenConfig.get.scanFileSchemeValidationEnabled) {
      val paths = VeloxPaimonReaderCapabilities.fileSystemPaths(table.location().toString, splits)
      val reason = BackendsApiManager.getSettings.validateScanFileSchemes(paths)
      if (reason.isDefined) return Left(reason.get)
    }

    lazy val sdk: Either[String, PaimonReadPlan.Sdk] = {
      val spec = scanSpec(table, scan, filters)
      Option(PaimonReadJniWrapper.validateRead(spec.toByteArray)) match {
        case Some(reason) => Left(reason)
        case None => Right(PaimonReadPlan.Sdk(spec))
      }
    }
    PaimonReadPlan.build(splits) {
      split =>
        capabilities.rawReader(split, sdkEnabled) match {
          case Right(raw) => Right(raw)
          case Left(reason) if !sdkEnabled => Left(reason)
          case Left(_) => capabilities.sdkFallbackReason(split, formats) match {
              case Some(reason) => Left(reason)
              case None => sdk
            }
        }
    }
  }

  private[execution] def readField(name: String, t: DataType): ReadField = {
    val result = ReadField.newBuilder().setName(name).setTypeRoot(t.getTypeRoot.name())
    t match {
      case d: DecimalType => result.setPrecision(d.getPrecision).setScale(d.getScale)
      case ts: TimestampType => result.setPrecision(ts.getPrecision)
      case ts: LocalZonedTimestampType => result.setPrecision(ts.getPrecision)
      case _ =>
    }
    result.build()
  }

  private def scanSpec(
      fileStore: FileStoreTable,
      scan: PaimonScan,
      filters: Seq[Expression]): PaimonScanSpec = {
    val coreOptions = fileStore.coreOptions()
    val readSchema = scan.readSchema()
    val spec = PaimonScanSpec.newBuilder()
      .setTablePath(fileStore.location().toString)
      .setBranch(Option(coreOptions.branch()).getOrElse(""))
      // Spark tasks provide parallelism. Keep the SDK's Parquet decoder on the calling
      // thread and size its output for Gluten. Explicit Paimon options take precedence.
      .putReadOptions(CoreOptions.READ_BATCH_SIZE.key(), GlutenConfig.get.maxBatchSize.toString)
      .putReadOptions("parquet.read.executor.thread-count", "0")
      .putAllReadOptions(fileStore.options())
      .setTableSchema(fileStore.schema().toString)

    def addFieldNames(dataType: SparkType): Unit = dataType match {
      case struct: StructType =>
        struct.foreach {
          field =>
            val normalized = ConverterUtils.normalizeColName(field.name)
            if (normalized != field.name) {
              spec.putNormalizedFieldNames(field.name, normalized)
            }
            addFieldNames(field.dataType)
        }
      case SparkArray(element, _) => addFieldNames(element)
      case SparkMap(key, value, _) =>
        addFieldNames(key)
        addFieldNames(value)
      case _ =>
    }
    addFieldNames(readSchema)
    val rowType = fileStore.schema().logicalRowType()
    readSchema.fieldNames.foreach(
      name => spec.addReadFields(readField(name, rowType.getField(name).`type`())))
    PaimonPredicateConverter.addPredicates(spec, scan.pushedDataFilters, filters)
    if (spec.getBranch.nonEmpty && spec.getBranch != DEFAULT_MAIN_BRANCH) {
      spec.setTableSchemaPath(
        fileStore.schemaManager().toSchemaPath(fileStore.schema().id()).toString)
    }
    spec.build()
  }

}

private[gluten] object VeloxPaimonReadPlanner {
  // Plugins register at native backend initialization. Query them only after an opted-in Paimon scan is found.
  private lazy val registeredFormats = PaimonReadJniWrapper.registeredFormats().toSet
}
