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
package org.apache.iceberg.spark.source

import org.apache.gluten.IcebergDefaultValueUtil
import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.execution.SparkDataSourceRDDPartition
import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.substrait.rel.{IcebergLocalFilesBuilder, SplitInfo}
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.softaffinity.SoftAffinity
import org.apache.spark.sql.catalyst.catalog.ExternalCatalogUtils
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.types.StructType

import org.apache.hadoop.fs.Path
import org.apache.iceberg._
import org.apache.iceberg.avro.AvroSchemaUtil
import org.apache.iceberg.io.{FileIO, SupportsStorageCredentials}
import org.apache.iceberg.spark.SparkSchemaUtil
import org.apache.iceberg.types.Type.TypeID
import org.apache.iceberg.util.PropertyUtil

import java.lang.{Long => JLong}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.{ArrayList => JArrayList, HashMap => JHashMap, List => JList, Map => JMap}

import scala.collection.JavaConverters._

object GlutenIcebergSourceUtil {
  private val InputFileNameCol = "input_file_name"
  private val InputFileBlockStartCol = "input_file_block_start"
  private val InputFileBlockLengthCol = "input_file_block_length"

  def isSupportedScan(sparkScan: Scan): Boolean = sparkScan match {
    case _: SparkBatchQueryScan | _: SparkStagedScan | _: SparkCopyOnWriteScan => true
    case _ => false
  }

  def isSparkStagedScan(sparkScan: Scan): Boolean = sparkScan.isInstanceOf[SparkStagedScan]

  def hasOrcScanTask(sparkScan: Scan): Boolean =
    getScanTasks(sparkScan).exists {
      case task if task.isFileScanTask =>
        task.asFileScanTask().file().format() == FileFormat.ORC
      case task: CombinedScanTask =>
        task.tasks().asScala.exists(_.file().format() == FileFormat.ORC)
      case _ =>
        throw new UnsupportedOperationException(
          "Only support iceberg CombinedScanTask and FileScanTask.")
    }

  def hasVendedCredentials(sparkScan: Scan): Boolean =
    isSupportedScan(sparkScan) && hasVendedCredentials(getTable(sparkScan).io())

  private def hasVendedCredentials(io: FileIO): Boolean = {
    io match {
      case credentials: SupportsStorageCredentials if !credentials.credentials().isEmpty =>
        return true
      case _ =>
    }
    val properties =
      try {
        io.properties()
      } catch {
        case _: UnsupportedOperationException => return false
      }
    (Option(properties.get("s3.access-key-id")).exists(_.nonEmpty) &&
      Option(properties.get("s3.secret-access-key")).exists(_.nonEmpty)) ||
    Option(properties.get("gcs.oauth2.token")).exists(_.nonEmpty) ||
    properties.asScala.exists {
      case (key, value) =>
        key.startsWith("adls.sas-token.") && Option(value).exists(_.nonEmpty)
    } ||
    Seq("client", "gcs.oauth2", "adls").exists {
      prefix =>
        Option(properties.get(s"$prefix.refresh-credentials-endpoint")).exists(_.nonEmpty) &&
        PropertyUtil.propertyAsBoolean(properties, s"$prefix.refresh-credentials-enabled", true)
    }
  }

  def deleteExists(p: SparkDataSourceRDDPartition): Boolean = {
    p.inputPartitions.exists {
      case ip: SparkInputPartition =>
        val tasks = ip.taskGroup[ScanTask]().tasks().asScala
        asFileScanTask(tasks.toList).exists(task => !task.deletes().isEmpty())
      case _ => throw new UnsupportedOperationException(s"Unsupported InputPartition type")
    }
  }

  def genSplitInfo(
      partition: SparkDataSourceRDDPartition,
      readPartitionSchema: StructType,
      metadataColumnNames: Seq[String],
      fieldIds: JMap[String, Integer],
      initialDefaults: JMap[String, String],
      equalityDeleteSchema: Schema = null): SplitInfo = {
    val paths = new JArrayList[String]()
    val starts = new JArrayList[JLong]()
    val lengths = new JArrayList[JLong]()
    val partitionColumns = new JArrayList[JMap[String, String]]()
    val deleteFilesList = new JArrayList[JList[DeleteFile]]()
    val metadataColumns = new JArrayList[JMap[String, String]]()
    val dataSequenceNumbers = new JArrayList[JLong]()
    val identityPartitionKeys = new JArrayList[JMap[Integer, Array[Byte]]]()
    var fileFormat = ReadFileFormat.UnknownFormat

    partition.inputPartitions.foreach {
      case partition: SparkInputPartition =>
        val tasks = partition.taskGroup[ScanTask]().tasks().asScala
        asFileScanTask(tasks.toList).foreach {
          task =>
            val filePath = task.file().path().toString
            paths.add(BackendsApiManager.getTransformerApiInstance.encodeFilePathIfNeed(filePath))
            starts.add(task.start())
            lengths.add(task.length())
            partitionColumns.add(getPartitionColumns(task, readPartitionSchema))
            deleteFilesList.add(task.deletes())
            if (equalityDeleteSchema != null) {
              dataSequenceNumbers.add(
                Option(task.file().dataSequenceNumber()).getOrElse(JLong.valueOf(0L)))
              val identityKeys = new JHashMap[Integer, Array[Byte]]()
              task.spec().fields().asScala.zipWithIndex.foreach {
                case (field, index) if field.transform().isIdentity =>
                  val sourceType = task.spec().schema().findType(field.sourceId())
                  val value = task.partition().get(index, sourceType.typeId().javaClass())
                  identityKeys.put(
                    field.sourceId(),
                    if (value == null) null
                    else if (sourceType.typeId() == TypeID.BINARY) {
                      val buffer = value.asInstanceOf[ByteBuffer].duplicate()
                      val bytes = new Array[Byte](buffer.remaining())
                      buffer.get(bytes)
                      bytes
                    } else if (sourceType.typeId() == TypeID.DATE) {
                      value.toString.getBytes(UTF_8)
                    } else TypeUtil.getPartitionValueString(sourceType, value).getBytes(UTF_8)
                  )
                case _ =>
              }
              identityPartitionKeys.add(identityKeys)
            }
            metadataColumns.add(
              genMetadataColumns(metadataColumnNames, filePath, task.start(), task.length()))
            val currentFileFormat = convertFileFormat(task.file().format())
            if (fileFormat == ReadFileFormat.UnknownFormat) {
              fileFormat = currentFileFormat
            } else if (fileFormat != currentFileFormat) {
              throw new UnsupportedOperationException(
                s"Only one file format is supported, " +
                  s"find different file format $fileFormat and $currentFileFormat")
            }
        }
      case o =>
        throw new GlutenNotSupportException(s"Unsupported input partition type: $o")
    }
    val localFiles = IcebergLocalFilesBuilder.makeIcebergLocalFiles(
      partition.index,
      paths,
      starts,
      lengths,
      partitionColumns,
      fileFormat,
      SoftAffinity
        .getFilePartitionLocations(paths.asScala.toArray, partition.preferredLocations())
        .toList
        .asJava,
      deleteFilesList,
      metadataColumns,
      fieldIds,
      initialDefaults
    )
    if (equalityDeleteSchema != null) {
      val fileSchema = SparkSchemaUtil.convert(equalityDeleteSchema)
      localFiles.setFileSchema(StructType(fileSchema.fields.map {
        field => field.copy(name = AvroSchemaUtil.makeCompatibleName(field.name))
      }))
      localFiles.setEqualityDeleteMetadata(
        equalityDeleteSchema,
        dataSequenceNumbers,
        identityPartitionKeys)
    }
    localFiles
  }

  def equalityDeleteFiles(sparkScan: Scan): Seq[DeleteFile] =
    asFileScanTask(getScanTasks(sparkScan).toList).flatMap(_.deletes().asScala)
      .filter(_.content() == FileContent.EQUALITY_DELETES)
      .groupBy(_.path().toString).values.map(_.head).toSeq

  def tableSchema(sparkScan: Scan): Schema = getTable(sparkScan).schema()

  def getFieldIds(sparkScan: Scan): JHashMap[String, Integer] = {
    val fieldIds = new JHashMap[String, Integer]()
    getTable(sparkScan).schema().columns().asScala.foreach {
      field => fieldIds.put(field.name(), field.fieldId())
    }
    fieldIds
  }

  def getInitialDefaults(sparkScan: Scan): JHashMap[String, String] = {
    val initialDefaults = new JHashMap[String, String]()
    getTable(sparkScan).schema().columns().asScala.foreach {
      field =>
        val defaultValue = IcebergDefaultValueUtil.getInitialDefault(field)
        if (defaultValue != null) {
          initialDefaults.put(
            field.name(),
            TypeUtil.getPartitionValueString(field.`type`(), defaultValue))
        }
    }
    initialDefaults
  }

  private def genMetadataColumns(
      metadataColumnNames: Seq[String],
      filePath: String,
      start: Long,
      length: Long): JHashMap[String, String] = {
    val metadataColumns = new JHashMap[String, String]()
    metadataColumnNames.foreach {
      name =>
        val normalizedName = ConverterUtils.normalizeColName(name)
        normalizedName match {
          case InputFileNameCol => metadataColumns.put(name, filePath)
          case InputFileBlockStartCol => metadataColumns.put(name, start.toString)
          case InputFileBlockLengthCol => metadataColumns.put(name, length.toString)
          case filePathCol if filePathCol == MetadataColumns.FILE_PATH.name() =>
            metadataColumns.put(name, filePath)
          case _ =>
        }
    }
    metadataColumns
  }

  /**
   * Derives both the file format and, optionally, the root path(s) actually scanned from the
   * planned Iceberg scan tasks in a single pass over `getScanTasks(sparkScan)`.
   *
   * Root paths are derived from the real per-file (and, when present, per-delete-file) paths rather
   * than table metadata (Table.location() / write.data.path), since data files can live at a
   * location the static metadata does not reflect (e.g. after write.data.path is changed without
   * moving previously-written files). One representative path per distinct scheme prefix is kept,
   * since callers only need this to validate that the native filesystem implementation supports
   * every scheme in play, not to enumerate every file.
   *
   * NOTE: this deliberately reuses the same `getScanTasks(sparkScan)` (Iceberg's own
   * SparkPartitioningAwareScan#tasks()) that `getReadPartitionSchema` already calls unconditionally
   * from `doValidateInternal()`, not Spark's BatchScanExecShim#filteredPartitions (which
   * additionally calls SupportsRuntimeV2Filtering#filter() and
   * Scan#toBatch().planInputPartitions(), and was the root cause of the DPP regression from
   * https://github.com/apache/gluten/issues/12712 when a prior revision of this fix read paths from
   * BatchScanExecTransformerBase#finalPartitions).
   *
   * A scan that plans no data files reports Parquet, since there is nothing to read.
   */
  def getFileFormatAndRootPaths(
      sparkScan: Scan,
      collectRootPaths: Boolean): (ReadFileFormat, Seq[String]) = {
    var fileFormat: ReadFileFormat = ReadFileFormat.UnknownFormat
    // Built with plain mutable local collections that are never returned or captured, then
    // copied into an immutable Seq at the end: the result is cached in a `lazy val` on
    // IcebergScanTransformer (a case class captured by Spark task closures), so it must not
    // retain any reference to a non-serializable mutable collection.
    val seenSchemes = scala.collection.mutable.HashSet.empty[String]
    val rootPathsBuilder = Seq.newBuilder[String]

    def recordPath(path: String): Unit = {
      if (collectRootPaths) {
        // Use Hadoop's Path to extract the scheme rather than java.net.URI (whose strict RFC
        // 3986 parsing throws URISyntaxException on characters like spaces or '[' / ']' that
        // Hadoop-style paths otherwise tolerate, e.g. from a partition value baked into the file
        // name) or plain "://"-based string slicing (which mis-detects single-slash Hadoop paths
        // like "file:/tmp/x.parquet" or "hdfs:/warehouse/x.parquet" as having no scheme at all,
        // causing them to collide with each other and silently drop a real scheme).
        val scheme = Option(new Path(path).toUri.getScheme).getOrElse("")
        if (seenSchemes.add(scheme)) {
          rootPathsBuilder += path
        }
      }
    }

    val tasks = asFileScanTask(getScanTasks(sparkScan).toList)
    if (tasks.isEmpty) {
      return (ReadFileFormat.ParquetReadFormat, Seq.empty)
    }

    tasks.foreach {
      task =>
        val currentFileFormat = convertFileFormat(task.file().format())
        if (fileFormat == ReadFileFormat.UnknownFormat) {
          fileFormat = currentFileFormat
        } else if (fileFormat != currentFileFormat) {
          throw new GlutenNotSupportException(
            "Iceberg scans with mixed file formats are not supported")
        }
        if (collectRootPaths) {
          recordPath(task.file().path().toString)
          task.deletes().asScala.foreach(deleteFile => recordPath(deleteFile.path().toString))
        }
    }
    (fileFormat, rootPathsBuilder.result())
  }

  def getReadPartitionSchema(sparkScan: Scan): StructType = {
    val tasks = asFileScanTask(getScanTasks(sparkScan).toList)
    // No splits are generated, so this schema never lays out any output rows.
    if (tasks.isEmpty) {
      return new StructType()
    }

    tasks.foreach {
      task =>
        val spec = task.spec()
        if (spec.isPartitioned) {
          val readFields = sparkScan.readSchema().fields.map(_.name).toSet
          // Iceberg will generate some non-table fields as partition fields, such as x_bucket,
          // which will not appear in readFields, they also cannot be filtered.
          val tableFields = spec.schema().columns().asScala.map(_.name()).toSet
          val voidTransformFields = getTable(sparkScan)
            .spec()
            .fields()
            .asScala
            .filter(
              f => {
                f.transform().isVoid
              })
            .map(_.name())
            .toSet
          val partitionFields =
            spec
              .partitionType()
              .fields()
              .asScala
              .filter(f => !tableFields.contains(f.name) || readFields.contains(f.name()))
              .filter(f => !voidTransformFields.contains(f.name()))
          partitionFields.foreach {
            field => TypeUtil.validatePartitionColumnType(field.`type`().typeId())
          }

          val icebergSchema = new Schema(partitionFields.toList.asJava)
          return SparkSchemaUtil.convert(icebergSchema)
        } else {
          return new StructType()
        }
    }
    throw new UnsupportedOperationException("Failed to get partition schema from iceberg scan.")
  }

  def getTable(sparkScan: Scan): Table = sparkScan match {
    case scan: SparkBatchQueryScan => scan.table()
    case scan: SparkCopyOnWriteScan => scan.table()
    case scan: SparkStagedScan => scan.table()
    case _ =>
      throw new GlutenNotSupportException(
        s"Unsupported Iceberg scan: ${sparkScan.getClass.getName}.")
  }

  private def getScanTasks(sparkScan: Scan): Iterator[ScanTask] = sparkScan match {
    case scan: SparkBatchQueryScan => scan.tasks().asScala.iterator
    case scan: SparkCopyOnWriteScan => scan.tasks().asScala.iterator
    case scan: SparkStagedScan =>
      scan.taskGroups().asScala.iterator.flatMap(_.tasks().asScala.iterator)
    case _ =>
      throw new GlutenNotSupportException(
        s"Unsupported Iceberg scan: ${sparkScan.getClass.getName}.")
  }

  private def asFileScanTask(tasks: List[ScanTask]): List[FileScanTask] = {
    if (tasks.forall(_.isFileScanTask)) {
      tasks.map(_.asFileScanTask())
    } else if (tasks.forall(_.isInstanceOf[CombinedScanTask])) {
      tasks.flatMap(_.asCombinedScanTask().tasks().asScala)
    } else {
      throw new UnsupportedOperationException(
        "Only support iceberg CombinedScanTask and FileScanTask.")
    }
  }

  private def getPartitionColumns(
      task: FileScanTask,
      readPartitionSchema: StructType): JHashMap[String, String] = {
    val partitionColumns = new JHashMap[String, String]()
    val readPartitionFields = readPartitionSchema.fields.map(_.name).toSet
    val spec = task.spec()
    val partition = task.partition()
    if (spec.isPartitioned) {
      val partitionFields = spec
        .partitionType()
        .fields()
        .asScala
        .zipWithIndex
        .filter(f => readPartitionFields.contains(f._1.name()))
      partitionFields.foreach {
        case (field, index) =>
          val partitionValue = partition.get(index, field.`type`().typeId().javaClass())
          val partitionType = field.`type`()
          if (partitionValue != null) {
            partitionColumns.put(
              field.name(),
              TypeUtil.getPartitionValueString(partitionType, partitionValue))
          } else {
            partitionColumns.put(field.name(), ExternalCatalogUtils.DEFAULT_PARTITION_NAME)
          }
      }
    }
    partitionColumns
  }

  private def convertFileFormat(icebergFileFormat: FileFormat): ReadFileFormat =
    icebergFileFormat match {
      case FileFormat.PARQUET => ReadFileFormat.ParquetReadFormat
      case FileFormat.ORC => ReadFileFormat.OrcReadFormat
      case _ =>
        throw new GlutenNotSupportException("Iceberg Only support parquet and orc file format.")
    }
}
