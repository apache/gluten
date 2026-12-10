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

import org.apache.spark.sql.types.{ArrayType => SparkArray, DataType => SparkType, MapType => SparkMap, StructType}

import org.apache.paimon.CoreOptions.{FIELDS_PREFIX, FIELDS_SEPARATOR, MergeEngine}
import org.apache.paimon.format.OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE
import org.apache.paimon.fs.Path
import org.apache.paimon.io.DataFileMeta
import org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction
import org.apache.paimon.mergetree.compact.aggregate.FieldAggregator
import org.apache.paimon.spark.SparkTypeUtils
import org.apache.paimon.table.{BucketMode, FileStoreTable}
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.{ArrayType, DataType, DataTypeChecks, DataTypeFamily, DataTypeRoot, DecimalType, LocalZonedTimestampType, MapType, RowType, TimestampType, VarCharType}

import scala.collection.JavaConverters._
import scala.collection.concurrent.TrieMap
import scala.collection.mutable

/** Choose a reader for each split of the planned Paimon snapshot. */
private[execution] class PaimonReadPlanner(
    table: FileStoreTable,
    projection: StructType,
    format: ReadFileFormat) {
  private val schema = table.schema()
  private val rowType = schema.logicalRowType()
  private val options = table.coreOptions()
  private val rawFormat = options.fileFormatString()
  private val directFormat =
    format == ReadFileFormat.ParquetReadFormat || format == ReadFileFormat.OrcReadFormat
  private val isPk = !schema.primaryKeys().isEmpty
  private val schemaCompatible = TrieMap.empty[Long, Boolean]
  private val fileSchemas = TrieMap(schema.id() -> rowType)
  private lazy val legacyOrcLtz =
    options.toConfiguration.get(ORC_TIMESTAMP_LTZ_LEGACY_TYPE).booleanValue()
  private val readNames = projection.fieldNames.toSeq
  private lazy val mergeNames = {
    val names =
      (readNames ++ schema.trimmedPrimaryKeys().asScala ++ options.sequenceField().asScala).distinct
    if (options.mergeEngine() == MergeEngine.PARTIAL_UPDATE) {
      PartialUpdateMergeFunction.factory(options.toConfiguration, rowType, schema.primaryKeys())
        .adjustReadType(rowType.project(names.asJava)).getFieldNames.asScala.toSeq
    } else names
  }

  private def readsTime(names: Seq[String]): Boolean =
    names.exists(
      name =>
        containsType(rowType.getField(name).`type`(), Set(DataTypeRoot.TIME_WITHOUT_TIME_ZONE)))
  private lazy val projectedTime = readsTime(readNames)
  private lazy val mergeTime =
    containsType(rowType, Set(DataTypeRoot.TIME_WITHOUT_TIME_ZONE)) && readsTime(mergeNames)

  private lazy val unsupportedAggregate: Option[String] = options.mergeEngine() match {
    case MergeEngine.AGGREGATE | MergeEngine.PARTIAL_UPDATE if options.definedAggFunc() =>
      val sequenceFields = if (options.mergeEngine() == MergeEngine.PARTIAL_UPDATE) {
        // A sequence group's ordering fields have no aggregate, even when a default is set.
        val prefix = s"$FIELDS_PREFIX."
        val suffix = s".${PartialUpdateMergeFunction.SEQUENCE_GROUP}"
        options.toMap.asScala.keysIterator.filter(k => k.startsWith(prefix) && k.endsWith(suffix))
          .flatMap(_.stripPrefix(prefix).stripSuffix(suffix).split(FIELDS_SEPARATOR))
      } else options.sequenceField().asScala.iterator
      val keys = schema.primaryKeys().asScala.toSet ++ sequenceFields
      mergeNames.iterator.filterNot(keys.contains).flatMap {
        name =>
          Option(options.fieldAggFunc(name)).orElse(Option(options.fieldsDefaultFunc()))
            .map(function => (function, rowType.getField(name)))
      }.collectFirst {
        case (function, field)
            if !PaimonReadPlanner.supportsSdkAggregate(function, field.`type`()) =>
          s"$function on ${field.name()} (${field.`type`()})"
      }
    case _ => None
  }

  private def fileType(id: Long): RowType =
    fileSchemas.getOrElseUpdate(id, table.schemaManager().schema(id).logicalRowType())

  // Some Paimon pushdowns rewrite a column, e.g. a map becomes a struct of selected keys.
  // Neither the raw file reader nor a plain SDK projection supplies those rewritten values.
  lazy val supportsProjection: Boolean = rawProjectionMatches(rowType, rowType, projection)

  def canReadRaw(split: DataSplit, supportsDeletionVectors: Boolean = false): Boolean = {
    split.rawConvertible() && !split.isStreaming && canReadDeletionFiles(
      split,
      supportsDeletionVectors) &&
    split.dataFiles().asScala.forall {
      file =>
        // Old PK files with an unknown delete count must read their row kinds.
        directFormat && file.fileFormat().equalsIgnoreCase(rawFormat) &&
        (!isPk || !mayHaveRowKindDeletes(file)) && canReadFileSchema(file.schemaId())
    }
  }

  private def canReadFileSchema(id: Long): Boolean = schemaCompatible.getOrElseUpdate(
    id, {
      val physical = fileType(id)
      // The direct ORC reader parses all footer types before applying column projection.
      val supportedFooter = format != ReadFileFormat.OrcReadFormat ||
        !containsType(physical, Set(DataTypeRoot.CHAR, DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE))
      supportedFooter && rawProjectionMatches(physical, rowType, projection, direct = true)
    }
  )

  private def canReadDeletionFiles(split: DataSplit, enabled: Boolean): Boolean = {
    val files = split.deletionFiles().orElse(java.util.Collections.emptyList())
    // Velox's PaimonDeletionVectorReader accepts a signed 32-bit frame length and
    // up to ten billion deletions per file. Older writers may omit cardinality.
    files.isEmpty || (files.size() == split.dataFiles().size() && files.asScala.forall {
      d =>
        d == null || (enabled && d.path().nonEmpty && d.offset() >= 0 &&
          d.length() > 0 && d.length() <= Int.MaxValue &&
          Option(d.cardinality()).forall(n => n.longValue() > 0 && n.longValue() <= 10000000000L))
    })
  }

  private val timestampFields = TrieMap.empty[(Long, Boolean, Boolean), Set[String]]

  private def readsUnsupportedTimestamp(file: DataFileMeta, merge: Boolean): Boolean = {
    val orc = file.fileFormat().equalsIgnoreCase("orc")
    if (!orc && !file.fileFormat().equalsIgnoreCase("parquet")) return false
    val fields = timestampFields.getOrElseUpdate(
      (file.schemaId(), merge, orc), {
        val physical = fileType(file.schemaId())
        val names = if (merge) mergeNames else readNames
        names.iterator.map(rowType.getField).filter(f => physical.containsField(f.id())).flatMap {
          logical =>
            val stored = physical.getField(logical.id())
            if (
              PaimonReadPlanner.requiresJavaTimestamp(stored.`type`(), orc) ||
              PaimonReadPlanner.requiresJavaTimestamp(logical.`type`(), orc)
            ) {
              Some(stored.name())
            } else None
        }.toSet
      }
    )
    fields.nonEmpty && Option(file.writeCols()).forall(_.asScala.exists(fields.contains))
  }

  private def mayHaveRowKindDeletes(file: DataFileMeta): Boolean =
    file.deleteRowCount().orElse(-1L) != 0L

  def sdkFallbackReason(splits: Iterator[DataSplit], formats: Set[String]): Option[String] = {
    splits.map {
      split =>
        val files = split.dataFiles().asScala
        // SDK 0.4 also inspects row kinds in legacy raw-convertible PK files with no delete count.
        val merge = isPk && split.bucket() != BucketMode.POSTPONE_BUCKET &&
          (!split.rawConvertible() || files.exists(mayHaveRowKindDeletes))
        if (merge && mergeTime) {
          Some("Paimon SDK 0.4 cannot materialize TIME in a primary-key merge.")
        } else if (merge && unsupportedAggregate.isDefined) {
          unsupportedAggregate.map(f => s"Paimon SDK 0.4 cannot merge with aggregate function $f.")
        } else {
          files.collectFirst {
            case file if !formats.contains(file.fileFormat().toLowerCase(java.util.Locale.ROOT)) =>
              s"Paimon SDK file format is unavailable or disabled (enabled formats: ${formats.toSeq.sorted.mkString(", ")})."
            case file if file.fileFormat().equalsIgnoreCase("orc") && projectedTime =>
              "Paimon SDK 0.4 cannot read ORC TIME fields."
            case file if readsUnsupportedTimestamp(file, merge) =>
              s"Paimon SDK 0.4 cannot decode the requested ${file.fileFormat()} timestamp over Spark's full date range."
            // The SDK opens the complete ORC footer before it applies the requested projection.
            case file
                if file.fileFormat().equalsIgnoreCase("orc") && legacyOrcLtz &&
                  containsType(
                    fileType(file.schemaId()),
                    Set(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE)) =>
              "Paimon SDK cannot read legacy ORC timestamps with a local time zone."
          }
        }
    }.collectFirst { case Some(reason) => reason }
  }

  private def containsType(t: DataType, roots: Set[DataTypeRoot]): Boolean =
    roots.contains(t.getTypeRoot) || (t.is(DataTypeFamily.CONSTRUCTED) &&
      DataTypeChecks.getNestedTypes(t).asScala.exists(containsType(_, roots)))

  // The direct reader uses names. A rename, or a drop and re-add using the same
  // name with a new field ID, needs Paimon's schema mapping. Unrelated changes
  // to columns outside the projection do not prevent a raw read.
  private def rawProjectionMatches(
      old: DataType,
      current: DataType,
      read: SparkType,
      direct: Boolean = false): Boolean =
    (old, current, read) match {
      case (physical: RowType, logical: RowType, selected: StructType) =>
        selected.forall {
          f =>
            logical.containsField(f.name) && {
              val field = logical.getField(f.name)
              if (physical.containsField(field.id())) {
                val source = physical.getField(field.id())
                source.name() == field.name() && rawProjectionMatches(
                  source.`type`(),
                  field.`type`(),
                  f.dataType,
                  direct)
              } else {
                field.defaultValue() == null &&
                !physical.getFieldNames.asScala.exists(_.equalsIgnoreCase(field.name()))
              }
            }
        }
      case (physical: ArrayType, logical: ArrayType, selected: SparkArray) =>
        rawProjectionMatches(
          physical.getElementType,
          logical.getElementType,
          selected.elementType,
          direct)
      case (physical: MapType, logical: MapType, selected: SparkMap) =>
        rawProjectionMatches(physical.getKeyType, logical.getKeyType, selected.keyType, direct) &&
        rawProjectionMatches(
          physical.getValueType,
          logical.getValueType,
          selected.valueType,
          direct)
      case _ =>
        (!direct || supportsRawType(current)) && SparkTypeUtils.fromPaimonType(current) == read &&
        (old.equalsIgnoreNullable(current) || supportsWidening(old, current))
    }

  private def supportsRawType(t: DataType): Boolean = t match {
    // Spark compares timestamps at microsecond precision. The direct reader can compare nanos.
    case ts: LocalZonedTimestampType => ts.getPrecision <= 6
    // The direct ORC reader applies a session-zone adjustment to wall-clock values.
    case ts: TimestampType => ts.getPrecision <= 6 && format != ReadFileFormat.OrcReadFormat
    // Parquet TIME is a Velox TIME vector, while Paimon Spark exposes milliseconds as INT.
    case _ =>
      t.getTypeRoot != DataTypeRoot.TIME_WITHOUT_TIME_ZONE || format != ReadFileFormat.ParquetReadFormat
  }

  private def supportsWidening(from: DataType, to: DataType): Boolean = {
    import DataTypeRoot._
    (from.getTypeRoot, to.getTypeRoot) match {
      // Both direct readers can expose a stored VARCHAR as Spark STRING.
      case (VARCHAR, VARCHAR) => to.equalsIgnoreNullable(VarCharType.STRING_TYPE)
      case (DECIMAL, DECIMAL) =>
        val oldPrecision = DataTypeChecks.getPrecision(from)
        val newPrecision = DataTypeChecks.getPrecision(to)
        // The ORC reader cannot widen a 64-bit decimal to a 128-bit decimal.
        DataTypeChecks.getScale(from) == DataTypeChecks.getScale(to) &&
        oldPrecision < newPrecision && (format == ReadFileFormat.ParquetReadFormat ||
          DecimalType.isCompact(oldPrecision) == DecimalType.isCompact(newPrecision))
      case (TINYINT, SMALLINT | INTEGER | BIGINT) | (SMALLINT, INTEGER | BIGINT) |
          (INTEGER, BIGINT) | (FLOAT, DOUBLE) => true
      case _ => false
    }
  }
}

private[execution] object PaimonReadPlanner {
  // SDK 0.4 creates its field aggregators lazily and has no public capability query for them.
  private val sdkAggregates = Set(
    "primary-key",
    "first_value",
    "last_value",
    "first_non_null_value",
    "last_non_null_value",
    "min",
    "max",
    "bool_or",
    "bool_and",
    "listagg",
    "collect",
    "merge_map",
    "nested_update",
    "hll_sketch",
    "theta_sketch"
  )

  // SDK 0.4 wraps integral sums and checks integral products. Java 1.4.1 wraps both,
  // while Java 2.0.0 checks both. Other Java builds keep these merges on their own reader.
  private lazy val compatibleIntegralAggregate =
    Option(classOf[FieldAggregator].getPackage.getImplementationVersion).collect {
      case "1.4.1" => "sum"
      case "2.0.0" => "product"
    }

  private def supportsSdkAggregate(function: String, t: DataType): Boolean = function match {
    case "sum" | "product" if t.is(DataTypeFamily.INTEGER_NUMERIC) =>
      compatibleIntegralAggregate.contains(function)
    case "product" => t.is(DataTypeFamily.APPROXIMATE_NUMERIC) || t.is(DataTypeRoot.DECIMAL)
    // Java returns null when a sum exceeds the decimal precision.
    case "sum" => t.is(DataTypeFamily.APPROXIMATE_NUMERIC)
    case _ => sdkAggregates.contains(function)
  }

  // The SDK and Java ORC readers can apply different historical offsets for the writer's zone
  // to wall-clock timestamps. Spark's Paimon splits omit the statistics needed to bound the dates.
  // Both ORC and Parquet INT96 can also overflow the SDK's signed 64-bit nanosecond timestamps.
  private def requiresJavaTimestamp(t: DataType, orc: Boolean): Boolean = t match {
    case ts: TimestampType => orc || ts.getPrecision > 6
    case ts: LocalZonedTimestampType => ts.getPrecision > 6
    case _ =>
      t.is(DataTypeFamily.CONSTRUCTED) &&
      DataTypeChecks.getNestedTypes(t).asScala.exists(requiresJavaTimestamp(_, orc))
  }

  // External data and deletion files may use a different filesystem from the table.
  def fileSystemPaths(tablePath: String, splits: Seq[DataSplit]): Seq[String] = {
    val byScheme = mutable.LinkedHashMap.empty[String, String]
    def add(path: String): Unit = {
      byScheme.getOrElseUpdate(new Path(path).toUri.getScheme, path)
    }
    add(tablePath)
    splits.foreach {
      split =>
        add(split.bucketPath())
        split.dataFiles().asScala.foreach(_.externalPath().ifPresent(path => add(path)))
        split.deletionFiles().ifPresent(_.asScala.filter(_ != null).foreach(f => add(f.path())))
    }
    byScheme.values.toVector
  }
}
