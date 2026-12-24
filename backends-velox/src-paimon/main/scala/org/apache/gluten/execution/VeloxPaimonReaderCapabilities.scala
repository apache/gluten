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

import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.sql.catalyst.catalog.ExternalCatalogUtils
import org.apache.spark.sql.types.{ArrayType => SparkArray, DataType => SparkType, MapType => SparkMap, StructType}

import com.google.common.collect.MapMaker
import org.apache.paimon.CoreOptions
import org.apache.paimon.CoreOptions.{COUNT_LIMIT, FIELDS_PREFIX, FIELDS_SEPARATOR, MergeEngine, NESTED_KEY}
import org.apache.paimon.format.OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE
import org.apache.paimon.fs.Path
import org.apache.paimon.io.DataFileMeta
import org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction
import org.apache.paimon.mergetree.compact.aggregate.FieldAggregator
import org.apache.paimon.spark.SparkTypeUtils
import org.apache.paimon.table.{BucketMode, FileStoreTable}
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.{ArrayType, DataField, DataType, DataTypeChecks, DataTypeFamily, DataTypeRoot, DecimalType, LocalZonedTimestampType, MapType, RowType, TimestampType, VarCharType}

import java.util.concurrent.ConcurrentHashMap

import scala.collection.JavaConverters._
import scala.collection.mutable

/** Per-snapshot capability checks. Historical schemas are loaded once per schema ID. */
final private[execution] class VeloxPaimonReaderCapabilities(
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
  private val schemaCompatible = mutable.HashMap.empty[Long, Boolean]
  private lazy val fileSchemas = VeloxPaimonReaderCapabilities.historicalSchemas
    .computeIfAbsent(table, _ => new ConcurrentHashMap[Long, RowType]())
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
            if !VeloxPaimonReaderCapabilities.supportsSdkAggregate(function, field, options) =>
          s"$function on ${field.name()} (${field.`type`()})"
      }
    case _ => None
  }

  private def fileType(id: Long): RowType =
    if (id == schema.id()) rowType
    else fileSchemas.computeIfAbsent(id, _ => table.schemaManager().schema(id).logicalRowType())

  // Some Paimon pushdowns rewrite a column, e.g. a map becomes a struct of selected keys.
  // Neither the raw file reader nor a plain SDK projection supplies those rewritten values.
  lazy val supportsProjection: Boolean = rawProjectionMatches(rowType, rowType, projection)

  private val partitionFields = schema.partitionKeys().asScala.zipWithIndex.collect {
    case (name, index) if readNames.contains(name) => (rowType.getField(name), index)
  }.toVector

  // A Hive partition value is a typed constant, not a directory name. Directory formatting
  // folds empty and whitespace-only strings into the null marker and applies local time zones.
  def rawReader(
      split: DataSplit,
      supportsDeletionVectors: Boolean): Either[String, PaimonReadPlan.Raw] = {
    if (!canReadRaw(split, supportsDeletionVectors)) {
      return Left("Paimon split cannot be read directly as a Parquet or ORC file.")
    }
    if (partitionFields.isEmpty) return Right(PaimonReadPlan.Raw(java.util.Collections.emptyMap()))
    val constants = new java.util.HashMap[String, String]()
    val row = split.partition()
    val nullMarker = ExternalCatalogUtils.DEFAULT_PARTITION_NAME
    val fields = partitionFields.iterator
    while (fields.hasNext) {
      val (field, index) = fields.next()
      import DataTypeRoot._
      val value = if (row.isNullAt(index)) nullMarker
      else field.`type`().getTypeRoot match {
        case CHAR | VARCHAR =>
          val text = row.getString(index).toString
          if (text == nullMarker) {
            return Left(s"Paimon partition column ${field.name()} contains the Hive null marker.")
          }
          text
        case BOOLEAN => row.getBoolean(index).toString
        case TINYINT => row.getByte(index).toString
        case SMALLINT => row.getShort(index).toString
        case INTEGER => row.getInt(index).toString
        case BIGINT => row.getLong(index).toString
        case DATE => java.time.LocalDate.ofEpochDay(row.getInt(index).toLong).toString
        case DECIMAL =>
          val decimal = field.`type`().asInstanceOf[DecimalType]
          row.getDecimal(index, decimal.getPrecision, decimal.getScale).toBigDecimal.toPlainString
        case FLOAT if java.lang.Float.isFinite(row.getFloat(index)) => row.getFloat(index).toString
        case DOUBLE if java.lang.Double.isFinite(row.getDouble(index)) =>
          row.getDouble(index).toString
        case _ =>
          return Left(
            s"Cannot read Paimon partition column ${field.name()} (${field.`type`()}) directly.")
      }
      constants.put(ConverterUtils.normalizeColName(field.name()), value)
    }
    Right(PaimonReadPlan.Raw(java.util.Collections.unmodifiableMap(constants)))
  }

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

  private def mayHaveRowKindDeletes(file: DataFileMeta): Boolean =
    file.deleteRowCount().orElse(-1L) != 0L

  // The SDK reads whole top-level fields even if Spark only requests a nested child.
  // Include keys and ordering columns that the merge reader implicitly materializes.
  private val sdkSchemas = mutable.HashMap.empty[(Long, Boolean, String), Option[String]]

  private def sdkSchemaFailure(id: Long, merge: Boolean, fileFormat: String): Option[String] =
    sdkSchemas.getOrElseUpdate(
      (id, merge, fileFormat), {
        val physical = fileType(id)
        val orc = fileFormat == "orc"
        val fields = if (merge) mergeNames else readNames
        if (
          orc && legacyOrcLtz && containsType(
            physical,
            Set(DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE))
        ) {
          Some("Paimon SDK cannot read legacy ORC timestamps with a local time zone.")
        } else {
          fields.iterator.map(rowType.getField).collectFirst {
            case field if !physical.containsField(field.id()) && field.defaultValue() != null =>
              s"Paimon SDK cannot supply the default value for ${field.name()}."
            case field
                if physical.containsField(field.id()) && !supportsSdkMapping(
                  physical.getField(field.id()).`type`(),
                  field.`type`()) =>
              s"Paimon SDK cannot reproduce the schema evolution of ${field.name()} from schema $id."
            case field
                if (orc || fileFormat == "parquet") && physical.containsField(field.id()) &&
                  (VeloxPaimonReaderCapabilities.requiresJavaTimestamp(field.`type`(), orc) ||
                    VeloxPaimonReaderCapabilities.requiresJavaTimestamp(
                      physical.getField(field.id()).`type`(),
                      orc)) =>
              s"Paimon SDK cannot decode ${field.name()} over Spark's full timestamp range."
          }
        }
      }
    )

  // SDK 0.4 maps top-level fields by ID. Its nested reader requires matching names,
  // IDs and types, and Arrow casts such as DOUBLE -> STRING differ from Java.
  private def supportsSdkMapping(from: DataType, to: DataType): Boolean = {
    import DataTypeRoot._
    from.equalsIgnoreNullable(to) || ((from.getTypeRoot, to.getTypeRoot) match {
      case (VARCHAR, VARCHAR) => to.equalsIgnoreNullable(VarCharType.STRING_TYPE)
      case (DECIMAL, DECIMAL) =>
        val scaleIncrease = DataTypeChecks.getScale(to) - DataTypeChecks.getScale(from)
        scaleIncrease >= 0 && DataTypeChecks.getPrecision(to) - DataTypeChecks.getPrecision(
          from) >= scaleIncrease
      case (TINYINT, SMALLINT | INTEGER | BIGINT) | (SMALLINT, INTEGER | BIGINT) |
          (INTEGER, BIGINT) | (FLOAT, DOUBLE) => true
      case _ => false
    })
  }

  private lazy val unsupportedSdkPartition = partitionFields.collectFirst {
    case (field, _)
        if !field.`type`().isAnyOf(
          DataTypeRoot.BOOLEAN,
          DataTypeRoot.TINYINT,
          DataTypeRoot.SMALLINT,
          DataTypeRoot.INTEGER,
          DataTypeRoot.BIGINT,
          DataTypeRoot.DATE,
          DataTypeRoot.CHAR,
          DataTypeRoot.VARCHAR,
          DataTypeRoot.BINARY,
          DataTypeRoot.VARBINARY
        ) =>
      s"Paimon SDK cannot materialize partition column ${field.name()} (${field.`type`()})."
  }

  def sdkFallbackReason(split: DataSplit, formats: Set[String]): Option[String] = {
    val files = split.dataFiles().asScala
    // SDK 0.4 also inspects row kinds in legacy raw-convertible PK files with no delete count.
    val merge = isPk && split.bucket() != BucketMode.POSTPONE_BUCKET &&
      (!split.rawConvertible() || files.exists(mayHaveRowKindDeletes))
    if (unsupportedSdkPartition.isDefined) unsupportedSdkPartition
    else if (merge && mergeTime) {
      Some("Paimon SDK 0.4 cannot materialize TIME in a primary-key merge.")
    } else if (merge && unsupportedAggregate.isDefined) {
      unsupportedAggregate.map(f => s"Paimon SDK 0.4 cannot merge with aggregate function $f.")
    } else {
      files.iterator.map {
        file =>
          val name = file.fileFormat().toLowerCase(java.util.Locale.ROOT)
          if (!formats.contains(name))
            Some(s"Paimon SDK file format $name is unavailable or disabled.")
          else if (name == "orc" && projectedTime)
            Some("Paimon SDK 0.4 cannot read ORC TIME fields.")
          else sdkSchemaFailure(file.schemaId(), merge, name)
      }.collectFirst { case Some(reason) => reason }
    }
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

private[execution] object VeloxPaimonReaderCapabilities {
  // Weak identity keys share historical schemas across copies of a scan without
  // conflating branches or a table recreated at the same location.
  private val historicalSchemas =
    new MapMaker().weakKeys().makeMap[FileStoreTable, ConcurrentHashMap[Long, RowType]]()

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
    "collect",
    "merge_map",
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

  def supportsSdkAggregate(function: String, field: DataField, options: CoreOptions): Boolean = {
    val t = field.`type`()
    function match {
      case "sum" | "product" if t.is(DataTypeFamily.INTEGER_NUMERIC) =>
        compatibleIntegralAggregate.contains(function)
      case "product" => t.is(DataTypeFamily.APPROXIMATE_NUMERIC) || t.is(DataTypeRoot.DECIMAL)
      // Java returns null when a sum exceeds the decimal precision.
      case "sum" => t.is(DataTypeFamily.APPROXIMATE_NUMERIC)
      // SDK 0.4 drops whitespace-only inputs that Java 1.4 preserves.
      case "listagg" => false
      case "nested_update" =>
        val config = options.toMap
        def has(key: String): Boolean = config.containsKey(s"$FIELDS_PREFIX.${field.name()}.$key")
        // At the count limit Java 1.4 stops merging, while SDK 0.4 can still replace an
        // existing key. Java 1.4 also ignores nested sequence and null-key options.
        !(has(NESTED_KEY) && has(COUNT_LIMIT)) &&
        !has("nested-sequence-field") && !has("nested-key-null-strategy")
      case _ => sdkAggregates.contains(function)
    }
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
