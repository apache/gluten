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
package org.apache.spark.sql.delta

import org.apache.gluten.backendsapi.velox.VeloxBatchType
import org.apache.gluten.extension.columnar.transition.Transitions
import org.apache.gluten.utils.VeloxFileSystemValidationJniWrapper

import org.apache.spark.sql.{AnalysisException, Dataset}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.delta.actions.{AddFile, FileAction}
import org.apache.spark.sql.delta.constraints.{Constraint, Constraints, DeltaInvariantCheckerExec, GlutenDeltaInvariantChecker, GlutenDeltaInvariantCheckerExec}
import org.apache.spark.sql.delta.files.{DeltaFileFormatWriter, GlutenDeltaFileFormatWriter, TransactionalWrite}
import org.apache.spark.sql.delta.hooks.AutoCompact
import org.apache.spark.sql.delta.perf.{DeltaOptimizedWriterExec, GlutenDeltaOptimizedWriterExec}
import org.apache.spark.sql.delta.schema.{InnerInvariantViolationException, SchemaUtils}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.execution.{SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.datasources.{BasicWriteJobStatsTracker, FileFormatWriter, WriteJobStatsTracker}
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BinaryType, DateType, MapType, StructType, TimestampNTZType, TimestampType}
import org.apache.spark.sql.util.ScalaExtensions.OptionExt
import org.apache.spark.util.SerializableConfiguration

import org.apache.parquet.crypto.EncryptionPropertiesFactory

import java.util.Locale

import scala.collection.mutable.ListBuffer
import scala.util.control.NonFatal

class GlutenOptimisticTransaction(delegate: OptimisticTransaction)
  extends OptimisticTransaction(
    delegate.deltaLog,
    delegate.catalogTable,
    delegate.snapshot
  ) {

  override def writeFiles(
      inputData: Dataset[_],
      writeOptions: Option[DeltaOptions],
      isOptimize: Boolean,
      additionalConstraints: Seq[Constraint]): Seq[FileAction] = {
    // Delta writes Parquet field IDs for both name and id column mapping, and Iceberg
    // compatibility requires column mapping. The Velox writer drops field metadata, so its files
    // would carry no field IDs, which Spark's reader rejects under id mapping.
    if (metadata.columnMappingMode != NoMapping) {
      logInfo(
        "Parquet field IDs for column mapping are not written by the Velox writer; " +
          "falling back to the vanilla Delta write path.")
      return super.writeFiles(inputData, writeOptions, isOptimize, additionalConstraints)
    }
    val outputPath = deltaLog.dataPath
    // Keep this in sync with VeloxRuntime::createDataSource. Hadoop filesystems such as viewfs
    // are not native sinks, even when their underlying storage is local.
    val writableSchemes =
      Set("file", "hdfs", "s3", "s3a", "oss", "cos", "cosn", "gs", "abfs", "abfss")
    val supportedPath = Option(outputPath.toUri.getScheme).exists(writableSchemes.contains) && {
      try {
        // A supported scheme also needs its connector compiled into the native library.
        VeloxFileSystemValidationJniWrapper.allSupportedByRegisteredFileSystems(
          Array(outputPath.toString))
      } catch {
        case e @ (_: LinkageError | NonFatal(_)) =>
          logWarning(s"Could not check Velox filesystem registration for $outputPath", e)
          false
      }
    }
    if (!supportedPath) {
      logInfo(s"Writing with vanilla Delta because the Velox writer cannot write to $outputPath.")
      return super.writeFiles(inputData, writeOptions, isOptimize, additionalConstraints)
    }
    val spark = inputData.sparkSession
    // Check the current transaction metadata, including table properties added after stream startup.
    // Use the same effective configuration as Delta's writer and the Delta 4.x native write gate.
    // scalastyle:off deltahadoopconfiguration
    val jobHadoopConf =
      spark.sessionState.newHadoopConfWithOptions(metadata.configuration ++ deltaLog.options)
    // scalastyle:on deltahadoopconfiguration
    val encrypted =
      jobHadoopConf.get(EncryptionPropertiesFactory.CRYPTO_FACTORY_CLASS_PROPERTY_NAME) != null
    val maxRecordsPerFile = writeOptions
      .flatMap(_.options.get(DeltaOptions.MAX_RECORDS_PER_FILE))
      .map(_.toLong)
      .getOrElse(spark.sessionState.conf.maxRecordsPerFile)
    // Only the partitioned native writer can split a columnar batch across output files.
    if (encrypted || (metadata.partitionColumns.isEmpty && maxRecordsPerFile > 0)) {
      logInfo("Writing with vanilla Delta to honor Parquet encryption or maxRecordsPerFile.")
      return super.writeFiles(inputData, writeOptions, isOptimize, additionalConstraints)
    }
    hasWritten = true

    val (data, partitionSchema) = performCDCPartition(inputData)

    val (queryExecution, output, generatedColumnConstraints, trackFromData) =
      normalizeData(deltaLog, writeOptions, data)
    // Use the track set from the transaction if set,
    // otherwise use the track set from `normalizeData()`.
    val trackIdentityHighWaterMarks = trackHighWaterMarks.getOrElse(trackFromData)

    val partitioningColumns = getPartitioningColumns(partitionSchema, output)

    // As in the Delta 4.x write gate, check the normalized output so generated columns are included.
    // Partition-only values live in directory names rather than Parquet data columns.
    val dataOutput = output.filterNot(partitioningColumns.contains)
    val fileSchema = DataTypeUtils.fromAttributes(dataOutput)
    val conf = spark.sessionState.conf
    // Native batches lowercase nested field names during case-insensitive analysis, while Spark's
    // empty-file writer preserves them. Choose one compatible writer for the entire normalized
    // schema, including structs nested in arrays and map keys or values.
    val changesNestedFieldNames = !conf.caseSensitiveAnalysis && dataOutput.exists {
      field =>
        SchemaUtils.typeExistsRecursively(field.dataType) {
          case struct: StructType =>
            struct.fields.exists(f => f.name != f.name.toLowerCase(Locale.ROOT))
          case _ => false
        }
    }
    // Arrow drops the timestamp metadata on direct map keys and values when the native
    // Parquet writer imports its schema. Fall back until the writer preserves it (#13512).
    val hasTimestampNtzData = SchemaUtils.typeExistsRecursively(fileSchema)(_ == TimestampNTZType)
    // Velox writes NTZ timestamps with isAdjustedToUTC=true and drops explicit Parquet field IDs,
    // even when Delta column mapping is disabled. Neither is compatible with Spark's file readers.
    val hasFieldIds = ParquetUtils.hasFieldIds(fileSchema)
    // Readers can enable binaryAsString later; BINARY fields need Spark's schema footer entry.
    val hasBinaryData = SchemaUtils.typeExistsRecursively(fileSchema)(_ == BinaryType)
    val hasDateData = dataOutput.exists {
      field => SchemaUtils.typeExistsRecursively(field.dataType)(_ == DateType)
    }
    val hasTimestampData = dataOutput.exists {
      field => SchemaUtils.typeExistsRecursively(field.dataType)(_ == TimestampType)
    }
    val needsRebase = (hasDateData || hasTimestampData) &&
      !conf.getConf(SQLConf.PARQUET_REBASE_MODE_IN_WRITE).equalsIgnoreCase("CORRECTED")
    // Velox only writes microsecond timestamps and never rebases dates or timestamps. Let Delta
    // write INT96 (using its separate int96RebaseModeInWrite policy) and TIMESTAMP_MILLIS.
    val unsupportedTimestampEncoding = hasTimestampData &&
      conf.parquetOutputTimestampType != SQLConf.ParquetOutputTimestampType.TIMESTAMP_MICROS
    // Velox honors legacy decimal encoding, but always writes the standard array/map layout.
    val needsLegacyCollections = conf.writeLegacyParquetFormat &&
      SchemaUtils.typeExistsRecursively(fileSchema) {
        case _: ArrayType | _: MapType => true
        case _ => false
      }
    val nativeUnsupportedReason = if (changesNestedFieldNames) {
      Some("preserve nested field names")
    } else if (hasTimestampNtzData || hasFieldIds) {
      Some("preserve TIMESTAMP_NTZ annotations and Parquet field IDs")
    } else if (hasBinaryData) {
      Some("preserve Spark schema metadata for BINARY data")
    } else if (needsRebase || unsupportedTimestampEncoding) {
      Some("preserve datetime encoding and rebase policies")
    } else if (needsLegacyCollections) {
      Some("preserve the legacy Parquet layout of arrays and maps")
    } else {
      None
    }
    val useNativeWriter = nativeUnsupportedReason.isEmpty
    // Select the writer here so fallback reuses the normalized plan.
    nativeUnsupportedReason.foreach(reason => logInfo(s"Writing with vanilla Delta to $reason."))

    val committer = getCommitter(outputPath)

    val (statsDataSchema, _) = getStatsSchema(output, partitionSchema)

    // If Statistics Collection is enabled, then create a stats tracker that will be injected during
    // the FileFormatWriter.write call below and will collect per-file stats using
    // StatisticsCollection
    val optionalStatsTracker =
      getOptionalStatsTrackerAndStatsCollection(output, outputPath, partitionSchema, data)._1

    val constraints =
      Constraints.getAll(metadata, spark) ++ generatedColumnConstraints ++ additionalConstraints

    val identityTrackerOpt = IdentityColumn
      .createIdentityColumnStatsTracker(
        spark,
        deltaLog.newDeltaHadoopConf(),
        outputPath,
        metadata.schema,
        statsDataSchema,
        trackIdentityHighWaterMarks
      )

    SQLExecution.withNewExecutionId(queryExecution, Option("deltaTransactionalWrite")) {
      val outputSpec = FileFormatWriter.OutputSpec(outputPath.toString, Map.empty, output)

      val empty2NullPlan =
        convertEmptyToNullIfNeeded(queryExecution.executedPlan, partitioningColumns, constraints)
      val maybeCheckInvariants = if (constraints.isEmpty) {
        // Compared to vanilla Delta, we simply avoid adding the invariant checker
        // when the constraint list is empty, to prevent the unnecessary transitions
        // from being added around the invariant checker.
        empty2NullPlan
      } else {
        DeltaInvariantCheckerExec(empty2NullPlan, constraints)
      }
      def toVeloxPlan(plan: SparkPlan): SparkPlan = plan match {
        case aqe: AdaptiveSparkPlanExec =>
          assert(!aqe.isFinalPlan)
          aqe.copy(supportsColumnar = true)
        case _ => Transitions.toBatchPlan(plan, VeloxBatchType)
      }
      // When every constraint is a top-level NOT NULL, check them on the Velox batches.
      lazy val veloxPlan = {
        val nativeInvariantChecker =
          GlutenDeltaInvariantChecker.create(empty2NullPlan.output, constraints)
        nativeInvariantChecker match {
          case Some(checker) =>
            GlutenDeltaInvariantCheckerExec(toVeloxPlan(empty2NullPlan), checker)
          case None => toVeloxPlan(maybeCheckInvariants)
        }
      }
      // No need to plan optimized write if the write command is OPTIMIZE, which aims to produce
      // evenly-balanced data files already.
      val optimizeWrite = !isOptimize && shouldOptimizeWrite(writeOptions, spark.sessionState.conf)
      val physicalPlan =
        if (!useNativeWriter) {
          if (optimizeWrite) {
            DeltaOptimizedWriterExec(maybeCheckInvariants, metadata.partitionColumns, deltaLog)
          } else {
            maybeCheckInvariants
          }
        } else if (optimizeWrite) {
          // We uniformly convert the query plan to a columnar plan. If
          // the further write operation turns out to be non-offload-able, the
          // columnar plan will be converted back to a row-based plan.
          try {
            val glutenWriterExec =
              GlutenDeltaOptimizedWriterExec(veloxPlan, metadata.partitionColumns, deltaLog)
            val validationResult = glutenWriterExec.doValidate()
            if (validationResult.ok()) {
              glutenWriterExec
            } else {
              logInfo(
                s"GlutenDeltaOptimizedWriterExec: Internal shuffle validated negative," +
                  s" reason: ${validationResult.reason()}. Falling back to row-based shuffle.")
              DeltaOptimizedWriterExec(maybeCheckInvariants, metadata.partitionColumns, deltaLog)
            }
          } catch {
            case e: AnalysisException =>
              logWarning(
                s"GlutenDeltaOptimizedWriterExec: Failed to create internal shuffle," +
                  s" reason: ${e.getMessage()}. Falling back to row-based shuffle.")
              DeltaOptimizedWriterExec(maybeCheckInvariants, metadata.partitionColumns, deltaLog)
          }
        } else {
          veloxPlan
        }

      val statsTrackers: ListBuffer[WriteJobStatsTracker] = ListBuffer()

      if (spark.conf.get(DeltaSQLConf.DELTA_HISTORY_METRICS_ENABLED)) {
        val basicWriteJobStatsTracker = new BasicWriteJobStatsTracker(
          new SerializableConfiguration(deltaLog.newDeltaHadoopConf()),
          BasicWriteJobStatsTracker.metrics)
        registerSQLMetrics(spark, basicWriteJobStatsTracker.driverSideMetrics)
        statsTrackers.append(basicWriteJobStatsTracker)
      }

      // Iceberg spec requires partition columns in data files
      val writePartitionColumns = IcebergCompat.isAnyEnabled(metadata)
      // Retain only a minimal selection of Spark writer options to avoid any potential
      // compatibility issues
      val options =
        (writeOptions match {
          case None => Map.empty[String, String]
          case Some(writeOptions) =>
            writeOptions.options.filterKeys {
              key =>
                key.equalsIgnoreCase(DeltaOptions.MAX_RECORDS_PER_FILE) ||
                key.equalsIgnoreCase(DeltaOptions.COMPRESSION)
            }.toMap
        }) + (DeltaOptions.WRITE_PARTITION_COLUMNS -> writePartitionColumns.toString)

      try {
        if (useNativeWriter) {
          GlutenDeltaFileFormatWriter.write(
            sparkSession = spark,
            plan = physicalPlan,
            fileFormat = new GlutenDeltaParquetFileFormat(
              protocol,
              metadata
            ), // This is changed to Gluten's Delta format.
            committer = committer,
            outputSpec = outputSpec,
            hadoopConf = jobHadoopConf,
            partitionColumns = partitioningColumns,
            bucketSpec = None,
            statsTrackers =
              optionalStatsTracker.toSeq
                ++ statsTrackers
                ++ identityTrackerOpt.toSeq,
            options = options
          )
        } else {
          DeltaFileFormatWriter.write(
            sparkSession = spark,
            plan = physicalPlan,
            fileFormat = deltaLog.fileFormat(protocol, metadata),
            committer = committer,
            outputSpec = outputSpec,
            hadoopConf = jobHadoopConf,
            partitionColumns = partitioningColumns,
            bucketSpec = None,
            statsTrackers =
              optionalStatsTracker.toSeq ++ statsTrackers ++ identityTrackerOpt.toSeq,
            options = options
          )
        }
      } catch {
        case InnerInvariantViolationException(violationException) =>
          // Pull an InvariantViolationException up to the top level if it was the root cause.
          throw violationException
        // Native code that pulls the checked batches keeps only a violation's text.
        case NonFatal(e) if useNativeWriter =>
          throw GlutenDeltaInvariantChecker.findViolation(e).getOrElse(e)
      }
      statsTrackers.foreach {
        case tracker: BasicWriteJobStatsTracker =>
          val numOutputRowsOpt = tracker.driverSideMetrics.get("numOutputRows").map(_.value)
          IdentityColumn.logTableWrite(snapshot, trackIdentityHighWaterMarks, numOutputRowsOpt)
        case _ => ()
      }
    }

    var resultFiles =
      (if (optionalStatsTracker.isDefined) {
         committer.addedStatuses.map {
           a =>
             a.copy(stats = optionalStatsTracker
               .map(_.recordedStats(a.toPath.getName))
               .getOrElse(a.stats))
         }
       } else {
         committer.addedStatuses
       })
        .filter {
          // In some cases, we can write out an empty `inputData`. Some examples of this (though, they
          // may be fixed in the future) are the MERGE command when you delete with empty source, or
          // empty target, or on disjoint tables. This is hard to catch before the write without
          // collecting the DF ahead of time. Instead, we can return only the AddFiles that
          // a) actually add rows, or
          // b) don't have any stats so we don't know the number of rows at all
          case a: AddFile => a.numLogicalRecords.forall(_ > 0)
          case _ => true
        }

    // add [[AddFile.Tags.ICEBERG_COMPAT_VERSION.name]] tags to addFiles
    if (IcebergCompatV2.isEnabled(metadata)) {
      resultFiles = resultFiles.map {
        addFile =>
          val tags = if (addFile.tags != null) addFile.tags else Map.empty[String, String]
          addFile.copy(tags = tags + (AddFile.Tags.ICEBERG_COMPAT_VERSION.name -> "2"))
      }
    }

    if (resultFiles.nonEmpty && !isOptimize) registerPostCommitHook(AutoCompact)
    // Record the updated high water marks to be used during transaction commit.
    identityTrackerOpt.ifDefined {
      tracker => updatedIdentityHighWaterMarks.appendAll(tracker.highWaterMarks.toSeq)
    }

    resultFiles.toSeq ++ committer.changeFiles
  }

  private def shouldOptimizeWrite(
      writeOptions: Option[DeltaOptions],
      sessionConf: SQLConf): Boolean = {
    writeOptions
      .flatMap(_.optimizeWrite)
      .getOrElse(TransactionalWrite.shouldOptimizeWrite(metadata, sessionConf))
  }
}
