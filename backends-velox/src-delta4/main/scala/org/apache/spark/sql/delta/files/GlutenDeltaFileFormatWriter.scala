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
package org.apache.spark.sql.delta.files

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.backendsapi.velox.VeloxBatchType
import org.apache.gluten.columnarbatch.{ColumnarBatches, VeloxColumnarBatches}
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution._
import org.apache.gluten.execution.datasource.GlutenFormatFactory
import org.apache.gluten.extension.columnar.transition.{Convention, Transitions}

import org.apache.spark._
import org.apache.spark.internal.{Logging, MDC => SparkMDC}
import org.apache.spark.internal.io.{FileCommitProtocol, SparkHadoopWriterUtils}
import org.apache.spark.shuffle.FetchFailedException
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.catalog.BucketSpec
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.BindReferences.bindReferences
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, DateTimeUtils}
import org.apache.spark.sql.classic.ClassicConversions._
import org.apache.spark.sql.connector.write.WriterCommitMessage
import org.apache.spark.sql.delta.DeltaOptions
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.stats.GlutenDeltaJobStatsTracker
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.execution.datasources.FileFormatWriter._
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.velox.{VeloxCompatibleParquetWriteSupport, VeloxFormatWriterInjects}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.DataType
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.{SerializableConfiguration, Utils}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileAlreadyExistsException, Path}
import org.apache.hadoop.mapreduce._
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl

import java.util.{Date, UUID}

// spotless:off
/**
 *  A helper object for writing FileFormat data out to a location.
 *  Logic is copied from FileFormatWriter from Spark 3.5 with added functionality to write partition
 *  values to data files. Specifically L123-126, L132, and L140 where it adds option
 *  WRITE_PARTITION_COLUMNS
 *
 *  It is Gluten's copy of Delta's files/DeltaFileFormatWriter and only runs writes that
 *  GlutenDeltaNativeWriteGate accepts. Delta 4.4.1's version also merges the writer options into
 *  the Hadoop conf (DataSourceUtilsShims.mergeWriteOptionsIntoHadoopConf) and records variant
 *  statistics in its data writers; the gate keeps the writes those affect on Delta's writer.
 */
object GlutenDeltaFileFormatWriter extends Logging {

  /**
   * A variable used in tests to check whether the output ordering of the query matches the
   * required ordering of the write command.
   */
  private var outputOrderingMatched: Boolean = false

  /**
   * A variable used in tests to check the final executed plan.
   */
  private var executedPlan: Option[SparkPlan] = None

  private[delta] def getExecutedPlanForTesting: Option[SparkPlan] = executedPlan

  private[delta] def clearExecutedPlanForTesting(): Unit = {
    executedPlan = None
  }

  // scalastyle:off argcount
  /**
   * Basic work flow of this command is:
   * 1. Driver side setup, including output committer initialization and data source specific
   *    preparation work for the write job to be issued.
   * 2. Issues a write job consists of one or more executor side tasks, each of which writes all
   *    rows within an RDD partition.
   * 3. If no exception is thrown in a task, commits that task, otherwise aborts that task;  If any
   *    exception is thrown during task commitment, also aborts that task.
   * 4. If all tasks are committed, commit the job, otherwise aborts the job;  If any exception is
   *    thrown during job commitment, also aborts the job.
   * 5. If the job is successfully committed, perform post-commit operations such as
   *    processing statistics.
   * @return The set of all partition paths that were updated during this write job.
   */
  def write(
             sparkSession: SparkSession,
             plan: SparkPlan,
             fileFormat: FileFormat,
             committer: FileCommitProtocol,
             outputSpec: OutputSpec,
             hadoopConf: Configuration,
             partitionColumns: Seq[Attribute],
             bucketSpec: Option[BucketSpec],
             statsTrackers: Seq[WriteJobStatsTracker],
             options: Map[String, String],
             numStaticPartitionCols: Int = 0): Set[String] = {
    require(partitionColumns.size >= numStaticPartitionCols)

    val job = Job.getInstance(hadoopConf)
    job.setOutputKeyClass(classOf[Void])
    job.setOutputValueClass(classOf[InternalRow])
    FileOutputFormat.setOutputPath(job, new Path(outputSpec.outputPath))

    val partitionSet = AttributeSet(partitionColumns)
    // cleanup the internal metadata information of
    // the file source metadata attribute if any before write out
    val finalOutputSpec = outputSpec.copy(
      outputColumns = outputSpec.outputColumns
        .map(FileSourceMetadataAttribute.cleanupFileSourceMetadataInformation)
    )
    val dataColumns = finalOutputSpec.outputColumns.filterNot(partitionSet.contains)

    val writerBucketSpec = V1WritesUtils.getWriterBucketSpec(bucketSpec, dataColumns, options)
    val sortColumns = V1WritesUtils.getBucketSortColumns(bucketSpec, dataColumns)

    val caseInsensitiveOptions = CaseInsensitiveMap(options)

    val dataSchema = dataColumns.toStructType
    DataSourceUtils.verifySchema(fileFormat, dataSchema)
    DataSourceUtils.checkFieldNames(fileFormat, dataSchema)
    val isNativeWritable = true

    val outputDataColumns =
      if (caseInsensitiveOptions.get(DeltaOptions.WRITE_PARTITION_COLUMNS).contains("true")) {
        dataColumns ++ partitionColumns
      } else dataColumns

    // The Velox writer writes no Parquet footer when it gets no rows, so Spark's Parquet writer
    // writes the file that carries the schema of an empty job, as in VeloxColumnarWriteFilesExec.
    // It prepares the job first and the Delta settings go on top, as in Delta's own file format.
    // That file follows the native files of the same write: it gets the nested field names the
    // native writer writes, stores no Spark schema so that readers infer its schema as they do
    // for the native files, and writes timestamps as INT64 microseconds.
    val emptyFileWriterFactory =
      new ParquetFileFormat().prepareWrite(
        sparkSession,
        job,
        caseInsensitiveOptions,
        VeloxFormatWriterInjects.nativeWriteSchema(outputDataColumns.toStructType)
      )

    // Note: prepareWrite has side effect. It sets "job".
    val outputWriterFactory =
      fileFormat.prepareWrite(
        sparkSession,
        job,
        caseInsensitiveOptions,
        outputDataColumns.toStructType
      )

    val maybeWrappedStatsTrackers: Seq[WriteJobStatsTracker] = if (isNativeWritable) {
      statsTrackers.map(GlutenDeltaJobStatsTracker(_))
    } else {
      statsTrackers
    }

    val description = new WriteJobDescription(
      uuid = UUID.randomUUID.toString,
      serializableHadoopConf = new SerializableConfiguration(job.getConfiguration),
      outputWriterFactory = outputWriterFactory,
      allColumns = finalOutputSpec.outputColumns,
      dataColumns = outputDataColumns,
      partitionColumns = partitionColumns,
      bucketSpec = writerBucketSpec,
      path = finalOutputSpec.outputPath,
      customPartitionLocations = finalOutputSpec.customPartitionLocations,
      maxRecordsPerFile = caseInsensitiveOptions
        .get("maxRecordsPerFile")
        .map(_.toLong)
        .getOrElse(sparkSession.sessionState.conf.maxRecordsPerFile),
      timeZoneId = caseInsensitiveOptions
        .get(DateTimeUtils.TIMEZONE_OPTION)
        .getOrElse(sparkSession.sessionState.conf.sessionLocalTimeZone),
      statsTrackers = maybeWrappedStatsTrackers
    )
    // The same job, written with Spark's Parquet writer.
    val emptyFileDescription = new WriteJobDescription(
      uuid = description.uuid,
      serializableHadoopConf = description.serializableHadoopConf,
      outputWriterFactory = emptyFileWriterFactory,
      allColumns = description.allColumns,
      dataColumns = description.dataColumns,
      partitionColumns = description.partitionColumns,
      bucketSpec = description.bucketSpec,
      path = description.path,
      customPartitionLocations = description.customPartitionLocations,
      maxRecordsPerFile = description.maxRecordsPerFile,
      timeZoneId = description.timeZoneId,
      statsTrackers = description.statsTrackers
    )

    // We should first sort by dynamic partition columns, then bucket id, and finally sorting
    // columns.
    val requiredOrdering = partitionColumns.drop(numStaticPartitionCols) ++
      writerBucketSpec.map(_.bucketIdExpression) ++ sortColumns
    val writeFilesOpt = V1WritesUtils.getWriteFilesOpt(plan)

    // SPARK-40588: when planned writing is disabled and AQE is enabled,
    // plan contains an AdaptiveSparkPlanExec, which does not know
    // its final plan's ordering, so we have to materialize that plan first
    // it is fine to use plan further down as the final plan is cached in that plan
    def materializeAdaptiveSparkPlan(plan: SparkPlan): SparkPlan = plan match {
      case a: AdaptiveSparkPlanExec => a.finalPhysicalPlan
      case p: SparkPlan => p.withNewChildren(p.children.map(materializeAdaptiveSparkPlan))
    }

    // the sort order doesn't matter
    val actualOrdering = writeFilesOpt
      .map(_.child)
      .getOrElse(materializeAdaptiveSparkPlan(plan))
      .outputOrdering
    val orderingMatched = V1WritesUtils.isOrderingMatched(requiredOrdering, actualOrdering)

    SQLExecution.checkSQLExecutionId(sparkSession)

    // propagate the description UUID into the jobs, so that committers
    // get an ID guaranteed to be unique.
    job.getConfiguration.set("spark.sql.sources.writeJobUUID", description.uuid)

    // When `PLANNED_WRITE_ENABLED` is true, the optimizer rule V1Writes will add logical sort
    // operator based on the required ordering of the V1 write command. So the output
    // ordering of the physical plan should always match the required ordering. Here
    // we set the variable to verify this behavior in tests.
    // There are two cases where FileFormatWriter still needs to add physical sort:
    // 1) When the planned write config is disabled.
    // 2) When the concurrent writers are enabled (in this case the required ordering of a
    //    V1 write command will be empty).
    if (Utils.isTesting) outputOrderingMatched = orderingMatched

    if (writeFilesOpt.isDefined) {
      // build `WriteFilesSpec` for `WriteFiles`
      val concurrentOutputWriterSpecFunc = (plan: SparkPlan) => {
        val sortPlan = createSortPlan(plan, requiredOrdering, outputSpec)
        createConcurrentOutputWriterSpec(sparkSession, sortPlan, sortColumns)
      }
      val writeSpec = WriteFilesSpec(
        description = description,
        committer = committer,
        concurrentOutputWriterSpecFunc = concurrentOutputWriterSpecFunc
      )
      executeWrite(sparkSession, plan, writeSpec, job)
    } else {
      executeWrite(
        sparkSession,
        plan,
        job,
        description,
        emptyFileDescription,
        committer,
        outputSpec,
        requiredOrdering,
        actualOrdering,
        partitionColumns,
        sortColumns,
        isNativeWritable
      )
    }
  }
  // scalastyle:on argcount

  private def executeWrite(
                            sparkSession: SparkSession,
                            plan: SparkPlan,
                            job: Job,
                            description: WriteJobDescription,
                            emptyFileDescription: WriteJobDescription,
                            committer: FileCommitProtocol,
                            outputSpec: OutputSpec,
                            requiredOrdering: Seq[Expression],
                            actualOrdering: Seq[SortOrder],
                            partitionColumns: Seq[Attribute],
                            sortColumns: Seq[Attribute],
                            writeOffloadable: Boolean): Set[String] = {
    val projectList = V1WritesUtils.convertEmptyToNull(plan.output, partitionColumns)
    val empty2NullPlan = if (projectList.nonEmpty) ProjectExecTransformer(projectList, plan) else plan

    writeAndCommit(job, description, committer) {
      def collapseStages(input: SparkPlan): SparkPlan =
        GenerateTransformStageId()(
          ColumnarCollapseTransformStages(new GlutenConfig(sparkSession.sessionState.conf))(input))
      val sortedAfterProject = isSortedAfterProject(requiredOrdering, actualOrdering, projectList)
      val (planToExecute, concurrentOutputWriterSpec) = if (sortedAfterProject) {
        // The empty-to-null project is a bare transformer, which can't run outside a stage.
        (if (projectList.nonEmpty) collapseStages(empty2NullPlan) else empty2NullPlan, None)
      } else {
        val sortPlan = createSortPlan(empty2NullPlan, requiredOrdering, outputSpec)
        val concurrentOutputWriterSpec =
          createConcurrentOutputWriterSpec(sparkSession, sortPlan, sortColumns)
        if (concurrentOutputWriterSpec.isDefined) {
          (empty2NullPlan, concurrentOutputWriterSpec)
        } else {
          def addNativeSort(input: SparkPlan): SparkPlan = {
            val nativeSortPlan = SortExecTransformer(sortPlan.sortOrder, sortPlan.global, child = input)
            val validationResult = nativeSortPlan.doValidate()
            assert(validationResult.ok(),
              s"Sort operation for Delta write is not offload-able: ${validationResult.reason()}")
            nativeSortPlan
          }
          val newPlan = sortPlan.child match {
            case wst @ WholeStageTransformer(wholeStageChild, _) =>
              wst.withNewChildren(Seq(addNativeSort(wholeStageChild)))
            case other if Convention.get(other).batchType == VeloxBatchType =>
              collapseStages(addNativeSort(other))
            case other =>
              Transitions.toBatchPlan(sortPlan, VeloxBatchType)
          }
          (newPlan, None)
        }
      }

      val wrappedPlanToExecute = if (writeOffloadable) {
        BackendsApiManager.getSparkPlanExecApiInstance.genColumnarToCarrierRow(planToExecute)
      } else {
        Transitions.toRowPlan(planToExecute)
      }

      // In testing, this is the only way to get hold of the actually executed plan written to file
      if (Utils.isTesting) executedPlan = Some(wrappedPlanToExecute)

      val rdd = wrappedPlanToExecute.execute()

      // SPARK-23271 If we are attempting to write a zero partition rdd, create a dummy single
      // partition rdd to make sure we at least set up one write task to write the metadata.
      val rddWithNonEmptyPartitions = if (rdd.partitions.length == 0) {
        sparkSession.sparkContext.parallelize(Array.empty[InternalRow], 1)
      } else {
        rdd
      }

      val jobTrackerID = SparkHadoopWriterUtils.createJobTrackerID(new Date())
      val ret = new Array[WriteTaskResult](rddWithNonEmptyPartitions.partitions.length)
      val partitionColumnToDataType = description.partitionColumns
        .map(attr => (attr.name, attr.dataType)).toMap
      sparkSession.sparkContext.runJob(
        rddWithNonEmptyPartitions,
        (taskContext: TaskContext, iter: Iterator[InternalRow]) => {
          executeTask(
            description = description,
            emptyFileDescription = emptyFileDescription,
            jobTrackerID = jobTrackerID,
            sparkStageId = taskContext.stageId(),
            sparkPartitionId = taskContext.partitionId(),
            sparkAttemptNumber = taskContext.taskAttemptId().toInt & Integer.MAX_VALUE,
            committer,
            iterator = iter,
            concurrentOutputWriterSpec = concurrentOutputWriterSpec,
            partitionColumnToDataType
          )
        },
        rddWithNonEmptyPartitions.partitions.indices,
        (index, res: WriteTaskResult) => {
          committer.onTaskCommit(res.commitMsg)
          ret(index) = res
        }
      )
      ret
    }
  }

  private def writeAndCommit(
                              job: Job,
                              description: WriteJobDescription,
                              committer: FileCommitProtocol)(f: => Array[WriteTaskResult]): Set[String] = {
    // This call shouldn't be put into the `try` block below because it only initializes and
    // prepares the job, any exception thrown from here shouldn't cause abortJob() to be called.
    committer.setupJob(job)
    try {
      val ret = f
      val commitMsgs = ret.map(_.commitMsg)

      logInfo(log"Start to commit write Job ${SparkMDC.of(DeltaLogKeys.JOB_ID, description.uuid)}.")
      val (_, duration) = Utils.timeTakenMs { committer.commitJob(job, commitMsgs) }
      logInfo(log"Write Job ${SparkMDC.of(DeltaLogKeys.JOB_ID, description.uuid)} committed. " +
        log"Elapsed time: ${SparkMDC.of(DeltaLogKeys.DURATION, duration)} ms.")

      processStats(description.statsTrackers, ret.map(_.summary.stats), duration)
      logInfo(log"Finished processing stats for write job " +
        log"${SparkMDC.of(DeltaLogKeys.JOB_ID, description.uuid)}.")

      // return a set of all the partition paths that were updated during this job
      ret.map(_.summary.updatedPartitions).reduceOption(_ ++ _).getOrElse(Set.empty)
    } catch {
      case cause: Throwable =>
        logError(log"Aborting job ${SparkMDC.of(DeltaLogKeys.JOB_ID, description.uuid)}", cause)
        committer.abortJob(job)
        throw cause
    }
  }

  /**
   * Write files using [[SparkPlan.executeWrite]]
   */
  private def executeWrite(
                            session: SparkSession,
                            planForWrites: SparkPlan,
                            writeFilesSpec: WriteFilesSpec,
                            job: Job): Set[String] = {
    val committer = writeFilesSpec.committer
    val description = writeFilesSpec.description

    // In testing, this is the only way to get hold of the actually executed plan written to file
    if (Utils.isTesting) executedPlan = Some(planForWrites)

    writeAndCommit(job, description, committer) {
      val rdd = planForWrites.executeWrite(writeFilesSpec)
      val ret = new Array[WriteTaskResult](rdd.partitions.length)
      session.sparkContext.runJob(
        rdd,
        (context: TaskContext, iter: Iterator[WriterCommitMessage]) => {
          assert(iter.hasNext)
          val commitMessage = iter.next()
          assert(!iter.hasNext)
          commitMessage
        },
        rdd.partitions.indices,
        (index, res: WriterCommitMessage) => {
          assert(res.isInstanceOf[WriteTaskResult])
          val writeTaskResult = res.asInstanceOf[WriteTaskResult]
          committer.onTaskCommit(writeTaskResult.commitMsg)
          ret(index) = writeTaskResult
        }
      )
      ret
    }
  }

  private def createSortPlan(
                              plan: SparkPlan,
                              requiredOrdering: Seq[Expression],
                              outputSpec: OutputSpec): SortExec = {
    // SPARK-21165: the `requiredOrdering` is based on the attributes from analyzed plan, and
    // the physical plan may have different attribute ids due to optimizer removing some
    // aliases. Here we bind the expression ahead to avoid potential attribute ids mismatch.
    val orderingExpr =
      bindReferences(requiredOrdering.map(SortOrder(_, Ascending)), outputSpec.outputColumns)
    SortExec(orderingExpr, global = false, child = plan)
  }

  /**
   * Whether input sorted by `actualOrdering` is still sorted by `requiredOrdering` after
   * `projectList`, whose Empty2Null turns "" into null. With one such column, the last required
   * one, null and "" stay next to each other when the column is ASC NULLS FIRST or DESC NULLS
   * LAST. Otherwise the project can break up a partition: sorted (null, 1), (null, 2), ("", 1)
   * becomes (null, 1), (null, 2), (null, 1).
   */
  private def isSortedAfterProject(
      requiredOrdering: Seq[Expression],
      actualOrdering: Seq[SortOrder],
      projectList: Seq[NamedExpression]): Boolean = {
    V1WritesUtils.isOrderingMatched(requiredOrdering, actualOrdering) &&
    (projectList.collect { case Alias(Empty2Null(column), _) => column } match {
      case Seq() => true
      case Seq(column) if requiredOrdering.lastOption.exists(_.semanticEquals(column)) =>
        val order = actualOrdering(requiredOrdering.length - 1)
        (order.direction, order.nullOrdering) match {
          case (Ascending, NullsFirst) | (Descending, NullsLast) => true
          case _ => false
        }
      case _ => false
    })
  }

  private def createConcurrentOutputWriterSpec(
                                                sparkSession: SparkSession,
                                                sortPlan: SortExec,
                                                sortColumns: Seq[Attribute]): Option[ConcurrentOutputWriterSpec] = {
    val maxWriters = sparkSession.sessionState.conf.maxConcurrentOutputFileWriters
    val concurrentWritersEnabled = maxWriters > 0 && sortColumns.isEmpty
    if (concurrentWritersEnabled) {
      Some(ConcurrentOutputWriterSpec(maxWriters, () => sortPlan.createSorter()))
    } else {
      None
    }
  }

  /**
   * Whether the task has rows. This runs the input plan, so its errors are wrapped as the write's
   * would be.
   */
  private def hasRows(iterator: Iterator[InternalRow], description: WriteJobDescription): Boolean =
    try {
      iterator.hasNext
    } catch {
      case e: FetchFailedException => throw e
      case t: Throwable =>
        throw QueryExecutionErrors.taskFailedWhileWritingRowsError(description.path, t)
    }

  /** Writes data out in a single Spark task. */
  private def executeTask(
                           description: WriteJobDescription,
                           emptyFileDescription: WriteJobDescription,
                           jobTrackerID: String,
                           sparkStageId: Int,
                           sparkPartitionId: Int,
                           sparkAttemptNumber: Int,
                           committer: FileCommitProtocol,
                           iterator: Iterator[InternalRow],
                           concurrentOutputWriterSpec: Option[ConcurrentOutputWriterSpec],
                           partitionColumnToDataType: Map[String, DataType]): WriteTaskResult = {

    val jobId = SparkHadoopWriterUtils.createJobID(jobTrackerID, sparkStageId)
    val taskId = new TaskID(jobId, TaskType.MAP, sparkPartitionId)
    val taskAttemptId = new TaskAttemptID(taskId, sparkAttemptNumber)

    // Velox writes no Parquet footer without rows, so the first partition writes that file with
    // Spark's Parquet writer, on its own copy of the job conf.
    val writesEmptyFile = sparkPartitionId == 0 && description.partitionColumns.isEmpty &&
      description.bucketSpec.isEmpty && !hasRows(iterator, description)

    // Set up the attempt context required to use in the output committer.
    val taskAttemptContext: TaskAttemptContext = {
      // Set up the configuration object
      val hadoopConf = if (writesEmptyFile) {
        val conf = new Configuration(description.serializableHadoopConf.value)
        VeloxCompatibleParquetWriteSupport.configure(conf)
        conf
      } else {
        description.serializableHadoopConf.value
      }
      hadoopConf.set("mapreduce.job.id", jobId.toString)
      hadoopConf.set("mapreduce.task.id", taskAttemptId.getTaskID.toString)
      hadoopConf.set("mapreduce.task.attempt.id", taskAttemptId.toString)
      hadoopConf.setBoolean("mapreduce.task.ismap", true)
      hadoopConf.setInt("mapreduce.task.partition", 0)

      if (partitionColumnToDataType.isEmpty) {
        new TaskAttemptContextImpl(hadoopConf, taskAttemptId)
      } else {
        new DeltaFileFormatWriter.PartitionedTaskAttemptContextImpl(hadoopConf, taskAttemptId, partitionColumnToDataType)
      }
    }

    committer.setupTask(taskAttemptContext)

    val dataWriter =
      if (sparkPartitionId != 0 && !iterator.hasNext) {
        // In case of empty job, leave first partition to save meta for file format like parquet.
        new EmptyDirectoryDataWriter(description, taskAttemptContext, committer)
      } else if (description.partitionColumns.isEmpty && description.bucketSpec.isEmpty) {
        val writerDescription = if (writesEmptyFile) emptyFileDescription else description
        new SingleDirectoryDataWriter(writerDescription, taskAttemptContext, committer)
      } else {
        concurrentOutputWriterSpec match {
          case Some(spec) =>
            // TODO: Concurrent writer is not yet supported.
            new DynamicPartitionDataConcurrentWriter(
              description,
              taskAttemptContext,
              committer,
              spec
            )
          case _ =>
            // Columnar-based partition writer to divide the input batch by partition values
            // and bucket IDs in advance.
            new GlutenDynamicPartitionDataSingleWriter(description, taskAttemptContext, committer)
        }
      }

    try {
      Utils.tryWithSafeFinallyAndFailureCallbacks(block = {
        // Execute the task to write rows out and commit the task.
        dataWriter.writeWithIterator(iterator)
        dataWriter.commit()
      })(catchBlock = {
        // If there is an error, abort the task
        dataWriter.abort()
        logError(log"Job ${SparkMDC.of(DeltaLogKeys.JOB_ID, jobId)} aborted.")
      }, finallyBlock = {
        dataWriter.close()
      })
    } catch {
      case e: FetchFailedException =>
        throw e
      case f: FileAlreadyExistsException if SQLConf.get.fastFailFileFormatOutput =>
        // If any output file to write already exists, it does not make sense to re-run this task.
        // We throw the exception and let Executor throw ExceptionFailure to abort the job.
        throw new TaskOutputFileAlreadyExistException(f)
      case t: Throwable =>
        throw QueryExecutionErrors.taskFailedWhileWritingRowsError(description.path, t)
    }
  }

  /**
   * For every registered [[WriteJobStatsTracker]], call `processStats()` on it, passing it
   * the corresponding [[WriteTaskStats]] from all executors.
   */
  private def processStats(
                            statsTrackers: Seq[WriteJobStatsTracker],
                            statsPerTask: Seq[Seq[WriteTaskStats]],
                            jobCommitDuration: Long): Unit = {

    val numStatsTrackers = statsTrackers.length
    assert(
      statsPerTask.forall(_.length == numStatsTrackers),
      s"""Every WriteTask should have produced one `WriteTaskStats` object for every tracker.
         |There are $numStatsTrackers statsTrackers, but some task returned
         |${statsPerTask.find(_.length != numStatsTrackers).get.length} results instead.
       """.stripMargin
    )

    val statsPerTracker = if (statsPerTask.nonEmpty) {
      statsPerTask.transpose
    } else {
      statsTrackers.map(_ => Seq.empty)
    }

    statsTrackers.zip(statsPerTracker).foreach {
      case (statsTracker, stats) => statsTracker.processStats(stats, jobCommitDuration)
    }
  }

  private class GlutenDynamicPartitionDataSingleWriter(
                                                          description: WriteJobDescription,
                                                          taskAttemptContext: TaskAttemptContext,
                                                          committer: FileCommitProtocol,
                                                          customMetrics: Map[String, SQLMetric] = Map.empty)
    extends BaseDynamicPartitionDataWriter(
      description,
      taskAttemptContext,
      committer,
      customMetrics) {

    private var currentPartitionValues: Option[UnsafeRow] = None
    private var currentBucketId: Option[Int] = None

    private val partitionColIndice: Array[Int] =
      description.partitionColumns.flatMap {
        pcol =>
          description.allColumns.zipWithIndex.collect {
            case (acol, index) if acol.name == pcol.name && acol.exprId == pcol.exprId => index
          }
      }.toArray

    private val writePartitionColumns =
      description.partitionColumns.exists(description.dataColumns.contains)

    private val statsColumnIndices: Array[Int] =
      description.dataColumns.zipWithIndex.collect {
        case (column, index) if !description.partitionColumns.contains(column) => index
      }.toArray

    private def beforeWrite(record: InternalRow): Unit = {
      val nextPartitionValues = if (isPartitioned) Some(getPartitionValues(record)) else None
      val nextBucketId = if (isBucketed) Some(getBucketId(record)) else None

      if (currentPartitionValues != nextPartitionValues || currentBucketId != nextBucketId) {
        // See a new partition or bucket - write to a new partition dir (or a new bucket file).
        if (isPartitioned && currentPartitionValues != nextPartitionValues) {
          currentPartitionValues = Some(nextPartitionValues.get.copy())
          statsTrackers.foreach(_.newPartition(currentPartitionValues.get))
        }
        if (isBucketed) {
          currentBucketId = nextBucketId
        }

        fileCounter = 0
        renewCurrentWriter(currentPartitionValues, currentBucketId, closeCurrentWriter = true)
      } else if (description.maxRecordsPerFile > 0 &&
        recordsInFile >= description.maxRecordsPerFile) {
        renewCurrentWriterIfTooManyRecords(currentPartitionValues, currentBucketId)
      }
    }

    override def write(record: InternalRow): Unit = {
      record match {
        case carrierRow: BatchCarrierRow =>
          carrierRow match {
            case _: PlaceholderRow =>
            // Do nothing.
            case terminalRow: TerminalRow =>
              writePartitionedBatch(terminalRow)
          }
        case _ =>
          beforeWrite(record)
          writeRecord(record)
      }
    }

    private def writeCurrentBatch(terminalRow: TerminalRow, rowCount: Int): Unit = {
      assert(rowCount > 0)
      currentWriter.write(terminalRow)
      if (writePartitionColumns && statsTrackers.nonEmpty) {
        // Delta's statistics schema excludes partition columns even when the file contains them.
        val statsBatch = ColumnarBatches.select(
          BackendsApiManager.getBackendName, terminalRow.batch(), statsColumnIndices)
        Utils.tryWithSafeFinally {
          val statsRow = terminalRow.withNewBatch(statsBatch)
          statsTrackers.foreach(_.newRow(currentWriter.path, statsRow))
        } {
          statsBatch.close()
        }
      } else {
        statsTrackers.foreach(_.newRow(currentWriter.path, terminalRow))
      }
      recordsInFile += rowCount
    }

    private def writeCurrentBatchWithMaxRecords(
        terminalRow: TerminalRow,
        columnBatch: ColumnarBatch): Unit = {
      val numRows = columnBatch.numRows()
      var offset = 0
      while (offset < numRows) {
        val rowsRemaining = numRows - offset
        val rowsToWrite = if (description.maxRecordsPerFile > 0) {
          if (recordsInFile >= description.maxRecordsPerFile) {
            renewCurrentWriterIfTooManyRecords(currentPartitionValues, currentBucketId)
          }
          math.min(rowsRemaining.toLong, description.maxRecordsPerFile - recordsInFile).toInt
        } else {
          rowsRemaining
        }

        assert(rowsToWrite > 0)
        val batchToWrite =
          if (offset == 0 && rowsToWrite == numRows) {
            columnBatch
          } else {
            VeloxColumnarBatches.slice(columnBatch, offset, rowsToWrite)
          }
        Utils.tryWithSafeFinally {
          writeCurrentBatch(terminalRow.withNewBatch(batchToWrite), rowsToWrite)
        } {
          if (batchToWrite ne columnBatch) {
            batchToWrite.close()
          }
        }
        offset += rowsToWrite
      }
    }

    private def writePartitionStripe(terminalRow: TerminalRow, blockStripe: BlockStripe): Unit = {
      val currentColumnBatch = blockStripe.getColumnarBatch
      Utils.tryWithSafeFinally {
        beforeWrite(blockStripe.getHeadingRow)
        assert(currentColumnBatch.numRows() > 0)
        writeCurrentBatchWithMaxRecords(terminalRow, currentColumnBatch)
      } {
        currentColumnBatch.close()
      }
    }

    private def writePartitionedBatch(terminalRow: TerminalRow): Unit = {
      val numRows = terminalRow.batch().numRows()
      if (numRows > 0) {
        val blockStripes = GlutenFormatFactory.rowSplitter
          .splitBlockByPartitionAndBucket(
            terminalRow.batch(), partitionColIndice, isBucketed, writePartitionColumns)
        val iter = blockStripes.iterator()
        Utils.tryWithSafeFinally {
          while (iter.hasNext) {
            writePartitionStripe(terminalRow, iter.next())
          }
        } {
          // Velox creates all stripe batches eagerly, and release() does not close them.
          // On failure, the current stripe has already been closed by writePartitionStripe.
          while (iter.hasNext) {
            val remainingBatch = iter.next().getColumnarBatch
            Utils.tryLogNonFatalError(remainingBatch.close())
          }
          blockStripes.release()
        }
      }
    }
  }
}
// spotless:on
