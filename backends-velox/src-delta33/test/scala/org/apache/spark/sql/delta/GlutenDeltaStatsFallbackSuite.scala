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

import org.apache.gluten.config.{GlutenConfig, VeloxConfig}
import org.apache.gluten.execution.{HashAggregateExecTransformer, RowToVeloxColumnarExec, VeloxColumnarToCarrierRowExec}

import org.apache.spark.SparkConf
import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.delta.files.GlutenDeltaFileFormatWriter
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.{DeltaFileStatistics, DeltaJobStatisticsTracker, GlutenDeltaJobStatsTracker}
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.{ProjectExec, SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.aggregate.SortAggregateExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, LongType, StructType}

import org.apache.hadoop.fs.Path
import org.apache.logging.log4j.Level
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.json4s.{JInt, JNothing, JString}
import org.json4s.jackson.JsonMethods.parse

import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.JavaConverters._

class GlutenDeltaStatsFallbackSuite extends QueryTest with DeltaSQLCommandTest {

  import testImplicits._

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(SQLConf.ANSI_ENABLED.key, "false")
      .set(GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key, "false")
      .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
      .set(SQLConf.SESSION_LOCAL_TIMEZONE.key, "UTC")
      .set(DeltaSQLConf.DELTA_COLLECT_STATS.key, "true")
      .set("spark.databricks.delta.optimizeWrite.enabled", "false")
  }

  private def nativeStatsPlans(path: String)(write: => Unit): Seq[SparkPlan] = {
    val plans = new ConcurrentLinkedQueue[SparkPlan]()
    GlutenDeltaJobStatsTracker.withStatsPlanObserver {
      (statsPath, plan) =>
        if (statsPath.toUri.getPath == path) {
          plans.add(plan)
        }
    }(write)
    plans.asScala.toSeq
  }

  private def assertNativeParquetFile(path: Path): Unit = {
    val reader = ParquetFileReader.open(
      HadoopInputFile.fromPath(path, spark.sessionState.newHadoopConf()))
    try {
      // Vanilla Spark writes its version to the footer; the Velox writer does not.
      assert(
        !reader.getFooter.getFileMetaData.getKeyValueMetaData
          .containsKey("org.apache.spark.version"),
        s"$path did not use the native file writer")
    } finally {
      reader.close()
    }
  }

  // Disabling only aggregation leaves a native projection above a rejected Spark aggregate.
  for ((projectEnabled, aggregateEnabled) <- Seq((true, true), (false, true), (true, false))) {
    test(s"native writes preserve statistics: project=$projectEnabled, agg=$aggregateEnabled") {
      withSQLConf(
        GlutenConfig.COLUMNAR_PROJECT_ENABLED.key -> projectEnabled.toString,
        GlutenConfig.COLUMNAR_HASHAGG_ENABLED.key -> aggregateEnabled.toString,
        SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true"
      ) {
        withTempDir {
          dir =>
            val path = dir.getCanonicalPath
            val schema = new StructType()
              .add("value", LongType)
              .add("all_null", LongType)
              .add("nested", new StructType().add("value", LongType))
            val rows = Seq(
              Row(3L, null, Row(3L)),
              Row(null, null, Row(null)),
              Row(-2L, null, Row(-2L)),
              Row(5L, null, Row(5L)),
              Row(null, null, null))
            val data = spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema)
            val plans = nativeStatsPlans(path) {
              data.write.format("delta").save(path)
              data.write.format("delta").mode("append").save(path)
            }
            assert(
              plans.nonEmpty == (projectEnabled && aggregateEnabled),
              s"Unexpected native statistics execution: ${plans.map(_.treeString).mkString}")
            plans.foreach {
              plan =>
                assert(plan.exists(_.isInstanceOf[HashAggregateExecTransformer]), plan.treeString)
                assert(!plan.exists(_.isInstanceOf[SortAggregateExec]), plan.treeString)
                assert(!plan.exists(_.isInstanceOf[ProjectExec]), plan.treeString)
            }

            withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
              val files = DeltaLog.forTable(spark, path).update().allFiles.collect()
              assert(files.length == 2)
              files.foreach {
                file =>
                  val filePath = DeltaFileOperations.absolutePath(path, file.path)
                  assertNativeParquetFile(filePath)
                  checkAnswer(spark.read.parquet(filePath.toString), rows)
                  val stats = parse(file.stats)
                  assert(stats \ "numRecords" == JInt(5), file.stats)
                  assert(stats \ "nullCount" \ "value" == JInt(2), file.stats)
                  assert(stats \ "nullCount" \ "all_null" == JInt(5), file.stats)
                  assert(stats \ "nullCount" \ "nested" \ "value" == JInt(2), file.stats)
                  assert(stats \ "minValues" \ "value" == JInt(-2), file.stats)
                  assert(stats \ "maxValues" \ "value" == JInt(5), file.stats)
                  assert(stats \ "minValues" \ "nested" \ "value" == JInt(-2), file.stats)
                  assert(stats \ "maxValues" \ "nested" \ "value" == JInt(5), file.stats)
                  assert(stats \ "minValues" \ "all_null" == JNothing, file.stats)
                  assert(stats \ "maxValues" \ "all_null" == JNothing, file.stats)
              }
              checkAnswer(spark.read.format("delta").load(path), rows ++ rows)
            }
        }
      }
    }
  }

  // Four-row batches cross partition boundaries; a sixteen-row batch also spans multiple files.
  for (batchSize <- Seq(4, 16)) {
    test(s"partitioned native writes preserve per-file fallback statistics: batch=$batchSize") {
      withSQLConf(
        GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> batchSize.toString,
        GlutenConfig.COLUMNAR_HASHAGG_ENABLED.key -> "false",
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0",
        SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key -> "true",
        "spark.databricks.delta.properties.defaults.writePartitionColumnsToParquet" -> "false"
      ) {
        withTempDir {
          dir =>
            val path = dir.getCanonicalPath
            val schema = new StructType().add("id", LongType).add("part", IntegerType)
            val expected = Seq((null, 3), (Int.box(0), 4), (Int.box(1), 9)).flatMap {
              case (part, count) =>
                (0 until count).map(i => Row(if (i % 3 == 0) null else Long.box(i / 2), part))
            }
            GlutenDeltaFileFormatWriter.clearExecutedPlanForTesting()
            val plans = nativeStatsPlans(path) {
              spark.createDataFrame(spark.sparkContext.parallelize(expected, 1), schema)
                .write.format("delta").partitionBy("part").option("maxRecordsPerFile", "4")
                .save(path)
            }
            assert(GlutenDeltaFileFormatWriter.getExecutedPlanForTesting.nonEmpty)
            assert(plans.isEmpty, s"Expected statistics fallback: ${plans.map(_.treeString)}")

            withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
              val files = DeltaLog.forTable(spark, path).update().allFiles.collect()
              val sizes = files.toSeq.map {
                file =>
                  val filePath = DeltaFileOperations.absolutePath(path, file.path)
                  assertNativeParquetFile(filePath)
                  val rows = spark.read.parquet(filePath.toString).select("id").collect()
                  val values = rows.filterNot(_.isNullAt(0)).map(_.getLong(0))
                  val stats = parse(file.stats)
                  assert(stats \ "numRecords" == JInt(rows.length), file.stats)
                  assert(
                    stats \ "nullCount" \ "id" == JInt(rows.length - values.length),
                    file.stats)
                  assert(
                    stats \ "minValues" \ "id" == (if (values.isEmpty) JNothing
                                                   else JInt(values.min)),
                    file.stats)
                  assert(
                    stats \ "maxValues" \ "id" == (if (values.isEmpty) JNothing
                                                   else JInt(values.max)),
                    file.stats)
                  file.partitionValues("part") -> rows.length
              }.groupBy(_._1).map { case (part, counts) => part -> counts.map(_._2).sorted }
              assert(sizes == Map((null, Seq(3)), "0" -> Seq(4), "1" -> Seq(1, 4, 4)))
              checkAnswer(spark.read.format("delta").load(path).select("id", "part"), expected)
            }
        }
      }
    }
  }

  test("statistics fallback uses the validation log level") {
    def checkLevel(expected: Level): Unit = {
      val appender = new LogAppender("Delta statistics fallback")
      appender.setThreshold(Level.DEBUG)
      val loggerName = GlutenDeltaJobStatsTracker.getClass.getName.stripSuffix("$")
      withLogAppender(appender, loggerNames = Seq(loggerName), level = Some(Level.DEBUG)) {
        withTempDir {
          dir => spark.range(1).coalesce(1).write.format("delta").save(dir.getCanonicalPath)
        }
      }
      val events = appender.loggingEvents.filter(
        _.getMessage.getFormattedMessage.contains("Statistics plan could not be fully offloaded"))
      assert(events.map(_.getLevel).toSet == Set(expected))
    }

    withSQLConf(GlutenConfig.COLUMNAR_PROJECT_ENABLED.key -> "false") {
      checkLevel(Level.WARN)
      withSQLConf(GlutenConfig.VALIDATION_LOG_LEVEL.key -> "DEBUG") {
        checkLevel(Level.DEBUG)
      }
    }
  }

  test("TIMESTAMP_NTZ statistics fall back when type validation rejects offload") {
    withSQLConf(VeloxConfig.ENABLE_TIMESTAMP_NTZ_VALIDATION.key -> "true") {
      withTempDir {
        dir =>
          val path = dir.getCanonicalPath
          val data = Seq("1969-12-31 23:59:59.999999", "2024-01-01 00:00:00.123456", null)
            .toDF("input").selectExpr("CAST(input AS TIMESTAMP_NTZ) AS ts")
          val aggregate = data
            .selectExpr(
              """to_json(named_struct(
                |  'numRecords', count(*),
                |  'minValues', named_struct('ts', min(ts)),
                |  'maxValues', named_struct('ts', max(ts)),
                |  'nullCount', named_struct('ts', sum(CASE WHEN ts IS NULL THEN 1 ELSE 0 END))
                |)) AS stats""".stripMargin)
            .queryExecution.analyzed.collectFirst { case a: Aggregate => a }.get
          val delegate = new DeltaJobStatisticsTracker(
            spark.sessionState.newHadoopConf(),
            new Path(path),
            aggregate.child.output,
            aggregate.aggregateExpressions.head)
          val jobTracker = GlutenDeltaJobStatsTracker(delegate)
          val plans = new ConcurrentLinkedQueue[SparkPlan]()

          // Exercise the statistics stream without bypassing Delta 4's NTZ file-writer gate.
          val taskStats = GlutenDeltaJobStatsTracker.withStatsPlanObserver {
            (_, plan) => plans.add(plan)
          } {
            SQLExecution.withNewExecutionId(data.queryExecution) {
              val carriers = VeloxColumnarToCarrierRowExec(
                RowToVeloxColumnarExec(data.queryExecution.executedPlan))
              carriers.execute().mapPartitions {
                rows =>
                  val tracker = jobTracker.newTaskInstance()
                  val file = s"$path/part.parquet"
                  tracker.newFile(file)
                  rows.foreach(tracker.newRow(file, _))
                  tracker.closeFile(file)
                  Iterator(tracker.getFinalStats(0L))
              }.collect()
            }
          }
          assert(plans.isEmpty, "The rejected NTZ statistics plan should not execute natively")
          assert(taskStats.length == 1)
          assert(taskStats.head.isInstanceOf[DeltaFileStatistics])
          jobTracker.processStats(taskStats.toSeq, 0L)
          assert(delegate.recordedStats.keySet == Set("part.parquet"))
          val stats = parse(delegate.recordedStats("part.parquet"))
          assert(stats \ "numRecords" == JInt(3))
          assert(stats \ "nullCount" \ "ts" == JInt(1))
          assert(stats \ "minValues" \ "ts" == JString("1969-12-31T23:59:59.999"))
          assert(stats \ "maxValues" \ "ts" == JString("2024-01-01T00:00:00.123"))
      }
    }
  }
}
