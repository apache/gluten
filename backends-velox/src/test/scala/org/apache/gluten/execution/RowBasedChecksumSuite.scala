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

import org.apache.gluten.config.{GlutenConfig, HashShuffleWriterType, ShuffleWriterType, SortShuffleWriterType}

import org.apache.spark.{SparkConf, TaskContext}
import org.apache.spark.shuffle.ShuffleChecksumTestUtil
import org.apache.spark.sql.{Column, Dataset}
import org.apache.spark.sql.catalyst.plans.physical.SinglePartition
import org.apache.spark.sql.execution.ColumnarShuffleExchangeExec
import org.apache.spark.sql.functions.{array, col, lit, map, struct, sum, udf, when}

import scala.util.{Failure, Success, Try}

class RowBasedChecksumSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.shuffle.orderIndependentChecksum.enabled", "true")
      // ANSI mode is on by default since Spark 4.0, and Gluten falls back to vanilla Spark under it
      // (spark.gluten.sql.ansiFallback.enabled), so the plan would have no columnar shuffle.
      .set("spark.sql.ansi.enabled", "false")
      // Shuffle file cleanup at the end of a query also unregisters the shuffle from the
      // MapOutputTracker in local mode, which drops the checksums that the test reads.
      .set("spark.sql.classic.shuffleDependency.fileCleanup.enabled", "false")
      // The test finds the shuffle exchange in the executed plan.
      .set("spark.sql.adaptive.enabled", "false")
      // Use the sort shuffle writer for any number of partitions.
      .set(GlutenConfig.COLUMNAR_SHUFFLE_SORT_PARTITIONS_THRESHOLD.key, "1")
  }

  private def shuffleChecksums(start: Long): Array[Long] = {
    val df = spark.range(start, start + 500, 1, 5).repartition(5, col("id"))
    df.collect()
    val exchanges = df.queryExecution.executedPlan.collect {
      case e: ColumnarShuffleExchangeExec => e
    }
    assert(exchanges.nonEmpty)
    assert(exchanges.forall(_.getShuffleWriterType == SortShuffleWriterType))
    ShuffleChecksumTestUtil.latestShuffleChecksums(spark.sparkContext)
  }

  testWithMinSparkVersion("row-based checksum with the sort shuffle writer", "4.1") {
    val checksums1 = shuffleChecksums(0)
    assert(checksums1.forall(_ != 0L), s"Checksums should be set: ${checksums1.toSeq}")
    val checksums2 = shuffleChecksums(0)
    assert(
      checksums1.sameElements(checksums2),
      s"Checksums not deterministic: ${checksums1.toSeq} vs ${checksums2.toSeq}")
    val checksums3 = shuffleChecksums(500)
    assert(
      checksums1.zip(checksums3).exists { case (a, b) => a != b },
      s"Checksums should differ for different data: ${checksums1.toSeq} vs ${checksums3.toSeq}")
  }

  private val checksumKey = "spark.sql.shuffle.orderIndependentChecksum.enabled"
  private val fullRetryKey = "spark.sql.shuffle.orderIndependentChecksum.enableFullRetryOnMismatch"
  private val queryLevelRollbackKey =
    "spark.sql.shuffle.orderIndependentChecksum.enableQueryLevelRollbackOnMismatch"

  private def onlyColumnarExchange(df: Dataset[_]): ColumnarShuffleExchangeExec = {
    val exchanges = df.queryExecution.executedPlan.collect {
      case e: ColumnarShuffleExchangeExec => e
    }
    assert(exchanges.size == 1, df.queryExecution.executedPlan)
    exchanges.head
  }

  private def dependencyFlag(name: String, df: Dataset[_]): Boolean =
    ShuffleChecksumTestUtil.dependencyFlag(onlyColumnarExchange(df).columnarShuffleDependency, name)

  // Declared deterministic, but returns different values on a map stage retry, as a map task over
  // unordered input can.
  private val tagWithStageAttempt =
    udf((id: Long) => id * 10 + TaskContext.get().stageAttemptNumber())

  /**
   * Runs a query that shuffles `columns` over `spark.range(0, 1000)`, partitioned by the first
   * column `v` of type long, and fails one result task once with a fetch failure so that the map
   * stage runs again. Checks that the shuffle dependency's full-retry flag is `fullRetry`: without
   * the flag the rerun's checksums are never compared, and all rows come back either way. Returns
   * the values of `v`, or the error that failed the job.
   */
  private def collectAcrossMapStageRetry(
      writerType: ShuffleWriterType,
      fullRetry: Boolean,
      columns: Column*): Try[Seq[Long]] = {
    val numPartitions = 5
    val df = spark
      .range(0, 1000, 1, 4)
      .select(columns: _*)
      .repartition(numPartitions, col("v"))
    val exchange = onlyColumnarExchange(df)
    assert(exchange.getShuffleWriterType == writerType)
    assert(
      ShuffleChecksumTestUtil.dependencyFlag(
        exchange.columnarShuffleDependency,
        "checksumMismatchFullRetryEnabled") == fullRetry,
      s"${writerType.name} shuffle: the full-retry flag is not $fullRetry"
    )
    val shuffleId = exchange.shuffleId
    // Runs the job outside SQL execution, as a `Dataset.rdd` job does: the map tasks then see no
    // session configuration, so the shuffle dependency must carry the checksum decision.
    Try {
      df.queryExecution.toRdd
        .mapPartitionsWithIndex {
          (partition, rows) =>
            if (TaskContext.get().stageAttemptNumber() == 0 && partition == numPartitions - 1) {
              ShuffleChecksumTestUtil.failAllMapOutputsAfterAnotherTaskFinished(shuffleId)
            }
            rows.map(_.getLong(0))
        }
        .collect()
        .toSeq
    }
  }

  private val writerTypes = Seq(
    HashShuffleWriterType -> Int.MaxValue.toString,
    SortShuffleWriterType -> "1"
  )

  testWithMinSparkVersion(
    "a checksum mismatch after a map stage retry rolls back the consumer stage",
    "4.2") {
    writerTypes.foreach {
      case (writerType, sortPartitionsThreshold) =>
        withSQLConf(
          GlutenConfig.COLUMNAR_SHUFFLE_SORT_PARTITIONS_THRESHOLD.key -> sortPartitionsThreshold) {
          // The full-retry flag alone turns the checksum on.
          withSQLConf(fullRetryKey -> "true", checksumKey -> "false") {
            collectAcrossMapStageRetry(
              writerType,
              fullRetry = true,
              tagWithStageAttempt(col("id")).as("v")) match {
              case Success(values) =>
                fail(
                  s"${writerType.name} shuffle: the job returned ${values.size} rows from map " +
                    s"stage attempts ${values.map(_ % 10).distinct.sorted.mkString(", ")}")
              case Failure(e) =>
                // A result task that already finished read the first map attempt, and Spark
                // cannot roll back a finished result task, so it fails the job.
                assert(e.getMessage.contains("cannot rollback the ResultStage"), e.getMessage)
            }
          }
          // Without full retry, the scheduler re-runs the lost map output and the unfinished
          // result tasks, but does not roll back result tasks that already finished.
          withSQLConf(fullRetryKey -> "false") {
            val values =
              collectAcrossMapStageRetry(
                writerType,
                fullRetry = false,
                tagWithStageAttempt(col("id")).as("v")).get
            assert(values.exists(_ % 10 == 1), "the map stage did not run again")
          }
        }
    }
  }

  testWithMinSparkVersion(
    "a map stage retry over NULL elements of arrays and maps returns all rows",
    "4.1") {
    // The values under NULL elements of arrays and maps are not part of the row and can differ
    // between two runs of the same map task. The hash writer does not hash them; the schemas it
    // does not check get no full-retry flag. Spark 4.1 has no full-retry flag.
    val nullEveryThird = when(col("id") % 3 === 0, lit(null)).otherwise(col("id"))
    Seq(
      array(nullEveryThird) -> true,
      map(lit(1), nullEveryThird) -> false,
      struct(array(nullEveryThird).as("a")) -> true
    ).foreach {
      case (column, hashWriterFullRetry) =>
        writerTypes.foreach {
          case (writerType, sortPartitionsThreshold) =>
            val thresholdKey = GlutenConfig.COLUMNAR_SHUFFLE_SORT_PARTITIONS_THRESHOLD.key
            val fullRetry = isSparkVersionGE("4.2") && hashWriterFullRetry &&
              writerType == HashShuffleWriterType
            withSQLConf(thresholdKey -> sortPartitionsThreshold, fullRetryKey -> "true") {
              val values = collectAcrossMapStageRetry(
                writerType,
                fullRetry,
                col("id").as("v"),
                column.as("a")).get
              assert(values.sorted == (0L until 1000L), s"${writerType.name} shuffle of $column")
            }
        }
    }
  }

  testWithSpecifiedSparkVersion(
    "on Spark 4.1 the full-retry setting turns on the checksum but not the flag",
    "4.1") {
    withSQLConf(fullRetryKey -> "true", checksumKey -> "false") {
      val df = spark.range(0, 500, 1, 5).repartition(5, col("id"))
      assert(!dependencyFlag("checksumMismatchFullRetryEnabled", df))
      // Outside SQL execution, so the map tasks see no session configuration.
      df.queryExecution.toRdd.map(_.getLong(0)).collect()
      val checksums = ShuffleChecksumTestUtil.latestShuffleChecksums(spark.sparkContext)
      assert(checksums.nonEmpty && checksums.forall(_ != 0L), checksums.toSeq)
    }
  }

  testWithMinSparkVersion(
    "hash shuffle: a changed array element after a map stage retry rolls back",
    "4.2") {
    val column = array(tagWithStageAttempt(col("id")))
    val thresholdKey = GlutenConfig.COLUMNAR_SHUFFLE_SORT_PARTITIONS_THRESHOLD.key
    withSQLConf(thresholdKey -> Int.MaxValue.toString, fullRetryKey -> "true") {
      val result =
        collectAcrossMapStageRetry(
          HashShuffleWriterType,
          fullRetry = true,
          col("id").as("v"),
          column.as("a"))
      result match {
        case Success(values) => fail(s"the job returned ${values.size} rows")
        case Failure(e) =>
          assert(e.getMessage.contains("cannot rollback the ResultStage"), e.getMessage)
      }
    }
  }

  testWithMinSparkVersion(
    "a map stage retry with unchanged output returns all rows",
    "4.2") {
    // A rerun of a deterministic map task reports the same checksums, so the full retry finds no
    // mismatch and keeps the rows of the result tasks that already finished.
    val nullEveryThird = when(col("id") % 3 === 0, lit(null)).otherwise(col("id"))
    writerTypes.foreach {
      case (writerType, sortPartitionsThreshold) =>
        val thresholdKey = GlutenConfig.COLUMNAR_SHUFFLE_SORT_PARTITIONS_THRESHOLD.key
        // Counts map rows computed by a retried map stage; the output does not depend on it.
        val retriedRows = spark.sparkContext.longAccumulator
        val countRetried = udf {
          (id: Long) =>
            if (TaskContext.get().stageAttemptNumber() > 0) {
              retriedRows.add(1)
            }
            id
        }
        // Arrays only with the hash writer: with the sort writer they get no full-retry flag.
        val arrays =
          if (writerType == HashShuffleWriterType) {
            Seq(array(nullEveryThird, col("id")).as("a"))
          } else {
            Seq.empty
          }
        withSQLConf(thresholdKey -> sortPartitionsThreshold, fullRetryKey -> "true") {
          val values = collectAcrossMapStageRetry(
            writerType,
            fullRetry = true,
            Seq(
              countRetried(col("id")).as("v"),
              nullEveryThird.cast("string").as("s"),
              (nullEveryThird * 0.5).as("d"),
              struct(nullEveryThird.as("x")).as("t")) ++ arrays: _*
          ).get
          assert(values.sorted == (0L until 1000L), s"${writerType.name} shuffle")
          assert(retriedRows.value > 0, s"${writerType.name} shuffle: the map stage did not rerun")
        }
    }
  }

  testWithMinSparkVersion("the shuffle dependency follows the full-retry setting", "4.2") {
    def hashShuffle: Dataset[_] = spark.range(100).repartition(5, col("id"))
    withSQLConf(fullRetryKey -> "true") {
      assert(dependencyFlag("checksumMismatchFullRetryEnabled", hashShuffle))
      // The hash writer hashes row values. The sort writer hashes row bytes, which for arrays and
      // maps include the bytes under NULL elements. The hash writer hashes the entries of a map in
      // any order, so it misses a retry that only reorders them; posexplode can see the order.
      val thresholdKey = GlutenConfig.COLUMNAR_SHUFFLE_SORT_PARTITIONS_THRESHOLD.key
      def fullRetryFlag(column: Column, writerType: ShuffleWriterType): Boolean = {
        val exchange = onlyColumnarExchange(
          spark.range(100).select(col("id"), column.as("c")).repartition(5, col("id")))
        assert(exchange.shuffleWriterType == writerType)
        ShuffleChecksumTestUtil.dependencyFlag(
          exchange.columnarShuffleDependency,
          "checksumMismatchFullRetryEnabled")
      }
      Seq(array(col("id")), struct(array(col("id")).as("a"))).foreach {
        column =>
          withSQLConf(thresholdKey -> Int.MaxValue.toString) {
            assert(fullRetryFlag(column, HashShuffleWriterType), s"$column")
          }
          withSQLConf(thresholdKey -> "1") {
            assert(!fullRetryFlag(column, SortShuffleWriterType), s"$column")
          }
      }
      Seq(map(lit(1), col("id")), array(map(lit(1), col("id")))).foreach {
        column =>
          withSQLConf(thresholdKey -> Int.MaxValue.toString) {
            assert(!fullRetryFlag(column, HashShuffleWriterType), s"$column")
          }
          withSQLConf(thresholdKey -> "1") {
            assert(!fullRetryFlag(column, SortShuffleWriterType), s"$column")
          }
      }
      // The hash shuffle writer computes no row-based checksum for a single partition, so a
      // mismatch could never be seen there.
      val singlePartition = spark.range(0, 100, 1, 4).agg(sum("id"))
      assert(onlyColumnarExchange(singlePartition).outputPartitioning == SinglePartition)
      assert(!dependencyFlag("checksumMismatchFullRetryEnabled", singlePartition))
    }
    withSQLConf(fullRetryKey -> "false") {
      assert(!dependencyFlag("checksumMismatchFullRetryEnabled", hashShuffle))
    }
  }

  testWithMinSparkVersion(
    "the shuffle dependency follows the query-level rollback setting",
    "4.2") {
    Seq(true, false).foreach {
      enabled =>
        withSQLConf(fullRetryKey -> "true", queryLevelRollbackKey -> enabled.toString) {
          val df = spark.range(100).repartition(5, col("id"))
          assert(dependencyFlag("checksumMismatchQueryLevelRollbackEnabled", df) == enabled)
        }
    }
  }
}
