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
import org.apache.gluten.extension.DeltaPostTransformRules

import org.apache.spark.SparkConf
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.{DataFrame, GlutenDeltaTestUtils, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.execution.{FileSourceScanExec, QueryExecution, SparkPlan, SparkPlanInfo}
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.types._
import org.apache.spark.util.SparkVersionUtil

import org.apache.hadoop.fs.Path

import java.io.File

import scala.collection.JavaConverters._

abstract class DeltaSuite extends WholeStageTransformerSuite {
  protected val rootPath: String = getClass.getResource("/").getPath

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.files.maxPartitionBytes", "1g")
      .set("spark.sql.shuffle.partitions", "1")
      .set("spark.memory.offHeap.size", "2g")
      .set("spark.unsafe.exceptionOnMemoryLeak", "true")
      .set("spark.sql.autoBroadcastJoinThreshold", "-1")
      .set("spark.sql.ansi.enabled", "false")
      .set("spark.sql.sources.useV1SourceList", "avro")
      .set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .set("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  }

  // IdMapping is supported in Delta 2.2 (related to Spark3.3.1)
  test("column mapping mode = id") {
    withTable("delta_cm1") {
      spark.sql(s"""
                   |create table delta_cm1 (id int, name string) using delta
                   |tblproperties ("delta.columnMapping.mode"= "id")
                   |""".stripMargin)
      withSQLConf(vanillaSparkConfs(): _*) {
        spark.sql(s"""
                     |insert into delta_cm1 values (1, "v1"), (2, "v2")
                     |""".stripMargin)
      }
      val df1 = runColumnMappingQuery("select * from delta_cm1", "id")
      checkAnswer(df1, Row(1, "v1") :: Row(2, "v2") :: Nil)

      val df2 = runColumnMappingQuery("select name from delta_cm1 where id = 2", "id")
      checkAnswer(df2, Row("v2") :: Nil)
    }
  }

  test("column mapping mode = name") {
    withTable("delta_cm2") {
      spark.sql(s"""
                   |create table delta_cm2 (id int, name string) using delta
                   |tblproperties ("delta.columnMapping.mode"= "name")
                   |""".stripMargin)
      spark.sql(s"""
                   |insert into delta_cm2 values (1, "v1"), (2, "v2")
                   |""".stripMargin)
      val df1 = runColumnMappingQuery("select * from delta_cm2", "name")
      checkAnswer(df1, Row(1, "v1") :: Row(2, "v2") :: Nil)

      val df2 = runColumnMappingQuery("select name from delta_cm2 where id = 2", "name")
      checkAnswer(df2, Row("v2") :: Nil)
    }
  }

  private def runColumnMappingQuery(query: String, mode: String): DataFrame = {
    runQueryAndCompare(query, noFallBack = mode != "id") {
      df =>
        val plan = df.queryExecution.executedPlan
        val nativeScans = collect(plan) { case scan: DeltaScanTransformer => scan }
        val sparkScans = collect(plan) { case scan: FileSourceScanExec => scan }
        assert(nativeScans.nonEmpty == (mode != "id"), plan)
        assert(sparkScans.nonEmpty == (mode == "id"), plan)
    }
  }

  // Counts files Delta will read for `df`. Driven by `PreparedDeltaFileIndex.inputFiles`, which
  // is the post-pruning, post-stats-skipping file set computed by `PrepareDeltaScan`. Useful for
  // asserting that Delta's file index actually pruned, regardless of what Gluten does later.
  private def deltaInputFileCount(df: org.apache.spark.sql.DataFrame): Int =
    df.inputFiles.length

  // Counts the partition directories selected by the native scan or its Spark fallback.
  // Backed by `selectedPartitions` -> `relation.location.listFiles(partitionFilters, dataFilters)`,
  // which is the exact call site of issue #10511: pre-fix, physical-named partition filters
  // could not match Delta's logical partition schema, so this returned all directories. We use
  // `getPartitionArray` rather than `getPartitions` because the latter reflects post-coalesce
  // splits (Velox may merge small files into one split, hiding the per-partition count).
  private def selectedPartitionCount(df: org.apache.spark.sql.DataFrame): Int = {
    collect(df.queryExecution.executedPlan) {
      case scan: DeltaScanTransformer => scan.getPartitionArray.length
      case scan: FileSourceScanExec =>
        scan.relation.location.listFiles(scan.partitionFilters, scan.dataFilters).length
    }.head
  }

  // Regression for issue #10511: with column mapping, a partition column filter must prune
  // partitions correctly. Pre-fix, Gluten rewrote partition filters to physical names, which
  // broke `PreparedDeltaFileIndex.matchingFiles` and silently returned all files.
  Seq("name", "id").foreach {
    mode =>
      test(s"column mapping mode = $mode with partition filter (single partition col)") {
        withTable("delta_cm_part") {
          spark.sql(s"""
                       |create table delta_cm_part (id int, name string) using delta
                       |partitioned by (id)
                       |tblproperties ("delta.columnMapping.mode" = "$mode")
                       |""".stripMargin)
          // Spark's writer preserves the field IDs required by id-mapped reads.
          withSQLConf(vanillaSparkConfs(): _*) {
            // Use multiple inserts so each value lands in its own partition directory & file.
            spark.sql("insert into delta_cm_part values (1, \"v1\")")
            spark.sql("insert into delta_cm_part values (2, \"v2\")")
            spark.sql("insert into delta_cm_part values (3, \"v3\")")
          }

          // Equality on partition column. 1 of 3 partitions matches.
          val df1 = runColumnMappingQuery("select name from delta_cm_part where id = 2", mode)
          checkAnswer(df1, Row("v2") :: Nil)
          assert(deltaInputFileCount(df1) == 1, "Delta should prune to 1 file")
          assert(selectedPartitionCount(df1) == 1, "scan should select 1 partition")

          // Range on partition column (the exact case from the bug report).
          val df2 = runColumnMappingQuery("select name from delta_cm_part where id > 2", mode)
          checkAnswer(df2, Row("v3") :: Nil)
          assert(deltaInputFileCount(df2) == 1)
          assert(selectedPartitionCount(df2) == 1)

          // IN list on partition column. 2 of 3 partitions match.
          val df3 =
            runColumnMappingQuery("select name from delta_cm_part where id in (1, 3)", mode)
          checkAnswer(df3, Row("v1") :: Row("v3") :: Nil)
          assert(deltaInputFileCount(df3) == 2)
          assert(selectedPartitionCount(df3) == 2)

          // No filter -- baseline: all 3 partitions read.
          val dfAll = runColumnMappingQuery("select name from delta_cm_part", mode)
          assert(deltaInputFileCount(dfAll) == 3)
          assert(selectedPartitionCount(dfAll) == 3)
        }
      }

      test(s"column mapping mode = $mode with partition filter (multi partition col)") {
        withTable("delta_cm_part_multi") {
          spark.sql(s"""
                       |create table delta_cm_part_multi
                       |  (id int, region string, name string)
                       |using delta partitioned by (region, id)
                       |tblproperties ("delta.columnMapping.mode" = "$mode")
                       |""".stripMargin)
          withSQLConf(vanillaSparkConfs(): _*) {
            spark.sql("insert into delta_cm_part_multi values (1, \"us\", \"v1\")")
            spark.sql("insert into delta_cm_part_multi values (2, \"us\", \"v2\")")
            spark.sql("insert into delta_cm_part_multi values (1, \"eu\", \"v3\")")
            spark.sql("insert into delta_cm_part_multi values (2, \"eu\", \"v4\")")
          }

          val df = runColumnMappingQuery(
            "select name from delta_cm_part_multi where region = 'us' and id > 1",
            mode)
          checkAnswer(df, Row("v2") :: Nil)
          assert(deltaInputFileCount(df) == 1, "Delta should prune to 1 file with both filters")
          assert(selectedPartitionCount(df) == 1)

          // Filter on only one of two partition columns.
          val df2 = runColumnMappingQuery(
            "select name from delta_cm_part_multi where region = 'eu'",
            mode)
          checkAnswer(df2, Row("v3") :: Row("v4") :: Nil)
          assert(deltaInputFileCount(df2) == 2)
          assert(selectedPartitionCount(df2) == 2)
        }
      }

      test(s"column mapping mode = $mode with partition + data filter") {
        withTable("delta_cm_part_data") {
          spark.sql(s"""
                       |create table delta_cm_part_data (id int, name string, age int)
                       |using delta partitioned by (id)
                       |tblproperties ("delta.columnMapping.mode" = "$mode")
                       |""".stripMargin)
          withSQLConf(vanillaSparkConfs(): _*) {
            spark.sql("insert into delta_cm_part_data values (1, \"a\", 10), (1, \"b\", 20)")
            spark.sql("insert into delta_cm_part_data values (2, \"c\", 30), (2, \"d\", 40)")
            spark.sql("insert into delta_cm_part_data values (3, \"e\", 50), (3, \"f\", 60)")
          }

          // Combined: partition pruning to id > 1 keeps 2 files; data stats-skipping on age >= 50
          // further drops the id=2 file (max age 40 < 50). Should leave 1 file.
          val df1 = runColumnMappingQuery(
            "select name from delta_cm_part_data where id > 1 and age >= 50",
            mode)
          checkAnswer(df1, Row("e") :: Row("f") :: Nil)
          assert(
            deltaInputFileCount(df1) == 1,
            "partition + stats-skipping should leave 1 file out of 3")

          // Data filter alone -- file-level stats skipping should resolve column names.
          // Only the id=2 file (age 30..40) matches age = 30.
          val df2 =
            runColumnMappingQuery("select name from delta_cm_part_data where age = 30", mode)
          checkAnswer(df2, Row("c") :: Nil)
          assert(
            deltaInputFileCount(df2) == 1,
            "stats-based file skipping should leave 1 file out of 3")
        }
      }

      test(s"column mapping mode = $mode with IS [NOT] NULL on partition col") {
        withTable("delta_cm_part_null") {
          spark.sql(s"""
                       |create table delta_cm_part_null (id int, name string)
                       |using delta partitioned by (id)
                       |tblproperties ("delta.columnMapping.mode" = "$mode")
                       |""".stripMargin)
          withSQLConf(vanillaSparkConfs(): _*) {
            spark.sql("insert into delta_cm_part_null values (1, \"v1\")")
            spark.sql("insert into delta_cm_part_null values (2, \"v2\")")
            spark.sql("insert into delta_cm_part_null values (cast(null as int), \"vn\")")
          }

          val df1 = runColumnMappingQuery(
            "select name from delta_cm_part_null where id is null",
            mode)
          checkAnswer(df1, Row("vn") :: Nil)
          assert(deltaInputFileCount(df1) == 1)
          assert(selectedPartitionCount(df1) == 1)

          val df2 = runColumnMappingQuery(
            "select name from delta_cm_part_null where id is not null",
            mode)
          checkAnswer(df2, Row("v1") :: Row("v2") :: Nil)
          assert(deltaInputFileCount(df2) == 2)
          assert(selectedPartitionCount(df2) == 2)
        }
      }

      test(s"column mapping mode = $mode partition filter survives column rename") {
        withTable("delta_cm_part_rename") {
          spark.sql(s"""
                       |create table delta_cm_part_rename (id int, name string)
                       |using delta partitioned by (id)
                       |tblproperties ("delta.columnMapping.mode" = "$mode")
                       |""".stripMargin)
          withSQLConf(vanillaSparkConfs(): _*) {
            spark.sql("insert into delta_cm_part_rename values (1, \"v1\")")
            spark.sql("insert into delta_cm_part_rename values (2, \"v2\")")
            spark.sql("insert into delta_cm_part_rename values (3, \"v3\")")
          }
          // Rename the partition column. The physical name in storage stays the same; only the
          // logical name changes, so the logical-name-based partition filter must still resolve.
          spark.sql("alter table delta_cm_part_rename rename column id to pid")

          val df = runColumnMappingQuery(
            "select name from delta_cm_part_rename where pid >= 2",
            mode)
          checkAnswer(df, Row("v2") :: Row("v3") :: Nil)
          assert(deltaInputFileCount(df) == 2)
          assert(selectedPartitionCount(df) == 2)
        }
      }

      test(s"column mapping mode = $mode data column rename + filter (file skipping)") {
        withTable("delta_cm_data_rename") {
          spark.sql(s"""
                       |create table delta_cm_data_rename (id int, age int, name string)
                       |using delta
                       |tblproperties ("delta.columnMapping.mode" = "$mode")
                       |""".stripMargin)
          withSQLConf(vanillaSparkConfs(): _*) {
            spark.sql("insert into delta_cm_data_rename values (1, 10, \"a\")")
            spark.sql("insert into delta_cm_data_rename values (2, 20, \"b\")")
            spark.sql("insert into delta_cm_data_rename values (3, 30, \"c\")")
          }
          // Rename a data column. Filter pushdown must still match physical column in parquet,
          // and Delta's stats-based skipping must still resolve the logical name `years`.
          spark.sql("alter table delta_cm_data_rename rename column age to years")

          val df = runColumnMappingQuery(
            "select name from delta_cm_data_rename where years = 20",
            mode)
          checkAnswer(df, Row("b") :: Nil)
          assert(
            deltaInputFileCount(df) == 1,
            "stats skipping on renamed data column should leave 1 file")
        }
      }
  }

  test("delta: time travel") {
    withTable("delta_tm") {
      spark.sql(s"""
                   |create table delta_tm (id int, name string) using delta
                   |""".stripMargin)
      spark.sql(s"""
                   |insert into delta_tm values (1, "v1"), (2, "v2")
                   |""".stripMargin)
      spark.sql(s"""
                   |insert into delta_tm values (3, "v3"), (4, "v4")
                   |""".stripMargin)
      val df1 = runQueryAndCompare("select * from delta_tm VERSION AS OF 1") { _ => }
      checkLengthAndPlan(df1, 2)
      checkAnswer(df1, Row(1, "v1") :: Row(2, "v2") :: Nil)
      val df2 = runQueryAndCompare("select * from delta_tm VERSION AS OF 2") { _ => }
      checkLengthAndPlan(df2, 4)
      checkAnswer(df2, Row(1, "v1") :: Row(2, "v2") :: Row(3, "v3") :: Row(4, "v4") :: Nil)
      val df3 = runQueryAndCompare("select name from delta_tm VERSION AS OF 2 where id = 2") {
        _ =>
      }
      checkLengthAndPlan(df3, 1)
      checkAnswer(df3, Row("v2") :: Nil)
    }
  }

  test("delta: partition filters") {
    withTable("delta_pf") {
      spark.sql(s"""
                   |create table delta_pf (id int, name string) using delta partitioned by (name)
                   |""".stripMargin)
      spark.sql(s"""
                   |insert into delta_pf values (1, "v1"), (2, "v2"), (3, "v1"), (4, "v2")
                   |""".stripMargin)
      val df1 = runQueryAndCompare("select * from delta_pf where name = 'v1'") { _ => }
      val deltaScanTransformer = df1.queryExecution.executedPlan.collect {
        case f: DeltaScanTransformer => f
      }.head
      // No data filters as only partition filters exist
      assert(deltaScanTransformer.filterExprs().size == 0)
      checkLengthAndPlan(df1, 2)
      checkAnswer(df1, Row(1, "v1") :: Row(3, "v1") :: Nil)
    }
  }

  test("basic test with stats.skipping disabled") {
    withTable("delta_test2") {
      withSQLConf("spark.databricks.delta.stats.skipping" -> "false") {
        spark.sql(s"""
                     |create table delta_test2 (id int, name string) using delta
                     |""".stripMargin)
        spark.sql(s"""
                     |insert into delta_test2 values (1, "v1"), (2, "v2")
                     |""".stripMargin)
        val df1 = runQueryAndCompare("select * from delta_test2") { _ => }
        checkLengthAndPlan(df1, 2)
        checkAnswer(df1, Row(1, "v1") :: Row(2, "v2") :: Nil)

        val df2 = runQueryAndCompare("select name from delta_test2 where id = 2") { _ => }
        checkLengthAndPlan(df2, 1)
        checkAnswer(df2, Row("v2") :: Nil)
      }
    }
  }

  test("delta: change data feed read") {
    withTable("delta_cdf") {
      spark.sql(s"""
                   |create table delta_cdf (id int, name string) using delta
                   |tblproperties ("delta.enableChangeDataFeed" = "true")
                   |""".stripMargin)
      spark.sql(s"""
                   |insert into delta_cdf values (1, "v1"), (2, "v2")
                   |""".stripMargin)
      spark.sql(s"""
                   |update delta_cdf set name = "v2_updated" where id = 2
                   |""".stripMargin)
      spark.sql(s"""
                   |delete from delta_cdf where id = 1
                   |""".stripMargin)

      val tableChangesFromZeroDF = runAndCompare(
        s"""
           |select id, name, _change_type, _commit_version
           |from table_changes('delta_cdf', 0)
           |order by _commit_version, id, name, _change_type
           |""".stripMargin)
      checkCDFRead(tableChangesFromZeroDF)

      val tableChangesDF = runAndCompare(
        s"""
           |select id, name, _change_type, _commit_version
           |from table_changes('delta_cdf', 1)
           |order by _commit_version, id, name, _change_type
           |""".stripMargin)
      checkCDFRead(tableChangesDF)

      val filteredCDF = runAndCompare(
        s"""
           |select id, name, _change_type, _commit_version
           |from table_changes('delta_cdf', 1)
           |where _commit_version = 2 and id = 2
           |order by name, _change_type
           |""".stripMargin)
      checkCDFRead(
        filteredCDF,
        Seq(
          Row(2, "v2", "update_preimage", 2L),
          Row(2, "v2_updated", "update_postimage", 2L)))
      assert(
        collect(filteredCDF.queryExecution.executedPlan) {
          case scan: DeltaScanTransformer =>
            scan.dataFilters.exists(_.references.exists(_.name == "id"))
        }.contains(true),
        filteredCDF.queryExecution.executedPlan
      )

      val boundedCDF = runAndCompare(
        s"""
           |select id, name, _change_type, _commit_version
           |from table_changes('delta_cdf', 1, 2)
           |order by _commit_version, id, name, _change_type
           |""".stripMargin)
      checkCDFRead(
        boundedCDF,
        Seq(
          Row(1, "v1", "insert", 1L),
          Row(2, "v2", "insert", 1L),
          Row(2, "v2", "update_preimage", 2L),
          Row(2, "v2_updated", "update_postimage", 2L)))

      val readChangeFeedDF = compareCDFDataFrame(
        () =>
          spark.read
            .format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", "1")
            .table("delta_cdf")
            .selectExpr("id", "name", "_change_type", "_commit_version")
            .orderBy("_commit_version", "id", "name", "_change_type"))
      checkCDFRead(readChangeFeedDF)
    }
  }

  test("delta: change data feed read with column mapping") {
    withTable("delta_cdf_cm") {
      spark.sql(s"""
                   |create table delta_cdf_cm (id int, name string) using delta
                   |tblproperties (
                   |  "delta.enableChangeDataFeed" = "true",
                   |  "delta.columnMapping.mode" = "name")
                   |""".stripMargin)
      spark.sql(s"""
                   |insert into delta_cdf_cm values (1, "v1"), (2, "v2")
                   |""".stripMargin)
      spark.sql(s"""
                   |update delta_cdf_cm set name = "v2_updated" where id = 2
                   |""".stripMargin)
      spark.sql(s"""
                   |delete from delta_cdf_cm where id = 1
                   |""".stripMargin)

      val df = runAndCompare(
        s"""
           |select id, name, _change_type, _commit_version
           |from table_changes('delta_cdf_cm', 1)
           |order by _commit_version, id, name, _change_type
           |""".stripMargin)
      checkCDFRead(df)
    }
  }

  test("delta: change data feed read with deletion vectors") {
    withTable("delta_cdf_dv") {
      spark.sql(s"""
                   |create table delta_cdf_dv (id int, name string) using delta
                   |tblproperties (
                   |  "delta.enableChangeDataFeed" = "true",
                   |  "delta.enableDeletionVectors" = "true")
                   |""".stripMargin)
      spark.sql(s"""
                   |insert into delta_cdf_dv values (1, "v1"), (2, "v2"), (3, "v3")
                   |""".stripMargin)

      // Enabling DV writes does not mean this CDF range contains a DV. The insert-only range must
      // still be eligible for native scan offload.
      val insertOnlyDF = runAndCompare(
        s"""
           |select id, name, _change_type
           |from table_changes('delta_cdf_dv', 0, 1)
           |order by id, name, _change_type
           |""".stripMargin)
      assert(
        collect(insertOnlyDF.queryExecution.executedPlan) {
          case _: DeltaScanTransformer => true
        }.nonEmpty,
        insertOnlyDF.queryExecution.executedPlan)
      checkAnswer(
        insertOnlyDF,
        Seq(
          Row(1, "v1", "insert"),
          Row(2, "v2", "insert"),
          Row(3, "v3", "insert")))

      spark.sql(s"""
                   |delete from delta_cdf_dv where id = 2
                   |""".stripMargin)
      spark.sql(s"""
                   |alter table delta_cdf_dv set tblproperties (
                   |  "delta.enableDeletionVectors" = "false")
                   |""".stripMargin)

      // Disabling future DV writes does not remove existing DVs. This range contains the DV-backed
      // delete, whose rows Delta reads by keeping only the DV-marked rows of the file. Still-live
      // rows must not be surfaced as `delete` change rows.
      val df = runAndCompare(
        s"""
           |select id, name, _change_type
           |from table_changes('delta_cdf_dv', 0)
           |order by id, name, _change_type
           |""".stripMargin)
      checkDeletionVectorCDFScans(df.queryExecution.executedPlan)
      checkAnswer(
        df,
        Seq(
          Row(1, "v1", "insert"),
          Row(2, "v2", "delete"),
          Row(2, "v2", "insert"),
          Row(3, "v3", "insert")))
    }
  }

  testWithMinSparkVersion("delta: change data feed read over deletion vector changes", "3.5") {
    val table = "delta_cdf_dv_changes"
    withTable(table) {
      createDeletionVectorCDFTable(table)
      // Version 2, no DV -> {3}: the remove side keeps only the DV-marked row.
      spark.sql(s"delete from $table where id = 3")
      // Version 3, {3} -> {3, 4}: Delta reads the DV differences, {4} on the remove side and an
      // empty DV on the add side. Keeping only the marked rows of an empty DV must return nothing.
      spark.sql(s"delete from $table where id = 4")
      // Version 4, {3, 4} -> {3}: the re-added row is read on the add side.
      spark.sql(s"restore table $table to version as of 2")
      // Version 5: a metadata-only DELETE removes the file with DV {3}. Its delete rows are the
      // rows the DV does not mark.
      spark.sql(s"delete from $table")

      def changes(startVersion: Long, endVersion: Long, checkScans: Boolean = true): DataFrame = {
        val df = runAndCompare(
          s"""
             |select id, name, _change_type, _commit_version
             |from table_changes('$table', $startVersion, $endVersion)
             |order by _commit_version, _change_type, id
             |""".stripMargin)
        if (checkScans) {
          checkDeletionVectorCDFScans(df.queryExecution.executedPlan)
        }
        df
      }

      val version2 = Seq(Row(3, "v3", "delete", 2L))
      val version3 = Seq(Row(4, "v4", "delete", 3L))
      val version4 = Seq(Row(4, "v4", "insert", 4L))
      val version5 = Seq(0, 1, 2, 4, 5, 6, 7, 8, 9).map(id => Row(id, s"v$id", "delete", 5L))
      val allVersions = version2 ++ version3 ++ version4 ++ version5
      checkAnswer(changes(2, 2), version2)
      checkAnswer(changes(3, 3), version3)
      checkAnswer(changes(4, 4), version4)
      checkAnswer(changes(5, 5), version5)
      checkAnswer(changes(2, 5), allVersions)

      // Three-row batches put the DV-marked rows 3 and 4 in the second batch of each file.
      withSQLConf("spark.gluten.sql.columnar.maxBatchSize" -> "3") {
        checkAnswer(changes(2, 5), allVersions)
      }
      // Without metadata row indexes the DV scans read Delta's generated DV columns and stay on
      // Spark; the answer must not change.
      withSQLConf("spark.databricks.delta.deletionVectors.useMetadataRowIndex" -> "false") {
        checkAnswer(changes(2, 5, checkScans = false), allVersions)
      }
    }
  }

  testWithMinSparkVersion("delta: streaming change data feed read with deletion vectors", "3.5") {
    val table = "delta_cdf_dv_stream"
    val vanillaSink = s"${table}_vanilla"
    val glutenSink = s"${table}_gluten"
    withTable(table) {
      withTempView(vanillaSink, glutenSink) {
        createDeletionVectorCDFTable(table)
        spark.sql(s"delete from $table where id = 3")
        spark.sql(s"delete from $table where id = 4")

        def readChanges(checkpointDir: File, sink: String): SparkPlan = {
          val query = spark.readStream
            .format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", "2")
            .table(table)
            .selectExpr("id", "name", "_change_type", "_commit_version")
            .writeStream
            .format("memory")
            .queryName(sink)
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .start()
          try {
            query.processAllAvailable()
            lastMicroBatchPlan(query)
          } finally {
            query.stop()
          }
        }

        withTempDir {
          dir =>
            withSQLConf(vanillaSparkConfs(): _*) {
              readChanges(new File(dir, "vanilla"), vanillaSink)
            }
            checkDeletionVectorCDFScans(readChanges(new File(dir, "gluten"), glutenSink))
            val expected = Seq(Row(3, "v3", "delete", 2L), Row(4, "v4", "delete", 3L))
            checkAnswer(spark.table(vanillaSink), expected)
            checkAnswer(spark.table(glutenSink), expected)
        }
      }
    }
  }

  testWithMinSparkVersion(
    "delta: streaming change data feed read of deletion vectors the stream cannot read",
    "3.5") {
    val table = "delta_cdf_dv_late"
    val vanillaSink = s"${table}_vanilla"
    val glutenSink = s"${table}_gluten"
    withTable(table) {
      withTempView(vanillaSink, glutenSink) {
        spark.sql(s"""
                     |create table $table (id int, name string) using delta
                     |tblproperties (
                     |  "delta.enableChangeDataFeed" = "true",
                     |  "delta.enableDeletionVectors" = "false")
                     |""".stripMargin)
        spark
          .range(0, 10, 1, 1)
          .selectExpr("cast(id as int) as id", "concat('v', id) as name")
          .write
          .format("delta")
          .mode("append")
          .saveAsTable(table)

        def startStream(checkpointDir: File, sink: String): StreamingQuery = {
          spark.readStream
            .format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", "1")
            .table(table)
            .selectExpr("id", "name", "_change_type", "_commit_version")
            .writeStream
            .format("memory")
            .queryName(sink)
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .start()
        }

        withTempDir {
          dir =>
            // Both streams start while the table cannot have deletion vectors. Delta keeps reading
            // with that snapshot, so it reads the DELETE's file without its deletion vector.
            var vanillaQuery: StreamingQuery = null
            withSQLConf(vanillaSparkConfs(): _*) {
              vanillaQuery = startStream(new File(dir, "vanilla"), vanillaSink)
            }
            val glutenQuery = startStream(new File(dir, "gluten"), glutenSink)
            val plan =
              try {
                vanillaQuery.processAllAvailable()
                glutenQuery.processAllAvailable()
                spark.sql(
                  s"alter table $table set tblproperties ('delta.enableDeletionVectors' = 'true')")
                spark.sql(s"delete from $table where id = 3")
                vanillaQuery.processAllAvailable()
                glutenQuery.processAllAvailable()
                lastMicroBatchPlan(glutenQuery)
              } finally {
                vanillaQuery.stop()
                glutenQuery.stop()
              }
            val expected = (0 until 10).flatMap {
              id => Seq(Row(id, s"v$id", "insert", 1L), Row(id, s"v$id", "delete", 3L))
            }
            checkAnswer(spark.table(vanillaSink), expected)
            checkAnswer(spark.table(glutenSink), expected)
            assert(collect(plan) { case scan: FileSourceScanExec => scan }.nonEmpty, plan)
            assert(collect(plan) { case scan: DeltaScanTransformer => scan }.isEmpty, plan)
        }
      }
    }
  }

  testWithMinSparkVersion(
    "delta: change data feed read analyzed before deletion vectors were enabled",
    "3.5") {
    val table = "delta_cdf_dv_late_batch"
    withTable(table) {
      // Column mapping makes the batch read use the endVersion schema mode, whose snapshot Delta
      // fixes when the DataFrame is analyzed.
      spark.sql(s"""
                   |create table $table (id int, name string) using delta
                   |tblproperties (
                   |  "delta.columnMapping.mode" = "name",
                   |  "delta.enableChangeDataFeed" = "true",
                   |  "delta.enableDeletionVectors" = "false")
                   |""".stripMargin)
      spark
        .range(0, 10, 1, 1)
        .selectExpr("cast(id as int) as id", "concat('v', id) as name")
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(table)

      def changes(): DataFrame = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", "1")
        .table(table)
        .select("id", "name", "_change_type", "_commit_version")
      val vanillaChanges = changes()
      val glutenChanges = changes()
      spark.sql(s"alter table $table set tblproperties ('delta.enableDeletionVectors' = 'true')")
      spark.sql(s"delete from $table where id = 3")

      // Delta reads with the snapshot from before deletion vectors were enabled, so it reads the
      // DELETE's file without its deletion vector.
      val expected = (0 until 10).flatMap {
        id => Seq(Row(id, s"v$id", "insert", 1L), Row(id, s"v$id", "delete", 3L))
      }
      withSQLConf(vanillaSparkConfs(): _*) {
        checkAnswer(vanillaChanges, expected)
      }
      checkAnswer(glutenChanges, expected)
    }
  }

  // Creates a CDF and DV enabled table whose ten rows are in one data file.
  private def createDeletionVectorCDFTable(table: String): Unit = {
    spark.sql(s"""
                 |create table $table (id int, name string) using delta
                 |tblproperties (
                 |  "delta.enableChangeDataFeed" = "true",
                 |  "delta.enableDeletionVectors" = "true")
                 |""".stripMargin)
    spark
      .range(0, 10, 1, 1)
      .selectExpr("cast(id as int) as id", "concat('v', id) as name")
      .write
      .format("delta")
      .mode("append")
      .saveAsTable(table)
  }

  // On Spark 3.5+ every Delta file scan of a CDF read over deletion vectors runs natively. Spark
  // 3.4 keeps a CDF read whose range contains a DV on Delta's own CDF relation.
  private def checkDeletionVectorCDFScans(plan: SparkPlan): Unit = {
    if (SparkVersionUtil.gteSpark35) {
      assert(collect(plan) { case scan: FileSourceScanExec => scan }.isEmpty, plan)
      assert(collect(plan) { case scan: DeltaScanTransformer => scan }.nonEmpty, plan)
    } else {
      assert(collect(plan) { case scan: DeltaScanTransformer => scan }.isEmpty, plan)
    }
  }

  // StreamingQueryWrapper moved to another package in Spark 4.1, so the last micro-batch plan is
  // read reflectively rather than through a version-specific import.
  private def lastMicroBatchPlan(query: StreamingQuery): SparkPlan = {
    val streamExecution = query.getClass.getMethod("streamingQuery").invoke(query)
    streamExecution.getClass
      .getMethod("lastExecution")
      .invoke(streamExecution)
      .asInstanceOf[QueryExecution]
      .executedPlan
  }

  private def compareCDFDataFrame(dataframe: () => DataFrame): DataFrame = {
    var expected: Seq[Row] = null
    withSQLConf(vanillaSparkConfs(): _*) {
      expected = dataframe().collect()
    }
    val df = dataframe()
    checkAnswer(df, expected)
    df
  }

  private def checkCDFRead(
      df: DataFrame,
      expectedRows: Seq[Row] = allCDFRows): Unit = {
    // Delta CDF expansion can keep a Spark-side branch for synthesized change rows; this PR
    // verifies the Delta file scans in the expanded plan are transformed.
    checkLengthAndPlan(df, expectedRows.length)
    checkAnswer(
      df,
      expectedRows)
    assert(
      collect(df.queryExecution.executedPlan) { case _: DeltaScanTransformer => true }.nonEmpty,
      df.queryExecution.executedPlan)
  }

  private def allCDFRows: Seq[Row] =
    Seq(
      Row(1, "v1", "insert", 1L),
      Row(2, "v2", "insert", 1L),
      Row(2, "v2", "update_preimage", 2L),
      Row(2, "v2_updated", "update_postimage", 2L),
      Row(1, "v1", "delete", 3L))

  test("column mapping with complex type") {
    withTable("t1") {
      val simpleNestedSchema = new StructType()
        .add("a", StringType, true)
        .add("b", new StructType().add("c", StringType, true).add("d", IntegerType, true))
        .add("map", MapType(StringType, StringType), true)
        .add("arr", ArrayType(IntegerType), true)

      val simpleNestedData = spark.createDataFrame(
        Seq(
          Row("str1", Row("str1.1", 1), Map("k1" -> "v1"), Array(1, 11)),
          Row("str2", Row("str1.2", 2), Map("k2" -> "v2"), Array(2, 22))).asJava,
        simpleNestedSchema)

      spark.sql(
        """CREATE TABLE t1
          | (a STRING,b STRUCT<c: STRING NOT NULL, d: INT>,map MAP<STRING, STRING>,arr ARRAY<INT>)
          | USING DELTA
          | PARTITIONED BY (`a`)
          | TBLPROPERTIES ('delta.columnMapping.mode' = 'name')""".stripMargin)

      simpleNestedData.write.format("delta").mode("append").saveAsTable("t1")

      val df1 = runQueryAndCompare("select * from t1") { _ => }
      checkAnswer(
        df1,
        Seq(
          Row("str1", Row("str1.1", 1), Map("k1" -> "v1"), Array(1, 11)),
          Row("str2", Row("str1.2", 2), Map("k2" -> "v2"), Array(2, 22))))
      spark.sql(s"Alter table t1 RENAME COLUMN b to b1")
      spark.sql(
        "insert into t1 " +
          "values ('str3', struct('str1.3', 3), map('k3', 'v3'), array(3, 33))")

      val df2 = runQueryAndCompare("select b1 from t1") { _ => }
      checkAnswer(df2, Seq(Row(Row("str1.1", 1)), Row(Row("str1.2", 2)), Row(Row("str1.3", 3))))

      spark.sql(s"Alter table t1 RENAME COLUMN b1.c to c1")
      val df3 = runQueryAndCompare("select * from t1") { _ => }
      checkAnswer(
        df3,
        Seq(
          Row("str1", Row("str1.1", 1), Map("k1" -> "v1"), Array(1, 11)),
          Row("str2", Row("str1.2", 2), Map("k2" -> "v2"), Array(2, 22)),
          Row("str3", Row("str1.3", 3), Map("k3" -> "v3"), Array(3, 33))
        )
      )
    }
  }

  test("deletion vector") {
    withTempPath {
      p =>
        import testImplicits._
        val path = p.getCanonicalPath
        val df1 = Seq(1, 2, 3, 4, 5).toDF("id")
        val values2 = Seq(6, 7, 8, 9, 10)
        val df2 = values2.toDF("id")
        df1.union(df2).coalesce(1).write.format("delta").save(path)
        spark.sql(
          s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)")
        checkAnswer(spark.read.format("delta").load(path), df1.union(df2))
        spark.sql(s"DELETE FROM delta.`$path` WHERE id IN (${values2.mkString(", ")})")
        val df = spark.read.format("delta").load(path)
        val executedPlan = df.queryExecution.executedPlan
        if (SparkVersionUtil.gteSpark35) {
          assert(executedPlan.collect { case _: DeltaScanTransformer => true }.nonEmpty)
          val planText = executedPlan.toString()
          assert(!planText.contains("__delta_internal_is_row_deleted"))
          assert(!planText.contains("__delta_internal_row_index"))
        } else {
          assert(executedPlan.collect { case _: DeltaScanTransformer => true }.isEmpty)
        }
        checkAnswer(df, df1)
    }
  }

  testWithMinSparkVersion("deletion vector on partitioned table", "3.4") {
    withTempPath {
      p =>
        import testImplicits._
        val path = p.getCanonicalPath
        // End-to-end DV read over a partitioned table: data files live under partition subdirs
        // (region=.../...) while the DELETE writes table-root-relative ("u") UUID deletion vectors.
        // This exercises the full native DV path -- resolving each DV against the table root
        // (TahoeFileIndex.path) and applying it -- and asserts correct results. The root
        // discrimination itself is unit-tested in DeltaDeletionVectorScanInfoSuite ("normalize
        // materializes DV read options using the supplied table path"), which points a
        // PartitionedFile at an unrelated directory.
        val data =
          Seq((1, "a"), (2, "a"), (3, "b"), (4, "b"), (5, "a"), (6, "b")).toDF("id", "region")
        data.write.format("delta").partitionBy("region").save(path)
        spark.sql(
          s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)")
        spark.sql(s"DELETE FROM delta.`$path` WHERE id IN (2, 3, 6)")
        val deletionVectors = DeltaLog
          .forTable(spark, new Path(path))
          .update()
          .allFiles
          .collect()
          .flatMap(file => Option(file.deletionVector))
        assert(deletionVectors.nonEmpty, "DELETE should produce deletion vectors")
        assert(
          deletionVectors.exists(_.storageType == "u"),
          "DELETE should produce a table-root-relative UUID deletion vector")
        val df = spark.read.format("delta").load(path)
        if (SparkVersionUtil.gteSpark35) {
          assert(
            df.queryExecution.executedPlan
              .collect { case _: DeltaScanTransformer => true }
              .nonEmpty)
        }
        checkAnswer(df, Seq((1, "a"), (4, "b"), (5, "a")).toDF("id", "region"))
    }
  }

  test("deletion vector on shallow-cloned table") {
    withTable("dv_clone_source", "dv_clone_target") {
      import testImplicits._
      // Shallow clone is the case the old data-file walk-up got wrong. The clone's AddFile paths
      // point ABSOLUTE into the source table, while its _delta_log (and the DV written by a DELETE
      // on the clone) live under the clone root. Walking up from a data file therefore lands on the
      // SOURCE table's _delta_log and resolves the wrong root, so the clone-root-relative "u" DV
      // cannot be found. Sourcing the root from TahoeFileIndex.path fixes this. This pins the
      // DeltaScanTransformer Tahoe arm on Spark 3.5 (the CloneTableScalaDeletionVectorSuite shards
      // only run on Delta 4).
      spark.sql(
        "CREATE TABLE dv_clone_source (id INT, region STRING) USING delta " +
          "TBLPROPERTIES ('delta.enableDeletionVectors' = true)")
      Seq((1, "a"), (2, "a"), (3, "b"), (4, "b"), (5, "a"), (6, "b"))
        .toDF("id", "region")
        .write
        .format("delta")
        .mode("append")
        .saveAsTable("dv_clone_source")
      spark.sql("CREATE TABLE dv_clone_target SHALLOW CLONE dv_clone_source")
      // DELETE on the clone writes a clone-root-relative UUID ("u") DV; the data files stay
      // absolute into the source.
      spark.sql("DELETE FROM dv_clone_target WHERE id IN (2, 3, 6)")
      val targetLocation =
        spark.sessionState.catalog.getTableMetadata(TableIdentifier("dv_clone_target")).location
      val deletionVectors = DeltaLog
        .forTable(spark, new Path(targetLocation))
        .update()
        .allFiles
        .collect()
        .flatMap(file => Option(file.deletionVector))
      assert(deletionVectors.nonEmpty, "DELETE on the clone should produce deletion vectors")
      assert(
        deletionVectors.exists(_.storageType == "u"),
        "DELETE on the clone should produce a clone-root-relative UUID deletion vector")
      val df = spark.table("dv_clone_target")
      if (SparkVersionUtil.gteSpark35) {
        assert(
          df.queryExecution.executedPlan
            .collect { case _: DeltaScanTransformer => true }
            .nonEmpty)
      }
      // The clone's DELETE must not affect the source table.
      checkAnswer(
        spark.table("dv_clone_source"),
        Seq((1, "a"), (2, "a"), (3, "b"), (4, "b"), (5, "a"), (6, "b")).toDF("id", "region"))
      checkAnswer(df, Seq((1, "a"), (4, "b"), (5, "a")).toDF("id", "region"))
    }
  }

  test("delta: push down input_file_name expression") {
    withTable("source_table") {
      withTable("target_table") {
        spark.sql(s"""
                     |CREATE TABLE source_table(id INT, name STRING, age INT) USING delta;
                     |""".stripMargin)

        spark.sql(s"""
                     |CREATE TABLE target_table(id INT, name STRING, age INT) USING delta;
                     |
                     |""".stripMargin)

        spark.sql(s"""
                     |INSERT INTO source_table VALUES(1, 'a', 10),(2, 'b', 20);
                     |""".stripMargin)

        spark.sql(s"""
                     |INSERT INTO target_table VALUES(1, 'c', 10),(3, 'c', 30);
                     |""".stripMargin)

        spark.sql(s"""
                     |MERGE INTO target_table AS target
                     |USING source_table AS source
                     |ON target.id = source.id
                     |WHEN MATCHED THEN
                     |UPDATE SET
                     |  target.name = source.name,
                     |  target.age = source.age
                     |WHEN NOT MATCHED THEN
                     |INSERT (id, name, age) VALUES (source.id, source.name, source.age);
                     |""".stripMargin)

        val df1 = runQueryAndCompare("SELECT * FROM target_table") { _ => }
        checkAnswer(df1, Row(1, "a", 10) :: Row(2, "b", 20) :: Row(3, "c", 30) :: Nil)
      }
    }
  }

  test("delta: need to validate delta expression before execution") {
    withTable("source_table") {
      withTable("target_table") {
        spark.sql(s"""
                     |CREATE TABLE source_table
                     |(id BIGINT, name STRING, age STRING, dt STRING, month STRING)
                     |USING DELTA
                     |PARTITIONED BY (month)
                     |""".stripMargin)

        spark.sql(s"""
                     |CREATE TABLE target_table
                     |(id BIGINT, name STRING, age BIGINT, dt STRING, month STRING)
                     |USING DELTA
                     |PARTITIONED BY (month)
                     |""".stripMargin)

        spark.sql(s"""
                     |INSERT INTO source_table VALUES
                     |(1, 'a', '10', '2025-03-12', '2025-03'),
                     |(2, 'b', '20', '2025-03-11', '2025-03');
                     |""".stripMargin)

        spark.sql(s"""
                     |INSERT INTO target_table VALUES
                     |(1, 'c', 10, '2025-03-12', '2025-03'),
                     |(3, 'c', 30, '2025-03-12', '2025-03');
                     |""".stripMargin)

        spark.sql(s"""
                     |MERGE INTO target_table tar
                     |USING source_table src
                     |ON tar.id = src.id
                     |WHEN MATCHED THEN UPDATE
                     |SET
                     |tar.id = src.id,
                     |tar.name = src.name,
                     |tar.age = src.age,
                     |tar.dt = '2025-03-12',
                     |tar.month = src.month
                     |WHEN NOT MATCHED THEN INSERT
                     |(tar.id, tar.name, tar.age, tar.dt, tar.month)
                     |VALUES
                     |(src.id, src.name, src.age, '2025-03-12', src.month)
                     |""".stripMargin)

        val df1 = runQueryAndCompare("SELECT * FROM target_table") { _ => }
        checkAnswer(
          df1,
          Seq(
            Row(1, "a", 10, "2025-03-12", "2025-03"),
            Row(3, "c", 30, "2025-03-12", "2025-03"),
            Row(2, "b", 20, "2025-03-12", "2025-03")
          )
        )
      }
    }
  }

  test("delta: filter should be offloaded with scan") {
    withSQLConf("spark.gluten.sql.columnar.scanOnly" -> "true") {
      withTable("delta_pf") {
        spark.sql(s"""
                     |create table delta_pf (id int, name string) using delta
                     |""".stripMargin)
        spark.sql(s"""
                     |insert into delta_pf values (1, "v1"), (2, "v2"), (3, "v1"), (4, "v2")
                     |""".stripMargin)
        runQueryAndCompare(
          "select id from delta_pf where name > 'v1'",
          compareResult = true,
          noFallBack = false) {
          df =>
            val plan = df.queryExecution.executedPlan
            assert(plan.collect { case node: BasicScanExecTransformer => node }.nonEmpty)
            assert(plan.collect { case node: FilterExecTransformerBase => node }.nonEmpty)
        }
      }
    }
  }

  test("delta: create table with TIMESTAMP_NTZ and return correct results") {
    withTable("delta_ntz") {
      spark.sql("CREATE TABLE delta_ntz(c1 STRING, c2 TIMESTAMP, c3 TIMESTAMP_NTZ) USING DELTA")
      spark.sql("""INSERT INTO delta_ntz VALUES
                  |('foo','2022-01-02 03:04:05.123456','2022-01-02 03:04:05.123456')""".stripMargin)
      val df = runQueryAndCompare("select * from delta_ntz") { _ => }
      checkAnswer(
        df,
        Row(
          "foo",
          java.sql.Timestamp.valueOf("2022-01-02 03:04:05.123456"),
          java.time.LocalDateTime.of(2022, 1, 2, 3, 4, 5, 123456000)))
    }
  }

  test("delta: TIMESTAMP_NTZ as partition column should fallback and return correct results") {
    withTable("delta_ntz_part") {
      spark.sql("""CREATE TABLE delta_ntz_part(c1 STRING, c2 TIMESTAMP, c3 TIMESTAMP_NTZ)
                  |USING DELTA PARTITIONED BY (c3)""".stripMargin)
      spark.sql("""INSERT INTO delta_ntz_part VALUES
                  |('foo','2022-01-02 03:04:05.123456','2022-01-02 03:04:05.123456'),
                  |('bar','2023-06-15 10:30:00.000000','2023-06-15 10:30:00.000000')""".stripMargin)
      val df = runQueryAndCompare("select * from delta_ntz_part order by c1", noFallBack = false) {
        _ =>
      }
      checkAnswer(
        df,
        Seq(
          Row(
            "bar",
            java.sql.Timestamp.valueOf("2023-06-15 10:30:00"),
            java.time.LocalDateTime.of(2023, 6, 15, 10, 30, 0, 0)),
          Row(
            "foo",
            java.sql.Timestamp.valueOf("2022-01-02 03:04:05.123456"),
            java.time.LocalDateTime.of(2022, 1, 2, 3, 4, 5, 123456000))
        )
      )
    }
  }

  test("delta: filter on TIMESTAMP_NTZ column should fallback and return correct results") {
    withTable("delta_ntz_filter") {
      spark.sql("CREATE TABLE delta_ntz_filter(id INT, ts TIMESTAMP_NTZ) USING DELTA")
      spark.sql("""INSERT INTO delta_ntz_filter VALUES
                  |(1, '2022-01-01 00:00:00'),
                  |(2, '2023-01-01 00:00:00'),
                  |(3, '2024-01-01 00:00:00')""".stripMargin)
      val df = runQueryAndCompare(
        "select id from delta_ntz_filter where ts > '2022-06-01 00:00:00'",
        noFallBack = false) { _ => }
      checkAnswer(df, Seq(Row(2), Row(3)))
    }
  }

  test("merge with column mapping handles struct field metadata correctly") {
    withTable("merge_struct_source", "merge_struct_target") {
      spark.sql("""
                  |CREATE TABLE merge_struct_target(
                  |  key INT NOT NULL,
                  |  value INT NOT NULL,
                  |  cstruct STRUCT<foo: INT>)
                  |USING DELTA
                  |TBLPROPERTIES (
                  |  'delta.minReaderVersion' = '2',
                  |  'delta.minWriterVersion' = '5',
                  |  'delta.columnMapping.mode' = 'name')
        """.stripMargin)
      spark.sql("INSERT INTO merge_struct_target VALUES (0, 0, null)")
      spark.sql("INSERT INTO merge_struct_target VALUES (100, 100, named_struct('foo', 42))")

      spark.sql(
        "CREATE TABLE merge_struct_source (key INT NOT NULL, value INT NOT NULL) USING DELTA")
      spark.sql("INSERT INTO merge_struct_source VALUES (1, 1)")

      // MERGE with updateNotMatched to test CaseWhen else branch
      spark.sql("""
                  |MERGE INTO merge_struct_target AS target
                  |USING merge_struct_source AS source
                  |ON source.key = target.key
                  |WHEN MATCHED THEN
                  |  UPDATE SET target.value = source.value
                  |WHEN NOT MATCHED BY SOURCE AND target.key = 100 THEN
                  |  UPDATE SET target.value = 22
        """.stripMargin)

      val df = runQueryAndCompare(
        "SELECT key, value, cstruct FROM merge_struct_target ORDER BY key") { _ => }
      checkAnswer(df, Row(0, 0, null) :: Row(100, 22, Row(42)) :: Nil)
    }
  }

  test("merge with column mapping handles array-of-struct field metadata correctly") {
    withTable("merge_arraystruct_source", "merge_arraystruct_target") {
      spark.sql("""
                  |CREATE TABLE merge_arraystruct_target(
                  |  key INT NOT NULL,
                  |  tags ARRAY<STRUCT<label: STRING, score: INT>>)
                  |USING DELTA
                  |TBLPROPERTIES (
                  |  'delta.minReaderVersion' = '2',
                  |  'delta.minWriterVersion' = '5',
                  |  'delta.columnMapping.mode' = 'name')
        """.stripMargin)
      spark.sql("INSERT INTO merge_arraystruct_target VALUES (0, null)")
      spark.sql(
        "INSERT INTO merge_arraystruct_target VALUES " +
          "(100, array(named_struct('label', 'a', 'score', 10)))")
      spark.sql("CREATE TABLE merge_arraystruct_source (key INT NOT NULL) USING DELTA")
      spark.sql("INSERT INTO merge_arraystruct_source VALUES (1)")
      // MERGE that leaves the array-of-struct column unchanged via CaseWhen
      spark.sql("""
                  |MERGE INTO merge_arraystruct_target AS target
                  |USING merge_arraystruct_source AS source
                  |ON source.key = target.key
                  |WHEN NOT MATCHED BY SOURCE AND target.key = 100 THEN
                  |  UPDATE SET target.key = 101
        """.stripMargin)
      val df = runQueryAndCompare("SELECT key, tags FROM merge_arraystruct_target ORDER BY key") {
        _ =>
      }
      checkAnswer(df, Row(0, null) :: Row(101, Seq(Row("a", 10))) :: Nil)
    }
  }

  test("merge with column mapping handles map-of-struct field metadata correctly") {
    withTable("merge_mapstruct_source", "merge_mapstruct_target") {
      spark.sql("""
                  |CREATE TABLE merge_mapstruct_target(
                  |  key INT NOT NULL,
                  |  props MAP<STRING, STRUCT<val: INT>>)
                  |USING DELTA
                  |TBLPROPERTIES (
                  |  'delta.minReaderVersion' = '2',
                  |  'delta.minWriterVersion' = '5',
                  |  'delta.columnMapping.mode' = 'name')
        """.stripMargin)
      spark.sql("INSERT INTO merge_mapstruct_target VALUES (0, null)")
      spark.sql(
        "INSERT INTO merge_mapstruct_target VALUES " +
          "(100, map('x', named_struct('val', 99)))")
      spark.sql("CREATE TABLE merge_mapstruct_source (key INT NOT NULL) USING DELTA")
      spark.sql("INSERT INTO merge_mapstruct_source VALUES (1)")
      // MERGE that leaves the map-of-struct column unchanged via CaseWhen
      spark.sql("""
                  |MERGE INTO merge_mapstruct_target AS target
                  |USING merge_mapstruct_source AS source
                  |ON source.key = target.key
                  |WHEN NOT MATCHED BY SOURCE AND target.key = 100 THEN
                  |  UPDATE SET target.key = 101
        """.stripMargin)
      val df = runQueryAndCompare("SELECT key, props FROM merge_mapstruct_target ORDER BY key") {
        _ =>
      }
      checkAnswer(df, Row(0, null) :: Row(101, Map("x" -> Row(99))) :: Nil)
    }
  }

  test("merge with column mapping handles nested struct-within-struct field metadata correctly") {
    withTable("merge_nestedstruct_source", "merge_nestedstruct_target") {
      spark.sql("""
                  |CREATE TABLE merge_nestedstruct_target(
                  |  key INT NOT NULL,
                  |  nested STRUCT<outer_val: STRUCT<inner_val: INT>>)
                  |USING DELTA
                  |TBLPROPERTIES (
                  |  'delta.minReaderVersion' = '2',
                  |  'delta.minWriterVersion' = '5',
                  |  'delta.columnMapping.mode' = 'name')
        """.stripMargin)
      spark.sql("INSERT INTO merge_nestedstruct_target VALUES (0, null)")
      spark.sql(
        "INSERT INTO merge_nestedstruct_target VALUES " +
          "(100, named_struct('outer_val', named_struct('inner_val', 42)))")
      spark.sql("CREATE TABLE merge_nestedstruct_source (key INT NOT NULL) USING DELTA")
      spark.sql("INSERT INTO merge_nestedstruct_source VALUES (1)")
      spark.sql("""
                  |MERGE INTO merge_nestedstruct_target AS target
                  |USING merge_nestedstruct_source AS source
                  |ON source.key = target.key
                  |WHEN NOT MATCHED BY SOURCE AND target.key = 100 THEN
                  |  UPDATE SET target.key = 101
        """.stripMargin)
      val df = runQueryAndCompare(
        "SELECT key, nested FROM merge_nestedstruct_target ORDER BY key") { _ => }
      checkAnswer(df, Row(0, null) :: Row(101, Row(Row(42))) :: Nil)
    }
  }

  test("merge with column mapping handles array with null struct elements correctly") {
    withTable("merge_arraynull_source", "merge_arraynull_target") {
      spark.sql("""
                  |CREATE TABLE merge_arraynull_target(
                  |  key INT NOT NULL,
                  |  items ARRAY<STRUCT<name: STRING, qty: INT>>)
                  |USING DELTA
                  |TBLPROPERTIES (
                  |  'delta.minReaderVersion' = '2',
                  |  'delta.minWriterVersion' = '5',
                  |  'delta.columnMapping.mode' = 'name')
        """.stripMargin)
      spark.sql("INSERT INTO merge_arraynull_target VALUES (0, null)")
      spark.sql(
        "INSERT INTO merge_arraynull_target VALUES " +
          "(100, array(named_struct('name', 'a', 'qty', 1), null))")
      spark.sql("CREATE TABLE merge_arraynull_source (key INT NOT NULL) USING DELTA")
      spark.sql("INSERT INTO merge_arraynull_source VALUES (1)")
      spark.sql("""
                  |MERGE INTO merge_arraynull_target AS target
                  |USING merge_arraynull_source AS source
                  |ON source.key = target.key
                  |WHEN NOT MATCHED BY SOURCE AND target.key = 100 THEN
                  |  UPDATE SET target.key = 101
        """.stripMargin)
      val df = runQueryAndCompare("SELECT key, items FROM merge_arraynull_target ORDER BY key") {
        _ =>
      }
      checkAnswer(df, Row(0, null) :: Row(101, Seq(Row("a", 1), null)) :: Nil)
    }
  }

  test("post-transform rules are no-op on non-Delta plans") {
    withTempPath {
      p =>
        val path = p.getCanonicalPath
        spark.range(100).selectExpr("id", "id * 2 as value").write.parquet(path)
        val df = spark.read.parquet(path)
        val plan = df.queryExecution.executedPlan

        // Apply only the Delta-specific rules (skip RemoveTransitions which is generic)
        val deltaRules = DeltaPostTransformRules.rules.tail
        val transformed = deltaRules.foldLeft(plan)((p, rule) => rule(p))
        // No DeltaScanTransformer in the plan, so rules should return the same object (early-exit)
        assert(transformed eq plan, "Delta rules should return the exact same plan instance")
    }
  }

  test("Delta scan is offloaded to DeltaScanTransformer") {
    withTempPath {
      p =>
        import testImplicits._
        val path = p.getCanonicalPath
        Seq(1, 2, 3, 4, 5).toDF("id").coalesce(1).write.format("delta").save(path)
        val df = spark.read.format("delta").load(path)
        val plan = df.queryExecution.executedPlan

        // Delta scan should be offloaded to DeltaScanTransformer
        val deltaScans = plan.collect { case s: DeltaScanTransformer => s }
        assert(deltaScans.nonEmpty, "Delta plan should contain DeltaScanTransformer")
    }
  }

  test("scanFilters returns consistent results on repeated access") {
    withTempPath {
      p =>
        import testImplicits._
        val path = p.getCanonicalPath
        Seq((1, "a"), (2, "b"), (3, "c")).toDF("id", "value")
          .coalesce(1)
          .write
          .format("delta")
          .save(path)
        val df = spark.read.format("delta").load(path).where("id > 1")
        val plan = df.queryExecution.executedPlan
        val scans = plan.collect { case s: DeltaScanTransformer => s }

        assert(scans.nonEmpty, "Delta plan should contain DeltaScanTransformer")
        val scan = scans.head
        // scanFilters is now a lazy val; repeated calls should return the same instance
        val first = scan.scanFilters
        val second = scan.scanFilters
        val third = scan.scanFilters
        assert(first eq second, "scanFilters should return the same cached instance")
        assert(second eq third, "scanFilters should return the same cached instance")
    }
  }

  /** The operation metrics Delta recorded for the latest `operation` commit of `table`. */
  private def lastOperationMetrics(table: String, operation: String): Map[String, String] = {
    val row = spark
      .sql(s"DESCRIBE HISTORY $table")
      .filter(s"operation = '$operation'")
      .orderBy(org.apache.spark.sql.functions.desc("version"))
      .select("operationMetrics")
      .head()
    row.getMap[String, String](0).toMap
  }

  private def latestVersion(table: String, operation: String): Long = {
    spark
      .sql(s"DESCRIBE HISTORY $table")
      .filter(s"operation = '$operation'")
      .orderBy(org.apache.spark.sql.functions.desc("version"))
      .select("version")
      .head()
      .getLong(0)
  }

  /**
   * Runs `body` and returns the final physical plan of every SQL execution it started, including
   * the internal jobs of Delta commands, which never surface through a returned DataFrame. Under
   * adaptive execution the plan Gluten actually ran is the one in the last plan update.
   */
  private def collectExecutedPlanInfos(body: => Unit): Seq[SparkPlanInfo] = {
    val latest = new java.util.concurrent.ConcurrentHashMap[Long, SparkPlanInfo]()
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case start: SparkListenerSQLExecutionStart =>
          latest.put(start.executionId, start.sparkPlanInfo)
        case update: SparkListenerSQLAdaptiveExecutionUpdate =>
          latest.put(update.executionId, update.sparkPlanInfo)
        case _ =>
      }
    }
    // Queued events from setup would otherwise reach the newly registered listener.
    GlutenDeltaTestUtils.waitForListenerBus(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    try {
      body
      // Drain every execution's final plan update before inspecting the captured plans.
      GlutenDeltaTestUtils.waitForListenerBus(spark.sparkContext)
      assert(!latest.isEmpty, "SQL execution events not seen")
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
    latest.values().asScala.toSeq
  }

  /**
   * MERGE's write projection: the per-column CASE WHENs over Delta's row-present flags. Other
   * projections carry CASE WHENs too, such as Delta 4.0's log replay, so the flag is the marker.
   */
  private def isMergeWriteProjection(info: SparkPlanInfo): Boolean =
    info.simpleString.contains("CASE WHEN") && info.simpleString.contains("_source_row_present_")

  private def flattenPlanInfo(info: SparkPlanInfo): Seq[SparkPlanInfo] =
    info +: info.children.flatMap(flattenPlanInfo)

  /**
   * The nodes from the probe side of a `BuildRight` hash join down to its scan, failing unless all
   * of them are native operators in the join's own stage.
   */
  private def nativeProbePath(join: SparkPlanInfo): Seq[SparkPlanInfo] = {
    val path = Iterator
      .iterate(join.children.headOption)(_.flatMap(_.children.headOption))
      .takeWhile(_.isDefined)
      .map(_.get)
      .toList
    val stageBoundary = Seq("InputIteratorTransformer", "WholeStageCodegenTransformer")
    assert(
      path.nonEmpty && path.init.forall(
        n =>
          n.nodeName.endsWith("Transformer") && n.children.size == 1 &&
            !stageBoundary.exists(n.nodeName.startsWith)) &&
        path.last.nodeName.contains("ScanTransformer"),
      path.map(n => s"${n.nodeName}: ${n.simpleString}")
    )
    path
  }

  /** The nodes above every node matching `target`, nearest first, excluding the node itself. */
  private def ancestorsOf(
      info: SparkPlanInfo,
      target: SparkPlanInfo => Boolean,
      path: Seq[SparkPlanInfo] = Nil): Seq[SparkPlanInfo] = {
    val here = if (target(info)) path else Nil
    here ++ info.children.flatMap(ancestorsOf(_, target, info +: path))
  }

  test("delta: merge metrics count only the rows that take each clause") {
    withTable("merge_metrics_target", "merge_metrics_source") {
      import testImplicits._
      // One target file, so the two unmatched rows are copied when it is rewritten.
      Seq((1, "t1"), (2, "t2"), (3, "t3"), (4, "t4"), (5, "t5"), (6, "t6"))
        .toDF("id", "name")
        .coalesce(1)
        .write
        .format("delta")
        .saveAsTable("merge_metrics_target")
      spark.sql("create table merge_metrics_source (id int, name string) using delta")
      spark.sql("""
                  |insert into merge_metrics_source values
                  |(3, 's3'), (4, 's4'), (5, 's5'), (6, 's6'), (7, 's7'), (8, 's8')
                  |""".stripMargin)
      val plans = collectExecutedPlanInfos {
        // Native counters need expression stats for correctness even when the user disables
        // diagnostic stats. The backend must preserve them after applying user overrides.
        withSQLConf(
          "spark.gluten.sql.columnar.backend.velox.operator_track_expression_stats" -> "false") {
          spark.sql("""
                      |merge into merge_metrics_target t
                      |using merge_metrics_source s
                      |on t.id = s.id
                      |when matched and s.id = 3 then delete
                      |when matched then update set name = s.name
                      |when not matched then insert *
                      |""".stripMargin)
        }
      }
      checkAnswer(
        spark.sql("select * from merge_metrics_target order by id"),
        Seq(
          Row(1, "t1"),
          Row(2, "t2"),
          Row(4, "s4"),
          Row(5, "s5"),
          Row(6, "s6"),
          Row(7, "s7"),
          Row(8, "s8"))
      )

      // Every clause counter sits inside the CASE WHEN of the write projection, so it counts
      // only the rows that took its branch. Before GLUTEN-9003 each was credited with all rows.
      val metrics = lastOperationMetrics("merge_metrics_target", "MERGE")
      // Delta 3 counts source rows through IncrementMetric; Delta 2.4 counts them with a UDF
      // whose evaluation count is not exact even on vanilla Spark (8 for these 6 rows).
      if (SparkVersionUtil.gteSpark35) {
        assert(metrics("numSourceRows") === "6", metrics)
      }
      assert(metrics("numTargetRowsDeleted") === "1", metrics)
      assert(metrics("numTargetRowsUpdated") === "3", metrics)
      assert(metrics("numTargetRowsInserted") === "2", metrics)
      assert(metrics("numTargetRowsCopied") === "2", metrics)

      // A backend that counts natively offloads the write projection with its CASE WHEN counters.
      // Otherwise that projection stays on Spark while the unconditional source-row counter is
      // still offloaded. Delta 2.4 (Spark 3.4) counts through a UDF instead of IncrementMetric,
      // so there is no Delta transformer to look for there.
      val nativeCounting = BackendsApiManager.getSettings.supportNativeIncrementMetric()
      if (SparkVersionUtil.gteSpark35 && nativeCounting) {
        val nodes = plans.flatMap(flattenPlanInfo)
        val nativeDeltaProjects = nodes.filter(_.nodeName == "DeltaProjectExecTransformer")
        assert(
          nativeDeltaProjects.exists(isMergeWriteProjection),
          nodes.map(n => s"${n.nodeName}: ${n.simpleString}"))
        assert(
          !nodes.exists(n => n.nodeName == "Project" && isMergeWriteProjection(n)),
          nodes.map(n => s"${n.nodeName}: ${n.simpleString}"))
      } else if (SparkVersionUtil.gteSpark35) {
        val nodes = plans.flatMap(flattenPlanInfo)
        val nativeDeltaProjects = nodes.filter(_.nodeName == "DeltaProjectExecTransformer")
        assert(nativeDeltaProjects.nonEmpty, nodes.map(_.nodeName).distinct)
        assert(
          nativeDeltaProjects.forall(!isMergeWriteProjection(_)),
          nativeDeltaProjects.map(_.simpleString))
        assert(
          nodes.exists(n => n.nodeName == "Project" && isMergeWriteProjection(n)),
          nodes.map(n => s"${n.nodeName}: ${n.simpleString}"))
        // The filter and column drop Delta stacks above that projection stay on Spark too, so
        // nothing in the same stage converts its rows back into columnar batches. The walk stops
        // at the stage boundary: on Delta 4.0 the whole write query is nested below a native sort
        // and exchange that consume its rows regardless of this projection.
        val boundaries =
          Seq("WholeStageCodegen", "AdaptiveSparkPlan", "QueryStage", "Exchange", "Shuffle")
        val sameStage = plans.flatMap {
          p =>
            ancestorsOf(p, n => n.nodeName == "Project" && isMergeWriteProjection(n))
              .takeWhile(n => !boundaries.exists(n.nodeName.contains))
        }
        assert(sameStage.nonEmpty, plans.map(flattenPlanInfo(_).map(_.nodeName)))
        assert(!sameStage.exists(_.nodeName == "RowToVeloxColumnar"), sameStage.map(_.nodeName))
      }
    }
  }

  testWithMinSparkVersion(
    "delta: merge counts every source row when the target is broadcast",
    "3.5") {
    // With a broadcast target, the join could push a filter on the target keys into the source
    // scan, below the projection that counts numSourceRows. Unmatched source rows were then never
    // counted: 10 instead of 10000 here. The pushdown stops at the counter because it is a
    // non-deterministic native function, so the test needs native counting.
    assume(BackendsApiManager.getSettings.supportNativeIncrementMetric())
    withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "10MB") {
      withTable("broadcast_merge_target", "broadcast_merge_source") {
        spark.sql("create table broadcast_merge_target (id bigint, name string) using delta")
        spark.sql(
          "insert into broadcast_merge_target select id, concat('t', id) from range(0, 10, 1, 1)")
        spark.sql("create table broadcast_merge_source (id bigint, name string) using delta")
        spark.sql(
          "insert into broadcast_merge_source " +
            "select id, concat('s', id) from range(0, 10000, 1, 1)")
        val plans = collectExecutedPlanInfos {
          spark.sql("""
                      |merge into broadcast_merge_target t
                      |using broadcast_merge_source s
                      |on t.id = s.id
                      |when matched then update set name = s.name
                      |""".stripMargin)
        }
        checkAnswer(
          spark.sql("select * from broadcast_merge_target"),
          (0 until 10).map(i => Row(i.toLong, s"s$i")))
        val metrics = lastOperationMetrics("broadcast_merge_target", "MERGE")
        assert(metrics("numSourceRows") === "10000", metrics)
        assert(metrics("numTargetRowsUpdated") === "10", metrics)

        // Only a native join that broadcasts the target can filter the source scan, and only when
        // the source counter runs natively between the two, in the join's own stage.
        val nodes = plans.flatMap(flattenPlanInfo)
        val joins = nodes.filter(
          n =>
            n.nodeName == "BroadcastHashJoinExecTransformer" &&
              n.simpleString.contains("Inner") && n.simpleString.contains("BuildRight"))
        assert(joins.size == 1, nodes.filter(_.nodeName.contains("Join")).map(_.simpleString))
        val probePath = nativeProbePath(joins.head)
        // Gluten builds a DeltaProjectExecTransformer only for a projection that calls a counter.
        assert(
          probePath.exists(
            n =>
              n.nodeName == "DeltaProjectExecTransformer" &&
                n.simpleString.contains("_source_row_present_")),
          probePath.map(_.simpleString))
      }
    }
  }

  testWithMinSparkVersion(
    "delta: operators above a merge write projection that stays on Spark stay on Spark",
    "3.5") {
    // Blacklisting the native counter keeps every projection carrying IncrementMetric on Spark, the
    // way any other unsupported expression in MERGE's write projection would.
    withSQLConf("spark.gluten.expression.blacklist" -> "increment_metric") {
      withTable("fallback_merge_target", "fallback_merge_source") {
        import testImplicits._
        Seq((1, "t1"), (2, "t2"), (3, "t3"))
          .toDF("id", "name")
          .coalesce(1)
          .write
          .format("delta")
          .saveAsTable("fallback_merge_target")
        spark.sql("create table fallback_merge_source (id int, name string) using delta")
        spark.sql("insert into fallback_merge_source values (2, 's2'), (4, 's4')")
        val plans = collectExecutedPlanInfos {
          spark.sql("""
                      |merge into fallback_merge_target t
                      |using fallback_merge_source s
                      |on t.id = s.id
                      |when matched then update set name = s.name
                      |when not matched then insert *
                      |""".stripMargin)
        }
        checkAnswer(
          spark.sql("select * from fallback_merge_target order by id"),
          Seq(Row(1, "t1"), Row(2, "s2"), Row(3, "t3"), Row(4, "s4")))
        val metrics = lastOperationMetrics("fallback_merge_target", "MERGE")
        assert(metrics("numTargetRowsUpdated") === "1", metrics)
        assert(metrics("numTargetRowsInserted") === "1", metrics)
        assert(metrics("numTargetRowsCopied") === "2", metrics)

        // The filter and column drop Delta stacks above the projection stay in its Spark codegen
        // stage instead of moving to a native stage behind a row-to-columnar transition.
        val writeProjection =
          (n: SparkPlanInfo) => n.nodeName == "Project" && isMergeWriteProjection(n)
        val nodes = plans.flatMap(flattenPlanInfo)
        assert(nodes.exists(writeProjection), nodes.map(n => s"${n.nodeName}: ${n.simpleString}"))
        val boundaries =
          Seq("WholeStageCodegen", "AdaptiveSparkPlan", "QueryStage", "Exchange", "Shuffle")
        val sameStage = plans.flatMap {
          p =>
            ancestorsOf(p, writeProjection).takeWhile(n => !boundaries.exists(n.nodeName.contains))
        }
        assert(sameStage.headOption.map(_.nodeName).contains("Filter"), sameStage.map(_.nodeName))
      }
    }
  }

  test("delta: no-op merge with change data feed produces no change rows") {
    withTable("noop_merge_target", "noop_merge_source") {
      spark.sql("""
                  |create table noop_merge_target (id int, name string) using delta
                  |tblproperties ("delta.enableChangeDataFeed" = "true")
                  |""".stripMargin)
      spark.sql("insert into noop_merge_target values (1, 'a'), (2, 'b')")
      spark.sql("create table noop_merge_source (id int, name string) using delta")
      spark.sql("insert into noop_merge_source values (1, 'a'), (2, 'b')")
      spark.sql("""
                  |merge into noop_merge_target t
                  |using noop_merge_source s
                  |on t.id = s.id
                  |when matched and t.name <> s.name then update set name = s.name
                  |when not matched then insert *
                  |""".stripMargin)
      checkAnswer(
        spark.sql("select * from noop_merge_target order by id"),
        Seq(Row(1, "a"), Row(2, "b")))

      val metrics = lastOperationMetrics("noop_merge_target", "MERGE")
      assert(metrics("numTargetRowsUpdated") === "0", metrics)
      assert(metrics("numTargetRowsInserted") === "0", metrics)
      assert(metrics("numTargetRowsDeleted") === "0", metrics)
      assert(metrics("numTargetRowsCopied") === "2", metrics)

      // Delta's CDC reader skips a MERGE commit only when these three counters are all zero.
      // Inflated counters made it read the rewritten file as real changes.
      val mergeVersion = latestVersion("noop_merge_target", "MERGE")
      val changes = spark.sql(s"select * from table_changes('noop_merge_target', $mergeVersion)")
      assert(changes.count() === 0, changes.collect().toSeq)
    }
  }

  test("delta: merge with change data feed keeps exact metrics and change rows") {
    withTable("cdf_merge_target", "cdf_merge_source") {
      spark.sql("""
                  |create table cdf_merge_target (id int, name string) using delta
                  |tblproperties ("delta.enableChangeDataFeed" = "true")
                  |""".stripMargin)
      spark.sql("insert into cdf_merge_target values (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
      spark.sql("create table cdf_merge_source (id int, name string) using delta")
      spark.sql("insert into cdf_merge_source values (1, 'a'), (2, 'x'), (3, 'c'), (5, 'e')")
      val plans = collectExecutedPlanInfos {
        spark.sql("""
                    |merge into cdf_merge_target t
                    |using cdf_merge_source s
                    |on t.id = s.id
                    |when matched and s.id = 3 then delete
                    |when matched and t.name <> s.name then update set name = s.name
                    |when not matched then insert *
                    |""".stripMargin)
      }
      checkAnswer(
        spark.sql("select * from cdf_merge_target order by id"),
        Seq(Row(1, "a"), Row(2, "x"), Row(4, "d"), Row(5, "e")))

      // Row 1 matches without a clause taking it and row 4 has no source row: both are copied.
      val metrics = lastOperationMetrics("cdf_merge_target", "MERGE")
      assert(metrics("numTargetRowsDeleted") === "1", metrics)
      assert(metrics("numTargetRowsUpdated") === "1", metrics)
      assert(metrics("numTargetRowsInserted") === "1", metrics)
      assert(metrics("numTargetRowsCopied") === "2", metrics)

      // With change data feed on, the counters sit inside the packed change rows that Delta
      // explodes above the write projection. Each change must appear exactly once.
      val mergeVersion = latestVersion("cdf_merge_target", "MERGE")
      val changes = spark
        .sql(s"""
                |select _change_type, count(*) from table_changes('cdf_merge_target', $mergeVersion)
                |group by _change_type
                |""".stripMargin)
        .collect()
        .map(r => r.getString(0) -> r.getLong(1))
        .toMap
      assert(
        changes === Map(
          "insert" -> 1L,
          "update_preimage" -> 1L,
          "update_postimage" -> 1L,
          "delete" -> 1L),
        changes)

      if (SparkVersionUtil.gteSpark35) {
        val nodes = plans.flatMap(flattenPlanInfo)
        if (BackendsApiManager.getSettings.supportNativeIncrementMetric()) {
          // The write projection and the explode chain above it stay in one native stage, so no
          // row-to-columnar transition sits between them.
          val nativeDeltaProjects = nodes.filter(_.nodeName == "DeltaProjectExecTransformer")
          assert(
            nativeDeltaProjects.exists(isMergeWriteProjection),
            nodes.map(n => s"${n.nodeName}: ${n.simpleString}"))
          assert(
            !nodes.exists(n => n.nodeName == "Project" && isMergeWriteProjection(n)),
            nodes.map(n => s"${n.nodeName}: ${n.simpleString}"))
          val boundaries =
            Seq("WholeStageCodegen", "AdaptiveSparkPlan", "QueryStage", "Exchange", "Shuffle")
          val sameStage = plans.flatMap {
            p =>
              ancestorsOf(
                p,
                n => n.nodeName == "DeltaProjectExecTransformer" && isMergeWriteProjection(n))
                .takeWhile(n => !boundaries.exists(n.nodeName.contains))
          }
          // Delta packs the change rows and explodes them twice, then unpacks them.
          assert(
            sameStage.count(_.nodeName == "GenerateExecTransformer") == 2,
            sameStage.map(_.nodeName))
        } else {
          // Without native counting the write projection stays on Spark. Delta's explode chain
          // above it is native, so this shape keeps one row-to-columnar transition.
          assert(
            nodes.exists(n => n.nodeName == "Project" && isMergeWriteProjection(n)),
            nodes.map(n => s"${n.nodeName}: ${n.simpleString}"))
        }
      }
    }
  }

  testWithMinSparkVersion(
    "delta: insert-only merge with change data feed counts inserts in every evaluation mode",
    "3.5") {
    // Velox's simplified evaluation applies functions without counting the rows they process. A
    // plan with a native counter must keep the regular evaluation path after user overrides, or the
    // insert counter reads 0 and change data feed drops this commit's inserts.
    Seq("false", "true").foreach {
      simplified =>
        withTable("insert_only_target", "insert_only_source") {
          spark.sql("""
                      |create table insert_only_target (id int, name string) using delta
                      |tblproperties ("delta.enableChangeDataFeed" = "true")
                      |""".stripMargin)
          spark.sql("insert into insert_only_target values (1, 'a')")
          spark.sql("create table insert_only_source (id int, name string) using delta")
          spark.sql("insert into insert_only_source values (1, 'x'), (2, 'b'), (3, 'c')")
          val plans = collectExecutedPlanInfos {
            withSQLConf(
              "spark.databricks.delta.merge.optimizeInsertOnlyMerge.enabled" -> "true",
              "spark.gluten.sql.columnar.backend.velox.expression.eval_simplified" -> simplified
            ) {
              spark.sql("""
                          |merge into insert_only_target t
                          |using insert_only_source s
                          |on t.id = s.id
                          |when not matched then insert *
                          |""".stripMargin)
            }
          }
          checkAnswer(
            spark.sql("select * from insert_only_target order by id"),
            Seq(Row(1, "a"), Row(2, "b"), Row(3, "c")))

          // With a single insert clause, Delta 3.3 counts inserted rows with an IncrementMetric at
          // the root of the first output column's alias; Delta 4.x counts them with a filter over a
          // literal true, credited with its output rows.
          val metrics = lastOperationMetrics("insert_only_target", "MERGE")
          assert(metrics("numTargetRowsInserted") === "2", metrics)
          assert(metrics("numTargetRowsUpdated") === "0", metrics)
          assert(metrics("numTargetRowsDeleted") === "0", metrics)
          // Delta 3.3 also evaluates the source-row counter once per source file while it lists the
          // files to scan, which Delta 4.x no longer does, so the count is exact from Spark 4.0.
          if (SparkVersionUtil.gteSpark40) {
            assert(metrics("numSourceRows") === "3", metrics)
          }

          // Insert-only MERGE writes no change files: change data feed infers the inserts from the
          // commit's added files, and skips them when the three counters above are all 0.
          val mergeVersion = latestVersion("insert_only_target", "MERGE")
          checkAnswer(
            spark.sql(s"""
                         |select id, name, _change_type
                         |from table_changes('insert_only_target', $mergeVersion, $mergeVersion)
                         |""".stripMargin),
            Seq(Row(2, "b", "insert"), Row(3, "c", "insert"))
          )

          // Only a projection that carries IncrementMetric becomes a DeltaProjectExecTransformer,
          // and on Delta 3.3 this MERGE has one, so finding it in the executed plan shows the
          // counter ran natively.
          if (
            BackendsApiManager.getSettings.supportNativeIncrementMetric() &&
            !SparkVersionUtil.gteSpark40
          ) {
            val nodes = plans.flatMap(flattenPlanInfo)
            assert(
              nodes.exists(_.nodeName == "DeltaProjectExecTransformer"),
              s"eval_simplified=$simplified: " + nodes.map(_.nodeName).distinct)
          }
        }
    }
  }

  test("delta: delete and update metrics stay exact with and without deletion vectors") {
    withTempPath {
      dir =>
        val path = dir.getCanonicalPath
        spark.range(10).coalesce(1).write.format("delta").save(path)
        spark.sql(s"delete from delta.`$path` where id < 3")
        val deleteMetrics = lastOperationMetrics(s"delta.`$path`", "DELETE")
        assert(deleteMetrics("numDeletedRows") === "3", deleteMetrics)
        assert(deleteMetrics("numCopiedRows") === "7", deleteMetrics)

        spark.sql(s"update delta.`$path` set id = id + 100 where id >= 7")
        val updateMetrics = lastOperationMetrics(s"delta.`$path`", "UPDATE")
        assert(updateMetrics("numUpdatedRows") === "3", updateMetrics)
        assert(updateMetrics("numCopiedRows") === "4", updateMetrics)
        checkAnswer(
          spark.sql(s"select id from delta.`$path` order by id"),
          Seq(3L, 4L, 5L, 6L, 107L, 108L, 109L).map(Row(_)))
    }
    withTempPath {
      dir =>
        val path = dir.getCanonicalPath
        spark.range(10).coalesce(1).write.format("delta").save(path)
        spark.sql(
          s"alter table delta.`$path` set tblproperties ('delta.enableDeletionVectors' = true)")
        spark.sql(s"delete from delta.`$path` where id < 3")
        val deleteMetrics = lastOperationMetrics(s"delta.`$path`", "DELETE")
        assert(deleteMetrics("numDeletedRows") === "3", deleteMetrics)
        // Delta 2.4 writes the deletion vector but does not report this metric yet.
        if (SparkVersionUtil.gteSpark35) {
          assert(deleteMetrics("numDeletionVectorsAdded") === "1", deleteMetrics)
        }
        assert(
          DeltaLog.forTable(
            spark,
            path).update().allFiles.collect().exists(_.deletionVector != null),
          "expected the DELETE to write a deletion vector instead of rewriting the file"
        )
        checkAnswer(
          spark.sql(s"select id from delta.`$path` order by id"),
          Seq(3L, 4L, 5L, 6L, 7L, 8L, 9L).map(Row(_)))
    }
  }
}
