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

import org.apache.gluten.config.{GlutenConfig, VeloxDeltaConfig}

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.functions.{col, input_file_name}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DoubleType, IntegerType, LongType, StructType}
import org.apache.spark.util.SparkVersionUtil

import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.json4s.{JInt, JNothing}
import org.json4s.jackson.JsonMethods.parse

import java.net.URI

import scala.collection.JavaConverters._

class VeloxDeltaSuite extends DeltaSuite {
  for (
    (keyType, keys) <- Seq("DOUBLE" -> Seq("part"), "FLOAT" -> Seq("part", "region"));
    materialize <- Seq(false, true)
  ) {
    testWithMinSparkVersion(
      s"native Delta $keyType partition writes match vanilla: materialize=$materialize",
      if (materialize) "4.0" else "3.5") {
      // Construct the NaNs on the executor: Java serialization canonicalizes their payloads.
      val input = spark.sparkContext.parallelize(0 until 15, 1).map {
        id =>
          val part: java.lang.Double = id match {
            case 0 | 1 => null
            case 2 => Double.NegativeInfinity
            case 3 | 4 | 5 => -1.25
            case 6 | 8 => -0.0
            case 7 => 0.0
            case 9 => 1.5
            case 10 => Double.PositiveInfinity
            case 13 => java.lang.Double.longBitsToDouble(0x7ffc000000000000L)
            case _ => Double.NaN
          }
          Row(id.toLong, part, if (id == 5) 1 else 0)
      }
      val schema = new StructType()
        .add("id", LongType).add("value", DoubleType).add("region", IntegerType)

      // String comparison distinguishes the signs of zero and matches AddFile.partitionValues.
      def partition(row: Row): Map[String, String] =
        keys.map(key => key -> Option(row.getAs[Any](key)).map(_.toString).orNull).toMap

      def write(table: String, native: Boolean): Unit = {
        withSQLConf(
          GlutenConfig.GLUTEN_ENABLED.key -> native.toString,
          VeloxDeltaConfig.ENABLE_NATIVE_WRITE.key -> native.toString) {
          // Break SQL ordering ties deterministically so both writers see the same runs.
          val writer = spark.createDataFrame(input, schema)
            .selectExpr((Seq("id", s"CAST(value AS $keyType) AS part") ++ keys.tail): _*)
            .sortWithinPartitions("part", (keys.tail :+ "id"): _*)
            .writeTo(table)
            .partitionedBy(col("part"), keys.tail.map(col): _*)
            .using("delta")
          if (SparkVersionUtil.gteSpark40) {
            writer.tableProperty("delta.writePartitionColumnsToParquet", materialize.toString)
          }
          writer.create()
        }
      }

      def rows(table: String) =
        spark.table(table).collect().toSeq.map(row => row.getLong(0) -> partition(row)).sortBy(_._1)

      def groups(table: String, writer: String) = {
        val log = DeltaLog.forTable(spark, TableIdentifier(table))
        val hadoopConf = log.newDeltaHadoopConf()
        val files = log.update().allFiles.collect().toSeq
        assert(files.nonEmpty)
        val columns = if (materialize) "id" +: keys else Seq("id")
        val physical = spark.read.option("recursiveFileLookup", "true")
          .parquet(log.dataPath.toString)
          .withColumn("file", input_file_name())
          .collect().groupBy(row => new URI(row.getAs[String]("file")))
        files.map {
          file =>
            val path = DeltaFileOperations.absolutePath(log.dataPath.toString, file.path)
            val reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, hadoopConf))
            val meta =
              try reader.getFooter.getFileMetaData
              finally reader.close()
            assert(meta.getCreatedBy.startsWith(writer), s"$path: ${meta.getCreatedBy}")
            assert(meta.getSchema.getFields.asScala.map(_.getName).toSeq == columns, file.path)
            val stored = physical(path.toUri)
            if (materialize) {
              assert(stored.forall(row => partition(row) == file.partitionValues), file.path)
            }
            val ids = stored.map(_.getLong(0)).sorted.toSeq
            val stats = parse(file.stats)
            assert(stats \ "numRecords" == JInt(ids.size), file.stats)
            assert(stats \ "minValues" \ "id" == JInt(ids.head), file.stats)
            assert(stats \ "maxValues" \ "id" == JInt(ids.last), file.stats)
            assert(stats \ "nullCount" \ "id" == JInt(0), file.stats)
            for (field <- Seq("minValues", "maxValues", "nullCount"); key <- keys) {
              assert(stats \ field \ key == JNothing, file.stats)
            }
            file.partitionValues -> ids
        }.sortBy(_._2.head)
      }

      withSQLConf(
        "spark.databricks.delta.snapshotPartitions" -> "1",
        "spark.databricks.delta.optimizeWrite.enabled" -> "false",
        "spark.databricks.delta.stats.collect" -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "0"
      ) {
        withTable("vanilla_partitions", "native_partitions") {
          write("vanilla_partitions", native = false)
          write("native_partitions", native = true)
          val actual = rows("native_partitions")
          withSQLConf(vanillaSparkConfs(): _*) {
            assert(actual == rows("vanilla_partitions"))
            assert(groups("native_partitions", "parquet-cpp-velox") ==
              groups("vanilla_partitions", "parquet-mr"))
          }
        }
      }
    }
  }

  testWithMinSparkVersion("delta: converted existence defaults fall back only when read", "4.0") {
    withSQLConf(
      SQLConf.ENABLE_DEFAULT_COLUMNS.key -> "true",
      "spark.databricks.delta.properties.defaults.columnMapping.mode" -> "none",
      GlutenConfig.NATIVE_WRITER_ENABLED.key -> "false"
    ) {
      withTable("converted_defaults") {
        spark.sql("CREATE TABLE converted_defaults (id INT) USING parquet")
        spark.sql("INSERT INTO converted_defaults VALUES (0)")
        spark.sql("ALTER TABLE converted_defaults ADD COLUMN value INT DEFAULT 1")
        spark.sql("INSERT INTO converted_defaults VALUES (1, NULL), (2, 5)")
        spark.sql("CONVERT TO DELTA converted_defaults")

        val allColumns = spark.table("converted_defaults")
        checkAnswer(allColumns, Seq(Row(0, 1), Row(1, null), Row(2, 5)))
        val fallbackPlan = getExecutedPlan(allColumns)
        assert(fallbackPlan.exists(_.isInstanceOf[FileSourceScanExec]))
        assert(!fallbackPlan.exists(_.isInstanceOf[DeltaScanTransformer]))

        val pruned = spark.sql("SELECT id FROM converted_defaults")
        checkAnswer(pruned, Seq(Row(0), Row(1), Row(2)))
        assert(getExecutedPlan(pruned).exists(_.isInstanceOf[DeltaScanTransformer]))
      }
    }
  }

  test("delta: change data feed scan offload can be disabled") {
    withTable("delta_cdf_disabled") {
      spark.sql("""
                  |create table delta_cdf_disabled (id int, name string) using delta
                  |tblproperties ("delta.enableChangeDataFeed" = "true")
                  |""".stripMargin)
      spark.sql("""
                  |insert into delta_cdf_disabled values (1, "v1"), (2, "v2")
                  |""".stripMargin)

      withSQLConf(VeloxDeltaConfig.ENABLE_CHANGE_DATA_FEED_SCAN.key -> "false") {
        val df = spark.sql("""
                             |select id, name, _change_type, _commit_version
                             |from table_changes('delta_cdf_disabled', 1)
                             |""".stripMargin)
        checkAnswer(
          df,
          Seq(
            Row(1, "v1", "insert", 1L),
            Row(2, "v2", "insert", 1L)))
        assert(
          df.queryExecution.executedPlan.collect {
            case scan: DeltaScanTransformer => scan
          }.isEmpty,
          df.queryExecution.executedPlan)
      }
    }
  }

  Seq("name", "id").foreach {
    mode =>
      test(s"map-key pruning is disabled under column mapping mode = $mode") {
        withTable("delta_cm_map") {
          spark.sql(s"""
                       |create table delta_cm_map
                       |  (id bigint, m map<string, struct<s string, t bigint>>)
                       |using delta
                       |tblproperties ("delta.columnMapping.mode" = "$mode")
                       |""".stripMargin)
          withSQLConf(vanillaSparkConfs(): _*) {
            spark.sql(
              "insert into delta_cm_map select id, " +
                "map('a', named_struct('s', concat('v', cast(id % 7 as string)), 't', id), " +
                "'b', named_struct('s', 'x', 't', id * 2)) from range(0, 500)")
          }
          val pruningFlag = "spark.gluten.sql.columnar.backend.velox.scanMapKeyPruningEnabled"
          withSQLConf(pruningFlag -> "true", "spark.sql.adaptive.enabled" -> "false") {
            runQueryAndCompare(
              "select sum(m['a'].t), max(m['a'].s) from delta_cm_map where m['a'].s = 'v3'",
              noFallBack = mode != "id") {
              df =>
                val subfields = getExecutedPlan(df)
                  .collect { case scan: DeltaScanTransformer => scan.requiredMapSubfields }
                  .flatten
                assert(subfields.isEmpty, s"physical column names cannot be pruned: $subfields")
            }
          }
        }
      }
  }

  testWithMinSparkVersion("map-key pruning on delta scan with and without deletion vector", "3.4") {
    withTempPath {
      p =>
        val path = p.getCanonicalPath
        spark
          .range(0, 2000)
          .selectExpr(
            "id",
            "map('a', named_struct('s', concat('v', cast(id % 7 as string)), 't', id), " +
              "'b', named_struct('s', 'x', 't', id * 2), " +
              "'c', named_struct('s', 'y', 't', id + 1)) as m"
          )
          .coalesce(1)
          .write
          .format("delta")
          .save(path)
        val sql = s"SELECT count(*), sum(m['a'].t), max(m['a'].s) " +
          s"FROM delta.`$path` WHERE m['a'].s = 'v3'"
        val pruningFlag = "spark.gluten.sql.columnar.backend.velox.scanMapKeyPruningEnabled"

        def scanSubfields(df: DataFrame): Map[String, Seq[String]] =
          getExecutedPlan(df)
            .collect { case scan: DeltaScanTransformer => scan.requiredMapSubfields }
            .flatten
            .toMap
            .map { case (col, paths) => col -> paths.map(_.toString) }

        withSQLConf(pruningFlag -> "true", "spark.sql.adaptive.enabled" -> "false") {
          runQueryAndCompare(sql) {
            df =>
              val subfields = scanSubfields(df)
              assert(subfields.contains("m"), s"expected pruning on m, got $subfields")
              assert(subfields("m").exists(_.contains("m[\"a\"]")), subfields("m").toString)
              assert(!subfields("m").exists(_.contains("[\"b\"]")), subfields("m").toString)
          }
        }

        spark.sql(
          s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)")
        spark.sql(s"DELETE FROM delta.`$path` WHERE id % 10 = 0")
        if (SparkVersionUtil.gteSpark35) {
          withSQLConf(pruningFlag -> "true", "spark.sql.adaptive.enabled" -> "false") {
            runQueryAndCompare(sql) {
              df =>
                assert(
                  df.queryExecution.executedPlan
                    .collect { case _: DeltaScanTransformer => true }
                    .nonEmpty)
                assert(scanSubfields(df).contains("m"))
            }
          }
        }
    }
  }
}
