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

import org.apache.gluten.config.VeloxConfig
import org.apache.gluten.utils.Arm

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.withDefaultTimeZone

import io.substrait.proto.ReadRel
import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.paimon.catalog.{CatalogContext, CatalogFactory, Identifier}
import org.apache.paimon.data.{BlobDescriptor, GenericRow, Timestamp}
import org.apache.paimon.fs.Path
import org.apache.paimon.io.DataInputDeserializer
import org.apache.paimon.mergetree.compact.aggregate.FieldAggregator
import org.apache.paimon.schema.Schema
import org.apache.paimon.table.source.DataSplit
import org.apache.paimon.types.DataTypes
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile

import java.nio.file.Files
import java.time.{LocalDateTime, ZoneId, ZoneOffset}

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

class VeloxPaimonSuite extends PaimonSuite {
  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.ansi.enabled", "false")

  private def tasks(df: DataFrame): Seq[ReadRel.LocalFiles] = {
    val scans = df.queryExecution.executedPlan.collect { case scan: PaimonScanTransformer => scan }
    assert(scans.size == 1, df.queryExecution.executedPlan.toString())
    scans.head.getSplitInfos.map(_.toProtobuf.asInstanceOf[ReadRel.LocalFiles])
  }

  private def taskFiles(df: DataFrame): Seq[Seq[ReadRel.LocalFiles.FileOrFiles]] =
    tasks(df).map(_.getItemsList.asScala.toSeq)

  private def sdkScans(df: DataFrame): Seq[ReadRel.LocalFiles.PaimonScanSpec] =
    tasks(df).filter(_.hasPaimonScan).map(_.getPaimonScan)

  private def files(df: DataFrame): Seq[ReadRel.LocalFiles.FileOrFiles] = taskFiles(df).flatten

  private def assertJavaScan(df: DataFrame): Unit = {
    val plan = df.queryExecution.executedPlan
    assert(plan.collect { case s: PaimonScanTransformer => s }.isEmpty, plan.toString())
  }

  test("cross-branch scans use Java even when schema IDs diverge") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_cross_branch") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("CREATE TABLE paimon_cross_branch (id INT) USING paimon")
          sql("CALL sys.create_branch('default.paimon_cross_branch', 'test')")
          sql("ALTER TABLE `paimon_cross_branch$branch_test` SET TBLPROPERTIES ('k1'='v1')")
          sql("ALTER TABLE `paimon_cross_branch$branch_test` SET TBLPROPERTIES ('k2'='v2')")
          sql("INSERT INTO `paimon_cross_branch$branch_test` VALUES (1)")
          sql("ALTER TABLE paimon_cross_branch SET TBLPROPERTIES ('scan.fallback-branch'='test')")
        }
        Seq(false, true).foreach {
          sdk =>
            withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> sdk.toString) {
              val df = runAndCompare("SELECT id FROM paimon_cross_branch")
              checkAnswer(df, Row(1))
              assertJavaScan(df)
            }
        }
      }
    }
  }

  test("primary-branch merge splits never reach the SDK") {
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_primary_branch") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_primary_branch (id INT, v INT) USING paimon
                |TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                |'file.format'='parquet')""".stripMargin)
          sql("CALL sys.create_branch('default.paimon_primary_branch', 'test')")
          sql("ALTER TABLE paimon_primary_branch SET TBLPROPERTIES ('scan.primary-branch'='test')")
          sql("INSERT INTO paimon_primary_branch VALUES (1, 1)")
          sql("INSERT INTO paimon_primary_branch VALUES (1, 2)")
        }
        val df = runAndCompare("SELECT v FROM paimon_primary_branch")
        checkAnswer(df, Row(2))
        assertJavaScan(df)
      }
    }
  }

  test("input file functions stay with the Paimon Java scan before offload") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_input_file") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_input_file (id INT, input_file_name STRING)
                |USING paimon TBLPROPERTIES ('file.format'='parquet')""".stripMargin)
          sql("INSERT INTO paimon_input_file VALUES (1, 'data')")
        }
        Seq(false, true).foreach {
          sdk =>
            withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> sdk.toString) {
              val df = runAndCompare(
                """SELECT input_file_name(), input_file_block_start(), input_file_block_length(), id
                  |FROM paimon_input_file""".stripMargin)
              assertJavaScan(df)
              assertJavaScan(runAndCompare(
                "SELECT id FROM paimon_input_file WHERE input_file_block_start() >= -1"))
              val ordinary = runAndCompare("SELECT input_file_name FROM paimon_input_file")
              assert(files(ordinary).exists(_.hasParquet))
            }
        }
      }
    }
  }

  test("paimon-cpp enabled preserves a raw append scan") {
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_raw_only") {
        sql("CREATE TABLE paimon_raw_only (id INT) USING paimon TBLPROPERTIES ('file.format'='parquet')")
        sql("INSERT INTO paimon_raw_only VALUES (1), (2)")
        val df = sql("SELECT id FROM paimon_raw_only")
        checkAnswer(df, Seq(Row(1), Row(2)))
        val splits = files(df)
        assert(splits.nonEmpty && splits.forall(_.hasParquet))
        val top = sql("SELECT id FROM paimon_raw_only ORDER BY id DESC LIMIT 1")
        checkAnswer(top, Seq(Row(2)))
        val topSplits = files(top)
        assert(topSplits.nonEmpty && topSplits.forall(_.hasParquet))
      }
    }
  }

  test("paimon-cpp merges overlapping runs before filtering; independent raw splits stay raw") {
    assume(PaimonReadJniWrapper.registeredFormats().nonEmpty, "requires a paimon-cpp build")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.sources.v2.bucketing.enabled" -> "false",
      "spark.gluten.sql.columnar.batchscan.maxInputPartitions" -> "1"
    ) {
      withTable("paimon_pk_mixed") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_pk_mixed (id INT, v STRING, pt STRING)
                |USING paimon PARTITIONED BY (pt)
                |TBLPROPERTIES ('primary-key'='id,pt', 'bucket'='1',
                |'file.format'='parquet', 'write-only'='true')""".stripMargin)
          sql("INSERT INTO paimon_pk_mixed VALUES (1, 'old', 'a'), (2, 'stable', 'b')")
          sql("INSERT INTO paimon_pk_mixed VALUES (1, 'new', 'a')")
        }
        val query = "SELECT v, pt FROM paimon_pk_mixed"
        val df = runAndCompare(query)
        assert(taskFiles(df).exists(
          task => task.exists(_.hasParquet) && task.exists(_.getPaimon.hasSplitReadSpec)))
        val top = runAndCompare("SELECT v FROM paimon_pk_mixed ORDER BY v LIMIT 1")
        checkAnswer(top, Seq(Row("new")))
        assert(files(top).exists(_.getPaimon.hasSplitReadSpec))
        val count = sql("SELECT count(*) FROM paimon_pk_mixed")
        checkAnswer(count, Seq(Row(2L)))
        val countSplits = sdkScans(count)
        assert(countSplits.nonEmpty && countSplits.forall(
          _.getReadFieldsCount == 0))
        val filtered = sql("SELECT id FROM paimon_pk_mixed WHERE v = 'old'")
        checkAnswer(filtered, Seq.empty[Row])
        assert(files(filtered).exists(_.getPaimon.hasSplitReadSpec))
        val mixed = runAndCompare(
          "SELECT id, v FROM paimon_pk_mixed WHERE id = 2 OR v IN ('old', 'absent')")
        checkAnswer(mixed, Seq(Row(2, "stable")))
      }
    }
  }

  test("SDK merge reads honor explicit read options and preserve composite key filters") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("parquet"), "requires the Parquet SDK")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false",
      "spark.gluten.sql.columnar.maxBatchSize" -> "256") {
      withTable("paimon_key_range") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_key_range (v BIGINT, id INT, k SMALLINT, pt STRING)
                |USING paimon PARTITIONED BY (pt)
                |TBLPROPERTIES ('primary-key'='pt,id,k', 'bucket'='1', 'file.format'='parquet',
                |'parquet.block.size'='16384', 'write-only'='true')""".stripMargin)
          sql("""INSERT INTO paimon_key_range SELECT id * 10, CAST(id AS INT),
                |CAST(id % 2 AS SMALLINT), 'p' FROM range(32768)""".stripMargin)
          sql("""INSERT INTO paimon_key_range SELECT -1L, CAST(id AS INT),
                |CAST(id % 2 AS SMALLINT), 'p' FROM range(32768) WHERE id % 4 = 0""".stripMargin)
        }
        val filtered =
          runAndCompare("""SELECT v FROM paimon_key_range WHERE pt='p'
                          |AND id >= 16384 AND id < 16400 AND k = 0 AND v >= 0""".stripMargin)
        checkAnswer(filtered, Seq(16386, 16390, 16394, 16398).map(id => Row(id * 10L)))
        // Both files cover the filter's key range. Skipping row groups inside them
        // should read fewer bytes with the same physical columns.
        val full = sql("SELECT sum(v), sum(id), sum(k) FROM paimon_key_range WHERE pt = 'p'")
        full.collect()
        def storageBytes(df: DataFrame): Long = df.queryExecution.executedPlan.collect {
          case scan: PaimonScanTransformer => scan.metrics("storageReadBytes").value
        }.sum
        val filteredBytes = storageBytes(filtered)
        val fullBytes = storageBytes(full)
        assert(
          filteredBytes > 0 && filteredBytes < fullBytes,
          s"filtered=$filteredBytes full=$fullBytes")
        val specs = sdkScans(filtered)
        assert(specs.nonEmpty && specs.forall {
          spec =>
            val types = spec.getReadFieldsList.asScala
              .map(f => f.getName -> f.getTypeRoot).toMap
            types("id") == "INTEGER" && types("k") == "SMALLINT" && types("v") == "BIGINT" &&
            spec.getReadOptionsOrThrow("read.batch-size") == "256" &&
            spec.getReadOptionsOrThrow("parquet.read.executor.thread-count") == "0"
        })
        val overridden = spark.read.format("paimon")
          .option("read.batch-size", "17")
          .option("parquet.read.executor.thread-count", "1")
          .load(specs.head.getTablePath)
          .where("id = 16384")
          .select("v")
        checkAnswer(overridden, Seq(Row(-1L)))
        val custom = sdkScans(overridden)
        assert(custom.nonEmpty && custom.forall {
          spec =>
            spec.getReadOptionsOrThrow("read.batch-size") == "17" &&
            spec.getReadOptionsOrThrow("parquet.read.executor.thread-count") == "1"
        })
      }
    }
  }

  for (format <- Seq("parquet", "orc")) {
    test(s"$format SDK can prune ordinary columns and preserve SQL predicate semantics") {
      assume(PaimonReadJniWrapper.registeredFormats().contains(format), s"requires $format SDK")
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.session.timeZone" -> "America/Los_Angeles") {
        withTable("paimon_ordinary_filter") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            // Keep floating-point min/max out of the manifest so NaN cases reach the SDK.
            sql(s"""CREATE TABLE paimon_ordinary_filter
                   |(v BIGINT, tag STRING, flag BOOLEAN, a ARRAY<INT>, d DATE,
                   | amount DECIMAL(22, 2), ts TIMESTAMP_NTZ, instant TIMESTAMP, x DOUBLE,
                   | old_value BIGINT)
                   |USING paimon TBLPROPERTIES ('file.format'='$format', 'write-only'='true',
                   |'parquet.block.size'='16384', 'orc.stripe.size'='65536',
                   |'orc.timestamp-ltz.legacy.type'='false', 'fields.x.stats-mode'='none')""".stripMargin)
            sql("""INSERT INTO paimon_ordinary_filter SELECT id,
                  |CASE WHEN id < 8192 THEN NULL WHEN id < 16384 THEN 'alpha' ELSE 'beta' END,
                  |id < 16384, IF(id % 3 = 0, array(cast(id AS INT)), NULL),
                  |date_add(DATE '1969-12-01', cast(id % 64 AS INT)),
                  |CAST(100000000000000001.25BD + id AS DECIMAL(22,2)),
                  |IF(id % 2 = 0, TIMESTAMP_NTZ '1969-12-31 23:59:59.123456',
                  |TIMESTAMP_NTZ '2020-01-02 03:04:05.123456'),
                  |IF(id % 2 = 0, TIMESTAMP '1969-12-31 15:59:59.123456',
                  |TIMESTAMP '2020-06-01 01:02:03.123456'),
                  |element_at(array(CAST('-0.0' AS DOUBLE), CAST('0.0' AS DOUBLE),
                  |CAST('NaN' AS DOUBLE), CAST(2 AS DOUBLE)), CAST(id % 4 AS INT) + 1),
                  |id * 2 FROM range(0, 32768, 1, 1)""".stripMargin)
            // Reading this renamed field forces the SDK on files whose Paimon schema is older.
            sql("ALTER TABLE paimon_ordinary_filter RENAME COLUMN old_value TO renamed")
          }
          def compare(where: String, expectSdk: Boolean = true): DataFrame = {
            val df = runAndCompare(
              s"SELECT count(*), sum(v), sum(renamed) FROM paimon_ordinary_filter WHERE $where")
            if (expectSdk) {
              val splits = files(df)
              assert(splits.nonEmpty && splits.forall(_.getPaimon.hasSplitReadSpec), where)
            } else assertJavaScan(df)
            df
          }
          val range = compare("v >= 16384 AND v < 16400")
          checkAnswer(range, Seq(Row(16L, 262264L, 524528L)))
          def readBytes(where: String): Long = {
            val df = sql(s"SELECT v, renamed FROM paimon_ordinary_filter WHERE $where")
            df.collect()
            df.queryExecution.executedPlan.collect {
              case scan: PaimonScanTransformer => scan.metrics("storageReadBytes").value
            }.sum
          }
          if (format == "parquet") {
            val fullBytes = readBytes("true")
            val rangeBytes = readBytes("v >= 16384 AND v < 16400")
            assert(
              rangeBytes > 0 && rangeBytes < fullBytes,
              s"filtered=$rangeBytes full=$fullBytes")
            // SDK 0.4 rejects the ARRAY null test. Its valid range sibling can still prune.
            val arrayBytes = readBytes("a IS NOT NULL")
            val selectiveBytes = readBytes("a IS NOT NULL AND v BETWEEN 100 AND 199")
            assert(
              selectiveBytes > 0 && selectiveBytes < arrayBytes,
              s"range and array=$selectiveBytes array=$arrayBytes")
          }
          compare("(v < 7 OR tag IN ('beta', 'absent')) AND flag IS NOT NULL")
          compare("tag IS NULL OR tag LIKE 'al%'")
          compare("v < 7 OR pmod(v, 17) = 0")
          compare("v BETWEEN 100 AND 199 AND a IS NOT NULL")
          compare("v NOT IN (1, 3, 5) AND tag <> 'beta'")
          compare("d < DATE '1970-01-01' AND amount > 100000000000000110.25BD")
          compare(
            "ts = TIMESTAMP_NTZ '1969-12-31 23:59:59.123456'",
            expectSdk = format == "parquet")
          compare("instant = TIMESTAMP '2020-06-01 01:02:03.123456'")
          compare("x = CAST('-0.0' AS DOUBLE) OR x = CAST('NaN' AS DOUBLE)")
          val nanRows = Seq(Row(8192L, 134217728L, 268435456L))
          checkAnswer(compare("x = CAST('NaN' AS DOUBLE)"), nanRows)
          checkAnswer(compare("x > 1.5D"), Seq(Row(16384L, 268443648L, 536887296L)))
          checkAnswer(compare("x > 2.0D"), nanRows)
          checkAnswer(compare("isnan(x)"), nanRows)
          compare("tag NOT LIKE 'al%' AND tag IS NOT NULL")
        }
      }
    }
  }

  test("legacy ORC timestamps use Java when the SDK would reject the file footer") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("orc"), "requires the ORC SDK")
    withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true") {
      withTable("paimon_orc_legacy") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_orc_legacy (id INT, ts TIMESTAMP) USING paimon
                |TBLPROPERTIES ('file.format'='orc', 'orc.timestamp-ltz.legacy.type'='true')""".stripMargin)
          sql("INSERT INTO paimon_orc_legacy VALUES (1, TIMESTAMP '2020-06-01 12:00:00')")
        }
        val df = runAndCompare("SELECT id FROM paimon_orc_legacy WHERE ts IS NOT NULL")
        checkAnswer(df, Seq(Row(1)))
        assert(df.queryExecution.executedPlan.collect {
          case s: PaimonScanTransformer => s
        }.isEmpty)
      }
    }
  }

  test("ORC VARCHAR append scans use the SDK only if the existing reader declines the scan") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("orc"), "requires the ORC SDK")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "false",
      "spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_orc_varchar") {
        sql("""CREATE TABLE paimon_orc_varchar (id INT, v VARCHAR(8)) USING paimon
              |TBLPROPERTIES ('file.format'='orc')""".stripMargin)
        sql("INSERT INTO paimon_orc_varchar VALUES (1, 'ab'), (2, 'ab '), (3, NULL)")
        val query = "SELECT id, v FROM paimon_orc_varchar WHERE v = 'ab'"
        val expected = Seq(Row(1, "ab"))
        val legacy = sql(query)
        checkAnswer(legacy, expected)
        val usesDirectReader =
          legacy.queryExecution.executedPlan.exists(_.isInstanceOf[PaimonScanTransformer])
        withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true") {
          val df = sql(query)
          checkAnswer(df, expected)
          val splits = files(df)
          assert(splits.nonEmpty)
          if (usesDirectReader) assert(splits.forall(_.hasOrc))
          else assert(splits.forall(_.getPaimon.hasSplitReadSpec))
        }
      }
    }
  }

  for (format <- Seq("parquet", "orc")) {
    test(s"$format SDK reads bounded strings and preserves CHAR comparison padding") {
      assume(PaimonReadJniWrapper.registeredFormats().contains(format), s"requires $format SDK")
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        withTable("paimon_strings") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql(s"""CREATE TABLE paimon_strings (id INT, c CHAR(4), v VARCHAR(8)) USING paimon
                   |TBLPROPERTIES ('file.format'='$format')""".stripMargin)
            sql("INSERT INTO paimon_strings VALUES (1, 'ab', '猫'), (2, NULL, NULL)")
            sql("ALTER TABLE paimon_strings RENAME COLUMN id TO marker")
          }
          val rows = runAndCompare("SELECT marker, c, v FROM paimon_strings WHERE c='ab' AND v='猫'")
          checkAnswer(rows, Seq(Row(1, "ab  ", "猫")))
          val splits = files(rows)
          assert(splits.nonEmpty && splits.forall(_.getPaimon.hasSplitReadSpec))
          val types =
            sdkScans(rows).head.getReadFieldsList.asScala.map(_.getTypeRoot)
          assert(types.contains("CHAR") && types.contains("VARCHAR"))
        }
      }
    }
  }

  test("historical ORC wall-clock timestamps use Java across writer and reader zones") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("orc"), "requires the ORC SDK")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.session.timeZone" -> "UTC") {
      withTable("paimon_wall_clock") {
        withDefaultTimeZone(ZoneId.of("America/Los_Angeles")) {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql("""CREATE TABLE paimon_wall_clock (id INT, x TIMESTAMP_NTZ) USING paimon
                  |TBLPROPERTIES ('file.format'='orc')""".stripMargin)
            sql("""INSERT INTO paimon_wall_clock VALUES
                  |(1, TIMESTAMP_NTZ '1600-01-02 03:04:05.123456'),
                  |(2, TIMESTAMP_NTZ '2023-07-01 12:13:14.123456')""".stripMargin)
          }
        }
        val rows = runAndCompare("SELECT id, x FROM paimon_wall_clock")
        checkAnswer(
          rows,
          Seq(
            Row(1, LocalDateTime.parse("1600-01-02T03:04:05.123456")),
            Row(2, LocalDateTime.parse("2023-07-01T12:13:14.123456"))))
        assertJavaScan(rows)
        val filtered = runAndCompare(
          "SELECT id FROM paimon_wall_clock WHERE x = TIMESTAMP_NTZ '1600-01-02 03:04:05.123456'")
        checkAnswer(filtered, Row(1))
        assertJavaScan(filtered)
        val ids = runAndCompare("SELECT id FROM paimon_wall_clock")
        val splits = files(ids)
        assert(splits.nonEmpty && splits.forall(_.hasOrc))
      }
    }
  }

  testWithMinSparkVersion("Spark VARIANT projection and filtering after a PK merge", "4.0") {
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_variant") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_variant (id INT, v VARIANT) USING paimon
                |TBLPROPERTIES ('file.format'='parquet', 'primary-key'='id',
                |'bucket'='1', 'write-only'='true')""".stripMargin)
          sql("""INSERT INTO paimon_variant VALUES
                |(1, parse_json('{"n":1}')), (2, parse_json('{"n":2}'))""".stripMargin)
          sql("""INSERT INTO paimon_variant VALUES (1, parse_json('{"n":3}'))""")
        }
        val df = runAndCompare(
          """SELECT id, variant_get(v, '$.n', 'int') FROM paimon_variant
            |WHERE variant_get(v, '$.n', 'int') > 2""".stripMargin)
        checkAnswer(df, Seq(Row(1, 3)))
        assert(df.queryExecution.executedPlan.collect {
          case s: PaimonScanTransformer => s
        }.isEmpty)
      }
    }
  }

  test("PK merge honors SDK availability, the reader switch and ANSI fallback") {
    val sdkAvailable = PaimonReadJniWrapper.registeredFormats().contains("parquet")
    withTable("paimon_pk_fallback") {
      withSQLConf("spark.gluten.enabled" -> "false") {
        sql("""CREATE TABLE paimon_pk_fallback (id INT, v STRING) USING paimon
              |TBLPROPERTIES ('file.format'='parquet', 'primary-key'='id',
              |'bucket'='1', 'write-only'='true')""".stripMargin)
        sql("INSERT INTO paimon_pk_fallback VALUES (1, 'old')")
        sql("INSERT INTO paimon_pk_fallback VALUES (1, 'new')")
      }
      Seq(false -> false, true -> false, true -> true).foreach {
        case (enabled, ansi) =>
          withSQLConf(
            VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> enabled.toString,
            "spark.sql.ansi.enabled" -> ansi.toString,
            "spark.sql.adaptive.enabled" -> "false") {
            val df = sql("SELECT v FROM paimon_pk_fallback")
            checkAnswer(df, Seq(Row("new")))
            if (enabled && sdkAvailable && !ansi) {
              assert(files(df).exists(_.getPaimon.hasSplitReadSpec))
            } else {
              assert(!df.queryExecution.executedPlan.exists(_.isInstanceOf[PaimonScanTransformer]))
            }
          }
      }
    }
  }

  Seq("first-row", "partial-update", "aggregation").foreach {
    engine =>
      test(s"Paimon read routing for the $engine merge engine") {
        assume(PaimonReadJniWrapper.registeredFormats().nonEmpty, "requires a paimon-cpp build")
        withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true") {
          withTable("paimon_merge_engine") {
            withSQLConf("spark.gluten.enabled" -> "false") {
              val (valueType, fieldOptions) = if (engine == "aggregation") {
                ("DOUBLE", ", 'fields.v.aggregate-function'='sum'")
              } else ("INT", "")
              sql(
                s"""CREATE TABLE paimon_merge_engine (id INT, v $valueType) USING paimon
                   |TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='parquet',
                   |'merge-engine'='$engine', 'write-only'='${engine != "first-row"}' $fieldOptions)""".stripMargin)
              sql("INSERT INTO paimon_merge_engine VALUES (1, 10), (2, 5)")
              sql("INSERT INTO paimon_merge_engine VALUES (1, 20)")
              if (engine == "first-row") {
                sql("CALL sys.compact(table => 'default.paimon_merge_engine')").collect()
              }
            }
            val df = runAndCompare("SELECT id, v FROM paimon_merge_engine")
            val actual = files(df)
            // A sum of 30 exists only after merging 10 and 20; an update also
            // supersedes the old value. Let the SDK decide where to apply v.
            runAndCompare("SELECT id, v FROM paimon_merge_engine WHERE v = 30 OR v = 10")
            if (engine == "first-row") {
              // After compaction the first visible version per key is directly readable.
              checkAnswer(df, Seq(Row(1, 10), Row(2, 5)))
              assert(actual.nonEmpty && actual.forall(_.hasParquet))
            } else {
              assert(actual.exists(_.getPaimon.hasSplitReadSpec))
            }
          }
        }
      }
  }

  test("SDK merge resolves Unicode column and nested field names") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("parquet"), "requires the Parquet SDK")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.caseSensitive" -> "true") {
      withTable("paimon_unicode_pk") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_unicode_pk (id INT, `Ä` INT, payload STRUCT<x: INT, `İ`: INT>)
                |USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1',
                |'file.format'='parquet', 'write-only'='true')""".stripMargin)
          sql("""INSERT INTO paimon_unicode_pk VALUES (1, 10, named_struct('x', 1, 'İ', 11)),
                |(2, 30, named_struct('x', 3, 'İ', 31))""".stripMargin)
          sql("INSERT INTO paimon_unicode_pk VALUES (1, 20, named_struct('x', 2, 'İ', 21))")
        }
        Seq(false, true).foreach {
          caseSensitive =>
            withSQLConf("spark.sql.caseSensitive" -> caseSensitive.toString) {
              val df =
                runAndCompare("SELECT `Ä`, payload.`İ` FROM paimon_unicode_pk WHERE `Ä` = 20")
              checkAnswer(df, Seq(Row(20, 21)))
              assert(files(df).exists(_.getPaimon.hasSplitReadSpec))
            }
        }
      }
    }
  }

  for (format <- Seq("parquet", "orc")) {
    test(s"$format SDK merge filters nested fields using all ancestor nulls") {
      assume(PaimonReadJniWrapper.registeredFormats().contains(format), s"requires $format SDK")
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        withTable("paimon_nested_nulls") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql(s"""CREATE TABLE paimon_nested_nulls (id INT, p STRUCT<n: STRUCT<x: INT>>)
                   |USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1',
                   |'write-only'='true', 'file.format'='$format')""".stripMargin)
            sql("""INSERT INTO paimon_nested_nulls VALUES
                  |(1, NULL), (2, named_struct('n', CAST(NULL AS STRUCT<x: INT>))),
                  |(3, named_struct('n', named_struct('x', CAST(NULL AS INT)))),
                  |(4, named_struct('n', named_struct('x', 0))),
                  |(5, named_struct('n', named_struct('x', 0)))""".stripMargin)
            sql(
              "INSERT INTO paimon_nested_nulls VALUES (5, named_struct('n', named_struct('x', 7)))")
          }
          Seq(
            "p.n.x = 0" -> Seq(4),
            "p.n.x IS NULL" -> Seq(1, 2, 3),
            "p.n.x IS NOT NULL" -> Seq(4, 5)
          ).foreach {
            case (predicate, ids) =>
              val df = runAndCompare(s"SELECT id FROM paimon_nested_nulls WHERE $predicate")
              checkAnswer(df, ids.map(id => Row(id)))
              assert(files(df).exists(_.getPaimon.hasSplitReadSpec))
          }
        }
      }
    }
  }

  test("Parquet page indexes preserve non-null structs whose first child is null") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("parquet"), "requires the Parquet SDK")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_struct_pages") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_struct_pages (old_id BIGINT, s STRUCT<a:INT,b:BIGINT>)
                |USING paimon TBLPROPERTIES ('file.format'='parquet', 'write-only'='true',
                |'parquet.read.enable-page-index-filter'='true')""".stripMargin)
          sql("""INSERT INTO paimon_struct_pages SELECT id,
                |IF(id = 0, NULL, named_struct('a', CAST(NULL AS INT), 'b', id))
                |FROM range(0, 4, 1, 1)""".stripMargin)
          sql("ALTER TABLE paimon_struct_pages RENAME COLUMN old_id TO id")
        }
        val path = files(sql("SELECT s FROM paimon_struct_pages")).head.getUriFile
        val input =
          HadoopInputFile.fromPath(new HadoopPath(path), spark.sparkContext.hadoopConfiguration)
        Arm.withResource(ParquetFileReader.open(input)) {
          reader =>
            val columns = reader.getFooter.getBlocks.get(0).getColumns.asScala
            val firstChild = columns.find(_.getPath.toDotString == "s.a").get
            val index = reader.readColumnIndex(firstChild)
            assert(index != null && index.getNullPages.contains(true))
            assert(reader.readOffsetIndex(firstChild) != null)
        }
        val present = runAndCompare("SELECT id, s FROM paimon_struct_pages WHERE s IS NOT NULL")
        checkAnswer(present, (1L to 3L).map(id => Row(id, Row(null, id))))
        assert(files(present).exists(_.getPaimon.hasSplitReadSpec))
        val absent = runAndCompare("SELECT id FROM paimon_struct_pages WHERE s IS NULL")
        checkAnswer(absent, Row(0L))
        assert(files(absent).exists(_.getPaimon.hasSplitReadSpec))
      }
    }
  }

  test("listagg and keyed nested_update follow the Java reader for the active Paimon version") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("parquet"), "requires the Parquet SDK")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_merge_limits") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_merge_limits (id INT, v STRING, items ARRAY<STRUCT<k:INT,s:STRING>>)
                |USING paimon TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                |'file.format'='parquet', 'merge-engine'='aggregation',
                |'fields.v.aggregate-function'='listagg', 'fields.items.aggregate-function'='nested_update',
                |'fields.items.nested-key'='k', 'fields.items.count-limit'='2')""".stripMargin)
          sql(
            """INSERT INTO paimon_merge_limits SELECT 1, 'a',
              |array(named_struct('k', 1, 's', 'a'), named_struct('k', 2, 's', 'b'))""".stripMargin)
          sql("""INSERT INTO paimon_merge_limits SELECT 1, ' ',
                |array(named_struct('k', 1, 's', 'c'))""".stripMargin)
        }
        // Paimon 1.4 keeps the blank token and stops at the count limit.
        // Paimon 2.0 drops the blank and can still update an existing key.
        assertJavaScan(runAndCompare("SELECT v FROM paimon_merge_limits"))
        assertJavaScan(runAndCompare("SELECT items FROM paimon_merge_limits"))
        assert(sdkScans(runAndCompare("SELECT id FROM paimon_merge_limits")).nonEmpty)
      }
    }
  }

  test("only aggregates required by a merge affect SDK eligibility") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("parquet"), "requires the Parquet SDK")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_legacy_agg") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_legacy_agg (id INT, v INT, total DOUBLE) USING paimon
                |TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true',
                |'file.format'='parquet', 'merge-engine'='aggregation',
                |'fields.v.aggregate-function'='first_not_null_value',
                |'fields.total.aggregate-function'='sum')""".stripMargin)
          sql("INSERT INTO paimon_legacy_agg VALUES (1, 11, 2), (2, 22, 3)")
        }
        val raw = runAndCompare("SELECT id, v FROM paimon_legacy_agg")
        val rawFiles = files(raw)
        assert(rawFiles.nonEmpty && rawFiles.forall(_.hasParquet))
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("INSERT INTO paimon_legacy_agg VALUES (1, 33, 5)")
        }
        val legacy = runAndCompare("SELECT id, v FROM paimon_legacy_agg")
        checkAnswer(legacy, Seq(Row(1, 11), Row(2, 22)))
        assertJavaScan(legacy)
        val sum = runAndCompare("SELECT id, total FROM paimon_legacy_agg")
        checkAnswer(sum, Seq(Row(1, 7.0), Row(2, 3.0)))
        assert(files(sum).exists(_.getPaimon.hasSplitReadSpec))
      }
    }
  }

  for (engine <- Seq("aggregation", "partial-update")) {
    test(s"$engine field aggregates preserve Java overflow semantics on overlapping keys") {
      assume(
        PaimonReadJniWrapper.registeredFormats().contains("parquet"),
        "requires the Parquet SDK")
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        withTable("paimon_overflow") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            val sequence = if (engine == "partial-update") {
              "'fields.seq.sequence-group'='p,amount,factor,total'"
            } else "'sequence.field'='seq'"
            sql(
              s"""CREATE TABLE paimon_overflow (id INT, seq INT, p INT, amount DECIMAL(5,2),
                 |factor DOUBLE, total INT) USING paimon TBLPROPERTIES ('primary-key'='id',
                 |'bucket'='1', 'write-only'='true', 'file.format'='parquet', 'merge-engine'='$engine',
                 |$sequence, 'fields.default-aggregate-function'='product',
                 |'fields.amount.aggregate-function'='sum', 'fields.total.aggregate-function'='sum')""".stripMargin)
            sql("INSERT INTO paimon_overflow VALUES (1, 1, 50000, 900.00, 2.5, 2147483647)")
          }
          val raw = files(runAndCompare("SELECT p, amount FROM paimon_overflow"))
          assert(raw.nonEmpty && raw.forall(_.hasParquet))
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql("INSERT INTO paimon_overflow VALUES (1, 2, 50000, 900.00, 2, 1)")
          }
          def rowsOrOverflow(df: DataFrame): Option[Seq[Row]] = {
            try Some(df.collect().toSeq)
            catch {
              case e: Exception
                  if Option(e.getMessage).exists(
                    m => m.contains("int overflow:") || m.contains("int32 overflow:")) =>
                None
            }
          }
          def checkIntegral(column: String, wrapped: Int, sdkThrows: Boolean): Unit = {
            val query = s"SELECT $column FROM paimon_overflow"
            var expected = Option.empty[Seq[Row]]
            withSQLConf("spark.gluten.enabled" -> "false") {
              expected = rowsOrOverflow(sql(query))
            }
            assert(expected.forall(_ == Seq(Row(wrapped))))
            val df = sql(query)
            assert(rowsOrOverflow(df) == expected)
            val version = classOf[FieldAggregator].getPackage.getImplementationVersion
            if (Set("1.4.1", "2.0.0").contains(version) && sdkThrows == expected.isEmpty) {
              assert(files(df).exists(_.getPaimon.hasSplitReadSpec))
            } else assertJavaScan(df)
          }
          checkIntegral("p", -1794967296, sdkThrows = true)
          checkIntegral("total", Int.MinValue, sdkThrows = false)
          val sum = runAndCompare("SELECT amount FROM paimon_overflow")
          checkAnswer(sum, Row(null))
          assertJavaScan(sum)
          val safe = runAndCompare("SELECT seq, factor FROM paimon_overflow")
          checkAnswer(safe, Row(2, 5.0))
          assert(files(safe).exists(_.getPaimon.hasSplitReadSpec))
        }
      }
    }
  }

  for (sdk <- Seq(false, true)) {
    test(s"dynamic partition pruning keeps the planned snapshot (SDK enabled: $sdk)") {
      if (sdk) {
        assume(
          PaimonReadJniWrapper.registeredFormats().contains("parquet"),
          "requires the Parquet SDK")
      }
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> sdk.toString,
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.sources.v2.bucketing.enabled" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "false",
        "spark.sql.optimizer.dynamicPartitionPruning.useStats" -> "false",
        "spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio" -> "1.0"
      ) {
        withTable("paimon_dpp") {
          withTempView("dpp_keys") {
            withTempDir {
              dir =>
                val keys = dir.toPath.resolve("keys").toString
                spark.range(4).selectExpr("cast(id as int) as p", "cast(id % 2 as int) as keep")
                  .write.parquet(keys)
                spark.read.parquet(keys).createOrReplaceTempView("dpp_keys")
                val pk = if (sdk) {
                  ", 'primary-key'='id,p', 'bucket'='1', 'merge-engine'='aggregation', " +
                    "'fields.v.aggregate-function'='first_not_null_value'"
                } else ""
                withSQLConf("spark.gluten.enabled" -> "false") {
                  sql(s"""CREATE TABLE paimon_dpp (id INT, v INT, p INT) USING paimon
                         |PARTITIONED BY (p) TBLPROPERTIES ('file.format'='parquet', 'write-only'='true'$pk)
                         |""".stripMargin)
                  sql("INSERT INTO paimon_dpp VALUES (1,11,1), (2,22,2)")
                }

                val query = """SELECT /*+ BROADCAST(d) */ f.id, f.v FROM paimon_dpp f
                              |JOIN dpp_keys d ON f.p = d.p WHERE d.keep = 1""".stripMargin
                val planned = sql(query)
                val scans = planned.queryExecution.executedPlan.collect {
                  case s: PaimonScanTransformer => s
                }
                assert(scans.size == 1 && scans.head.runtimeFilters.nonEmpty)
                withSQLConf("spark.gluten.enabled" -> "false") {
                  if (sdk) {
                    // The new overlapping file requires an aggregate the SDK cannot evaluate.
                    sql("INSERT INTO paimon_dpp VALUES (1,99,1), (3,33,1)")
                  } else {
                    sql("ALTER TABLE paimon_dpp SET TBLPROPERTIES ('file.format'='orc')")
                    sql("INSERT INTO paimon_dpp VALUES (3,33,1)")
                  }
                  checkAnswer(sql(query), Seq(Row(1, 11), Row(3, 33)))
                }
                checkAnswer(planned, Seq(Row(1, 11)))
                val pruned = files(planned)
                assert(pruned.size == 1 && pruned.head.hasParquet)
            }
          }
        }
      }
    }
  }

  test("inline BLOB descriptors are materialized for both projections and filters") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("parquet"), "requires the Parquet SDK")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false",
      "spark.paimon.write.use-v2-write" -> "false") {
      withTempDir {
        dir =>
          val path = Files.write(dir.toPath.resolve("payload"), Array[Byte](65, 66, 67))
          val descriptor = new BlobDescriptor(path.toUri.toString, 0L, 3L)
            .serialize().map(b => f"$b%02x").mkString
          withTable("paimon_inline_blob") {
            withSQLConf("spark.gluten.enabled" -> "false") {
              sql("""CREATE TABLE paimon_inline_blob (id INT, pic BINARY, extra BINARY) USING paimon
                    |TBLPROPERTIES ('bucket'='-1', 'row-tracking.enabled'='true',
                    |'data-evolution.enabled'='true', 'blob-field'='pic,extra',
                    |'blob-descriptor-field'='pic', 'blob-as-descriptor'='false',
                    |'file.format'='parquet', 'write-only'='true')""".stripMargin)
              sql(s"INSERT INTO paimon_inline_blob VALUES (1, X'$descriptor', X'0A0B0C')")
            }
            val projected = runAndCompare("SELECT hex(pic), hex(extra) FROM paimon_inline_blob")
            checkAnswer(projected, Seq(Row("414243", "0A0B0C")))
            assertJavaScan(projected)
            val filtered = runAndCompare(
              "SELECT id, hex(extra) FROM paimon_inline_blob WHERE hex(pic) = '414243'")
            checkAnswer(filtered, Seq(Row(1, "0A0B0C")))
            assertJavaScan(filtered)
            val rawProjection = runAndCompare("SELECT hex(pic) FROM paimon_inline_blob")
            checkAnswer(rawProjection, Seq(Row("414243")))
            assertJavaScan(rawProjection)
            val other = runAndCompare("SELECT id FROM paimon_inline_blob WHERE id = 1")
            checkAnswer(other, Seq(Row(1)))
            assert(files(other).nonEmpty)
            sql("ALTER TABLE paimon_inline_blob SET TBLPROPERTIES ('blob-as-descriptor'='true')")
            val asDescriptor = runAndCompare("SELECT lower(hex(pic)) FROM paimon_inline_blob")
            checkAnswer(asDescriptor, Seq(Row(descriptor)))
            assert(files(asDescriptor).nonEmpty)
          }
      }
    }
  }

  for (format <- Seq("parquet", "orc")) {
    test(s"$format timestamp projections preserve the full Spark date range") {
      assume(PaimonReadJniWrapper.registeredFormats().contains(format), s"requires the $format SDK")
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        withTempDir {
          dir =>
            val catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(dir.toURI)))
            try {
              catalog.createDatabase("default", true)
              val id = Identifier.create("default", "wide_timestamps")
              val schema = Schema.newBuilder().column("ts9", DataTypes.TIMESTAMP(9))
                .column("ts6", DataTypes.TIMESTAMP(6))
                .column("ltz9", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9))
                .column("ltz6", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                .option("file.format", format).option("orc.timestamp-ltz.legacy.type", "false")
                .option("write-only", "true").build()
              catalog.createTable(id, schema, false)
              val builder = catalog.getTable(id).newBatchWriteBuilder()
              val writer = builder.newWrite()
              val commit = builder.newCommit()
              val dates = Seq(
                "1600-01-02T03:04:05.123456789",
                "2262-04-11T23:47:16.854775808",
                "3000-01-02T03:04:05.123456789")
                .map(LocalDateTime.parse(_))
              val micros = dates.map(t => t.withNano(t.getNano / 1000 * 1000))
              try {
                dates.zip(micros).foreach {
                  case (nanoseconds, microseconds) =>
                    // Use the same stored values for wall-clock times and instants at UTC.
                    val ts9 = Timestamp.fromLocalDateTime(nanoseconds)
                    val ts6 = Timestamp.fromLocalDateTime(microseconds)
                    writer.write(GenericRow.of(ts9, ts6, ts9, ts6))
                }
                commit.commit(writer.prepareCommit())
              } finally {
                writer.close()
                commit.close()
              }
              withTempView("nanos") {
                val path = dir.toPath.resolve("default.db/wide_timestamps")
                spark.read.format(
                  "paimon").load(path.toUri.toString).createOrReplaceTempView("nanos")
                val nanos = runAndCompare("SELECT ts9 FROM nanos")
                checkAnswer(nanos, micros.map(Row(_)))
                assertJavaScan(nanos)
                val filtered = runAndCompare(
                  "SELECT ts6 FROM nanos WHERE ts9 >= TIMESTAMP_NTZ '3000-01-01 00:00:00'")
                checkAnswer(filtered, Row(micros.last))
                assertJavaScan(filtered)
                val epochMicros = micros.map(
                  t => Row(t.toEpochSecond(ZoneOffset.UTC) * 1000000L + t.getNano / 1000))
                val instants = runAndCompare("SELECT unix_micros(ltz9) FROM nanos")
                checkAnswer(instants, epochMicros)
                assertJavaScan(instants)
                val wallClock = runAndCompare("SELECT ts6 FROM nanos")
                checkAnswer(wallClock, micros.map(Row(_)))
                if (format == "orc") assertJavaScan(wallClock)
                else {
                  val inputs = files(wallClock)
                  assert(inputs.nonEmpty && inputs.forall(_.hasParquet))
                }
                val microInstants = runAndCompare("SELECT unix_micros(ltz6) FROM nanos")
                checkAnswer(microInstants, epochMicros)
                val inputs = files(microInstants)
                assert(inputs.nonEmpty && inputs.forall(
                  f => if (format == "parquet") f.hasParquet else f.getPaimon.hasSplitReadSpec))
              }
            } finally {
              catalog.close()
            }
        }
      }
    }
  }

  test("paimon-cpp returns the requested nested field after merging ORC files") {
    assume(PaimonReadJniWrapper.registeredFormats().nonEmpty, "requires a paimon-cpp build")
    withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true") {
      withTable("paimon_nested_pk") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_nested_pk (id INT, payload STRUCT<x: STRING, y: INT>) USING paimon
                |TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'write-only'='true', 'file.format'='orc')""".stripMargin)
          sql("INSERT INTO paimon_nested_pk SELECT 1, named_struct('x', 'old', 'y', 10)")
          sql("INSERT INTO paimon_nested_pk SELECT 1, named_struct('x', 'new', 'y', 20)")
        }
        val df = runAndCompare("SELECT payload.y FROM paimon_nested_pk")
        assert(files(df).exists(_.getPaimon.hasSplitReadSpec))
        withSQLConf(VeloxConfig.VELOX_ORC_SCAN_ENABLED.key -> "false") {
          val javaScan = sql("SELECT payload.y FROM paimon_nested_pk")
          checkAnswer(javaScan, Seq(Row(20)))
          assert(javaScan.queryExecution.executedPlan.collect {
            case s: PaimonScanTransformer => s
          }.isEmpty)
        }
      }
    }
  }

  Seq(false, true).foreach {
    dv =>
      test(s"fixed snapshots with deletes and reinserts match Java with deletion vectors = $dv") {
        assume(PaimonReadJniWrapper.registeredFormats().nonEmpty, "requires a paimon-cpp build")
        withTable("paimon_dv_history") {
          def snapshotId(): Long =
            sql("SELECT max(snapshot_id) FROM `paimon_dv_history$snapshots`").head().getLong(0)
          val snapshots = ArrayBuffer.empty[Long]
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql(s"""CREATE TABLE paimon_dv_history (id INT, v STRING) USING paimon
                   |TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='parquet',
                   |'deletion-vectors.enabled'='$dv', 'write-only'='${!dv}')""".stripMargin)
            sql("INSERT INTO paimon_dv_history VALUES (1, 'old'), (2, 'stable')")
            sql("INSERT INTO paimon_dv_history VALUES (1, 'updated')")
            snapshots += snapshotId()
            sql("DELETE FROM paimon_dv_history WHERE id = 1")
            snapshots += snapshotId()
            sql("INSERT INTO paimon_dv_history VALUES (1, 'reinserted')")
            snapshots += snapshotId()
          }
          withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true") {
            val expected = Seq(
              Seq(Row(1, "updated"), Row(2, "stable")),
              Seq(Row(2, "stable")),
              Seq(Row(1, "reinserted"), Row(2, "stable")))
            val ranges = snapshots.zip(expected).flatMap {
              case (id, rows) =>
                val query = s"SELECT id, v FROM paimon_dv_history VERSION AS OF $id"
                val df = runAndCompare(query)
                checkAnswer(df, rows)
                val byValue = runAndCompare(
                  s"$query WHERE v IN ('old', 'updated', 'reinserted')")
                checkAnswer(byValue, rows.filter(_.getInt(0) == 1))
                files(df)
            }
            if (dv) {
              assert(ranges.exists(f => f.getPaimon.hasDeletionFile && f.getPaimon.hasParquet))
            } else {
              assert(ranges.exists(_.getPaimon.hasSplitReadSpec))
              assert(!ranges.exists(_.getPaimon.hasDeletionFile))
            }
          }
        }
      }
  }

  for {
    format <- Seq("parquet", "orc")
    bitmap64 <- Seq(false, true)
  } {
    test(s"$format positional deletes survive filters and field-ID remapping, bitmap64=$bitmap64") {
      assume(PaimonReadJniWrapper.registeredFormats().contains(format), s"requires $format SDK")
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        withTable("paimon_dv_rename") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql(s"""CREATE TABLE paimon_dv_rename (id BIGINT, v BIGINT) USING paimon
                   |TBLPROPERTIES ('primary-key'='id', 'bucket'='1', 'file.format'='$format',
                   |'deletion-vectors.enabled'='true', 'deletion-vectors.bitmap64'='$bitmap64')""".stripMargin)
            sql("INSERT INTO paimon_dv_rename SELECT id, id FROM range(9000)")
            sql("""INSERT INTO paimon_dv_rename SELECT id, -1L FROM range(9000)
                  |WHERE id % 4 = 0""".stripMargin)
          }
          val direct = runAndCompare("SELECT count(*), sum(id) FROM paimon_dv_rename WHERE v = -1")
          checkAnswer(direct, Seq(Row(2250L, 10120500L)))
          // Both deleted original rows and retained rows satisfy this predicate on the old file.
          val kept = runAndCompare("SELECT count(*) FROM paimon_dv_rename WHERE v >= 0")
          checkAnswer(kept, Seq(Row(6750L)))
          val ranges = files(kept)
          assert(ranges.exists {
            f =>
              val read = f.getPaimon
              read.hasDeletionFile && (if (format == "parquet") read.hasParquet else read.hasOrc)
          })
          assert(!ranges.exists(_.getPaimon.hasSplitReadSpec))
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql("ALTER TABLE paimon_dv_rename RENAME COLUMN v TO renamed")
          }
          val mapped = runAndCompare("SELECT count(*) FROM paimon_dv_rename WHERE renamed >= 0")
          checkAnswer(mapped, Seq(Row(6750L)))
          val keyRange = runAndCompare(
            "SELECT count(*) FROM paimon_dv_rename WHERE id < 256 AND renamed >= 0")
          checkAnswer(keyRange, Seq(Row(192L)))
          val sdkInputs = files(mapped).filter(_.getPaimon.hasSplitReadSpec).map {
            f =>
              val bytes = f.getPaimon.getSplitReadSpec.getSerializedDataSplit.toByteArray
              DataSplit.deserialize(new DataInputDeserializer(bytes))
          }
          assert(sdkInputs.exists(_.deletionFiles().orElse(
            java.util.Collections.emptyList()).asScala.exists(_ != null)))
        }
      }
    }
  }

  test("paimon-cpp reconstructs partially updated data-evolution rows") {
    assume(PaimonReadJniWrapper.registeredFormats().nonEmpty, "requires a paimon-cpp build")
    withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true") {
      withTable("paimon_evolution") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_evolution (id INT, b INT, c STRING) USING paimon
                |TBLPROPERTIES ('bucket'='-1', 'row-tracking.enabled'='true',
                |'data-evolution.enabled'='true', 'file.format'='parquet', 'write-only'='true')""".stripMargin)
          sql("INSERT INTO paimon_evolution VALUES (1, 10, 'keep'), (2, 20, 'also keep')")
          sql("""MERGE INTO paimon_evolution t USING (SELECT 1 AS id, 99 AS b) s
                |ON t.id = s.id WHEN MATCHED THEN UPDATE SET t.b = s.b""".stripMargin)
        }
        val df = runAndCompare("SELECT id, b, c FROM paimon_evolution")
        checkAnswer(df, Seq(Row(1, 99, "keep"), Row(2, 20, "also keep")))
        assert(files(df).exists(_.getPaimon.hasSplitReadSpec))
      }
    }
  }

  Seq("parquet", "orc").foreach {
    format =>
      test(s"the $format reader keeps lossless numeric widening on the raw path") {
        withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true") {
          withTable("paimon_widen") {
            withSQLConf("spark.gluten.enabled" -> "false") {
              sql(s"""CREATE TABLE paimon_widen (a TINYINT, b SMALLINT, c INT, d FLOAT) USING paimon
                     |TBLPROPERTIES ('file.format'='$format', 'write-only'='true')""".stripMargin)
              sql("INSERT INTO paimon_widen VALUES (-128, -32768, 2147483647, -0.25), (NULL, NULL, NULL, NULL)")
              sql("ALTER TABLE paimon_widen ALTER COLUMN a TYPE SMALLINT")
              sql("ALTER TABLE paimon_widen ALTER COLUMN b TYPE INT")
              sql("ALTER TABLE paimon_widen ALTER COLUMN c TYPE BIGINT")
              sql("ALTER TABLE paimon_widen ALTER COLUMN d TYPE DOUBLE")
              sql("INSERT INTO paimon_widen VALUES (128, 32768, 2147483648L, 0.5)")
            }
            val df = runAndCompare("SELECT a, b, c, d FROM paimon_widen")
            checkAnswer(
              df,
              Seq(
                Row((-128).toShort, -32768, 2147483647L, -0.25),
                Row(null, null, null, null),
                Row(128.toShort, 32768, 2147483648L, 0.5)))
            val ranges = files(df)
            assert(ranges.size >= 2 && ranges.forall(
              f => if (format == "parquet") f.hasParquet else f.hasOrc))
            val filtered = runAndCompare("SELECT c FROM paimon_widen WHERE c >= 2147483648L")
            checkAnswer(filtered, Seq(Row(2147483648L)))
          }
        }
      }
  }

  for (format <- Seq("parquet", "orc")) {
    test(s"$format reads VARCHAR widened to STRING on the default raw path") {
      withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "false") {
        withTable("paimon_widen_string") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql(s"""CREATE TABLE paimon_widen_string (id INT, v VARCHAR(8)) USING paimon
                   |TBLPROPERTIES ('file.format'='$format', 'write-only'='true')""".stripMargin)
            sql("INSERT INTO paimon_widen_string VALUES (1, 'before'), (2, NULL)")
            sql("ALTER TABLE paimon_widen_string ALTER COLUMN v TYPE STRING")
            sql("INSERT INTO paimon_widen_string VALUES (3, 'longer than eight')")
          }
          val rows = runAndCompare("SELECT id, v FROM paimon_widen_string")
          checkAnswer(rows, Seq(Row(1, "before"), Row(2, null), Row(3, "longer than eight")))
          val raw = files(rows)
          assert(raw.size >= 2 && raw.forall(
            f => if (format == "parquet") f.hasParquet else f.hasOrc))
          val filtered = runAndCompare("SELECT id FROM paimon_widen_string WHERE v = 'before'")
          checkAnswer(filtered, Row(1))
        }
      }
    }

    test(s"$format reads safe decimal precision increases on the default raw path") {
      withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "false") {
        withTable("paimon_widen_decimal") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql(s"""CREATE TABLE paimon_widen_decimal
                   |(id INT, s DECIMAL(9,2), x DECIMAL(18,2), l DECIMAL(20,2), r DECIMAL(9,2))
                   |USING paimon TBLPROPERTIES ('file.format'='$format','write-only'='true')""".stripMargin)
            sql("""INSERT INTO paimon_widen_decimal VALUES
                  |(1, -9999999.99, 9999999999999999.99, -999999999999999999.99, 12.34),
                  |(2, NULL, NULL, NULL, NULL)""".stripMargin)
            sql("ALTER TABLE paimon_widen_decimal ALTER COLUMN s TYPE DECIMAL(12,2)")
            sql("ALTER TABLE paimon_widen_decimal ALTER COLUMN x TYPE DECIMAL(19,2)")
            sql("ALTER TABLE paimon_widen_decimal ALTER COLUMN l TYPE DECIMAL(32,2)")
            sql("ALTER TABLE paimon_widen_decimal ALTER COLUMN r TYPE DECIMAL(12,3)")
            sql("""INSERT INTO paimon_widen_decimal VALUES
                  |(3, 10000000.00, 10000000000000000.00, 1000000000000000000.00, 12.345)""".stripMargin)
          }
          val widened = runAndCompare("SELECT s, l FROM paimon_widen_decimal")
          val raw = files(widened)
          assert(raw.size >= 2 && raw.forall(
            f => if (format == "parquet") f.hasParquet else f.hasOrc))
          checkAnswer(
            runAndCompare("SELECT id FROM paimon_widen_decimal WHERE s = -9999999.99"),
            Row(1))
          checkAnswer(
            runAndCompare("SELECT id FROM paimon_widen_decimal WHERE l >= 1000000000000000000.00"),
            Row(3))
          val crosses =
            runAndCompare("SELECT x FROM paimon_widen_decimal WHERE x >= 9999999999999999.99")
          if (format == "parquet") assert(files(crosses).forall(_.hasParquet))
          else assertJavaScan(crosses)
          assertJavaScan(runAndCompare("SELECT r FROM paimon_widen_decimal"))
        }
      }
    }
  }

  for (format <- Seq("parquet", "orc")) {
    test(s"$format floating-point to STRING evolution preserves Java formatting and filters") {
      assume(PaimonReadJniWrapper.registeredFormats().contains(format), s"requires $format SDK")
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        withTable("paimon_string_cast") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql(s"""CREATE TABLE paimon_string_cast (id INT, f FLOAT, d DOUBLE) USING paimon
                   |TBLPROPERTIES ('file.format'='$format','write-only'='true')""".stripMargin)
            sql("INSERT INTO paimon_string_cast VALUES (1, 1.0, 1.0), (2, 0.00001, 0.00001)")
            sql("ALTER TABLE paimon_string_cast ALTER COLUMN f TYPE STRING")
            sql("ALTER TABLE paimon_string_cast ALTER COLUMN d TYPE STRING")
            sql("INSERT INTO paimon_string_cast VALUES (3, '1.0', '1.0')")
          }
          Seq("f", "d").foreach {
            name =>
              val filtered = runAndCompare(s"SELECT id FROM paimon_string_cast WHERE $name = '1.0'")
              assertJavaScan(filtered)
              checkAnswer(filtered, Seq(Row(1), Row(3)))
          }
          assertJavaScan(runAndCompare("SELECT f, d FROM paimon_string_cast"))
          assert(files(runAndCompare("SELECT id FROM paimon_string_cast")).nonEmpty)
        }
      }
    }

    test(s"$format SDK validates nested evolution against historical schemas before execution") {
      assume(PaimonReadJniWrapper.registeredFormats().contains(format), s"requires $format SDK")
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false") {
        withTable("paimon_nested_evolution") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql(s"""CREATE TABLE paimon_nested_evolution (
                   |  id INT, v STRUCT<a:INT,b:INT>, arr ARRAY<STRUCT<a:INT>>, m MAP<STRING,STRUCT<a:INT>>)
                   |USING paimon TBLPROPERTIES ('file.format'='$format','write-only'='true')""".stripMargin)
            sql("""INSERT INTO paimon_nested_evolution SELECT 1, named_struct('a',1,'b',2),
                  |array(named_struct('a',3)),map('k',named_struct('a',4))""".stripMargin)
            Seq("v.a", "arr.element.a", "m.value.a").foreach {
              path => sql(s"ALTER TABLE paimon_nested_evolution RENAME COLUMN $path TO renamed")
            }
          }
          Seq("v", "arr", "m").foreach {
            name => assertJavaScan(runAndCompare(s"SELECT $name FROM paimon_nested_evolution"))
          }
          val unaffected = runAndCompare("SELECT v.b FROM paimon_nested_evolution")
          checkAnswer(unaffected, Row(2))
          assert(files(unaffected).forall(!_.getPaimon.hasSplitReadSpec))
        }
      }
    }

    test(s"$format raw partition values and multiple SDK splits share a task without losing data") {
      assume(PaimonReadJniWrapper.registeredFormats().contains(format), s"requires $format SDK")
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.sources.v2.bucketing.enabled" -> "false",
        "spark.gluten.sql.columnar.batchscan.maxInputPartitions" -> "1"
      ) {
        withTable("paimon_part_values") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql(s"""CREATE TABLE paimon_part_values (id INT, v INT, p STRING)
                   |USING paimon PARTITIONED BY (p) TBLPROPERTIES ('primary-key'='id,p',
                   |'bucket'='1','file.format'='$format','write-only'='true')""".stripMargin)
            sql(
              """INSERT INTO paimon_part_values VALUES
                |(1,11,''),(2,22,'b'),(3,33,'c'),(4,44,' '),(5,55,'__HIVE_DEFAULT_PARTITION__')""".stripMargin)
            sql("INSERT INTO paimon_part_values VALUES (2,23,'b'), (3,34,'c')")
          }
          val df = runAndCompare("SELECT id, v, p FROM paimon_part_values")
          checkAnswer(
            df,
            Seq(
              Row(1, 11, ""),
              Row(2, 23, "b"),
              Row(3, 34, "c"),
              Row(4, 44, " "),
              Row(5, 55, "__HIVE_DEFAULT_PARTITION__")))
          val planned = tasks(df)
          assert(planned.size == 1 && planned.head.hasPaimonScan)
          assert(planned.head.getPaimonScan.getTableSchema.nonEmpty)
          val (sdk, raw) = planned.head.getItemsList.asScala.partition(_.getPaimon.hasSplitReadSpec)
          assert(sdk.size >= 2 && raw.nonEmpty)
          assert(sdk.forall {
            item =>
              val split = item.getPaimon.getSplitReadSpec
              !split.getSerializedDataSplit.isEmpty && split.getTablePath.isEmpty &&
              split.getReadOptionsCount == 0 && !item.hasSchema && item.getPartitionColumnsCount == 0
          })
          checkAnswer(
            runAndCompare("SELECT id FROM paimon_part_values WHERE length(p) = 0"),
            Row(1))
        }
      }
    }
  }

  test("primary-key merge checks the complete SDK struct even for a pruned child") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("parquet"), "requires Parquet SDK")
    withSQLConf(
      VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
      "spark.sql.adaptive.enabled" -> "false") {
      withTable("paimon_nested_merge") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_nested_merge (id INT, v STRUCT<a:INT,b:INT>)
                |USING paimon TBLPROPERTIES ('primary-key'='id','bucket'='1',
                |'file.format'='parquet','write-only'='true')""".stripMargin)
          sql("INSERT INTO paimon_nested_merge SELECT 1, named_struct('a',1,'b',2)")
          sql("INSERT INTO paimon_nested_merge SELECT 1, named_struct('a',3,'b',4)")
          sql("ALTER TABLE paimon_nested_merge ADD COLUMN v.c INT")
        }
        val df = runAndCompare("SELECT v.b FROM paimon_nested_merge")
        assertJavaScan(df)
        checkAnswer(df, Row(4))
        assert(sdkScans(runAndCompare("SELECT id FROM paimon_nested_merge")).nonEmpty)
      }
    }
  }

  test("TIMESTAMP partition values retain the instant in a non-UTC session") {
    assume(PaimonReadJniWrapper.registeredFormats().contains("parquet"), "requires Parquet SDK")
    withDefaultTimeZone(ZoneId.of("Asia/Shanghai")) {
      withSQLConf(
        VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true",
        "spark.sql.session.timeZone" -> "Asia/Shanghai",
        "spark.sql.adaptive.enabled" -> "false") {
        withTable("paimon_time_part") {
          withSQLConf("spark.gluten.enabled" -> "false") {
            sql("""CREATE TABLE paimon_time_part (id INT, p TIMESTAMP)
                  |USING paimon PARTITIONED BY (p) TBLPROPERTIES ('primary-key'='id,p',
                  |'bucket'='1','file.format'='parquet','write-only'='true')""".stripMargin)
            sql("INSERT INTO paimon_time_part VALUES (1, TIMESTAMP '2025-05-05 11:30:00')")
          }
          val df = runAndCompare("SELECT unix_micros(p) FROM paimon_time_part")
          checkAnswer(df, Row(1746415800000000L))
          assertJavaScan(df)
        }
      }
    }
  }

  test("only historical append splits that require field ID mapping use paimon-cpp") {
    assume(PaimonReadJniWrapper.registeredFormats().nonEmpty, "requires a paimon-cpp build")
    withSQLConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED.key -> "true") {
      withTable("paimon_renamed") {
        withSQLConf("spark.gluten.enabled" -> "false") {
          sql("""CREATE TABLE paimon_renamed (id INT, old_name STRING, pt STRING)
                |USING paimon PARTITIONED BY (pt)
                |TBLPROPERTIES ('file.format'='parquet', 'write-only'='true')""".stripMargin)
          sql("INSERT INTO paimon_renamed VALUES (1, 'before', 'one')")
          sql("ALTER TABLE paimon_renamed RENAME COLUMN old_name TO new_name")
          sql("INSERT INTO paimon_renamed VALUES (2, 'after', 'two')")
        }
        val df = sql("SELECT new_name FROM paimon_renamed")
        checkAnswer(df, Seq(Row("before"), Row("after")))
        assert(files(df).map(_.hasPaimon).toSet == Set(true, false))
        val unaffected = sql("SELECT id FROM paimon_renamed")
        checkAnswer(unaffected, Seq(Row(1), Row(2)))
        assert(files(unaffected).forall(_.hasParquet))
      }
    }
  }
}
