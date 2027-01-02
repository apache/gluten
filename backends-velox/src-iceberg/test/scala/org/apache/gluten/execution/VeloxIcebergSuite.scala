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

import org.apache.gluten.config.{GlutenConfig, VeloxConfig}
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.utils.VeloxFileSystemValidationJniWrapper

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.DynamicPruningExpression
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.apache.spark.sql.execution.CommandResultExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.utils.GlutenSuiteUtils

import org.apache.hadoop.fs.Path
import org.apache.iceberg.{FileScanTask, UpdateSchema}
import org.apache.iceberg.expressions.Literal
import org.apache.iceberg.hadoop.HadoopCatalog
import org.apache.iceberg.io.{ResolvingFileIO, StorageCredential}
import org.apache.iceberg.shaded.org.apache.parquet.hadoop.ParquetFileReader
import org.apache.iceberg.shaded.org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.iceberg.shaded.org.apache.parquet.schema.{LogicalTypeAnnotation, Type => ParquetType}
import org.apache.iceberg.spark.{ScanTaskSetManager, Spark3Util, SparkCatalog, SparkTableCache}
import org.apache.iceberg.spark.source.{GlutenIcebergSourceUtil, SparkTable}
import org.apache.iceberg.types.{Type, Types}

import scala.collection.JavaConverters._

class VeloxIcebergSuite extends IcebergSuite {
  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.ansi.enabled", "false")

  test("iceberg metadata row positions are file-relative across splits and filters") {
    withTable("iceberg_metadata_split_tb") {
      withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
        spark.sql("""
                    |CREATE TABLE iceberg_metadata_split_tb (id BIGINT, data STRING)
                    |USING iceberg
                    |TBLPROPERTIES (
                    |  'write.parquet.row-group-size-bytes' = '1024',
                    |  'write.parquet.compression-codec' = 'uncompressed',
                    |  'write.distribution-mode' = 'none',
                    |  'read.split.target-size' = '1024',
                    |  'read.split.open-file-cost' = '0')
                    |""".stripMargin)
        spark.range(0, 2000, 1, 1)
          .selectExpr("id", "sha2(cast(id as string), 256) AS data")
          .writeTo("iceberg_metadata_split_tb")
          .append()
      }

      Seq(
        "" -> (0L until 2000L),
        "WHERE id >= 1000" -> (1000L until 2000L),
        "WHERE _pos >= 1000 AND _pos < 1500" -> (1000L until 1500L),
        "WHERE id % 3 = 0" -> (0L until 2000L by 3)
      ).foreach {
        case (filter, expectedIds) =>
          runQueryAndCompare(
            s"SELECT id, _file, _pos FROM iceberg_metadata_split_tb $filter") {
            df =>
              checkGlutenPlanCount[IcebergScanTransformer](df, 1)
              val scans = getExecutedPlan(df).collect { case scan: IcebergScanTransformer => scan }
              assert(scans.size == 1)
              assert(
                scans.head.inputRDD.partitions.length > 1,
                "The single data file must be read using multiple splits")
              val rows = df.collect()
              assert(rows.map(_.getString(1)).distinct.length == 1)
              assert(rows.map(_.getLong(0)).sorted.toSeq == expectedIds)
              assert(rows.forall(row => !row.isNullAt(2)))
              assert(rows.forall(row => row.getLong(0) == row.getLong(2)))
          }
      }
    }
  }

  private def withCredentialTable(catalogName: String)(
      f: (String, ResolvingFileIO) => Unit): Unit = {
    withTempDir {
      dir =>
        withSQLConf(
          s"spark.sql.catalog.$catalogName" -> classOf[SparkCatalog].getName,
          s"spark.sql.catalog.$catalogName.type" -> "hadoop",
          s"spark.sql.catalog.$catalogName.warehouse" -> dir.toURI.toString,
          s"spark.sql.catalog.$catalogName.io-impl" -> classOf[ResolvingFileIO].getName,
          s"spark.sql.catalog.$catalogName.cache-enabled" -> "false"
        ) {
          val catalog = spark.sessionState.catalogManager.catalog(catalogName)
            .asInstanceOf[SparkCatalog].icebergCatalog().asInstanceOf[HadoopCatalog]
          val tableName = s"$catalogName.default.t"
          try {
            withTable(tableName) {
              withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
                spark.sql(s"CREATE TABLE $tableName (id INT) USING iceberg")
                spark.sql(s"INSERT INTO $tableName VALUES (1), (2)")
              }
              f(
                tableName,
                Spark3Util.loadIcebergTable(spark, tableName).io()
                  .asInstanceOf[ResolvingFileIO])
            }
          } finally {
            try {
              GlutenSuiteUtils.waitUntilEmpty(spark.sparkContext)
            } finally {
              catalog.close()
            }
          }
        }
    }
  }

  test("iceberg vended FileIO credentials fall back") {
    withCredentialTable("vended_credentials") {
      (tableName, io) =>
        val originalProperties = io.properties().asScala.toMap
        val keys = Map("s3.access-key-id" -> "test-key", "s3.secret-access-key" -> "test-secret")
        // These are the FileIO inputs supplied by REST catalogs. Exercise the real scan path
        // without duplicating Iceberg's REST client/server implementation.
        val cases = Seq(
          ("S3 key pair", keys, Seq.empty[StorageCredential]),
          ("S3 session credentials", keys + ("s3.session-token" -> "test-token"), Seq.empty),
          (
            "storage-credentials",
            Map.empty[String, String],
            Seq(StorageCredential.create("s3://bucket/table", keys.asJava))),
          (
            "credential refresh",
            Map("client.refresh-credentials-endpoint" -> "credentials"),
            Seq.empty)
        )
        cases.foreach {
          case (name, properties, credentials) =>
            withClue(name) {
              io.initialize((originalProperties ++ properties).asJava)
              io.setCredentials(credentials.asJava)
              runQueryAndCompare(s"SELECT id FROM $tableName", noFallBack = false) {
                df =>
                  checkAnswer(df, Seq(Row(1), Row(2)))
                  checkGlutenPlanCount[IcebergScanTransformer](df, 0)
                  val scans = getExecutedPlan(df).collect { case scan: BatchScanExec => scan }
                  assert(scans.size == 1)
                  val reason = FallbackTags.get(scans.head.logicalLink.get).reason()
                  assert(reason.contains("catalog-vended credentials"))
                  assert(!reason.contains("test-secret") && !reason.contains("test-token"))
              }
            }
        }
    }
  }

  test("iceberg staged scans with vended FileIO credentials fall back") {
    withCredentialTable("staged_vended_credentials") {
      (tableName, io) =>
        io.initialize((io.properties().asScala.toMap ++ Map(
          "s3.access-key-id" -> "test-key",
          "s3.secret-access-key" -> "test-secret")).asJava)
        val table = Spark3Util.loadIcebergTable(spark, tableName)
        val taskSetId = "vended-credentials"
        val taskSetManager = ScanTaskSetManager.get()
        val tableCache = SparkTableCache.get()
        val tasks = table.newScan().planFiles()
        try {
          // Register the table under the task set ID and load by that ID, which resolves to a
          // staged scan on both Iceberg 1.10 (needs the "scan-task-set-id" option) and Iceberg
          // 1.11+ (removed SparkReadOptions.SCAN_TASK_SET_ID, resolves cached tables directly).
          tableCache.add(taskSetId, table)
          taskSetManager.stageTasks(table, taskSetId, tasks.asScala.toList.asJava)
          compareDfResultsAgainstVanillaSpark(
            () =>
              spark.read
                .format("iceberg")
                .option("scan-task-set-id", taskSetId)
                .load(taskSetId),
            noFallBack = false,
            customCheck = df => {
              checkAnswer(df, Seq(Row(1), Row(2)))
              checkGlutenPlanCount[IcebergScanTransformer](df, 0)
              val scans = getExecutedPlan(df).collect { case scan: BatchScanExec => scan }
              assert(scans.size == 1)
              assert(GlutenIcebergSourceUtil.isSparkStagedScan(scans.head.scan))
              val reason = FallbackTags.get(scans.head.logicalLink.get).reason()
              assert(reason.contains("catalog-vended credentials"))
              assert(!reason.contains("test-secret"))
            }
          )
        } finally {
          tableCache.remove(taskSetId)
          taskSetManager.removeTasks[FileScanTask](table, taskSetId)
          tasks.close()
        }
    }
  }

  test("iceberg catalog authentication and storage settings still offload") {
    withCredentialTable("catalog_settings") {
      (tableName, io) =>
        io.initialize((io.properties().asScala.toMap ++ Map(
          "credential" -> "catalog-secret",
          "token" -> "catalog-token",
          "s3.endpoint" -> "http://unused",
          "client.region" -> "us-east-1")).asJava)
        runQueryAndCompare(s"SELECT id FROM $tableName") {
          df =>
            checkAnswer(df, Seq(Row(1), Row(2)))
            checkGlutenPlanCount[IcebergScanTransformer](df, 1)
        }
    }
  }

  test("iceberg parquet split uses name mapping for projected columns") {
    withTable("iceberg_parquet_name_mapping") {
      withSQLConf(VeloxConfig.PARQUET_USE_COLUMN_NAMES.key -> "false") {
        spark.sql("""
                    |CREATE TABLE iceberg_parquet_name_mapping (
                    |  id BIGINT,
                    |  amount DECIMAL(12, 2),
                    |  note STRING
                    |)
                    |USING iceberg
                    |TBLPROPERTIES ('write.format.default' = 'parquet')
                    |""".stripMargin)
        spark.sql("""
                    |INSERT INTO iceberg_parquet_name_mapping
                    |VALUES (CAST(1 AS BIGINT), CAST(10.50 AS DECIMAL(12, 2)), 'a')
                    |""".stripMargin)

        runQueryAndCompare("SELECT amount FROM iceberg_parquet_name_mapping") {
          df =>
            checkAnswer(df, Seq(Row(BigDecimal("10.50"))))
            checkGlutenPlan[IcebergScanTransformer](df)
        }
      }
    }
  }

  test("iceberg v3 initial default for an added column") {
    withTable("iceberg_v3_initial_default") {
      withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
        spark.sql("""
                    |CREATE TABLE iceberg_v3_initial_default (id INT)
                    |USING iceberg
                    |TBLPROPERTIES ('format-version' = '3')
                    |""".stripMargin)
        spark.sql("INSERT INTO iceberg_v3_initial_default VALUES (1), (2)")

        val catalog = spark.sessionState.catalogManager
          .catalog("spark_catalog")
          .asInstanceOf[TableCatalog]
        val updateSchema = catalog
          .loadTable(Identifier.of(Array("default"), "iceberg_v3_initial_default"))
          .asInstanceOf[SparkTable]
          .table()
          .updateSchema()
        classOf[UpdateSchema]
          .getMethod(
            "addColumn",
            classOf[String],
            classOf[Type],
            classOf[Literal[_]])
          .invoke(updateSchema, "country", Types.StringType.get(), Literal.of("IN"))
        updateSchema.commit()
        spark.catalog.refreshTable("iceberg_v3_initial_default")
      }

      runQueryAndCompare(
        "SELECT id, country FROM iceberg_v3_initial_default ORDER BY id") {
        df =>
          checkAnswer(df, Seq(Row(1, "IN"), Row(2, "IN")))
          checkGlutenPlan[IcebergScanTransformer](df)
      }
    }
  }

  test("iceberg v3 scan with dynamic partition pruning") {
    withTable("iceberg_v3_dpp_fact", "iceberg_v3_dpp_dim") {
      spark.sql("""
                  |CREATE TABLE iceberg_v3_dpp_fact (k INT, v INT)
                  |USING iceberg
                  |PARTITIONED BY (k)
                  |TBLPROPERTIES (
                  |  'format-version' = '3',
                  |  'write.delete.mode' = 'merge-on-read')
                  |""".stripMargin)
      spark.sql("INSERT INTO iceberg_v3_dpp_fact VALUES (1, 10), (2, 20), (2, 21), (3, 30)")
      spark.sql("CREATE TABLE iceberg_v3_dpp_dim (k INT, tag STRING) USING iceberg")
      spark.sql("INSERT INTO iceberg_v3_dpp_dim VALUES (2, 'keep'), (3, 'drop')")
      val query =
        """
          |SELECT f.k, f.v FROM iceberg_v3_dpp_fact f
          |JOIN iceberg_v3_dpp_dim d ON f.k = d.k
          |WHERE d.tag = 'keep'
          |""".stripMargin

      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10MB") {
        runQueryAndCompare(query) {
          df =>
            checkAnswer(df, Seq(Row(2, 20), Row(2, 21)))
            assert(getExecutedPlan(df).exists {
              case s: IcebergScanTransformer =>
                s.runtimeFilters.exists(_ != DynamicPruningExpression(TrueLiteral))
              case _ => false
            })
        }

        // With a deletion vector, validation must not fail either, and the deleted row must not be
        // returned. The scan falls back while the backend can't read deletion vectors, so this
        // checks the result against vanilla Spark without requiring either execution mode.
        spark.sql("DELETE FROM iceberg_v3_dpp_fact WHERE v = 21")
        val df = runAndCompare(query)
        checkAnswer(df, Seq(Row(2, 20)))
        assert(getExecutedPlan(df).exists {
          case s: IcebergScanTransformer =>
            s.runtimeFilters.exists(_ != DynamicPruningExpression(TrueLiteral))
          case s: BatchScanExec =>
            s.runtimeFilters.exists(_ != DynamicPruningExpression(TrueLiteral))
          case _ => false
        })
      }
    }
  }

  test("iceberg root paths on an unsupported scheme fail native scheme validation") {
    // See https://github.com/apache/gluten/issues/12712: IcebergScanTransformer used to always
    // report Seq.empty root paths, so VeloxBackend.validateScanExec's scheme check was silently
    // skipped for every Iceberg scan, regardless of the scan's actual filesystem.
    withTable("iceberg_root_paths_scheme_tb") {
      spark.sql("""
                  |CREATE TABLE iceberg_root_paths_scheme_tb (id INT)
                  |USING iceberg
                  |""".stripMargin)
      spark.sql("INSERT INTO iceberg_root_paths_scheme_tb VALUES (1), (2)")

      runQueryAndCompare("SELECT * FROM iceberg_root_paths_scheme_tb") {
        df =>
          val scans = getExecutedPlan(df).collect { case i: IcebergScanTransformer => i }
          assert(scans.size == 1)
          val rootPaths = scans.head.getRootPathsInternal
          assert(rootPaths.nonEmpty)
          // Confirm these are real table root paths (registered as `file` scheme), which
          // VeloxBackendSettings.distinctRootPaths always excludes from scheme validation (the
          // local filesystem is always registered) -- so a real root path from this suite
          // passes validation, as expected for a supported local table.
          assert(
            VeloxFileSystemValidationJniWrapper.allSupportedByRegisteredFileSystems(
              rootPaths.toArray))

          // Since this suite only exercises the local `file` scheme, which is always
          // considered supported, separately confirm -- with a clean, synthetic URI, not
          // derived from the real paths above -- that Velox's own native filesystem check (the
          // same one VeloxBackend.validateScanExec relies on to decide whether to fall back)
          // correctly rejects a genuinely unsupported scheme.
          assert(
            !VeloxFileSystemValidationJniWrapper.allSupportedByRegisteredFileSystems(
              Array("unsupported-test-scheme://bucket/path/file.parquet")),
            "expected an unsupported scheme to fail native filesystem validation"
          )
      }
    }
  }

  test("GLUTEN-13429: timestamptz columns written with isAdjustedToUTC=true") {
    def verifyTimestampAdjustedToUtc(
        tableName: String,
        colsDdl: String,
        insertValues: String,
        selectCols: String,
        fieldPath: Seq[String]): Unit = {
      withTable(tableName) {
        spark.sql(s"CREATE TABLE $tableName ($colsDdl) USING iceberg")

        val df = spark.sql(s"INSERT INTO $tableName VALUES $insertValues")
        assert(
          df.queryExecution.executedPlan
            .asInstanceOf[CommandResultExec]
            .commandPhysicalPlan
            .isInstanceOf[VeloxIcebergAppendDataExec],
          "Iceberg write should be offloaded to Velox"
        )

        val files = spark.sql(s"SELECT file_path FROM default.$tableName.files").collect()
        assert(files.nonEmpty)
        files.foreach {
          file =>
            val reader = ParquetFileReader.open(
              HadoopInputFile.fromPath(
                new Path(file.getString(0)),
                spark.sparkContext.hadoopConfiguration))
            try {
              val schema = reader.getFooter.getFileMetaData.getSchema
              val tsField = fieldPath.foldLeft(schema.asGroupType().asInstanceOf[ParquetType]) {
                (parent, name) => parent.asGroupType().getType(name)
              }
              val logicalType = tsField.getLogicalTypeAnnotation
              assert(
                logicalType.isInstanceOf[LogicalTypeAnnotation.TimestampLogicalTypeAnnotation],
                s"Expected TimestampLogicalTypeAnnotation but got $logicalType")
              val tsAnnotation =
                logicalType.asInstanceOf[LogicalTypeAnnotation.TimestampLogicalTypeAnnotation]
              assert(
                tsAnnotation.isAdjustedToUTC,
                s"Expected isAdjustedToUTC=true, got ${tsAnnotation.isAdjustedToUTC}")
            } finally {
              reader.close()
            }
        }

        checkAnswer(
          spark.sql(s"SELECT $selectCols FROM $tableName"),
          Seq(Row(1, java.sql.Timestamp.valueOf("2026-11-19 12:00:00"))))
      }
    }

    verifyTimestampAdjustedToUtc(
      "iceberg_timestamptz_tbl",
      "id INT, ts TIMESTAMP",
      "(1, TIMESTAMP '2026-11-19 12:00:00')",
      "id, ts",
      Seq("ts"))
    verifyTimestampAdjustedToUtc(
      "iceberg_timestamptz_nested_tbl",
      "id INT, nested STRUCT<ts: TIMESTAMP>",
      "(1, named_struct('ts', TIMESTAMP '2026-11-19 12:00:00'))",
      "id, nested.ts",
      Seq("nested", "ts")
    )
  }
}
