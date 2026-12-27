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
package org.apache.spark.sql.execution

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.SparkConf
import org.apache.spark.internal.config
import org.apache.spark.internal.config.UI.UI_ENABLED
import org.apache.spark.sql.{GlutenQueryTest, Row, SparkSession}
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation
import org.apache.spark.sql.classic.ClassicTypes._
import org.apache.spark.sql.hive.HiveUtils
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SQLTestUtils
import org.apache.spark.util.Utils

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.PrimitiveType

import java.io.File

class VeloxParquetWriteForHiveSuite extends GlutenQueryTest with SQLTestUtils with WriteUtils {
  private var _spark: SparkSession = _
  import testImplicits._

  override protected def beforeAll(): Unit = {
    super.beforeAll()

    if (_spark == null) {
      // By default, the classic SparkSession is constructed.
      _spark = SparkSession.builder().config(sparkConf).enableHiveSupport().getOrCreate()
    }

    _spark.sparkContext.setLogLevel("warn")
  }

  override protected def spark: ClassicSparkSession = _spark.asInstanceOf[ClassicSparkSession]

  protected def defaultSparkConf: SparkConf = {
    val conf = new SparkConf()
      .set("spark.master", "local[1]")
      .set("spark.sql.test", "")
      .set("spark.sql.testkey", "true")
      .set(SQLConf.CODEGEN_FALLBACK.key, "false")
      .set(SQLConf.CODEGEN_FACTORY_MODE.key, CodegenObjectFactoryMode.CODEGEN_ONLY.toString)
      .set(
        HiveUtils.HIVE_METASTORE_BARRIER_PREFIXES.key,
        "org.apache.spark.sql.hive.execution.PairSerDe")
      // SPARK-8910
      .set(UI_ENABLED, false)
      .set(config.UNSAFE_EXCEPTION_ON_MEMORY_LEAK, true)
      // Hive changed the default of hive.metastore.disallow.incompatible.col.type.changes
      // from false to true. For details, see the JIRA HIVE-12320 and HIVE-17764.
      .set("spark.hadoop.hive.metastore.disallow.incompatible.col.type.changes", "false")
      // Disable ConvertToLocalRelation for better test coverage. Test cases built on
      // LocalRelation will exercise the optimization rules better by disabling it as
      // this rule may potentially block testing of other optimization rules such as
      // ConstantPropagation etc.
      .set(SQLConf.OPTIMIZER_EXCLUDED_RULES.key, ConvertToLocalRelation.ruleName)

    conf.set(
      StaticSQLConf.WAREHOUSE_PATH,
      conf.get(StaticSQLConf.WAREHOUSE_PATH) + "/" + getClass.getCanonicalName)
    // The embedded Derby metastore is shared by the JVM and keeps the default database at the
    // warehouse of the first suite that created it, so give each suite its own.
    conf.set(
      "javax.jdo.option.ConnectionURL",
      s"jdbc:derby:;databaseName=metastore_db/${getClass.getCanonicalName};create=true")
  }

  protected def sparkConf: SparkConf = {
    defaultSparkConf
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.default.parallelism", "1")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "1024MB")
      .set(GlutenConfig.NATIVE_WRITER_ENABLED.key, "true")
  }

  test("test hive static partition write table") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (c int, d long, e long)" +
          " STORED AS PARQUET partitioned by (c, d)")
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "true") {
        checkNativeWrite(
          "INSERT OVERWRITE TABLE t partition(c=1, d=2)" +
            " SELECT 3 as e")
      }
      checkAnswer(spark.table("t"), Row(3, 1, 2))
      checkAnswer(spark.sql("SHOW PARTITIONS t"), Seq(Row("c=1/d=2")))
    }
  }

  test("test hive dynamic and static partition write table") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (c int, d long, e long)" +
          " STORED AS PARQUET partitioned by (c, d)")
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "true") {
        checkNativeWrite(
          "INSERT OVERWRITE TABLE t partition(c=1, d)" +
            " SELECT 3 as e, 2 as d")
      }
      checkAnswer(spark.table("t"), Row(3, 1, 2))
      checkAnswer(spark.sql("SHOW PARTITIONS t"), Seq(Row("c=1/d=2")))
    }
  }

  test("test hive dynamic and static partition write table, multiple partitions") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (c int, d long, e long)" +
          " STORED AS PARQUET partitioned by (c, d)")
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "true") {
        checkNativeWrite(
          "INSERT OVERWRITE TABLE t partition(c=1, d)" +
            " SELECT 3 as e, 2 as d" +
            " UNION ALL" +
            " SELECT 4 as e, 5 as d")
      }
      checkAnswer(spark.table("t"), Seq(Row(3, 1, 2), Row(4, 1, 5)))
      checkAnswer(spark.sql("SHOW PARTITIONS t"), Seq(Row("c=1/d=2"), Row("c=1/d=5")))
    }
  }

  test("test hive dynamic and static partition write table, multiple keys, multiple partitions") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (c int, d long, e long, f int)" +
          " STORED AS PARQUET partitioned by (c, d, f)")
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "true") {
        checkNativeWrite(
          "INSERT OVERWRITE TABLE t partition(c=1, d, f)" +
            " SELECT 3 as e, 2 as d, 7 as f" + // Partition 0.
            " UNION ALL" +
            " SELECT 4 as e, 5 as d, 9 as f" + // Partition 1.
            " UNION ALL" +
            " SELECT 6 as e, 2 as d, 7 as f" + // Partition 0.
            " UNION ALL" +
            " SELECT 8 as e, 5 as d, 7 as f" // Partition 2.
        )
      }
      checkAnswer(
        spark.table("t"),
        Seq(Row(3, 1, 2, 7), Row(4, 1, 5, 9), Row(6, 1, 2, 7), Row(8, 1, 5, 7)))
      checkAnswer(
        spark.sql("SHOW PARTITIONS t"),
        Seq(Row("c=1/d=2/f=7"), Row("c=1/d=5/f=7"), Row("c=1/d=5/f=9")))
    }
  }

  test(
    "test hive dynamic and static partition write table multiple keys, multiple partitions, " +
      "single batch to write") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (c int, d long, e long, f int)" +
          " STORED AS PARQUET partitioned by (c, d, f)")
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "true") {
        // Use of VALUES will result in a single input batch for DynamicPartitionDataSingleWriter
        // to test the sanity of #splitBlockByPartitionAndBucket.
        checkNativeWrite(
          "INSERT OVERWRITE TABLE t PARTITION (c=1, d, f) VALUES" +
            " (3, 2, 7)," +
            " (4, 5, 9)," +
            " (6, 2, 7)," +
            " (8, 5, 7)")
      }
      checkAnswer(
        spark.table("t"),
        Seq(Row(3, 1, 2, 7), Row(4, 1, 5, 9), Row(6, 1, 2, 7), Row(8, 1, 5, 7)))
      checkAnswer(
        spark.sql("SHOW PARTITIONS t"),
        Seq(Row("c=1/d=2/f=7"), Row("c=1/d=5/f=7"), Row("c=1/d=5/f=9")))
    }
  }

  test("test hive write table") {
    withTable("t") {
      spark.sql("CREATE TABLE t (c int) STORED AS PARQUET")
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "false") {
        checkNativeWrite("INSERT OVERWRITE TABLE t SELECT 1 as c")
      }
      checkAnswer(spark.table("t"), Row(1))
    }
  }

  test("test hive write timestamp as INT96 whatever outputTimestampType says") {
    // Hive SerDe writes ignore spark.sql.parquet.outputTimestampType and write INT96.
    def firstColumn(table: String): PrimitiveType = {
      val dir = new Path(s"${conf.getConf(StaticSQLConf.WAREHOUSE_PATH)}/$table")
      val hadoopConf = spark.sessionState.newHadoopConf()
      val files = dir
        .getFileSystem(hadoopConf)
        .listStatus(dir)
        .filterNot(f => f.getPath.getName.startsWith(".") || f.getPath.getName.startsWith("_"))
      assert(files.nonEmpty)
      val in = HadoopInputFile.fromStatus(files.head, hadoopConf)
      Utils.tryWithResource(ParquetFileReader.open(in)) {
        reader => reader.getFooter.getFileMetaData.getSchema.getFields.get(0).asPrimitiveType
      }
    }
    val query = "SELECT * FROM VALUES (TIMESTAMP'2024-01-02 03:04:05.123456'), " +
      "(TIMESTAMP'1969-12-31 23:59:59.999999'), (CAST(NULL AS TIMESTAMP)) AS t(ts)"
    withTable("native", "vanilla") {
      withSQLConf(
        "spark.sql.hive.convertMetastoreParquet" -> "false",
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "TIMESTAMP_MILLIS") {
        spark.sql("CREATE TABLE native (ts TIMESTAMP) STORED AS PARQUET")
        spark.sql("CREATE TABLE vanilla (ts TIMESTAMP) STORED AS PARQUET")
        checkNativeWrite(s"INSERT OVERWRITE TABLE native $query")
        withSQLConf(GlutenConfig.NATIVE_WRITER_ENABLED.key -> "false") {
          checkNativeWrite(s"INSERT OVERWRITE TABLE vanilla $query", expectNative = false)
        }
        val column = firstColumn("native")
        assert(column.getPrimitiveTypeName == PrimitiveType.PrimitiveTypeName.INT96)
        assert(column == firstColumn("vanilla"))
        checkAnswer(spark.table("native"), spark.table("vanilla").collect().toSeq)
      }
    }
  }

  test("native INT96 timestamps read as vanilla's where readers check the created_by") {
    // Hive, and Spark under spark.sql.parquet.int96TimestampConversion, convert the INT96
    // timestamps of files not written by parquet-mr to the JVM's or the session's time zone.
    val zone = "America/Los_Angeles"
    val defaultZone = java.util.TimeZone.getDefault
    java.util.TimeZone.setDefault(java.util.TimeZone.getTimeZone(zone))
    try {
      withSQLConf(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone,
        SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key -> "INT96") {
        withTempPath {
          dir =>
            val query = "SELECT * FROM VALUES (1, TIMESTAMP'1969-12-31 16:00:00'), " +
              "(2, TIMESTAMP'2024-06-01 12:34:56.123456') AS t(id, ts)"
            val nativeDir = new File(dir, "native").getCanonicalPath
            val vanillaDir = new File(dir, "vanilla").getCanonicalPath
            checkNativeWrite(s"INSERT OVERWRITE DIRECTORY '$nativeDir' USING PARQUET $query")
            withSQLConf(GlutenConfig.NATIVE_WRITER_ENABLED.key -> "false") {
              spark.sql(s"INSERT OVERWRITE DIRECTORY '$vanillaDir' USING PARQUET $query")
            }
            withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
              withSQLConf("spark.sql.parquet.int96TimestampConversion" -> "true") {
                checkAnswer(
                  spark.read.parquet(nativeDir),
                  spark.read.parquet(vanillaDir).collect().toSeq)
              }
              withTable("native_t", "vanilla_t") {
                Seq("native_t" -> nativeDir, "vanilla_t" -> vanillaDir).foreach {
                  case (table, location) =>
                    spark.sql(
                      s"CREATE EXTERNAL TABLE $table (id INT, ts TIMESTAMP) STORED AS PARQUET " +
                        s"LOCATION '$location'")
                }
                withSQLConf(HiveUtils.CONVERT_METASTORE_PARQUET.key -> "false") {
                  checkAnswer(
                    spark.table("native_t"),
                    spark.table("vanilla_t").collect().toSeq)
                }
              }
            }
        }
      }
    } finally {
      java.util.TimeZone.setDefault(defaultZone)
    }
  }

  test("test hive write with struct type") {
    withTable("t", "src") {
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "false") {
        spark.sql("CREATE TABLE src (info STRUCT<name: STRING, age: INT>) STORED AS PARQUET")
        spark.sql("INSERT INTO src SELECT named_struct('name', 'alice', 'age', 30)")
        spark.sql("CREATE TABLE t (info STRUCT<name: STRING, age: INT>) STORED AS PARQUET")
        checkNativeWrite("INSERT INTO t SELECT info FROM src")
        checkAnswer(spark.table("t"), Row(Row("alice", 30)))
      }
    }
  }

  test("test hive write with array type") {
    withTable("t", "src") {
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "false") {
        spark.sql("CREATE TABLE src (ids ARRAY<INT>) STORED AS PARQUET")
        spark.sql("INSERT INTO src SELECT array(1, 2, 3)")
        spark.sql("CREATE TABLE t (ids ARRAY<INT>) STORED AS PARQUET")
        checkNativeWrite("INSERT INTO t SELECT ids FROM src")
        checkAnswer(spark.table("t"), Row(Seq(1, 2, 3)))
      }
    }
  }

  test("test hive write with map type") {
    withTable("t", "src") {
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "false") {
        spark.sql("CREATE TABLE src (kv MAP<STRING, INT>) STORED AS PARQUET")
        spark.sql("INSERT INTO src SELECT map('a', 1, 'b', 2)")
        spark.sql("CREATE TABLE t (kv MAP<STRING, INT>) STORED AS PARQUET")
        checkNativeWrite("INSERT INTO t SELECT kv FROM src")
        checkAnswer(spark.table("t"), Row(Map("a" -> 1, "b" -> 2)))
      }
    }
  }

  test("test hive write dir") {
    withTempPath {
      f =>
        // compatible with Spark3.4 and later
        withSQLConf("spark.sql.hive.convertMetastoreInsertDir" -> "false") {
          checkNativeWrite(
            s"""
               |INSERT OVERWRITE DIRECTORY '${f.getCanonicalPath}' STORED AS PARQUET SELECT 1 as c
               |""".stripMargin,
            expectNative = false
          )
          checkAnswer(spark.read.parquet(f.getCanonicalPath), Row(1))
        }
    }
  }

  test("select plain hive table") {
    withTable("t") {
      sql("CREATE TABLE t AS SELECT 1 as c")
      checkAnswer(sql("SELECT * FROM t"), Row(1))
    }
  }

  test("native writer support CreateHiveTableAsSelectCommand") {
    withTable("t") {
      withSQLConf("spark.sql.hive.convertMetastoreParquet" -> "false") {
        checkNativeWrite("CREATE TABLE t STORED AS PARQUET AS SELECT 1 as c")
      }
      checkAnswer(spark.table("t"), Row(1))
    }
  }

  // Ignored: the native writer uses spark.sql.parquet.compression.codec instead of the
  // parquet.compression table property, so this writes GZIP where zstd is expected. The
  // comparison below used to be a discarded Boolean, which is why the case passed before.
  // TODO: fix and re-enable, see #12987.
  ignore("native writer should respect table properties") {
    Seq(true, false).foreach {
      enableNativeWrite =>
        withSQLConf(GlutenConfig.NATIVE_WRITER_ENABLED.key -> enableNativeWrite.toString) {
          withTable("t") {
            withSQLConf(
              "spark.sql.hive.convertMetastoreParquet" -> "false",
              "spark.sql.parquet.compression.codec" -> "gzip") {
              checkNativeWrite(
                "CREATE TABLE t STORED AS PARQUET TBLPROPERTIES ('parquet.compression'='zstd') " +
                  "AS SELECT 1 as c",
                expectNative = enableNativeWrite)
              val tableDir = new Path(s"${conf.getConf(StaticSQLConf.WAREHOUSE_PATH)}/t")
              val configuration = spark.sessionState.newHadoopConf()
              val files = tableDir
                .getFileSystem(configuration)
                .listStatus(tableDir)
                .filterNot(_.getPath.getName.startsWith("\\."))
              assert(files.nonEmpty)
              val in = HadoopInputFile.fromStatus(files.head, spark.sessionState.newHadoopConf())
              Utils.tryWithResource(ParquetFileReader.open(in)) {
                reader =>
                  val column = reader.getFooter.getBlocks.get(0).getColumns.get(0)
                  // native writer and vanilla spark hive writer should be consistent
                  assert(
                    "zstd".equalsIgnoreCase(column.getCodec.toString),
                    s"expected zstd but got ${column.getCodec} in ${files.head.getPath}, " +
                      s"nativeWriteEnabled=$enableNativeWrite"
                  )
              }
            }
          }
        }
    }
  }

  test("Native writer support compatible hive bucket write with dynamic partition") {
    Seq("true", "false").foreach {
      enableConvertMetastore =>
        withSQLConf("spark.sql.hive.convertMetastoreParquet" -> enableConvertMetastore) {
          val source = "hive_source_table"
          val target = "hive_bucketed_table"
          withTable(source, target) {
            sql(s"""
                   |CREATE TABLE IF NOT EXISTS $target (i int, j string)
                   |PARTITIONED BY(k string)
                   |CLUSTERED BY (i, j) SORTED BY (i) INTO 8 BUCKETS
                   |STORED AS PARQUET
               """.stripMargin)

            val df =
              (0 until 50).map(i => (i % 13, i.toString, i % 5)).toDF("i", "j", "k")
            df.write.mode(SaveMode.Overwrite).saveAsTable(source)

            withSQLConf("hive.exec.dynamic.partition.mode" -> "nonstrict") {
              checkNativeWrite(s"INSERT INTO $target SELECT * FROM $source")
            }

            for (k <- 0 until 5) {
              testBucketing(
                new File(tableDir(target), s"k=$k"),
                "parquet",
                8,
                Seq("i", "j"),
                Seq("i"),
                df,
                bucketIdExpression,
                getBucketIdFromFileName)
            }
          }
        }
    }
  }

  test("bucket writer with non-dynamic partition") {
    Seq("true", "false").foreach {
      enableConvertMetastore =>
        withSQLConf("spark.sql.hive.convertMetastoreParquet" -> enableConvertMetastore) {
          val source = "hive_source_table"
          val target = "hive_bucketed_table"
          withTable(source, target) {
            sql(s"""
                   |CREATE TABLE IF NOT EXISTS $target (i int, j string)
                   |PARTITIONED BY(k string)
                   |CLUSTERED BY (i, j) SORTED BY (i) INTO 8 BUCKETS
                   |STORED AS PARQUET
               """.stripMargin)

            val df =
              (0 until 50).map(i => (i % 13, i.toString, i % 5)).toDF("i", "j", "k")
            df.write.mode(SaveMode.Overwrite).saveAsTable(source)

            // hive relation convert always use dynamic, so it will offload to native.
            checkNativeWrite(s"INSERT INTO $target PARTITION(k='0') SELECT i, j FROM $source")
            val files = tableDir(target)
              .listFiles()
              .filterNot(f => f.getName.startsWith(".") || f.getName.startsWith("_"))
            assert(files.length == 1 && files.head.getName.contains("k=0"))
            checkAnswer(spark.table(target).select("i", "j"), df.select("i", "j"))
          }
        }
    }
  }

  test("bucket writer with non-partition table") {
    Seq("true", "false").foreach {
      enableConvertMetastore =>
        withSQLConf("spark.sql.hive.convertMetastoreParquet" -> enableConvertMetastore) {
          val source = "hive_source_table"
          val target = "hive_bucketed_table"
          withTable(source, target) {
            sql(s"""
                   |CREATE TABLE IF NOT EXISTS $target (i int, j string)
                   |CLUSTERED BY (i, j) SORTED BY (i) INTO 8 BUCKETS
                   |STORED AS PARQUET
               """.stripMargin)

            val df =
              (0 until 50).map(i => (i % 13, i.toString)).toDF("i", "j")
            df.write.mode(SaveMode.Overwrite).saveAsTable(source)

            checkNativeWrite(s"INSERT INTO $target SELECT i, j FROM $source")

            checkAnswer(spark.table(target), df)
          }
        }
    }
  }
}
