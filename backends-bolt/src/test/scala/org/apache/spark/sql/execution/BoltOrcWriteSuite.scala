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

import org.apache.gluten.config.{BoltConfig, GlutenConfig}

import org.apache.spark.sql.{GlutenQueryTest, SparkSession}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.classic.ClassicTypes.ClassicSparkSession
import org.apache.spark.sql.execution.datasources.BucketingUtils
import org.apache.spark.util.Utils

import org.apache.hadoop.fs.Path
import org.apache.orc.{CompressionKind, OrcConf, OrcFile, OrcProto, Reader}
import org.apache.orc.impl.RecordReaderImpl

import java.io.File

class BoltOrcWriteSuite extends GlutenQueryTest with BucketWriteUtils {
  private val warehouse = Utils.createTempDir()

  override protected lazy val spark: ClassicSparkSession = SparkSession.builder()
    .master("local[1]")
    .config("spark.plugins", "org.apache.gluten.GlutenPlugin")
    .config("spark.ui.enabled", "false")
    .config("spark.memory.offHeap.enabled", "true")
    .config("spark.memory.offHeap.size", "1024MB")
    .config("spark.sql.ansi.enabled", "false")
    .config(GlutenConfig.NATIVE_WRITER_ENABLED.key, "true")
    .config(BoltConfig.ORC_WRITE_ENABLED.key, "true")
    .config("spark.sql.warehouse.dir", warehouse.toURI.toString)
    .config(
      "spark.hadoop.javax.jdo.option.ConnectionURL",
      s"jdbc:derby:memory:${warehouse.getName};create=true")
    .enableHiveSupport()
    .getOrCreate()
    .asInstanceOf[ClassicSparkSession]

  override protected def afterAll(): Unit = {
    try spark.stop()
    finally {
      Utils.deleteRecursively(warehouse)
      super.afterAll()
    }
  }

  private def checkFiles(dir: File)(check: Reader => Unit): Unit = {
    // Hive bucket files have no .orc suffix.
    val files = dir.listFiles().filter(
      f => f.isFile && !f.getName.startsWith("_") && !f.getName.startsWith("."))
    assert(files.nonEmpty)
    files.foreach {
      file =>
        val options = OrcFile.readerOptions(spark.sessionState.newHadoopConf())
        Utils.tryWithResource(OrcFile.createReader(new Path(file.toURI), options))(check)
    }
  }

  test("ORC compression follows Spark option precedence") {
    withSQLConf("spark.sql.orc.compression.codec" -> "zstd") {
      Seq(
        Map.empty[String, String] -> CompressionKind.ZSTD,
        Map("orc.compress" -> "snappy") -> CompressionKind.SNAPPY,
        Map("orc.compress" -> "snappy", "compression" -> "none") -> CompressionKind.NONE,
        Map("compression" -> "zlib") -> CompressionKind.ZLIB,
        Map("compression" -> "lz4") -> CompressionKind.LZ4
      ).foreach {
        case (options, codec) =>
          withTempPath {
            dir =>
              val df = spark.range(10).selectExpr("id", "if(id = 0, null, cast(id as string)) s")
              df.write.options(options).orc(dir.getPath)
              checkFiles(dir) {
                reader =>
                  assert(reader.getWriterVersion == OrcFile.WriterVersion.ORC_CPP_ORIGINAL)
                  assert(reader.getCompressionKind == codec)
              }
              withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
                checkAnswer(spark.read.orc(dir.getPath), df)
              }
          }
      }
    }
  }

  test("ORC writer options apply to data columns after partition columns are removed") {
    withTempPath {
      dir =>
        // A sequential ID compresses to a single stripe even at 32 KiB.
        val df =
          spark.range(65536).selectExpr("id % 2 as p", "id * id as id", "cast(id % 3 as string) s")
        df.write
          .partitionBy("p")
          .option("compression", "snappy")
          .option("orc.stripe.size", "32768")
          .option("ORC.COMPRESS.SIZE", "16384")
          .option("orc.row.index.stride", "2000")
          .option("orc.dictionary.key.threshold", "1.0")
          .option("orc.bloom.filter.columns", "id")
          .option("orc.bloom.filter.fpp", "0.01")
          .orc(dir.getPath)
        Seq("p=0", "p=1").foreach {
          partition =>
            checkFiles(new File(dir, partition)) {
              reader =>
                assert(reader.getWriterVersion == OrcFile.WriterVersion.ORC_CPP_ORIGINAL)
                assert(reader.getCompressionSize == 16384)
                assert(reader.getRowIndexStride == 2000)
                assert(reader.getStripes.size() > 1)
                Utils.tryWithResource(reader.rows().asInstanceOf[RecordReaderImpl]) {
                  rows =>
                    val footer = rows.readStripeFooter(reader.getStripes.get(0))
                    assert(
                      footer.getColumns(2).getKind == OrcProto.ColumnEncoding.Kind.DICTIONARY_V2)
                    val index =
                      rows.readRowIndex(0, Array(true, true, true), Array(false, true, false))
                    assert(index.getBloomFilterKinds()(1) == OrcProto.Stream.Kind.BLOOM_FILTER_UTF8)
                    // liborc uses seven hash functions for a false positive probability of 0.01.
                    assert(
                      index.getBloomFilterIndex()(1).getBloomFilter(0).getNumHashFunctions == 7)
                }
            }
        }
        withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
          checkAnswer(spark.read.orc(dir.getPath).selectExpr("cast(p as bigint)", "id", "s"), df)
        }
    }
  }

  test("INSERT OVERWRITE writes ORC data using Bolt") {
    withTempDir {
      dir =>
        withTable("bolt_orc_write") {
          spark.sql(
            s"""CREATE TABLE bolt_orc_write (id BIGINT) USING ORC
               |OPTIONS ('orc.row.index.stride'='3000') LOCATION '${dir.toURI}'""".stripMargin)
          spark.sql("INSERT OVERWRITE TABLE bolt_orc_write SELECT id FROM range(5)")
          checkFiles(dir) {
            reader =>
              assert(reader.getWriterVersion == OrcFile.WriterVersion.ORC_CPP_ORIGINAL)
              assert(reader.getRowIndexStride == 3000)
          }
          withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
            checkAnswer(spark.table("bolt_orc_write"), spark.range(5).toDF())
          }
        }
    }
  }

  test("converted Hive ORC writes use Hive bucket IDs and sort order") {
    withSQLConf(
      "spark.sql.hive.convertMetastoreOrc" -> "true",
      "hive.exec.dynamic.partition.mode" -> "nonstrict") {
      withTable("hive_orc_buckets") {
        sql("""CREATE TABLE hive_orc_buckets (i INT, j STRING) PARTITIONED BY (k STRING)
              |CLUSTERED BY (i, j) SORTED BY (i) INTO 4 BUCKETS STORED AS ORC""".stripMargin)
        val source = """SELECT cast(46 - id AS INT) i, cast(id % 7 AS STRING) j,
                       |cast(id % 2 AS STRING) k FROM range(96)""".stripMargin
        sql(s"INSERT INTO hive_orc_buckets $source")
        withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
          val expected = sql(source)
          checkAnswer(spark.table("hive_orc_buckets"), expected)
          for (k <- 0 to 1) {
            val dir = new File(tableDir("hive_orc_buckets"), s"k=$k")
            checkFiles(dir)(
              r => assert(r.getWriterVersion == OrcFile.WriterVersion.ORC_CPP_ORIGINAL))
            testBucketing(
              dir,
              "orc",
              4,
              Seq("i", "j"),
              Seq("i"),
              expected,
              bucketIdExpression,
              getBucketIdFromFileName)
          }
        }
      }
    }
  }

  test("Spark bucketed ORC writes retain Spark's bucket hash and file names") {
    withTable("spark_orc_buckets") {
      sql("CREATE TABLE spark_orc_buckets (id BIGINT) USING ORC CLUSTERED BY (id) INTO 4 BUCKETS")
      sql("INSERT INTO spark_orc_buckets SELECT id FROM range(32)")
      val dir = tableDir("spark_orc_buckets")
      checkFiles(dir)(r => assert(r.getWriterVersion != OrcFile.WriterVersion.ORC_CPP_ORIGINAL))
      withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
        checkAnswer(spark.table("spark_orc_buckets"), spark.range(32).toDF())
        testBucketing(
          dir,
          "orc",
          4,
          Seq("id"),
          Nil,
          spark.range(32).toDF(),
          (cols, n) => HashPartitioning(cols, n).partitionIdExpression,
          BucketingUtils.getBucketId)
      }
    }
  }

  test("ORC round-trips primitive types and decimals through Spark") {
    withTempPath {
      dir =>
        val df = spark.range(20).selectExpr(
          "cast(id as byte) b",
          "cast(id as short) s",
          "cast(id as int) i",
          "id",
          "cast(id as float) f",
          "cast(id as double) d",
          "id > 4 as t",
          "cast(id as decimal(18, 2)) dec",
          "cast(id as decimal(38, 7)) bigdec",
          "date_add(date'2020-01-01', cast(id as int)) dt",
          "cast(cast(id as string) as binary) bytes"
        )
        df.write.orc(dir.getPath)
        checkFiles(dir)(r => assert(r.getWriterVersion == OrcFile.WriterVersion.ORC_CPP_ORIGINAL))
        withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
          checkAnswer(spark.read.orc(dir.getPath), df)
        }
    }
  }

  test("empty ORC output retains the schema") {
    withTempPath {
      dir =>
        spark.range(0).write.orc(dir.getPath)
        withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
          val df = spark.read.orc(dir.getPath)
          assert(df.columns.toSeq == Seq("id"))
          assert(df.count() == 0)
        }
    }
  }

  test("explicit ORC write options override Hadoop configuration") {
    withSQLConf("orc.row.index.stride" -> "2500") {
      Seq(
        Map.empty[String, String] -> 2500,
        Map("orc.row.index.stride" -> "4000") -> 4000).foreach {
        case (options, stride) =>
          withTempPath {
            dir =>
              spark.range(10).write.options(options).orc(dir.getPath)
              checkFiles(dir) {
                reader =>
                  assert(reader.getWriterVersion == OrcFile.WriterVersion.ORC_CPP_ORIGINAL)
                  assert(reader.getRowIndexStride == stride)
              }
          }
      }
    }
  }

  test("ORC writes fall back to Spark when either native writer switch is off") {
    Seq(GlutenConfig.NATIVE_WRITER_ENABLED.key, BoltConfig.ORC_WRITE_ENABLED.key).foreach {
      key =>
        withSQLConf(key -> "false") {
          withTempPath {
            dir =>
              spark.range(5).write.orc(dir.getPath)
              checkFiles(dir) {
                reader =>
                  assert(reader.getWriterVersion != OrcFile.WriterVersion.ORC_CPP_ORIGINAL, key)
              }
          }
        }
    }
  }

  test("ORC defaults come from the Spark ORC library") {
    withTempPath {
      dir =>
        // The hashed column alone exceeds Bolt's previous 1 MiB stripe target.
        val df = spark.range(300000).selectExpr("xxhash64(id) id", "cast(id % 3 as string) s")
        df.write
          .option("compression", "snappy")
          .option("orc.bloom.filter.columns", "id")
          .orc(dir.getPath)
        checkFiles(dir) {
          reader =>
            assert(reader.getWriterVersion == OrcFile.WriterVersion.ORC_CPP_ORIGINAL)
            assert(reader.getStripes.size() == 1)
            val conf = spark.sessionState.newHadoopConf()
            assert(reader.getCompressionSize == OrcConf.BUFFER_SIZE.getInt(conf))
            assert(reader.getRowIndexStride == OrcConf.ROW_INDEX_STRIDE.getInt(conf))
            Utils.tryWithResource(reader.rows().asInstanceOf[RecordReaderImpl]) {
              rows =>
                val footer = rows.readStripeFooter(reader.getStripes.get(0))
                assert(footer.getColumns(2).getKind == OrcProto.ColumnEncoding.Kind.DICTIONARY_V2)
                val index = rows.readRowIndex(0, Array(true, true, true), Array(false, true, false))
                assert(index.getBloomFilterIndex()(1).getBloomFilter(0).getNumHashFunctions == 7)
            }
        }
    }
  }

  test("ORC round-trips arrays and maps with nulls, empty collections and nested values") {
    withTempPath {
      dir =>
        val df = spark.range(16).selectExpr(
          "id",
          "if(id = 0, null, if(id = 1, array(), array(id, null))) a",
          "map(cast(id as string), array(id, null)) m",
          "array(map('k', if(id = 0, null, id))) am"
        )
        df.write.orc(dir.getPath)
        checkFiles(dir)(r => assert(r.getWriterVersion == OrcFile.WriterVersion.ORC_CPP_ORIGINAL))
        withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
          checkAnswer(spark.read.orc(dir.getPath), df)
        }
    }
  }

  test("ORC falls back for nested structs and timestamps") {
    Seq("array(named_struct('k', id))", "map(id, array(cast(id as timestamp)))").foreach {
      expression =>
        withTempPath {
          dir =>
            val df = spark.range(5).selectExpr(s"$expression as a")
            df.write.orc(dir.getPath)
            checkFiles(dir)(
              r => assert(r.getWriterVersion != OrcFile.WriterVersion.ORC_CPP_ORIGINAL))
            withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
              checkAnswer(spark.read.orc(dir.getPath), df)
            }
        }
    }
  }

  test("an unhandled ORC option does not force Spark fallback") {
    withTempPath {
      dir =>
        spark.range(5).write.option("orc.create.index", "false").orc(dir.getPath)
        checkFiles(dir) {
          reader =>
            assert(reader.getWriterVersion == OrcFile.WriterVersion.ORC_CPP_ORIGINAL)
            assert(reader.getNumberOfRows == 5)
        }
    }
  }
}
