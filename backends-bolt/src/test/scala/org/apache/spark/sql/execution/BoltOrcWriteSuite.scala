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
import org.apache.gluten.execution.BoltWholeStageTransformerSuite

import org.apache.spark.SparkConf
import org.apache.spark.util.Utils

import org.apache.hadoop.fs.Path
import org.apache.orc.{CompressionKind, OrcFile, OrcProto, Reader}
import org.apache.orc.impl.RecordReaderImpl

import java.io.File

class BoltOrcWriteSuite extends BoltWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-orc"
  override protected val fileFormat: String = "orc"

  override protected def sparkConf: SparkConf =
    super.sparkConf
      .set("spark.sql.ansi.enabled", "false")
      .set(GlutenConfig.NATIVE_WRITER_ENABLED.key, "true")

  private def checkFiles(dir: File)(check: Reader => Unit): Unit = {
    val files = dir.listFiles().filter(_.getName.endsWith(".orc"))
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

  test("unsupported ORC options fall back to Spark") {
    withTempPath {
      dir =>
        spark.range(5).write.option("orc.create.index", "false").orc(dir.getPath)
        checkFiles(dir) {
          reader =>
            assert(reader.getWriterVersion != OrcFile.WriterVersion.ORC_CPP_ORIGINAL)
            assert(reader.getRowIndexStride == 0)
        }
    }
  }
}
