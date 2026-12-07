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
import org.apache.gluten.execution.FileSourceScanExecTransformer

import org.apache.spark.SparkConf
import org.apache.spark.internal.config.UI.UI_ENABLED
import org.apache.spark.sql.{DataFrame, GlutenQueryTest, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.classic.ClassicTypes._
import org.apache.spark.sql.hive.HiveTableScanExecTransformer
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SQLTestUtils

import org.apache.hadoop.fs.Path

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.util.zip.GZIPOutputStream

class VeloxHiveTextScanSuite extends GlutenQueryTest with SQLTestUtils {
  private var _spark: SparkSession = _

  override protected def beforeAll(): Unit = {
    super.beforeAll()

    if (_spark == null) {
      _spark = SparkSession.builder().config(sparkConf).enableHiveSupport().getOrCreate()
    }

    _spark.sparkContext.setLogLevel("warn")
  }

  override protected def spark: ClassicSparkSession = _spark.asInstanceOf[ClassicSparkSession]

  protected def sparkConf: SparkConf = {
    val conf = new SparkConf()
      .set("spark.master", "local[1]")
      .set("spark.sql.test", "")
      .set(UI_ENABLED, false)
      .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
      .set(SQLConf.ANSI_ENABLED.key, "false")
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.default.parallelism", "1")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "1024MB")
    conf.set(
      StaticSQLConf.WAREHOUSE_PATH,
      conf.get(StaticSQLConf.WAREHOUSE_PATH) + "/" + getClass.getCanonicalName)
  }

  private val fieldDelim = "\u0001"
  private val collectionDelim = "\u0002"
  private val nestedCollectionDelim = "\u0003"

  private def isOffloaded(df: DataFrame): Boolean =
    df.queryExecution.executedPlan.collect { case s: HiveTableScanExecTransformer => s }.nonEmpty

  // Checks that the query reads the table natively, or not, with the result of vanilla Spark.
  private def checkScan(query: String, offloaded: Boolean): Unit = {
    var expected: Seq[Row] = Seq.empty
    withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
      expected = spark.sql(query).collect().toSeq
    }
    val df = spark.sql(query)
    assert(isOffloaded(df) == offloaded, df.queryExecution.executedPlan)
    checkAnswer(df, expected)
  }

  private def writeFile(table: String, name: String, bytes: Array[Byte]): Unit = {
    val location =
      new Path(spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location)
    val fs = location.getFileSystem(spark.sessionState.newHadoopConf())
    val out = fs.create(new Path(location, name), true)
    try out.write(bytes)
    finally out.close()
  }

  private def writeRows(table: String, name: String, rows: Seq[Seq[String]]): Unit =
    writeFile(
      table,
      name,
      rows.map(_.mkString(fieldDelim)).mkString("\n").getBytes(StandardCharsets.UTF_8))

  private def gzip(content: String): Array[Byte] = {
    val bytes = new ByteArrayOutputStream()
    val out = new GZIPOutputStream(bytes)
    try out.write(content.getBytes(StandardCharsets.UTF_8))
    finally out.close()
    bytes.toByteArray
  }

  test("read primitive columns of a Hive text table natively") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (ti TINYINT, si SMALLINT, i INT, bi BIGINT, f FLOAT, d DOUBLE, " +
          "dec DECIMAL(10, 2), s STRING, b BOOLEAN) STORED AS TEXTFILE")
      writeRows(
        "t",
        "data",
        Seq(
          Seq("1", "2", "3", "4", "1.5", "2.5", "12.34", "hello", "true"),
          Seq.fill(9)("\\N"),
          Seq.fill(9)(""),
          // Malformed values, which Hive reads as NULL.
          Seq("abc", "abc", "abc", "abc", "abc", "abc", "abc", "abc", "yes"),
          // Out of the range of the type.
          Seq(
            "300",
            "70000",
            "99999999999",
            "99999999999999999999",
            "1e40",
            "1e400",
            "123456789012.345",
            "s",
            "TRUE"),
          Seq(" 12 ", "+5", "-0", "1e3", "1.5", " 2.5 ", "1.239", " s ", " true"),
          Seq(
            "-128",
            "-32768",
            "-2147483648",
            "-9223372036854775808",
            "NaN",
            "Infinity",
            "-0.005",
            "",
            "1"),
          Seq(
            "127",
            "32767",
            "2147483647",
            "9223372036854775807",
            "-Infinity",
            "-NaN",
            "99999999.99",
            "a\\b",
            "false"),
          // Missing and extra fields.
          Seq("1", "2"),
          Seq("1", "2", "3", "4", "5", "6", "7", "8", "true", "extra"),
          Seq("")
        )
      )
      checkScan("SELECT * FROM t", offloaded = true)
      checkScan("SELECT s, i FROM t WHERE i > 1", offloaded = true)
      checkScan("SELECT count(*) FROM t", offloaded = true)
    }
  }

  test("read a Hive text table with custom delimiters, null format and escaping natively") {
    withTable("t1", "t2", "t3") {
      spark.sql(
        "CREATE TABLE t1 (a INT, s STRING, t STRING) ROW FORMAT DELIMITED " +
          "FIELDS TERMINATED BY ',' NULL DEFINED AS 'NULL' STORED AS TEXTFILE")
      writeFile("t1", "data", "1,x,NULL\nNULL,\\N,\n2,,y\r\n3,z".getBytes(StandardCharsets.UTF_8))
      checkScan("SELECT * FROM t1", offloaded = true)

      spark.sql(
        "CREATE TABLE t2 (a INT, s STRING, t STRING) ROW FORMAT DELIMITED " +
          "FIELDS TERMINATED BY ',' ESCAPED BY '\\\\' STORED AS TEXTFILE")
      writeFile("t2", "data", "1,a\\,b,c\n2,a\\\\b,d\\ne\n".getBytes(StandardCharsets.UTF_8))
      spark.sql("INSERT INTO t2 VALUES (3, 'x,y', 'p\\\\q')")
      checkScan("SELECT * FROM t2", offloaded = true)

      // Without ESCAPED BY, a backslash is an ordinary character.
      spark.sql(
        "CREATE TABLE t3 (a INT, s STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' " +
          "NULL DEFINED AS '' STORED AS TEXTFILE")
      writeFile("t3", "data", "1\ta\\,b\n2\t\n\tc\\\\d\n".getBytes(StandardCharsets.UTF_8))
      checkScan("SELECT * FROM t3", offloaded = true)
    }
  }

  test("read array columns of a Hive text table natively") {
    withTable("t1", "t2") {
      spark.sql(
        "CREATE TABLE t1 (id INT, a ARRAY<INT>, s ARRAY<STRING>, aa ARRAY<ARRAY<BIGINT>>) " +
          "STORED AS TEXTFILE")
      val c = collectionDelim
      val n = nestedCollectionDelim
      writeRows(
        "t1",
        "data",
        Seq(
          Seq("1", s"1${c}2${c}3", s"a${c}b", s"1${n}2${c}3"),
          Seq("2", "\\N", "\\N", "\\N"),
          Seq("3", "", "", ""),
          Seq("4", s"1${c}x$c\\N$c", s"$c\\N$c", s"$n$c\\N"),
          Seq("5")
        )
      )
      checkScan("SELECT * FROM t1", offloaded = true)
      checkScan("SELECT id, size(a), aa FROM t1", offloaded = true)

      spark.sql(
        "CREATE TABLE t2 (id INT, a ARRAY<INT>, s ARRAY<STRING>) ROW FORMAT DELIMITED " +
          "FIELDS TERMINATED BY ',' ESCAPED BY '\\\\' COLLECTION ITEMS TERMINATED BY '|' " +
          "NULL DEFINED AS 'NULL' STORED AS TEXTFILE")
      writeFile("t2", "data", "1,1|2|NULL,x|NULL|\n2,NULL,\n".getBytes(StandardCharsets.UTF_8))
      spark.sql("INSERT INTO t2 VALUES (3, array(5, NULL), array('p|q', 'r,s', NULL))")
      checkScan("SELECT * FROM t2", offloaded = true)
    }
  }

  test("read partitioned, gzip-compressed and split Hive text tables natively") {
    withTable("t1", "t2", "t3") {
      spark.sql("CREATE TABLE t1 (a INT, s STRING) PARTITIONED BY (p STRING) STORED AS TEXTFILE")
      spark.sql("INSERT INTO t1 PARTITION (p = 'x') VALUES (1, 'a'), (2, 'b')")
      spark.sql("INSERT INTO t1 PARTITION (p = 'y') VALUES (3, 'c')")
      checkScan("SELECT * FROM t1", offloaded = true)
      checkScan("SELECT * FROM t1 WHERE p = 'y'", offloaded = true)

      spark.sql("CREATE TABLE t2 (a INT, s STRING) STORED AS TEXTFILE")
      writeFile("t2", "data.gz", gzip(s"1${fieldDelim}x\n2${fieldDelim}y\n"))
      writeRows("t2", "data", Seq(Seq("3", "z")))
      withSQLConf(
        "hive.exec.compress.output" -> "true",
        "mapreduce.output.fileoutputformat.compress.codec" ->
          "org.apache.hadoop.io.compress.GzipCodec") {
        spark.sql("INSERT INTO t2 VALUES (4, 'w')")
      }
      checkScan("SELECT * FROM t2", offloaded = true)

      spark.sql("CREATE TABLE t3 (a INT, s STRING) STORED AS TEXTFILE")
      writeRows("t3", "data", (1 to 5000).map(i => Seq(i.toString, "v" * (i % 37))))
      // Splits the file into byte ranges that end within rows.
      withSQLConf(
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "4096",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0") {
        assert(spark.table("t3").rdd.getNumPartitions > 1)
        checkScan("SELECT count(*), sum(a), count(DISTINCT s) FROM t3", offloaded = true)
        checkScan("SELECT * FROM t3 WHERE a % 97 = 0", offloaded = true)
      }
    }
  }

  test("read header lines of a Hive text table as rows, as Spark does") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (a INT, s STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' " +
          "STORED AS TEXTFILE TBLPROPERTIES ('skip.header.line.count' = '1')")
      writeFile("t", "data1", "a,s\n1,x\n2,y\n".getBytes(StandardCharsets.UTF_8))
      writeFile("t", "data2", "a,s\n3,z\n".getBytes(StandardCharsets.UTF_8))
      checkScan("SELECT * FROM t", offloaded = true)
    }
  }

  test("fall back the scan of a Hive text table with a column type that Velox reads differently") {
    val n = nestedCollectionDelim
    Seq(
      "DATE" -> "2024-13-45",
      "TIMESTAMP" -> "2024-01-05",
      "BINARY" -> "hello",
      "CHAR(3)" -> "abcdef",
      "VARCHAR(3)" -> "abcdef",
      "MAP<STRING, INT>" -> s"a${n}1${collectionDelim}a${n}2",
      "STRUCT<x: INT, y: STRING>" -> "\\N",
      "ARRAY<DATE>" -> "2024-13-45"
    ).foreach {
      case (columnType, value) =>
        withTable("t") {
          spark.sql(s"CREATE TABLE t (a INT, c $columnType) STORED AS TEXTFILE")
          writeRows("t", "data", Seq(Seq("1", value)))
          checkScan("SELECT * FROM t", offloaded = false)
          // Velox parses every column of a row, also the ones that the query doesn't read.
          checkScan("SELECT a FROM t", offloaded = false)
        }
    }
  }

  test("fall back the scan of a Hive text table with files compressed with an unsupported codec") {
    Seq(
      "org.apache.hadoop.io.compress.DefaultCodec",
      "org.apache.hadoop.io.compress.BZip2Codec"
    ).foreach {
      codec =>
        withTable("t") {
          spark.sql("CREATE TABLE t (a INT, s STRING) STORED AS TEXTFILE")
          withSQLConf(
            "hive.exec.compress.output" -> "true",
            "mapreduce.output.fileoutputformat.compress.codec" -> codec) {
            spark.sql("INSERT INTO t VALUES (1, 'a'), (2, 'b')")
          }
          checkScan("SELECT * FROM t", offloaded = false)
        }
    }
  }

  test("fall back the scan of a text table that Velox doesn't read as Hive does") {
    withTable("t1", "t2", "csv_table") {
      spark.sql(
        "CREATE TABLE t1 (a INT, s STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' " +
          "STORED AS TEXTFILE TBLPROPERTIES ('serialization.last.column.takes.rest' = 'true')")
      writeFile("t1", "data", "1,a,b\n".getBytes(StandardCharsets.UTF_8))
      checkScan("SELECT * FROM t1", offloaded = false)

      spark.sql(
        "CREATE TABLE t2 (a STRING, s STRING) ROW FORMAT SERDE " +
          "'org.apache.hadoop.hive.serde2.OpenCSVSerde' STORED AS TEXTFILE")
      writeFile("t2", "data", "\"1\",\"a,b\"\n".getBytes(StandardCharsets.UTF_8))
      checkScan("SELECT * FROM t2", offloaded = false)

      // A CSV data source table, whose files are not Hive text files.
      spark.sql("CREATE TABLE csv_table (a INT, s STRING) USING csv")
      spark.sql("INSERT INTO csv_table VALUES (1, 'a')")
      val df = spark.table("csv_table")
      checkAnswer(df, Row(1, "a"))
      assert(df.queryExecution.executedPlan.collect {
        case s: FileSourceScanExecTransformer => s
      }.isEmpty)
    }
  }
}
