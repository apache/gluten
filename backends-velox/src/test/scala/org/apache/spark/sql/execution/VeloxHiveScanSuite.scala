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
import org.apache.spark.internal.config.IGNORE_CORRUPT_FILES
import org.apache.spark.internal.config.UI.UI_ENABLED
import org.apache.spark.sql.{DataFrame, GlutenQueryTest, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.classic.ClassicTypes._
import org.apache.spark.sql.hive.{HiveTableScanExecTransformer, HiveUtils}
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.test.SQLTestUtils
import org.apache.spark.util.SparkVersionUtil

import org.apache.hadoop.fs.{FileStatus, LocalFileSystem, Path}

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.zip.GZIPOutputStream

import scala.collection.JavaConverters._

class VeloxHiveScanSuite extends GlutenQueryTest with SQLTestUtils {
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
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.default.parallelism", "1")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "1024MB")
    conf.set(
      StaticSQLConf.WAREHOUSE_PATH,
      conf.get(StaticSQLConf.WAREHOUSE_PATH) + "/" + getClass.getCanonicalName)
    // The embedded Derby metastore is shared by the JVM and keeps the default database at the
    // warehouse of the first suite that created it, so give each suite its own.
    conf.set(
      "javax.jdo.option.ConnectionURL",
      s"jdbc:derby:;databaseName=metastore_db/${getClass.getCanonicalName};create=true")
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

  // Spark reads a Hive table with a HadoopRDD, which skips corrupt files by
  // spark.sql.files.ignoreCorruptFiles since Spark 4.0 (SPARK-45316), and by the core conf
  // spark.files.ignoreCorruptFiles before.
  private def withIgnoreCorruptFiles(ignore: Boolean)(f: => Unit): Unit = {
    if (SparkVersionUtil.gteSpark40) {
      withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> ignore.toString)(f)
    } else {
      // Spark reads the core conf when it builds the HadoopRDD
      val conf = spark.sparkContext.conf
      val previous = conf.get(IGNORE_CORRUPT_FILES)
      conf.set(IGNORE_CORRUPT_FILES, ignore)
      try f
      finally conf.set(IGNORE_CORRUPT_FILES, previous)
    }
  }

  test("fall back the Hive table scan when Spark would skip corrupt files") {
    withTable("t") {
      spark.sql("CREATE TABLE t (a BIGINT) STORED AS ORC")
      spark.sql("INSERT INTO t VALUES (1)")
      writeFile("t", "corrupt", "not an orc file".getBytes(StandardCharsets.UTF_8))

      // The BI split strategy doesn't read the footers to split the files, so the corrupt file
      // fails when it is read, which is where Spark's HadoopRDD skips it.
      withSQLConf(
        HiveUtils.CONVERT_METASTORE_ORC.key -> "false",
        "hive.exec.orc.split.strategy" -> "BI") {
        Seq(true, false).foreach {
          ignore =>
            withIgnoreCorruptFiles(ignore) {
              val df = spark.table("t")
              if (ignore) {
                checkAnswer(df, Row(1))
              } else {
                intercept[Exception](df.collect())
              }
              // The native scan fails on a corrupt file, so it must fall back when Spark would
              // skip the file, and only then.
              assert(isOffloaded(df) == !ignore)
            }
        }
      }
    }
  }

  test("read primitive columns of a Hive text table natively") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (ti TINYINT, si SMALLINT, i INT, bi BIGINT, dec DECIMAL(10, 2), " +
          "s STRING, b BOOLEAN) STORED AS TEXTFILE")
      writeRows(
        "t",
        "data",
        Seq(
          Seq("1", "2", "3", "4", "12.34", "hello", "true"),
          Seq.fill(7)("\\N"),
          Seq.fill(7)(""),
          // Malformed values, which Hive reads as NULL.
          Seq("abc", "abc", "abc", "abc", "abc", "abc", "yes"),
          // Out of the range of the type.
          Seq(
            "300",
            "70000",
            "99999999999",
            "99999999999999999999",
            "123456789012.345",
            "s",
            "TRUE"),
          Seq(" 12 ", "+5", "-0", "1e3", "1.239", " s ", " true"),
          Seq("-128", "-32768", "-2147483648", "-9223372036854775808", "-0.005", "", "1"),
          Seq("127", "32767", "2147483647", "9223372036854775807", "99999999.99", "a\\b", "false"),
          // Missing and extra fields.
          Seq("1", "2"),
          Seq("1", "2", "3", "4", "5", "6", "true", "extra"),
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

  test("read partitioned and split Hive text tables natively") {
    withTable("t1", "t2") {
      spark.sql("CREATE TABLE t1 (a INT, s STRING) PARTITIONED BY (p STRING) STORED AS TEXTFILE")
      spark.sql("INSERT INTO t1 PARTITION (p = 'x') VALUES (1, 'a'), (2, 'b')")
      spark.sql("INSERT INTO t1 PARTITION (p = 'y') VALUES (3, 'c')")
      checkScan("SELECT * FROM t1", offloaded = true)
      checkScan("SELECT * FROM t1 WHERE p = 'y'", offloaded = true)

      spark.sql("CREATE TABLE t2 (a INT, s STRING) STORED AS TEXTFILE")
      writeRows("t2", "data", (1 to 5000).map(i => Seq(i.toString, "v" * (i % 37))))
      // Splits the file into byte ranges that end within rows.
      withSQLConf(
        SQLConf.FILES_MAX_PARTITION_BYTES.key -> "4096",
        SQLConf.FILES_OPEN_COST_IN_BYTES.key -> "0") {
        assert(spark.table("t2").rdd.getNumPartitions > 1)
        checkScan("SELECT count(*), sum(a), count(DISTINCT s) FROM t2", offloaded = true)
        checkScan("SELECT * FROM t2 WHERE a % 97 = 0", offloaded = true)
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
      "FLOAT" -> "inf",
      "DOUBLE" -> "INF",
      "DOUBLE" -> "infinity",
      "DOUBLE" -> "0x1.8p1",
      "ARRAY<DOUBLE>" -> s"1.5${collectionDelim}inf",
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

  test("fall back the scan of a Hive text table with compressed files") {
    Seq(
      "org.apache.hadoop.io.compress.GzipCodec",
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

    // A single compressed file among uncompressed ones.
    withTable("t") {
      spark.sql("CREATE TABLE t (a INT, s STRING) STORED AS TEXTFILE")
      writeRows("t", "data", Seq(Seq("1", "x")))
      writeFile("t", "data.gz", gzip(s"2${fieldDelim}y\n"))
      checkScan("SELECT * FROM t", offloaded = false)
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

  test("fall back the scan of Hive text partitions with other SerDe properties than the table") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (a INT, s STRING) PARTITIONED BY (p STRING) ROW FORMAT DELIMITED " +
          "FIELDS TERMINATED BY ',' STORED AS TEXTFILE")
      spark.sql("INSERT INTO t PARTITION (p = 'x') VALUES (1, 'a|b')")
      // Changes the table only. Partition x keeps its delimiter, and partition y gets the new one.
      spark.sql("ALTER TABLE t SET SERDEPROPERTIES ('field.delim' = '|')")
      spark.sql("INSERT INTO t PARTITION (p = 'y') VALUES (2, 'c,d')")
      checkScan("SELECT * FROM t", offloaded = false)
      checkScan("SELECT * FROM t WHERE p = 'y'", offloaded = true)

      // Changes partition y only.
      spark.sql(
        "ALTER TABLE t PARTITION (p = 'y') " +
          "SET SERDEPROPERTIES ('serialization.null.format' = 'c,d')")
      checkScan("SELECT * FROM t WHERE p = 'y'", offloaded = false)
    }
  }

  test("read Hive text partitions with the columns of the table, as Spark does") {
    withTable("t") {
      spark.sql(
        "CREATE TABLE t (a INT, s STRING) PARTITIONED BY (p STRING) ROW FORMAT DELIMITED " +
          "FIELDS TERMINATED BY ',' STORED AS TEXTFILE")
      spark.sql("INSERT INTO t PARTITION (p = 'x') VALUES (1, 'a')")
      // Spark's catalog keeps no columns for a partition, so partition x is read with the new
      // column too, and its file has a value for it.
      spark.sql("ALTER TABLE t ADD COLUMNS (b INT)")
      val location = new Path(
        spark.sessionState.catalog
          .getPartition(TableIdentifier("t"), Map("p" -> "x"))
          .location)
      val fs = location.getFileSystem(spark.sessionState.newHadoopConf())
      val out = fs.create(new Path(location, "extra"), true)
      try out.write("2,b,9\n".getBytes(StandardCharsets.UTF_8))
      finally out.close()
      spark.sql("INSERT INTO t PARTITION (p = 'y') VALUES (3, 'c', 4)")
      checkScan("SELECT * FROM t", offloaded = true)
      checkAnswer(
        spark.table("t"),
        Seq(Row(1, "a", null, "x"), Row(2, "b", 9, "x"), Row(3, "c", 4, "y")))
    }
  }

  test("ignore collection.delim of a Hive text table, as Spark's built-in Hive does") {
    withTable("t") {
      // Hive 3 and later write the collection delimiter to collection.delim.
      spark.sql(
        "CREATE TABLE t (id INT, a ARRAY<STRING>) ROW FORMAT SERDE " +
          "'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' WITH SERDEPROPERTIES " +
          "('field.delim' = ',', 'collection.delim' = '|') STORED AS TEXTFILE")
      writeFile("t", "data", s"1,x|y\n2,x${collectionDelim}y\n".getBytes(StandardCharsets.UTF_8))
      checkScan("SELECT * FROM t", offloaded = true)
    }
  }

  test(
    "fall back the scan of a Hive text table under Hadoop settings that Velox doesn't implement") {
    withTable("t1", "t2") {
      spark.sql(
        "CREATE TABLE t1 (a INT, s STRING) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' " +
          "STORED AS TEXTFILE")
      writeFile("t1", "data", "1,a;2,b\n3,c\n".getBytes(StandardCharsets.UTF_8))
      withSQLConf("textinputformat.record.delimiter" -> ";") {
        checkScan("SELECT * FROM t1", offloaded = false)
      }

      spark.sql(
        "CREATE TABLE t2 (a INT, b BOOLEAN, c ARRAY<BOOLEAN>) ROW FORMAT DELIMITED " +
          "FIELDS TERMINATED BY ',' COLLECTION ITEMS TERMINATED BY '|' STORED AS TEXTFILE")
      writeFile("t2", "data", "1,yes,t|0\n2,1,true|n\n3,false,F\n".getBytes(StandardCharsets.UTF_8))
      withSQLConf("hive.lazysimple.extended_boolean_literal" -> "true") {
        checkScan("SELECT * FROM t2", offloaded = false)
        // The setting changes only how BOOLEAN values are read.
        checkScan("SELECT * FROM t1", offloaded = true)
      }
      checkScan("SELECT * FROM t2", offloaded = true)
    }
  }

  test("list the files of a Hive text table once") {
    withTable("t1", "t2") {
      spark.sql("CREATE TABLE t1 (a INT) STORED AS TEXTFILE")
      spark.sql("INSERT INTO t1 VALUES (1), (2)")
      spark.sql("CREATE TABLE t2 (a INT) PARTITIONED BY (p INT) STORED AS TEXTFILE")
      spark.sql("INSERT INTO t2 PARTITION (p = 1) VALUES (1)")
      spark.sql("INSERT INTO t2 PARTITION (p = 2) VALUES (2)")
      Seq("t1" -> 1, "t2" -> 2).foreach {
        case (table, directories) =>
          CountingFileSystem.listedPaths.clear()
          withSQLConf(
            "fs.file.impl" -> classOf[CountingFileSystem].getName,
            "fs.file.impl.disable.cache" -> "true") {
            val df = spark.table(table)
            assert(isOffloaded(df), df.queryExecution.executedPlan)
            df.collect()
          }
          val location =
            spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location
          val listings = CountingFileSystem.listedPaths.asScala.toSeq
            .filter(_.startsWith(new Path(location).toUri.getPath))
            .groupBy(identity)
            .map { case (path, listed) => path -> listed.size }
          assert(listings.size == directories && listings.values.forall(_ == 1), listings)
      }
    }
  }
}

/** A local file system that records the directories that it lists. */
class CountingFileSystem extends LocalFileSystem {
  override def listStatus(path: Path): Array[FileStatus] = {
    CountingFileSystem.listedPaths.add(path.toUri.getPath)
    super.listStatus(path)
  }
}

object CountingFileSystem {
  val listedPaths = new ConcurrentLinkedQueue[String]()
}
