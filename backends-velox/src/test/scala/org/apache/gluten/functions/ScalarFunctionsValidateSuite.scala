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
package org.apache.gluten.functions

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{BatchScanExecTransformer, ColumnarPartialProjectExec, FilterExecTransformer, ProjectExecTransformer}
import org.apache.gluten.expression.FormatNumberRestrictions
import org.apache.gluten.extension.columnar.FallbackTags

import org.apache.spark.SparkException
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.optimizer.NullPropagation
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.util.SparkVersionUtil

class ScalarFunctionsValidateSuite extends FunctionsValidateSuite {

  disableFallbackCheck

  import testImplicits._

  // Collects the fallback reasons recorded on the executed plan. GlutenFallbackReporter moves the
  // tag from the physical node to its logical link, so read both places like the reporter does.
  private def fallbackReasons(df: DataFrame): Seq[String] = {
    getExecutedPlan(df).flatMap {
      p =>
        FallbackTags
          .getOption(p)
          .orElse(p.logicalLink.flatMap(FallbackTags.getOption))
          .map(_.reason())
    }
  }

  /**
   * Since Spark 4.3, the generated code of higher-order functions such as `transform`, `filter` and
   * `forall` reads each array element before checking whether it is null. For a null element of a
   * dictionary-encoded Parquet array read into an `OffHeapColumnVector` (the default here, as
   * `spark.memory.offHeap.enabled` is true), the dictionary id is uninitialized memory, so vanilla
   * Spark can fail with an `ArrayIndexOutOfBoundsException` while computing the expected answer.
   * Gluten's native scan doesn't use Spark column vectors, so make vanilla Spark read into on-heap
   * column vectors, whose dictionary ids are zero-initialized.
   *
   * TODO: Remove once Spark checks whether an array element is null before reading it.
   */
  private def withVanillaNullSafeArrayElements(f: => Unit): Unit = {
    if (SparkVersionUtil.gteSpark43) {
      withSQLConf(SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> "false")(f)
    } else {
      f
    }
  }

  // Test "SELECT ..." without a from clause.
  test("isnull") {
    runQueryAndCompare("SELECT isnull(1)")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("bit_count") {
    runQueryAndCompare("SELECT bit_count(l_partkey) from lineitem limit 1") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("bit_count on negative tinyint, smallint and int") {
    // Spark counts the bits of the value sign-extended to a long, so a negative byte, short or int
    // has its upper bits set: bit_count(cast(-1 as tinyint)) is 64, not 8. Cover the boundary
    // values of every integral type, negative and non-negative, plus null. The bigint column has
    // always been correct and guards against the other widths regressing to it. Velox counts 64
    // bits for narrow inputs since facebookincubator/velox#20836.
    withTempPath {
      path =>
        Seq[(java.lang.Byte, java.lang.Short, java.lang.Integer, java.lang.Long)](
          (-1.toByte, -1.toShort, -1, -1L),
          (-7.toByte, -7.toShort, -7, -7L),
          (Byte.MinValue, Short.MinValue, Int.MinValue, Long.MinValue),
          (Byte.MaxValue, Short.MaxValue, Int.MaxValue, Long.MaxValue),
          (0.toByte, 0.toShort, 0, 0L),
          (7.toByte, 7.toShort, 7, 7L),
          (null, null, null, null)
        )
          .toDF("c_tinyint", "c_smallint", "c_int", "c_bigint")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("bit_count_tbl")

        runQueryAndCompare(
          "SELECT bit_count(c_tinyint), bit_count(c_smallint), bit_count(c_int), " +
            "bit_count(c_bigint) FROM bit_count_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("bit_get and getbit") {
    runQueryAndCompare("SELECT bit_get(l_partkey, 0) from lineitem limit 1") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("SELECT getbit(l_partkey, 0) from lineitem limit 1") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("array_append - INT") {
    withTempPath {
      path =>
        Seq[(Array[Int], Int)](
          (Array(2, 1), 0),
          (Array(1), 1),
          (Array(), 0),
          (Array(1, 2, null.asInstanceOf[Int]), 1),
          (Array(null.asInstanceOf[Int]), 1),
          (Array(null.asInstanceOf[Int]), null.asInstanceOf[Int]),
          (Array(), null.asInstanceOf[Int]),
          (null.asInstanceOf[Array[Int]], 1)
        )
          .toDF("arr", "num")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select arr, num, array_append(arr, num) from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("array_append - STRING") {
    withTempPath {
      path =>
        Seq[(Array[String], String)](
          (Array("a", "b"), "c"),
          (Array("a"), "b"),
          (Array(), "a"),
          (Array("a", "b", null.asInstanceOf[String]), "c"),
          (Array(null.asInstanceOf[String]), "a"),
          (Array(null.asInstanceOf[String]), null.asInstanceOf[String]),
          (Array(), null.asInstanceOf[String])
        )
          .toDF("arr", "txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select arr, txt, array_append(arr, txt) from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  testWithMinSparkVersion("array_prepend", "3.5") {
    withTempPath {
      path =>
        Seq[(Array[String], String)](
          (Array("a", "b"), "c"),
          (Array("a"), "b"),
          (Array(), "a"),
          (Array("a", "b", null.asInstanceOf[String]), "c"),
          (Array(null.asInstanceOf[String]), "a"),
          (Array(null.asInstanceOf[String]), null.asInstanceOf[String]),
          (Array(), null.asInstanceOf[String])
        )
          .toDF("arr", "txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select arr, txt, array_prepend(arr, txt) from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("array_compact") {
    withTempPath {
      path =>
        Seq[Array[String]](
          Array("a", "b"),
          Array(),
          Array("a", "b", null.asInstanceOf[String]),
          Array(null.asInstanceOf[String])
        )
          .toDF("arr")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select arr, array_compact(arr) from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("null input for array_size") {
    withTempPath {
      path =>
        Seq[Array[Int]](
          null.asInstanceOf[Array[Int]]
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select array_size(txt) from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("overlay position and length overflow for strings and binary") {
    withTempPath {
      path =>
        Seq(
          ("abc", "X", Int.MinValue, 0),
          ("abc", "X", Int.MinValue, Int.MaxValue),
          ("abc", "X", Int.MaxValue, 1),
          ("abc", 0x00f8.toChar.toString, 2, -1)
        ).toDF("s", "r", "p", "n").write.parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("overlay_input")
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          runQueryAndCompare(
            """SELECT hex(overlay(s, r, p, n)),
              |       hex(overlay(CAST(s AS BINARY), CAST(r AS BINARY), p, n)),
              |       hex(overlay(s, r, p))
              |FROM overlay_input""".stripMargin) {
            checkGlutenPlan[ProjectExecTransformer]
          }
        }
    }

    if (!SparkVersionUtil.gteSpark43) {
      withTempPath {
        path =>
          Seq(
            (Array(0xc3.toByte, 0x61.toByte), Array(0x58.toByte), Int.MaxValue, 1),
            (
              Array(0x61.toByte, 0x62.toByte, 0x63.toByte),
              Array(0xc3.toByte, 0x61.toByte),
              Int.MaxValue - 1,
              -1),
            (Array(0xc3.toByte, 0x61.toByte), Array(0xc3.toByte, 0x61.toByte), 1, -1)
          )
            .toDF("s", "r", "p", "n")
            .write
            .parquet(path.getCanonicalPath)
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("overlay_malformed")
          withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
            runQueryAndCompare(
              "SELECT hex(overlay(CAST(s AS STRING), CAST(r AS STRING), p, n)) " +
                "FROM overlay_malformed") {
              checkGlutenPlan[ProjectExecTransformer]
            }
          }
      }
    }
  }

  test("chr") {
    val df = runQueryAndCompare("SELECT chr(l_orderkey + 64) from lineitem limit 1") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    checkLengthAndPlan(df, 1)
  }

  test("hash") {
    runQueryAndCompare("SELECT hash(l_orderkey) from lineitem limit 1") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("shiftright") {
    runQueryAndCompare("SELECT shiftright(int_field1, 1) from datatab limit 1") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("shiftrightunsigned and >>> (Spark 4.0+)") {
    def assertNativeUnsignedShift(df: DataFrame): Unit = {
      checkGlutenPlan[ProjectExecTransformer](df)
      val partialProjects = getExecutedPlan(df).collect {
        case p: ColumnarPartialProjectExec => p
      }
      assert(
        partialProjects.isEmpty,
        s"Unsigned shifts must not use partial JVM projection:\n${partialProjects.mkString("\n")}")
    }

    withTempPath {
      path =>
        withTempView("shift_input") {
          Seq[(Integer, java.lang.Long, Integer)](
            (8, 8L, 1),
            (-1, -1L, 1),
            (Int.MinValue, Long.MinValue, 1),
            (Int.MinValue, Long.MinValue, 31),
            (-1, -1L, 32),
            (-1, -1L, 33),
            (-1, -1L, 63),
            (-1, -1L, 64),
            (-1, -1L, 65),
            (-1, -1L, -1),
            (Int.MinValue, Long.MinValue, Int.MaxValue),
            (null, null, 1),
            (1, 1L, null)
          )
            .toDF("int_value", "long_value", "shift")
            .write
            .parquet(path.getCanonicalPath)

          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("shift_input")
          runQueryAndCompare(
            """
              |SELECT
              |  shiftrightunsigned(int_value, shift),
              |  shiftrightunsigned(long_value, shift)
              |FROM shift_input
              |""".stripMargin)(assertNativeUnsignedShift)
          if (isSparkVersionGE("4.0")) {
            runQueryAndCompare(
              """
                |SELECT
                |  int_value >>> shift,
                |  long_value >>> shift
                |FROM shift_input
                |""".stripMargin)(assertNativeUnsignedShift)
          }
        }
    }
  }

  test("array_aggregate") {
    withTempPath {
      path =>
        Seq[Seq[Integer]](
          Seq(1, 9, 8, 7),
          Seq(5, null, 8, 9, 7, 2),
          Seq.empty,
          null
        )
          .toDF("i")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare(
          "select aggregate(i, 0, (acc, x) -> acc + x," +
            " acc -> acc * 3) as v from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
    withTempPath {
      path =>
        Seq(
          (1, Array[Int](1, 2, 3)),
          (5, Array[Int](4, 5, 6))
        )
          .toDF("x", "ys")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare("select aggregate(ys, 0, (y, a) -> y + a + x) as v from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("HOUR") {
    withTable("t1") {
      sql("create table t1 (c1 int, c2 timestamp) USING PARQUET")
      sql("INSERT INTO t1 VALUES(1, NOW())")
      runQueryAndCompare("SELECT c1, HOUR(c2) FROM t1 LIMIT 1")(df => checkFallbackOperators(df, 0))
    }
  }

  test("MINUTE") {
    withTable("t1") {
      sql("create table t1 (c1 int, c2 timestamp) USING PARQUET")
      sql("INSERT INTO t1 VALUES(1, NOW())")
      runQueryAndCompare("SELECT c1, MINUTE(c2) FROM t1 LIMIT 1")(
        df => checkFallbackOperators(df, 0))
    }
  }

  test("SECOND") {
    withTable("t1") {
      sql("create table t1 (c1 int, c2 timestamp) USING PARQUET")
      sql("INSERT INTO t1 VALUES(1, NOW())")
      runQueryAndCompare("SELECT c1, SECOND(c2) FROM t1 LIMIT 1")(
        df => checkFallbackOperators(df, 0))
    }
  }

  test("map extract - getmapvalue") {
    withTempPath {
      path =>
        Seq(
          Map[Int, Int](1 -> 100, 2 -> 200),
          Map[Int, Int](),
          Map[Int, Int](1 -> 100, 2 -> 200, 3 -> 300),
          null
        )
          .toDF("i")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")

        runQueryAndCompare("select i[\"1\"] from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("map_entries") {
    withTempPath {
      path =>
        Seq(
          Map[Int, String](1 -> null, 2 -> "200"),
          Map[Int, String](1 -> "100", 2 -> "200", 3 -> "300"),
          null
        )
          .toDF("i")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")

        runQueryAndCompare("select map_entries(i) from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("map_from_entries") {
    withTempPath {
      path =>
        Seq(
          Seq((1, "10"), (2, "20"), (3, null)),
          Seq((1, "10"), null, (2, "20")),
          Seq.empty,
          null
        ).toDF("a")
          .write
          .parquet(path.getCanonicalPath)

        spark.read
          .parquet(path.getCanonicalPath)
          .createOrReplaceTempView("test")

        runQueryAndCompare("select map_from_entries(a) from test") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("map_keys") {
    withTempPath {
      path =>
        Seq(
          Map[Int, String](1 -> null, 2 -> "200"),
          Map[Int, String](1 -> "100", 2 -> "200", 3 -> "300"),
          null
        )
          .toDF("i")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")

        runQueryAndCompare("select map_keys(i) from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("map_contains_key") {
    withTempPath {
      path =>
        Seq(
          Map[Int, String](1 -> null, 2 -> "200"),
          Map[Int, String](1 -> "100", 2 -> "200", 3 -> "300"),
          null
        )
          .toDF("i")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")

        runQueryAndCompare("select map_contains_key(i, 1) from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("map_values") {
    withTempPath {
      path =>
        Seq(
          Map[Int, String](1 -> null, 2 -> "200"),
          Map[Int, String](1 -> "100", 2 -> "200", 3 -> "300"),
          null
        )
          .toDF("i")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")

        runQueryAndCompare("select map_values(i) from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("map_zip_with") {
    withTempPath {
      path =>
        Seq((Map("a" -> 1, "b" -> 2), Map("a" -> 2, "b" -> 3)))
          .toDF("m1", "m2")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")

        runQueryAndCheck(
          "select map_zip_with(m1, m2, (k, v1, v2) -> k == v1 + v2) from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("map_concat") {
    withTempPath {
      path =>
        Seq(
          Map[String, Int]("a" -> 1, "b" -> 2),
          Map[String, Int]("a" -> 2, "b" -> 3),
          null
        )
          .toDF("m")
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")
        runQueryAndCompare("select map_concat(m, map('c', 4)) from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("map_filter") {
    withTempPath {
      path =>
        Seq(Map("a" -> 1, "b" -> 2, "c" -> 3))
          .toDF("m")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")

        runQueryAndCompare("select map_filter(m, (k, v) -> k != 'b') from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("transform_keys") {
    withTempPath {
      path =>
        Seq(
          Map[String, Int]("a" -> 1, "b" -> 2),
          Map[String, Int]("a" -> 2, "b" -> 3),
          null
        )
          .toDF("m")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")

        runQueryAndCompare("select transform_keys(m, (k, v) -> upper(k)) from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("transform_values") {
    withTempPath {
      path =>
        Seq(
          Map[String, Int]("a" -> 1, "b" -> 2),
          Map[String, Int]("a" -> 2, "b" -> 3),
          null
        )
          .toDF("m")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_tbl")

        runQueryAndCompare("select transform_values(m, (k, v) -> v + 1) from map_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("zip_with") {
    withTempPath {
      path =>
        Seq[(Seq[Integer], Seq[Integer])](
          (Seq(9001, 9002, 9003), Seq(4, 5, 6)),
          (Seq(1, 2), Seq(3, 4)),
          (Seq.empty, Seq.empty),
          (null, null)
        ).toDF("val1", "val2")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare("select zip_with(val1, val2, (x, y) -> x + y) from array_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("isnan") {
    runQueryAndCheck(
      "SELECT isnan(l_orderkey), isnan(cast('NaN' as double)), isnan(0.0F/0.0F)" +
        " from lineitem limit 1") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("conditional") {
    Seq("nanvl", "nullif", "nvl").foreach {
      func =>
        runQueryAndCheck(s"""
                            |SELECT
                            | $func(cast('nan' as float), 1f),
                            | $func(l_orderkey, cast('null' as double)),
                            | $func(cast('null' as double), l_orderkey),
                            | $func(l_orderkey, l_orderkey / 0.0d),
                            | $func(cast('nan' as float), l_orderkey)
                            | from lineitem limit 1
                            |""".stripMargin) {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("nvl2") {
    Seq("null", "l_orderkey").foreach {
      expr =>
        runQueryAndCheck(s"""
                            |SELECT
                            | nvl2($expr, cast('nan' as float), 1f),
                            | nvl2($expr, l_orderkey, cast('null' as double)),
                            | nvl2($expr, cast('null' as double), l_orderkey),
                            | nvl2($expr, l_orderkey, l_orderkey / 0.0d),
                            | nvl2($expr, cast('nan' as float), l_orderkey)
                            | from lineitem limit 1
                            |""".stripMargin) {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("monotonically_increasing_id") {
    runQueryAndCompare("""SELECT monotonically_increasing_id(), l_orderkey
                         | from lineitem limit 100""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Each call keeps its own state, so both columns have the same values (#7628).
    runQueryAndCompare("""SELECT monotonically_increasing_id(), monotonically_increasing_id()
                         | from lineitem limit 100""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("sequence function optimized by Spark constant folding") {
    withSQLConf(("spark.sql.optimizer.excludedRules", NullPropagation.ruleName)) {
      runQueryAndCompare("""SELECT sequence(1, 5), l_orderkey
                           | from lineitem limit 100""".stripMargin) {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("sequence with integer arguments") {
    withTempPath {
      path =>
        Seq[(Integer, Integer)](
          (1, 5),
          (5, 1),
          (3, 3),
          (-2, 2),
          (null, 4),
          (2, null)
        ).toDF("start", "stop")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare(
          "SELECT sequence(start, stop), " +
            "sequence(cast(start AS tinyint), cast(stop AS tinyint)), " +
            "sequence(cast(start AS smallint), cast(stop AS smallint)), " +
            "sequence(cast(start AS bigint), cast(stop AS bigint)) FROM tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare(
          "SELECT sequence(start, stop, 2), " +
            "sequence(cast(start AS tinyint), cast(stop AS tinyint), 2Y), " +
            "sequence(cast(start AS bigint), cast(stop AS bigint), 3L) " +
            "FROM tbl WHERE start <= stop") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare(
          "SELECT sequence(start, stop, -2), " +
            "sequence(cast(start AS smallint), cast(stop AS smallint), -1S) " +
            "FROM tbl WHERE start >= stop") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("sequence with date arguments or a non-literal step falls back") {
    withTempPath {
      path =>
        Seq[(Integer, Integer, Integer)](
          (1, 5, 2),
          (3, 3, 0)
        ).toDF("start", "stop", "step")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("SELECT sequence(start, stop, step) FROM tbl") {
          checkSparkPlan[ProjectExec]
        }
        runQueryAndCompare("SELECT sequence(start, start, 0) FROM tbl") {
          checkSparkPlan[ProjectExec]
        }
        runQueryAndCompare(
          "SELECT sequence(date_add(DATE'2024-01-01', start), " +
            "date_add(DATE'2024-01-01', stop)) FROM tbl") {
          checkSparkPlan[ProjectExec]
        }
    }
  }

  test("map_from_arrays optimized by Spark constant folding") {
    withSQLConf(("spark.sql.optimizer.excludedRules", "")) {
      runQueryAndCompare("""SELECT map_from_arrays(sequence(1, 5),sequence(1, 5)), l_orderkey
                           | from lineitem limit 10""".stripMargin) {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("map_from_arrays offloads to Velox under both mapKeyDedupPolicy values") {
    // l_orderkey is repeated.
    val duplicateKeyQuery =
      "select map_from_arrays(array(l_orderkey, l_orderkey + 1, l_orderkey), " +
        "array(l_partkey, l_suppkey, l_linenumber)) as m, " +
        "map_keys(map_from_arrays(array(l_orderkey, l_orderkey + 1, l_orderkey), " +
        "array(l_partkey, l_suppkey, l_linenumber))) as k from lineitem limit 10"

    // l_orderkey is not repeated.
    val distinctKeyQuery =
      "select map_from_arrays(array(l_orderkey, l_orderkey + 1), " +
        "array(l_partkey, l_suppkey)) from lineitem limit 10"

    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
      // EXCEPTION policy passes when there is no duplicate.
      runQueryAndCompare(distinctKeyQuery) {
        checkGlutenPlan[ProjectExecTransformer]
      }

      // EXCEPTION policy raises on a duplicate.
      val df = sql(duplicateKeyQuery)
      checkGlutenPlan[ProjectExecTransformer](df)
      val e = intercept[Exception] {
        df.collect()
      }
      assert(e.getMessage.contains("Duplicate map key"))
    }

    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      // LAST_WIN policy keeps the duplicate's first position and its last value.
      runQueryAndCompare(duplicateKeyQuery) {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("transform_keys offloads to Velox under both mapKeyDedupPolicy values") {
    // k % 2 maps l_orderkey and l_orderkey + 2 to the same key.
    val duplicateKeyQuery =
      "select transform_keys(map(l_orderkey, l_partkey, l_orderkey + 1, l_suppkey, " +
        "l_orderkey + 2, l_linenumber), (k, v) -> k % 2) as m, " +
        "map_keys(transform_keys(map(l_orderkey, l_partkey, l_orderkey + 1, l_suppkey, " +
        "l_orderkey + 2, l_linenumber), (k, v) -> k % 2)) as k from lineitem limit 10"

    // k % 2 maps l_orderkey and l_orderkey + 1 to different keys.
    val distinctKeyQuery =
      "select transform_keys(map(l_orderkey, l_partkey, l_orderkey + 1, l_suppkey), " +
        "(k, v) -> k % 2) from lineitem limit 10"

    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
      runQueryAndCompare(distinctKeyQuery) {
        checkGlutenPlan[ProjectExecTransformer]
      }

      val df = sql(duplicateKeyQuery)
      checkGlutenPlan[ProjectExecTransformer](df)
      val e = intercept[Exception] {
        df.collect()
      }
      assert(e.getMessage.contains("Duplicate map key"))
    }

    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      // LAST_WIN policy keeps the duplicate's first position and its last value.
      runQueryAndCompare(duplicateKeyQuery) {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("map offloads to Velox under both mapKeyDedupPolicy values") {
    // l_orderkey is repeated. The keys must come from a table: Spark rejects repeated literal keys
    // while planning, before the query reaches Velox.
    val duplicateKeys =
      "map(l_orderkey, l_partkey, l_orderkey + 1, l_suppkey, l_orderkey, l_linenumber)"
    val duplicateKeyQuery =
      s"select $duplicateKeys as m, map_keys($duplicateKeys) as k from lineitem limit 10"

    // l_orderkey is not repeated.
    val distinctKeyQuery =
      "select map(l_orderkey, l_partkey, l_orderkey + 1, l_suppkey) from lineitem limit 10"

    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
      // EXCEPTION policy passes when there is no duplicate.
      runQueryAndCompare(distinctKeyQuery) {
        checkGlutenPlan[ProjectExecTransformer]
      }

      // EXCEPTION policy raises on a duplicate.
      val df = sql(duplicateKeyQuery)
      checkGlutenPlan[ProjectExecTransformer](df)
      val e = intercept[Exception] {
        df.collect()
      }
      assert(e.getMessage.contains("Duplicate map key"))
    }

    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      // LAST_WIN policy keeps the duplicate's first position and its last value.
      runQueryAndCompare(duplicateKeyQuery) {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("map_from_entries offloads to Velox under both mapKeyDedupPolicy values") {
    // l_orderkey is repeated. The fields are named and the values cast so that all entries have the
    // same struct type: struct() would name the first field after the column only when the key is
    // a bare column, which makes the entries differ.
    val duplicateEntries =
      "array(named_struct('k', l_orderkey, 'v', cast(l_partkey as bigint)), " +
        "named_struct('k', l_orderkey + 1, 'v', cast(l_suppkey as bigint)), " +
        "named_struct('k', l_orderkey, 'v', cast(l_linenumber as bigint)))"
    val duplicateKeyQuery =
      s"select map_from_entries($duplicateEntries) as m, " +
        s"map_keys(map_from_entries($duplicateEntries)) as k from lineitem limit 10"

    // l_orderkey is not repeated.
    val distinctKeyQuery =
      "select map_from_entries(array(" +
        "named_struct('k', l_orderkey, 'v', cast(l_partkey as bigint)), " +
        "named_struct('k', l_orderkey + 1, 'v', cast(l_suppkey as bigint)))) " +
        "from lineitem limit 10"

    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
      // EXCEPTION policy passes when there is no duplicate.
      runQueryAndCompare(distinctKeyQuery) {
        checkGlutenPlan[ProjectExecTransformer]
      }

      // EXCEPTION policy raises on a duplicate.
      val df = sql(duplicateKeyQuery)
      checkGlutenPlan[ProjectExecTransformer](df)
      val e = intercept[Exception] {
        df.collect()
      }
      assert(e.getMessage.contains("Duplicate map key"))
    }

    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      // LAST_WIN policy keeps the duplicate's first position and its last value.
      runQueryAndCompare(duplicateKeyQuery) {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("least and greatest offload to Velox for array and struct arguments") {
    // The arguments come from table columns: Spark folds constant arguments before the query
    // reaches Velox.
    // Arrays compare element by element, and a shorter array that is a prefix of a longer one is
    // smaller.
    runQueryAndCompare(
      """select least(array(l_orderkey, l_partkey), array(l_orderkey, l_suppkey)),
        |  greatest(array(l_orderkey, l_partkey), array(l_orderkey, l_suppkey)),
        |  least(array(l_orderkey), array(l_orderkey, l_partkey)),
        |  greatest(array(l_orderkey), array(l_orderkey, l_partkey))
        | from lineitem limit 20""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }

    // A null element is smaller than any non-null element, and a null argument is skipped.
    runQueryAndCompare(
      """select least(array(l_orderkey, null), array(l_orderkey, l_partkey)),
        |  greatest(array(l_orderkey, null), array(l_orderkey, l_partkey)),
        |  least(cast(null as array<bigint>), array(l_orderkey), array(l_partkey)),
        |  greatest(cast(null as array<bigint>), array(l_orderkey), array(l_partkey))
        | from lineitem limit 20""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }

    // Structs compare field by field.
    runQueryAndCompare(
      """select least(named_struct('a', l_orderkey, 'b', l_partkey),
        |    named_struct('a', l_orderkey, 'b', l_suppkey)),
        |  greatest(named_struct('a', l_orderkey, 'b', l_partkey),
        |    named_struct('a', l_orderkey, 'b', l_suppkey)),
        |  least(named_struct('a', l_orderkey, 'b', cast(null as bigint)),
        |    named_struct('a', l_orderkey, 'b', l_partkey)),
        |  greatest(named_struct('a', l_orderkey, 'b', cast(null as bigint)),
        |    named_struct('a', l_orderkey, 'b', l_partkey))
        | from lineitem limit 20""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("least and greatest offload to Velox for arrays of NaN and signed zero") {
    // Spark orders NaN above every other double and treats -0.0 as equal to 0.0. The NaN comes
    // from a column so that Spark does not fold it.
    runQueryAndCompare(
      """select least(array(cast('NaN' as double) * l_orderkey, 1.0d), array(2.0d, 1.0d)),
        |  greatest(array(cast('NaN' as double) * l_orderkey, 1.0d), array(2.0d, 1.0d)),
        |  least(array(-0.0d * l_orderkey, 1.0d), array(0.0d, 2.0d)),
        |  greatest(array(-0.0d * l_orderkey, 1.0d), array(0.0d, 2.0d))
        | from lineitem limit 20""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("raise_error, assert_true") {
    runQueryAndCompare("""SELECT assert_true(l_orderkey >= 1), l_orderkey
                         | from lineitem limit 100""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    val e = intercept[Exception] {
      sql("""SELECT assert_true(l_orderkey >= 100), l_orderkey from
            | lineitem limit 100""".stripMargin).collect()
    }
    assert(e.getCause.isInstanceOf[RuntimeException])
    assert(e.getMessage.contains("l_orderkey"))
  }

  test("EulerNumber") {
    runQueryAndCompare("""SELECT E() from lineitem limit 10""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("""SELECT E(), l_orderkey
                         | from lineitem limit 10""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("Pi") {
    runQueryAndCompare("""SELECT Pi() from lineitem limit 10""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("""SELECT Pi(), l_orderkey
                         | from lineitem limit 10""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  testWithMaxSparkVersion("version", "3.5") {
    runQueryAndCompare("""SELECT version() from lineitem limit 10""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("""SELECT version(), l_orderkey
                         | from lineitem limit 10""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("sum/count") {
    withTempPath {
      path =>
        Seq[(Integer, Integer)](
          (2, 2)
        )
          .toDF("val1", "val2")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("SELECT sum(val1),count(val2) from tbl") {
          checkGlutenPlan[BatchScanExecTransformer]
        }
    }
  }

  test("spark_partition_id") {
    runQueryAndCompare("""SELECT spark_partition_id(), l_orderkey
                         | from lineitem limit 100""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("""SELECT spark_partition_id()
                         |from lineitem limit 100""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("url_decode") {
    withTempPath {
      path =>
        Seq("https%3A%2F%2Fspark.apache.org")
          .toDF("a")
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("url_tbl")
        runQueryAndCompare("select url_decode(a) from url_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("url_encode") {
    withTempPath {
      path =>
        Seq("https://spark.apache.org")
          .toDF("a")
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("url_tbl")
        runQueryAndCompare("select url_encode(a) from url_tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  // Add test suite for CharVarcharCodegenUtils functions.
  // A ProjectExecTransformer is expected to be constructed after expr support.
  test("charTypeWriteSideCheck") {
    withTable("src", "dest") {

      sql("create table src(id string) USING PARQUET")
      sql("insert into src values('s')")
      sql("create table dest(id char(3)) USING PARQUET")
      // check whether the executed plan of a dataframe contains the expected plan.
      runQueryAndCompare("insert into dest select id from src") {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("varcharTypeWriteSideCheck") {
    withTable("src", "dest") {

      sql("create table src(id string) USING PARQUET")
      sql("insert into src values('abc')")
      sql("create table dest(id varchar(10)) USING PARQUET")
      // check whether the executed plan of a dataframe contains the expected plan.
      runQueryAndCompare("insert into dest select id from src") {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("readSidePadding") {
    withTable("src", "dest") {

      sql("create table tgt(id char(3)) USING PARQUET")
      sql("insert into tgt values('p')")
      // check whether the executed plan of a dataframe contains the expected plan.
      runQueryAndCompare("select id from tgt") {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("soundex") {
    runQueryAndCompare("select soundex(c_comment) from customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("uuid") {
    runQueryAndCompare("""SELECT uuid() from lineitem limit 100""".stripMargin, false) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("regexp_replace") {
    runQueryAndCompare(
      "SELECT regexp_replace(c_comment, '\\w', 'something') FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare(
      "SELECT regexp_replace(c_comment, '\\w', 'something', 3) FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("regexp_instr") {
    // Two-argument form.
    runQueryAndCompare("SELECT regexp_instr(c_comment, '\\w+') FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // No match returns 0.
    runQueryAndCompare("SELECT regexp_instr(c_comment, '#[0-9]+#') FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Three-argument form: Spark ignores the group index and Velox has no such
    // argument, so the idx child must be dropped while staying result-consistent.
    runQueryAndCompare("SELECT regexp_instr(c_comment, '(\\w)(\\w)', 1) FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Three-argument form where the requested group starts at a different
    // position than the whole match: the whole match "a1" starts at 1 while
    // group 2 "1" starts at 2. Spark ignores idx and returns 1, so this guards
    // against any future divergence if Spark starts honoring the group index.
    runQueryAndCompare("SELECT regexp_instr('a1b2', '([a-z])([0-9])', 2)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  testWithMinSparkVersion("dayname", "4.0") {
    runQueryAndCompare("SELECT dayname(l_shipdate) FROM lineitem limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  testWithMinSparkVersion("monthname", "4.0") {
    runQueryAndCompare("SELECT monthname(l_shipdate) FROM lineitem limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("format_number") {
    // Integer / bigint input with different decimal places.
    runQueryAndCompare("SELECT format_number(l_partkey, 0) FROM lineitem limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("SELECT format_number(l_orderkey, 2) FROM lineitem limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Floating-point input, exercising HALF_EVEN rounding and thousands separators.
    runQueryAndCompare(
      "SELECT format_number(cast(l_quantity as double), 1) FROM lineitem limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare(
      "SELECT format_number(cast(l_discount as double), 3) FROM lineitem limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Velox format_number only supports tinyint/smallint/integer/bigint/float/double. Decimal
    // input is rejected on the JVM side, so it falls back to vanilla Spark and the fallback
    // reason names the documented restriction instead of a generic native validation failure.
    runQueryAndCompare("SELECT format_number(l_quantity, 1) FROM lineitem limit 50") {
      df =>
        checkSparkPlan[ProjectExec](df)
        assert(
          fallbackReasons(df).exists(
            _.contains(FormatNumberRestrictions.NOT_SUPPORT_DECIMAL_INPUT)))
    }
    // Velox only implements the integer decimal-places form. The string-format form
    // (e.g. '#,###.##') is rejected on the JVM side in the same way.
    runQueryAndCompare(
      "SELECT format_number(cast(l_quantity as double), '#,###.##') FROM lineitem limit 50") {
      df =>
        checkSparkPlan[ProjectExec](df)
        assert(
          fallbackReasons(df).exists(
            _.contains(FormatNumberRestrictions.NOT_SUPPORT_STRING_FORMAT)))
    }
  }

  test("mask") {
    runQueryAndCompare("SELECT mask(c_comment) FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("SELECT mask(c_comment, 'Y') FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("SELECT mask(c_comment, 'Y', 'y') FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("SELECT mask(c_comment, 'Y', 'y', 'o') FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("SELECT mask(c_comment, 'Y', 'y', 'o', '*') FROM customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("bit_length") {
    runQueryAndCompare(
      "select bit_length(c_comment), bit_length(cast(c_comment as binary))" +
        " from customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("bitwise_and") {
    runQueryAndCheck(
      "select cast(l_orderkey as tinyint) & cast(l_partkey as tinyint)," +
        " cast(l_orderkey as int) & cast(l_partkey as int), l_orderkey & l_partkey" +
        " from lineitem") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("bitwise_not") {
    runQueryAndCheck(
      "select ~(cast(l_orderkey as tinyint)), ~(cast(l_orderkey as int)), ~l_orderkey" +
        " from lineitem") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("bitwise_or") {
    runQueryAndCheck(
      "select cast(l_orderkey as tinyint) | cast(l_partkey as tinyint)," +
        " cast(l_orderkey as int) | cast(l_partkey as int), l_orderkey | l_partkey" +
        " from lineitem") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("bitwise_xor") {
    runQueryAndCheck(
      "select cast(l_orderkey as tinyint) ^ cast(l_partkey as tinyint)," +
        " cast(l_orderkey as int) ^ cast(l_partkey as int), l_orderkey ^ l_partkey" +
        " from lineitem") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("filter") {
    withTempPath {
      path =>
        Seq[Seq[Integer]](Seq(1, null, 5, 4), Seq(5, -1, 8, 9, -7, 2), Seq.empty, null)
          .toDF("value")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        withVanillaNullSafeArrayElements {
          runQueryAndCompare("select filter(value, x -> x % 2 == 1) as res from array_tbl;") {
            checkGlutenPlan[ProjectExecTransformer]
          }

          runQueryAndCompare("select filter(value, x -> x is not null) as res from array_tbl;") {
            checkGlutenPlan[ProjectExecTransformer]
          }

          runQueryAndCompare(
            "select filter(value, (x, i) -> i < size(value) - 1) as res from array_tbl;") {
            checkGlutenPlan[ProjectExecTransformer]
          }
        }
    }
  }

  test("filter with is not null on a struct field or an outer column") {
    withTable("t") {
      sql("create table t (arr array<struct<a: int>>, c int) using parquet")
      sql(
        "insert into t values " +
          "(array(named_struct('a', 1), named_struct('a', cast(null as int))), null), " +
          "(array(named_struct('a', 2), null), 3)")
      withVanillaNullSafeArrayElements {
        runQueryAndCompare("select filter(arr, x -> x.a is not null) from t") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare("select filter(arr, x -> c is not null) from t") {
          checkGlutenPlan[ProjectExecTransformer]
        }
      }
    }
  }

  test("concat") {
    withTempPath {
      path =>
        Seq[Seq[Integer]](Seq(1, null, 5, 4), Seq(5, -1, 8, 9, -7, 2), Seq.empty, null)
          .toDF("value")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare("select concat(value, array(1)) from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }

    }
  }

  test("transform") {
    withTable("t") {
      sql("create table t (arr ARRAY<INT>) using parquet")
      sql("insert into t values (array(1, 2, 3, null)), (array()), (null)")
      withVanillaNullSafeArrayElements {
        runQueryAndCompare("select transform(arr, x -> x + 1) from t") {
          checkGlutenPlan[ProjectExecTransformer]
        }
        runQueryAndCompare("select transform(arr, (x, i) -> x + i) from t") {
          checkGlutenPlan[ProjectExecTransformer]
        }
      }
    }
  }

  test("forall") {
    withTempPath {
      path =>
        Seq[Seq[Integer]](Seq(1, null, 5, 4), Seq(5, -1, 8, 9, -7, 2), Seq.empty, null)
          .toDF("value")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        withVanillaNullSafeArrayElements {
          runQueryAndCompare("select forall(value, x -> x % 2 == 1) as res from array_tbl;") {
            checkGlutenPlan[ProjectExecTransformer]
          }

          runQueryAndCompare("select forall(value, x -> x is not null) as res from array_tbl;") {
            checkGlutenPlan[ProjectExecTransformer]
          }
        }
    }
  }

  test("exists") {
    withTempPath {
      path =>
        Seq[Seq[Integer]](Seq(1, null, 5, 4), Seq(5, -1, 8, 9, -7, 2), Seq.empty, null)
          .toDF("value")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare("select exists(value, x -> x % 2 == 1) as res from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        runQueryAndCompare("select exists(value, x -> x is not null) as res from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("arrays_zip") {
    withTempPath {
      path =>
        Seq[(Seq[Integer], Seq[Integer])](
          (Seq(1, 2, 3), Seq(3, 4)),
          (Seq(5, null), Seq(null, 1, 2)))
          .toDF("v1", "v2")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare("select arrays_zip(v1, v2) from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("shuffle") {
    withTempPath {
      path =>
        Seq[Seq[Integer]](Seq(1, null, 5, 4), Seq(5, -1, 8, 9, -7, 2), Seq.empty, null)
          .toDF("value")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare("select shuffle(value) from array_tbl;", false) {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("flatten nested array") {
    withTempPath {
      path =>
        Seq[Seq[Seq[Integer]]](
          Seq(Seq(1, 2), Seq(4, 5)),
          null,
          Seq(null, Seq(1, 2)),
          Seq(null, null),
          Seq(Seq(1, 2, null), Seq(null, null), Seq(3, 4), Seq.empty))
          .toDF("arrays")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare("select flatten(arrays) as res from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("get") {
    withTempPath {
      path =>
        Seq[Seq[Integer]](Seq(1, null, 5, 4), Seq(5, -1, 8, 9, -7, 2), Seq.empty, null)
          .toDF("value")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare(
          "select get(value, 0), get(value, 1), get(value, 2), get(value, 3) from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("length") {
    runQueryAndCompare(
      "select length(c_comment), length(cast(c_comment as binary))" +
        " from customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("arrays_overlap") {
    withTempPath {
      path =>
        Seq[(Seq[Integer], Seq[Integer])]((Seq(1, 2, 3), Seq(3, 4)), (Seq(5, null), Seq()))
          .toDF("v1", "v2")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare("select arrays_overlap(v1, v2) from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("levenshtein") {
    runQueryAndCompare("select levenshtein(c_comment, c_address) from customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  testWithMinSparkVersion("levenshtein with limit", "3.5") {
    runQueryAndCompare("select levenshtein(c_comment, c_address, 3) from customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("substring_index") {
    withTempView("substring_index_table") {
      withTempPath {
        path =>
          Seq[(String, String, Int)](
            ("www.apache.org", ".", 3),
            ("www.apache.org", ".", 2),
            ("www.apache.org", ".", 1),
            ("www.apache.org", ".", 0),
            ("www.apache.org", ".", -1),
            ("www.apache.org", ".", -2),
            ("www.apache.org", ".", -3),
            ("www.apache.org", "", 1),
            ("www.apache.org", "#", 1),
            ("www||apache||org", "||", 2),
            ("www||apache||org", "||", -2),
            ("", ".", 1),
            ("||||||", "|||", 3),
            ("||||||", "|||", -4)
          )
            .toDF("str", "delim", "count")
            .write
            .parquet(path.getCanonicalPath)
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("substring_index_table")
          runQueryAndCompare(
            """
              |select substring_index(str, delim, count) from substring_index_table
              |""".stripMargin
          ) {
            checkGlutenPlan[ProjectExecTransformer]
          }
      }
    }
  }

  test("repeat") {
    runQueryAndCompare("select repeat(c_comment, 5) from customer limit 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("concat_ws") {
    runQueryAndCompare("SELECT concat_ws('~~', c_comment, c_address) FROM customer LIMIT 50") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    withTempPath {
      path =>
        Seq[Seq[String]](Seq("ab", null, "cd", "", "ef"), Seq(null, "x", "", "y"), Seq.empty, null)
          .toDF("col")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        runQueryAndCompare("SELECT concat_ws('~~', col, 'end') AS res from array_tbl;") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("input_file_name") {
    runQueryAndCompare("""SELECT input_file_name(), l_orderkey
                         | from lineitem limit 100""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }

    runQueryAndCompare("""SELECT input_file_name(), l_orderkey
                         | from
                         | (select l_orderkey from lineitem
                         | union all
                         | select o_orderkey as l_orderkey from orders)
                         | limit 100""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }

    withTempPath {
      path =>
        Seq(1, 2, 3).toDF("a").write.json(path.getCanonicalPath)
        spark.read.json(path.getCanonicalPath).createOrReplaceTempView("json_table")
        val sql =
          """
            |SELECT input_file_name(), a
            |FROM
            |(SELECT a FROM json_table
            |UNION ALL
            |SELECT l_orderkey as a FROM lineitem)
            |LIMIT 100
            |""".stripMargin
        compareResultsAgainstVanillaSpark(sql, true, { _ => })
    }

    // Collapse project if scan is fallback and the outer project is cheap or fallback.
    Seq("true", "false").foreach {
      flag =>
        withSQLConf(
          GlutenConfig.COLUMNAR_PROJECT_ENABLED.key -> flag,
          GlutenConfig.COLUMNAR_BATCHSCAN_ENABLED.key -> "false") {
          runQueryAndCompare("SELECT l_orderkey, input_file_name() as name FROM lineitem") {
            df =>
              val plan = df.queryExecution.executedPlan
              assert(collect(plan) { case f: ProjectExecTransformer => f }.isEmpty)
              assert(collect(plan) { case f: ProjectExec => f }.size == 1)
          }
        }
    }
  }

  test("input_file_name() with BHJ build-side LocalRelation must return real path") {
    withTempPath {
      path =>
        Seq(("event_a", 1001L, "param1"))
          .toDF("event", "device_id", "params")
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("event_log")

        withSQLConf(
          "spark.sql.autoBroadcastJoinThreshold" -> "10MB",
          "spark.sql.adaptive.enabled" -> "true"
        ) {
          val sql =
            """
              |SELECT  a.event,
              |        a.params,
              |        a.device_id,
              |        input_file_name() AS fname
              |FROM    event_log a
              |JOIN
              |        (
              |            SELECT  'event_a' AS envent,
              |                    1001 AS device_id
              |        ) b
              |ON      a.event     = b.envent
              |AND     a.device_id = b.device_id
              |""".stripMargin

          compareResultsAgainstVanillaSpark(sql, true, { _ => })

          val df = spark.sql(sql)
          val rows = df.collect()
          assert(rows.nonEmpty, "Join should match at least one row")
          rows.foreach {
            r =>
              val fname = r.getAs[String]("fname")
              assert(fname != null && fname.nonEmpty)
              assert(fname.contains(path.getName))
          }
        }
    }
  }

  test("array insert") {
    withTempPath {
      path =>
        Seq[Seq[Integer]](Seq(1, null, 5, 4), Seq(5, -1, 8, 9, -7, 2), Seq.empty, null)
          .toDF("value")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("array_tbl")

        Seq("true", "false").foreach {
          legacyNegativeIndex =>
            withSQLConf("spark.sql.legacy.negativeIndexInArrayInsert" -> legacyNegativeIndex) {
              runQueryAndCompare("""
                                   |select
                                   |  array_insert(value, 1, 0), array_insert(value, 10, 0),
                                   |  array_insert(value, -1, 0), array_insert(value, -10, 0)
                                   |from array_tbl
                                   |""".stripMargin) {
                checkGlutenPlan[ProjectExecTransformer]
              }
            }
        }
    }
  }

  test("internal function: AtLeastNNonNulls") {
    // AtLeastNNonNulls is called by drop DataFrameNafunction
    withTempPath {
      path =>
        val input = Seq[(String, java.lang.Integer, java.lang.Double)](
          ("Bob", 16, 176.5),
          ("Alice", null, 164.3),
          ("David", 60, null),
          ("Nina", 25, Double.NaN),
          ("Amy", null, null),
          (null, null, null)
        ).toDF("name", "age", "height")
        val rows = input.collect()
        input.write.parquet(path.getCanonicalPath)

        val df = spark.read.parquet(path.getCanonicalPath).na.drop(2, Seq("age", "height"))
        checkAnswer(df, rows(0) :: Nil)
        checkGlutenPlan[FilterExecTransformer](df)
    }
  }

  test("try_cast") {
    withTempView("try_cast_table") {
      withTempPath {
        path =>
          Seq[String]("123456", "000A1234")
            .toDF("str")
            .write
            .parquet(path.getCanonicalPath)
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("try_cast_table")
          runQueryAndCompare("select try_cast(str as bigint) from try_cast_table") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCompare("select try_cast(str as double) from try_cast_table") {
            checkGlutenPlan[ProjectExecTransformer]
          }
      }
    }
    runQueryAndCompare("select try_cast(' 123 ' AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast('2147483648' AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast('12a34' AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast('2023-08-21 ' AS date)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast(' true' AS boolean)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast('null' AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast('on' AS BOOLEAN)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast(128 AS DECIMAL(2, 0))") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast(128 AS TINYINT)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast(9223372036854775807 AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare("select try_cast('123.0' AS INT)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("cast") {
    withTempView("cast_table") {
      withTempPath {
        path =>
          Seq[String]("123456", "000A1234")
            .toDF("str")
            .write
            .parquet(path.getCanonicalPath)
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("cast_table")
          runQueryAndCheck("select cast(str as bigint) from cast_table") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck("select cast(str as double) from cast_table") {
            checkGlutenPlan[ProjectExecTransformer]
          }
      }
    }
    runQueryAndCheck("select cast(' 123 ' AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast('2147483648' AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast('12a34' AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast('2023-08-21 ' AS date)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(' true' AS boolean)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast('null' AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast('on' AS BOOLEAN)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(128 AS DECIMAL(2, 0))") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(128 AS TINYINT)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(9223372036854775807 AS int)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast('123.0' AS INT)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Cast Array as Array[String]
    runQueryAndCheck("select cast(array(1, null) AS array<string>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array(1L, null) AS array<string>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array(1.1d, null) AS array<string>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array(false, null) AS array<string>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array(date'2024-01-01') AS array<string>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck(
      "select cast(array(timestamp'2024-01-01 12:00:00') AS array<string>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Cast Array[String] to Array
    runQueryAndCheck(
      "select cast(array('123', '-98', 'abc', null) AS array<tinyint>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck(
      "select cast(array('123', '-98', 'abc', null) AS array<smallint>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array('123', '-98', 'abc', null) AS array<int>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array('123', '-98', 'abc', null) AS array<bigint>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck(
      "select cast(array('123e-2', '-234.548', 'xyz', null) AS array<float>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck(
      "select cast(array('123e-2', '-234.548', 'xyz', null) AS array<double>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck(
      """
        |select
        |  cast(
        |    array('2023-01-01 12:00:00', '2023-01-02 12:00:00', 'def', null)
        |      AS array<timestamp>)
        |""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck(
      "select cast(array('2024-01-01', '2024-01-02', 'uvw', null) AS array<date>)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Cast Array as String
    withTempView("cast_table") {
      withTempPath {
        path =>
          Seq[Array[String]](Array("a", null), Array(), null)
            .toDF("c1")
            .write
            .parquet(path.getCanonicalPath)
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("cast_table")
          runQueryAndCheck("select cast(c1 as string) from cast_table") {
            checkGlutenPlan[ProjectExecTransformer]
          }
      }
    }
    runQueryAndCheck("select cast(array(1, 2) AS string)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array(1L, null) AS string)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array(1.1d, null) AS string)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array(false, null) AS string)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array(date'2024-01-01') AS string)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck("select cast(array(timestamp'2024-01-01 12:00:00') AS string)") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Cast Map
    withTempView("byte_map_tbl") {
      withTempPath {
        path =>
          Seq[Map[Byte, Byte]](
            Map(0.toByte -> 1.toByte, 2.toByte -> 3.toByte, 4.toByte -> 0.toByte))
            .toDF("c1")
            .write
            .parquet(path.getCanonicalPath)

          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("byte_map_tbl")

          runQueryAndCheck(
            "select cast(c1 as map<tinyint, double>) from byte_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck(
            "select cast(c1 as map<double, tinyint>) from byte_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck(
            "select cast(c1 as map<tinyint, string>) from byte_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck(
            "select cast(c1 as map<string, tinyint>) from byte_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck(
            "select cast(c1 as map<tinyint, boolean>) from byte_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
      }
    }

    withTempView("small_int_map_tbl") {
      withTempPath {
        path =>
          Seq[Map[Short, Short]](
            Map(
              1000.toShort -> 1001.toShort,
              1002.toShort -> 1003.toShort,
              1004.toShort -> 0.toShort))
            .toDF("c1")
            .write
            .parquet(path.getCanonicalPath)

          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("small_int_map_tbl")

          runQueryAndCheck(
            "select cast(c1 as map<smallint, double>) from small_int_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck(
            "select cast(c1 as map<double, smallint>) from small_int_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck(
            "select cast(c1 as map<smallint, string>) from small_int_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck(
            "select cast(c1 as map<string, smallint>) from small_int_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck(
            "select cast(c1 as map<smallint, boolean>) from small_int_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
      }
    }

    withTempView("int_map_tbl") {
      withTempPath {
        path =>
          Seq[Map[Int, String]](Map(100 -> "101", 102 -> "103", 104 -> "xyz"))
            .toDF("c1")
            .write
            .parquet(path.getCanonicalPath)

          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("int_map_tbl")

          runQueryAndCheck("select cast(c1 as map<double, int>) from int_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck("select cast(c1 as map<string, string>) from int_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
      }
    }

    withTempView("float_map_tbl") {
      withTempPath {
        path =>
          Seq[Map[Float, String]](Map(1.0f -> "2.0", -3.0f -> "40e-1", 5.0f -> "xyz"))
            .toDF("c1")
            .write
            .parquet(path.getCanonicalPath)

          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("float_map_tbl")

          runQueryAndCheck("select cast(c1 as map<float, float>) from float_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck(
            "select cast(c1 as map<string, string>) from float_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
      }
    }

    runQueryAndCheck("""
                       |select
                       |  cast(
                       |    map(
                       |      timestamp '2023-01-01 12:00:00', '2023-01-01 13:00:00',
                       |      timestamp '2023-01-02 12:00:00', 'xyz')
                       |    as map<string, timestamp>)
                       |""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCheck(
      """
        |select
        |  cast(
        |    map(date '2024-01-01', '2024-01-02', date '2024-02-01', 'xyz')
        |      as map<string, date>)
        |""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    // Cast struct
    withTempView("struct_tbl") {
      val structData = Seq(
        Row(
          Row(
            Seq("123", "456.7", "2023-01-01 12:00:00", "2024-01-01"),
            Map(1.toByte -> 2.toShort, 3.toByte -> 4.toShort),
            Row(
              123.0,
              456.1f,
              0
            )
          )))

      val structSchema = new StructType().add(
        "c1",
        new StructType()
          .add("a", ArrayType(StringType))
          .add("b", MapType(ByteType, ShortType))
          .add("c", new StructType().add("x", DoubleType).add("y", FloatType).add("z", IntegerType))
      )
      withTempPath {
        path =>
          spark
            .createDataFrame(spark.sparkContext.parallelize(structData), structSchema)
            .write
            .parquet(path.getCanonicalPath)

          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("struct_tbl")

          runQueryAndCheck("""
                             |select
                             |  cast(
                             |    c1 as
                             |      struct<
                             |        a: array<bigint>,
                             |        b: map<smallint, int>,
                             |        c: struct<x: string, y: string, z:boolean>>)
                             |from struct_tbl
                             |""".stripMargin) {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck("""
                             |select
                             |  cast(
                             |    c1 as
                             |      struct<
                             |        a: array<double>,
                             |        b: map<int, bigint>,
                             |        c: struct<x: int, y: boolean, z:string>>)
                             |from struct_tbl
                             |""".stripMargin) {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck("""
                             |select
                             |  cast(
                             |    c1 as
                             |      struct<
                             |        a: array<timestamp>,
                             |        b: map<bigint, boolean>,
                             |        c: struct<x: tinyint, y: smallint, z:double>>)
                             |from struct_tbl
                             |""".stripMargin) {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCheck("""
                             |select
                             |  cast(
                             |    c1 as
                             |      struct<
                             |        a: array<date>,
                             |        b: map<string, double>,
                             |        c: struct<x: int, y: bigint, z:float>>)
                             |from struct_tbl
                             |""".stripMargin) {
            checkGlutenPlan[ProjectExecTransformer]
          }
      }
    }
  }

  test("equal_null") {
    Seq[(Integer, Integer)]().toDF("a", "b")
    withTempPath {
      path =>
        Seq[(Integer, Integer)](
          (null, 8),
          (8, 8)
        )
          .toDF("val1", "val2")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select equal_null(val1, val2) from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("get_array_struct_fields") {
    withTempPath {
      path =>
        val df = Seq(
          Seq((100, "foo"), (200, "bar"), (300, null)),
          Seq((400, "baz"), (500, "qux"))
        ).toDF("items")
        df.write.mode("overwrite").parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")

        runQueryAndCompare("""
                             |SELECT
                             |  items._1 AS item_ids,
                             |  items._2 AS item_values
                             |FROM view
        """.stripMargin) {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }
  test("current_timestamp") {
    // current_timestamp() is folded to a wall-clock literal by ComputeCurrentTime (an always-on
    // optimizer batch that excludedRules cannot suppress). Each run captures a different instant,
    // so result comparison across two executions always fails. Skip result comparison but still
    // assert that the Project offloads natively.
    runQueryAndCompare(
      "SELECT l_orderkey, current_timestamp() from lineitem limit 1",
      compareResult = false) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("now") {
    // now() is an alias for current_timestamp() -- same constant-folding behaviour.
    runQueryAndCompare(
      "SELECT l_orderkey, now() from lineitem limit 1",
      compareResult = false) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("localtimestamp with validation enabled") {
    // localtimestamp() is folded to a TimestampNTZType literal by ComputeCurrentTime. With
    // validation enabled, any Project whose output contains TimestampNTZ falls back to JVM.
    // The Project falls back at the top of the plan (above the one VeloxColumnarToRow), so
    // the extra-transition count is 0 (1 ColumnarToRow - 1 baseline = 0).
    withSQLConf(
      "spark.gluten.sql.columnar.backend.velox.enableTimestampNtzValidation" -> "true"
    ) {
      val df = spark.sql("SELECT l_orderkey, localtimestamp() from lineitem limit 1")
      checkFallbackOperators(df, 0)
      df.collect()
    }
  }

  test("localtimestamp with validation disabled") {
    // With validation disabled, scans on TimestampNTZ columns are allowed natively. For
    // localtimestamp(), the expression constant-folds to a TimestampNTZType literal in the
    // Project; Gluten only permits native Projects when NTZ appears in Hour(ntz_col), so
    // this Project still falls back -- same extra-transition count as the validation-enabled case.
    withSQLConf(
      "spark.gluten.sql.columnar.backend.velox.enableTimestampNtzValidation" -> "false"
    ) {
      val df = spark.sql("SELECT l_orderkey, localtimestamp() from lineitem limit 1")
      checkFallbackOperators(df, 0)
      df.collect()
    }
  }

  test("str_to_map with MAP_KEY_DEDUP_POLICY EXCEPTION") {
    withTempPath {
      path =>
        Seq("a:1,b:2,c:3", "x:10,y:20", "single:99")
          .toDF("s")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("str_to_map_tbl")
        log.info("Testing str_to_map offloading with MAP_KEY_DEDUP_POLICY set to EXCEPTION")

        withSQLConf(
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.EXCEPTION.toString) {
          // Explicit delimiters
          runQueryAndCompare("SELECT s, str_to_map(s, ',', ':') FROM str_to_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          // Default delimiters (, and :)
          runQueryAndCompare("SELECT s, str_to_map(s) FROM str_to_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
        }
    }
  }

  test("str_to_map with MAP_KEY_DEDUP_POLICY LAST_WIN") {
    // Velox's str_to_map honors throw_exception_on_duplicate_map_keys, which Gluten derives
    // from spark.sql.mapKeyDedupPolicy, so LAST_WIN no longer needs to fall back. Under
    // LAST_WIN a repeated key keeps the position of its first occurrence and takes the last
    // value. Entries without a key/value delimiter carry a NULL value and take part in
    // deduplication as well.
    withTempPath {
      path =>
        Seq("a:1,b:2,a:3", "x:10,x:20,x:30", "k,k", "k:1,k", "a:1,b:2,c:3")
          .toDF("s")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("str_to_map_tbl")

        withSQLConf(
          SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
          runQueryAndCompare("SELECT s, str_to_map(s, ',', ':') FROM str_to_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          runQueryAndCompare("SELECT s, str_to_map(s) FROM str_to_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
          // Pin the entry order, which map equality ignores.
          runQueryAndCompare(
            "SELECT s, map_keys(str_to_map(s, ',', ':')) FROM str_to_map_tbl") {
            checkGlutenPlan[ProjectExecTransformer]
          }
        }
    }
  }

  // Casting the keys to strings tells -0.0 from 0.0, which map equality does not.
  private def checkMapKeysOfNegativeZero(): Unit = {
    withTempPath {
      path =>
        Seq((-0.0d, 0.0d)).toDF("a", "b").write.parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("map_key_tbl")
        Seq(
          "map(a, 1, b, 2)",
          "map_from_arrays(array(a, b), array(1, 2))",
          "map_from_entries(array(named_struct('k', a, 'v', 1), named_struct('k', b, 'v', 2)))",
          "transform_keys(map(1, a, 2, b), (k, v) -> v)"
        ).foreach {
          m =>
            runQueryAndCompare(
              s"SELECT transform(map_keys($m), k -> CAST(k AS STRING)), map_values($m) " +
                "FROM map_key_tbl") {
              checkGlutenPlan[ProjectExecTransformer]
            }
        }
    }
  }

  test("map keys -0.0 and 0.0") {
    // Spark 4.0 normalizes -0.0 map keys to 0.0 (SPARK-47563), so LAST_WIN keeps one key. Earlier
    // versions keep two keys.
    withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> SQLConf.MapKeyDedupPolicy.LAST_WIN.toString) {
      checkMapKeysOfNegativeZero()
    }
  }

  testWithMinSparkVersion("map keys -0.0 and 0.0 with disableMapKeyNormalization", "4.0") {
    withSQLConf("spark.sql.legacy.disableMapKeyNormalization" -> "true") {
      checkMapKeysOfNegativeZero()
    }
  }

  test("str_to_map with MAP_KEY_DEDUP_POLICY set in lower case") {
    withTempPath {
      path =>
        Seq("a:1,b:2,a:3")
          .toDF("s")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("str_to_map_tbl")

        withSQLConf(SQLConf.MAP_KEY_DEDUP_POLICY.key -> "exception") {
          val df = sql("SELECT str_to_map(s, ',', ':') FROM str_to_map_tbl")
          checkGlutenPlan[ProjectExecTransformer](df)
          val e = intercept[SparkException] {
            df.collect()
          }
          assert(e.getMessage.contains("Duplicate keys are not allowed"))
        }
    }
  }
}
