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
import org.apache.gluten.config.{GlutenConfig, GlutenCoreConfig, VeloxConfig}
import org.apache.gluten.expression.VeloxDummyExpression
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.utils.ArrowUtil

import org.apache.spark.SparkConf
import org.apache.spark.shuffle.GlutenShuffleUtils
import org.apache.spark.sql.{DataFrame, GlutenQueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, RangePartitioning}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, AQEShuffleReadExec, ColumnarAQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.joins.BaseJoinExec
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.utils.SparkArrowUtil

import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit

import scala.collection.JavaConverters
import scala.collection.JavaConverters._

class MiscOperatorSuite extends VeloxWholeStageTransformerSuite with AdaptiveSparkPlanHelper {
  protected val rootPath: String = getClass.getResource("/").getPath
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  import testImplicits._

  // GLUTEN-13179: Spark 4.2+'s FunctionRegistry rejects the 1-part FunctionIdentifier
  // "velox_dummy_expression" registered in beforeAll (it must be fully qualified), which aborts
  // the suite. Ignore every test on Spark 4.2+ only; with no runnable tests ScalaTest also skips
  // beforeAll/afterAll. Other Spark versions run the suite unchanged.
  override def tags: Map[String, Set[String]] = {
    val inherited = super.tags
    if (matchSparkVersion(Some("4.2"))) {
      inherited ++ testNames.map {
        name => name -> (inherited.getOrElse(name, Set.empty[String]) + "org.scalatest.Ignore")
      }.toMap
    } else {
      inherited
    }
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    createTPCHNotNullTables()
    VeloxDummyExpression.registerFunctions(spark.sessionState.functionRegistry)
  }

  override def afterAll(): Unit = {
    VeloxDummyExpression.unregisterFunctions(spark.sessionState.functionRegistry)
    super.afterAll()
  }

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.files.maxPartitionBytes", "1g")
      .set("spark.sql.shuffle.partitions", "1")
      .set("spark.memory.offHeap.size", "2g")
      .set("spark.unsafe.exceptionOnMemoryLeak", "true")
      .set("spark.sql.autoBroadcastJoinThreshold", "-1")
      .set("spark.sql.sources.useV1SourceList", "avro,parquet,csv")
  }

  test("select_part_column") {
    val df = runQueryAndCompare("select l_shipdate, l_orderkey from lineitem limit 1") {
      df =>
        {
          assert(df.schema.fields.length == 2)
        }
    }
    checkLengthAndPlan(df, 1)
  }

  test("select_as") {
    val df = runQueryAndCompare("select l_shipdate as my_col from lineitem limit 1") {
      df =>
        {
          assert(df.schema.fieldNames(0).equals("my_col"))
        }
    }
    checkLengthAndPlan(df, 1)
  }

  test("where") {
    val df = runQueryAndCompare("select * from lineitem where l_shipdate < '1998-09-02'") { _ => }
    checkLengthAndPlan(df, 59288)
  }

  test("is_null") {
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_comment is null") { _ => }
    assert(df.isEmpty)
    checkLengthAndPlan(df, 0)

    // Struct of array.
    val data =
      Row(Row(Array("a", "b", "c"), null)) ::
        Row(Row(Array("d", "e", "f"), Array(1, 2, 3))) ::
        Row(Row(null, null)) :: Nil

    val schema = new StructType()
      .add(
        "struct",
        new StructType()
          .add("a0", ArrayType(StringType))
          .add("a1", ArrayType(IntegerType)))

    val dataFrame = spark.createDataFrame(JavaConverters.seqAsJavaList(data), schema)

    withTempPath {
      path =>
        dataFrame.write.parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare("select * from view where struct is null") {
          checkGlutenPlan[FileSourceScanExecTransformer]
        }
        runQueryAndCompare("select * from view where struct.a0 is null") {
          checkGlutenPlan[FileSourceScanExecTransformer]
        }
    }
  }

  test("is_null_has_null") {
    val data = Seq(Row(null), Row("data"), Row(null))
    val schema = StructType(Array(StructField("col1", StringType, nullable = true)))
    spark
      .createDataFrame(JavaConverters.seqAsJavaList(data), schema)
      .createOrReplaceTempView("temp_test_is_null")
    val df = runQueryAndCompare("select * from temp_test_is_null where col1 is null") { _ => }
    checkLengthAndPlan(df, 2)
  }

  test("is_not_null") {
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem where l_comment is not null " +
        "and l_orderkey = 1") { _ => }
    checkLengthAndPlan(df, 6)

    // Struct of array.
    val data =
      Row(Row(Array("a", "b", "c"), null)) ::
        Row(Row(Array("d", "e", "f"), Array(1, 2, 3))) ::
        Row(Row(null, null)) :: Nil

    val schema = new StructType()
      .add(
        "struct",
        new StructType()
          .add("a0", ArrayType(StringType))
          .add("a1", ArrayType(IntegerType)))

    val dataFrame = spark.createDataFrame(JavaConverters.seqAsJavaList(data), schema)

    withTempPath {
      path =>
        dataFrame.write.parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare("select * from view where struct is not null") {
          checkGlutenPlan[FileSourceScanExecTransformer]
        }
        runQueryAndCompare("select * from view where struct.a0 is not null") {
          checkGlutenPlan[FileSourceScanExecTransformer]
        }
    }
  }

  test("is_null and is_not_null coexist") {
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem where l_comment is null and l_comment is not null") { _ => }
    checkLengthAndPlan(df, 0)
  }

  // TODO: fix on spark-4.0
  test("and pushdown") {
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem where l_orderkey > 2 " +
        "and l_orderkey < 2") { _ => }
    assert(df.isEmpty)
    checkLengthAndPlan(df, 0)
  }

  test("in") {
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey in (1552, 674, 1062)") { _ => }
    checkLengthAndPlan(df, 122)
  }

  test("in_and") {
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey in (1552, 674, 1062) and l_partkey in (1552, 674)") { _ => }
    checkLengthAndPlan(df, 73)
  }

  test("in_or") {
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey in (1552, 674) or l_partkey in (1552, 1062)") { _ => }
    checkLengthAndPlan(df, 122)
  }

  test("in_or_and") {
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey in (1552, 674) or l_partkey in (1552) and l_orderkey > 1") { _ => }
    checkLengthAndPlan(df, 73)

    runQueryAndCompare(
      "select count(1) from lineitem " +
        "where (l_shipmode in ('TRUCK', 'MAIL') or l_shipmode in ('AIR', 'FOB')) " +
        "and l_shipmode in ('RAIL','SHIP')") {
      checkGlutenPlan[FileSourceScanExecTransformer]
    }
  }

  test("in_not") {
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey not in (1552, 674) or l_partkey in (1552, 1062)") { _ => }
    checkLengthAndPlan(df, 60141)
  }

  test("not in") {
    // integral type
    val df = runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey not in (1552, 674, 1062)") {
      checkGlutenPlan[FileSourceScanExecTransformer]
    }
    checkLengthAndPlan(df, 60053)

    val df2 = runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey not in (1552, 674) and l_partkey not in (1062)") {
      checkGlutenPlan[FileSourceScanExecTransformer]
    }
    checkLengthAndPlan(df2, 60053)

    val df3 = runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey not in (1552, 674) and l_partkey != 1062") {
      checkGlutenPlan[FileSourceScanExecTransformer]
    }
    checkLengthAndPlan(df3, 60053)

    // string type
    val df4 =
      runQueryAndCompare("select o_orderstatus from orders where o_orderstatus not in ('O', 'F')") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
    checkLengthAndPlan(df4, 363)

    // bool type
    withTable("t") {
      sql("create table t (id int, b boolean) using parquet")
      sql("insert into t values (1, true), (2, false), (3, null)")
      runQueryAndCompare("select * from t where b not in (true)") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }

      runQueryAndCompare("select * from t where b not in (true, false)") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
    }

    // mix not-in with range
    runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey not in (1552, 674) and l_partkey >= 1552") {
      checkGlutenPlan[FileSourceScanExecTransformer]
    }

    // mix not-in with in
    runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey not in (1552, 674) and l_partkey in (1552)") {
      checkGlutenPlan[FileSourceScanExecTransformer]
    }

    // not-in with or relation
    runQueryAndCompare(
      "select l_orderkey from lineitem " +
        "where l_partkey not in (1552, 674) or l_partkey in (1552)") {
      checkGlutenPlan[FileSourceScanExecTransformer]
    }
  }

  test("coalesce") {
    var df = runQueryAndCompare(
      "select l_orderkey, coalesce(l_comment, 'default_val') " +
        "from lineitem limit 5") { _ => }
    checkLengthAndPlan(df, 5)
    df = runQueryAndCompare(
      "select l_orderkey, coalesce(null, l_comment, 'default_val') " +
        "from lineitem limit 5") { _ => }
    checkLengthAndPlan(df, 5)
    df = runQueryAndCompare(
      "select l_orderkey, coalesce(null, null, l_comment) " +
        "from lineitem limit 5") { _ => }
    checkLengthAndPlan(df, 5)
    df = runQueryAndCompare(
      "select l_orderkey, coalesce(null, null, 1, 2) " +
        "from lineitem limit 5") { _ => }
    checkLengthAndPlan(df, 5)
    df = runQueryAndCompare(
      "select l_orderkey, coalesce(null, null, null) " +
        "from lineitem limit 5") { _ => }
    checkLengthAndPlan(df, 5)
  }

  test("coalesce validation") {
    withTempPath {
      path =>
        val data = "2019-09-09 01:02:03.456789"
        val df = Seq(data).toDF("strTs").selectExpr(s"CAST(strTs AS TIMESTAMP_NTZ) AS ts")
        df.coalesce(1).write.format("parquet").save(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).collect
    }
  }

  test("groupby") {
    val df = runQueryAndCompare(
      "select l_orderkey, sum(l_partkey) as sum from lineitem " +
        "where l_orderkey < 3 group by l_orderkey") { _ => }
    checkLengthAndPlan(df, 2)
  }

  test("group sets") {
    runQueryAndCompare(
      "select l_orderkey, l_partkey, sum(l_suppkey) from lineitem " +
        "where l_orderkey < 3 group by ROLLUP(l_orderkey, l_partkey) " +
        "order by l_orderkey, l_partkey ") { _ => }
  }

  test("orderby") {
    val df = runQueryAndCompare(
      "select l_suppkey from lineitem " +
        "where l_orderkey < 3 order by l_partkey") { _ => }
    checkLengthAndPlan(df, 7)
  }

  test("orderby expression") {
    val df = runQueryAndCompare(
      "select l_suppkey from lineitem " +
        "where l_orderkey < 3 order by l_partkey / 2 ") { _ => }
    checkLengthAndPlan(df, 7)
  }

  test("orderby complex type with nested nulls") {
    withTempView("t") {
      spark
        .sql("""select * from values
               |  (1, array(1), named_struct('x', 1)),
               |  (2, array(cast(null as int)), named_struct('x', cast(null as int))),
               |  (3, array(0), named_struct('x', 0)),
               |  (4, null, null) as t(id, a, s)""".stripMargin)
        .repartition(2)
        .createOrReplaceTempView("t")
      // Spark orders nested nulls as the smallest value regardless of NULLS FIRST/LAST, which only
      // applies to top-level nulls. Velox applies the sort key's null order to nested values.
      Seq("a", "s").foreach {
        key =>
          Seq("asc nulls last", "desc nulls first").foreach {
            order =>
              runQueryAndCompare(s"select id from t order by $key $order", noFallBack = false) {
                df => assert(getExecutedPlan(df).exists(_.isInstanceOf[SortExec]))
              }
              runQueryAndCompare(
                s"select id, rank() over (order by $key $order) from t",
                noFallBack = false) {
                df => assert(getExecutedPlan(df).exists(_.isInstanceOf[WindowExec]))
              }
          }
          Seq("asc nulls first", "desc nulls last").foreach {
            order =>
              runQueryAndCompare(s"select id from t order by $key $order") {
                checkGlutenPlan[SortExecTransformer]
              }
          }
      }
    }
  }

  test("window expression") {
    runQueryAndCompare(
      "select max(l_partkey) over" +
        " (partition by l_suppkey order by l_commitdate" +
        " RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) from lineitem ") {
      df =>
        checkSparkPlan[WindowExecTransformer](df)
        assert(
          getExecutedPlan(df).collect {
            case s: SortExecTransformer if !s.global => s
          }.size == 1
        )
    }

    runQueryAndCompare(
      "select max(l_partkey) over" +
        " (partition by l_suppkey order by l_orderkey" +
        " RANGE BETWEEN 1 PRECEDING AND CURRENT ROW), " +
        "min(l_comment) over" +
        " (partition by l_suppkey order by l_linenumber" +
        " RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) from lineitem ") {
      checkSparkPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select max(l_partkey) over" +
        " (partition by l_suppkey order by l_orderkey" +
        " RANGE BETWEEN CURRENT ROW AND 2 FOLLOWING) from lineitem ") {
      checkSparkPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select max(l_partkey) over" +
        " (partition by l_suppkey order by l_orderkey" +
        " RANGE BETWEEN 6 PRECEDING AND CURRENT ROW) from lineitem ") {
      checkSparkPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select max(l_partkey) over" +
        " (partition by l_suppkey order by l_orderkey" +
        " RANGE BETWEEN 6 PRECEDING AND 2 FOLLOWING) from lineitem ") {
      checkSparkPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select max(l_partkey) over" +
        " (partition by l_suppkey order by l_orderkey" +
        " RANGE BETWEEN 6 PRECEDING AND 3 PRECEDING) from lineitem ") {
      checkSparkPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select max(l_partkey) over" +
        " (partition by l_suppkey order by l_orderkey" +
        " RANGE BETWEEN 3 FOLLOWING AND 6 FOLLOWING) from lineitem ") {
      checkSparkPlan[WindowExecTransformer]
    }

    // DecimalType as order by column is not supported
    runQueryAndCompare(
      "select min(l_comment) over" +
        " (partition by l_suppkey order by l_discount" +
        " RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) from lineitem ") {
      checkSparkPlan[WindowExec]
    }

    runQueryAndCompare(
      "select ntile(4) over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select row_number() over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select rank() over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select dense_rank() over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") { _ => }

    runQueryAndCompare(
      "select percent_rank() over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") { _ => }

    runQueryAndCompare(
      "select cume_dist() over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") { _ => }

    runQueryAndCompare(
      "select l_suppkey, l_orderkey, nth_value(l_orderkey, 2) over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select l_suppkey, l_orderkey, nth_value(l_orderkey, 2) IGNORE NULLS over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select sum(l_partkey + 1) over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select max(l_partkey) over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select min(l_partkey) over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select avg(l_partkey) over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select lag(l_orderkey) over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    runQueryAndCompare(
      "select lead(l_orderkey) over" +
        " (partition by l_suppkey order by l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    // Test same partition/ordering keys.
    runQueryAndCompare(
      "select avg(l_partkey) over" +
        " (partition by l_suppkey order by l_suppkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }

    // Test overlapping partition/ordering keys.
    runQueryAndCompare(
      "select avg(l_partkey) over" +
        " (partition by l_suppkey order by l_suppkey, l_orderkey) from lineitem ") {
      checkGlutenPlan[WindowExecTransformer]
    }
  }

  // `VeloxWholeStageTransformerSuite` calls `disableFallbackCheck`, which makes the `noFallBack`
  // parameter of `runQueryAndCompare` a silent no-op, so the tests below assert on the
  // executed plan instead (`checkNoNativeUpper`).
  test("GLUTEN-14117: blacklisting upper keeps a case-insensitive join on non-ASCII keys") {
    // Velox's upper() maps each code point to one code point, while Spark's maps the German
    // sharp s (U+00DF) to "SS". Natively, 'straße' and 'STRASSE' therefore stop being equal after
    // upper(), and a join keyed on upper() silently drops the matching row.
    withTable("t1", "t2") {
      sql("create table t1 (tag_name string) using parquet")
      // scalastyle:off nonascii
      sql("insert into t1 values ('straße'), ('plain')")
      // scalastyle:on
      sql("create table t2 (aspect_name string) using parquet")
      sql("insert into t2 values ('STRASSE'), ('PLAIN')")

      withSQLConf(
        GlutenConfig.EXPRESSION_BLACK_LIST.key -> "upper",
        GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "true") {
        runQueryAndCompare(
          "select t1.tag_name, t2.aspect_name from t1 join t2 " +
            "on upper(t1.tag_name) = upper(t2.aspect_name)"
        )(checkNoNativeUpper)
      }
    }
  }

  test("GLUTEN-14117: blacklisting upper keeps them out of V1 scan data filters") {
    // The V1 counterpart of the V2 test below: `FileSourceScanExecTransformer` evaluates the data
    // filters it is given natively, so an upper() filter must not be pushed into it.
    withTempPath {
      path =>
        // scalastyle:off nonascii
        Seq("straße", "plain").toDF("tag_name").write.parquet(path.getCanonicalPath)
        // scalastyle:on
        withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "upper") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("v1_tbl")
          runQueryAndCompare("select tag_name from v1_tbl where upper(tag_name) = 'STRASSE'") {
            df =>
              assert(
                getExecutedPlan(df).exists(_.isInstanceOf[FileSourceScanExec]) ||
                  getExecutedPlan(df).exists(_.isInstanceOf[FileSourceScanExecTransformer]),
                s"Expect a V1 file scan in executedPlan:\n${getExecutedPlan(df)}"
              )
              checkNoNativeUpper(df)
          }
        }
    }
  }

  test("GLUTEN-14117: blacklisting upper keeps them out of V2 scan data filters") {
    // A native scan evaluates the data filters it is given, so an upper() filter must not
    // be pushed down. A V2 file scan keeps those filters in `BatchScanExec.scan` or in its transformer.
    withTempPath {
      path =>
        // scalastyle:off nonascii
        Seq("straße", "plain").toDF("tag_name").write.parquet(path.getCanonicalPath)
        // scalastyle:on
        // This suite pins parquet to the V1 source; read it through V2 instead.
        withSQLConf(
          "spark.sql.sources.useV1SourceList" -> "avro,csv",
          GlutenConfig.EXPRESSION_BLACK_LIST.key -> "upper") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("v2_tbl")
          runQueryAndCompare("select tag_name from v2_tbl where upper(tag_name) = 'STRASSE'") {
            df =>
              assert(
                getExecutedPlan(df).exists {
                  case _: BatchScanExec | _: BatchScanExecTransformerBase => true
                  case _ => false
                },
                s"Expect a V2 scan in executedPlan:\n${getExecutedPlan(df)}"
              )
              checkNoNativeUpper(df)
          }
        }
    }
  }

  test("df.count()") {
    val df = runQueryAndCompare("select * from lineitem limit 1") { _ => }
    checkLengthAndPlan(df, 1)
  }

  test("union_all two tables") {
    runQueryAndCompare("""
                         |select count(orderkey) from (
                         | select l_orderkey as orderkey from lineitem
                         | union all
                         | select o_orderkey as orderkey from orders
                         |);
                         |""".stripMargin) {
      df =>
        {
          assert(
            getExecutedPlan(df).exists(
              plan => plan.find(_.isInstanceOf[ColumnarUnionExec]).isDefined))
        }
    }
  }

  test("union_all three tables") {
    runQueryAndCompare("""
                         |select count(orderkey) from (
                         | select l_orderkey as orderkey from lineitem
                         | union all
                         | select o_orderkey as orderkey from orders
                         | union all
                         | (select o_orderkey as orderkey from orders limit 100)
                         |);
                         |""".stripMargin) {
      df =>
        {
          getExecutedPlan(df).exists(plan => plan.find(_.isInstanceOf[ColumnarUnionExec]).isDefined)
        }
    }
  }

  test("native union_all with two level union keeps distinct output columns") {
    withTempView("union_src_a", "union_src_b", "union_src_c") {
      Seq(
        ("valueA", "value1", "value11", "value111"),
        ("valueA", "value2", "value22", "value222")
      ).toDF("col1", "col2", "col3", "col4")
        .createOrReplaceTempView("union_src_a")
      Seq(
        ("valueB", "value3", "value33", "value333"),
        ("valueB", "value4", "value44", "value444")
      ).toDF("col1", "col2", "col3", "col4")
        .createOrReplaceTempView("union_src_b")

      withSQLConf(GlutenConfig.NATIVE_UNION_ENABLED.key -> "true") {
        compareDfResultsAgainstVanillaSpark(
          () =>
            spark.sql("""
                        |with deduplicated_data as (
                        |  select col1, col2, col3, col4
                        |  from (
                        |    select
                        |      u.col1,
                        |      u.col2,
                        |      u.col3,
                        |      u.col4,
                        |      row_number() over (partition by u.col2 order by u.col5 desc) as rn
                        |    from (
                        |      select col1, col2, col3, col4, 98 as col5 from union_src_a
                        |      union all
                        |      select col1, col2, col3, col4, 100 as col5 from union_src_b
                        |    ) u
                        |  ) t
                        |  where t.rn = 1
                        |)
                        |select col1, col2, col3, col4
                        |from deduplicated_data
                        |where col1 != 'valueC'
                        |union all
                        |select col1, col2, col3, col4
                        |from deduplicated_data
                        |where col1 = 'valueC'
                        |""".stripMargin),
          compareResult = true,
          checkGlutenPlan[UnionExecTransformer]
        )
      }
    }
  }

  test("union two tables") {
    runQueryAndCompare("""
                         |select count(orderkey) from (
                         | select l_orderkey as orderkey from lineitem
                         | union
                         | select o_orderkey as orderkey from orders
                         |);
                         |""".stripMargin) {
      df =>
        {
          getExecutedPlan(df).exists(plan => plan.find(_.isInstanceOf[ColumnarUnionExec]).isDefined)
        }
    }
  }

  test("test 'select global/local limit'") {
    runQueryAndCompare("""
                         |select * from (
                         | select * from lineitem limit 10
                         |) where l_suppkey != 0 limit 100;
                         |""".stripMargin) {
      checkGlutenPlan[LimitExecTransformer]
    }
  }

  test("bool scan") {
    withTempPath {
      path =>
        Seq(true, false, true, true, false, false)
          .toDF("a")
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare("SELECT a from view") {
          checkGlutenPlan[FileSourceScanExecTransformer]
        }
    }
  }

  test("hash") {
    withTempView("t") {
      Seq[(Integer, String)]((1, "a"), (2, null), (null, "b"))
        .toDF("a", "b")
        .createOrReplaceTempView("t")
      runQueryAndCompare("select hash(a, b) from t") {
        checkGlutenPlan[ProjectExecTransformer]
      }
      runQueryAndCompare("select xxhash64(a, b) from t") {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("decimal abs") {
    runQueryAndCompare("""
                         |select abs(cast (l_quantity * (-1.0) as decimal(12, 2))),
                         |abs(cast (l_quantity * (-1.0) as decimal(22, 2))),
                         |abs(cast (l_quantity as decimal(12, 2))),
                         |abs(cast (l_quantity as decimal(12, 2))) from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
    withTempPath {
      path =>
        Seq(-3099.270000, -3018.367500, -2833.887500, -1304.180000, -1263.289167, -1480.093333)
          .toDF("a")
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare("SELECT abs(cast (a as decimal(19, 6))) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("nested decimal arithmetics") {
    runQueryAndCompare("""
                         |SELECT
                         |  l_orderkey,
                         |  SUM(
                         |    (l_extendedprice * (1 - l_discount)) +
                         |    (l_extendedprice * (1 - l_discount) * 0.05)
                         |  ) AS total_revenue_with_tax
                         |FROM
                         |  lineitem
                         |GROUP BY
                         |  l_orderkey
                         |ORDER BY
                         |  l_orderkey
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
  }

  test("Cast double to decimal") {
    val d = 0.034567890
    val df = Seq(d, d, d, d, d, d, d, d, d, d).toDF("DecimalCol")
    val result = df
      .select($"DecimalCol".cast(DecimalType(38, 33)))
      .select(col("DecimalCol"))
      .agg(avg($"DecimalCol"))
    // Double precision loss:
    // https://github.com/facebookincubator/velox/pull/6051#issuecomment-1731028215.
    // assert(result.collect()(0).get(0).toString.equals("0.0345678900000000000000000000000000000"))
    assert((result.collect()(0).get(0).toString.toDouble - d).abs < 0.00000000001)
    checkGlutenPlan[HashAggregateExecTransformer](result)
  }

  test("orc scan") {
    val df = spark.read
      .format("orc")
      .load("../cpp/velox/benchmarks/data/bm_lineitem/orc/lineitem.orc")
    df.createOrReplaceTempView("lineitem_orc")
    runQueryAndCompare("select l_orderkey from lineitem_orc") {
      df =>
        {
          assert(
            getExecutedPlan(df).count(
              plan => {
                plan.isInstanceOf[BatchScanExecTransformer]
              }) == 1)
        }
    }
  }

  test("combine small batches before shuffle") {
    val minBatchSize = 15
    withSQLConf(
      VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_INPUT.key -> "true",
      GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "2",
      VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_INPUT_MIN_SIZE.key -> s"$minBatchSize"
    ) {
      val df = runQueryAndCompare(
        "select l_orderkey, sum(l_partkey) as sum from lineitem " +
          "where l_orderkey < 100 group by l_orderkey") { _ => }
      checkLengthAndPlan(df, 27)
      val ops = collect(df.queryExecution.executedPlan) { case p: VeloxResizeBatchesExec => p }
      assert(ops.size == 1)
      val op = ops.head
      val metrics = op.metrics
      assert(metrics("numInputRows").value == 27)
      assert(metrics("numInputBatches").value == 14)
      assert(metrics("numOutputRows").value == 27)
      assert(metrics("numOutputBatches").value == 2)
    }

    withSQLConf(
      VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_INPUT.key -> "true",
      GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "2"
    ) {
      val df = runQueryAndCompare(
        "select l_orderkey, sum(l_partkey) as sum from lineitem " +
          "where l_orderkey < 100 group by l_orderkey") { _ => }
      checkLengthAndPlan(df, 27)
      val ops = collect(df.queryExecution.executedPlan) { case p: VeloxResizeBatchesExec => p }
      assert(ops.size == 1)
      val op = ops.head
      val metrics = op.metrics
      assert(metrics("numInputRows").value == 27)
      assert(metrics("numInputBatches").value == 14)
      assert(metrics("numOutputRows").value == 27)
      assert(metrics("numOutputBatches").value == 14)
    }
  }

  test("test OneRowRelation") {
    val testCases = Seq(
      "SELECT 1" -> Seq(Row(1)),
      "SELECT 'x', 42, CAST(NULL AS INT)" -> Seq(Row("x", 42, null)),
      "SELECT (SELECT 1)" -> Seq(Row(1)),
      "SELECT (SELECT 1), (SELECT 1)" -> Seq(Row(1, 1)),
      "SELECT 1 UNION ALL SELECT 2" -> Seq(Row(1), Row(2))
    )

    def checkOneRowRelation(query: String, expected: Seq[Row]): Unit = {
      val df = sql(query)
      GlutenQueryTest.checkAnswer(df, expected, checkToRDD = false)
      assert(df.schema.size == expected.head.size)

      val plan = df.queryExecution.executedPlan
      if (spark.sessionState.conf.adaptiveExecutionEnabled) {
        assert(find(plan)(_.isInstanceOf[AdaptiveSparkPlanExec]).isDefined)
      } else {
        assert(find(plan)(_.isInstanceOf[AdaptiveSparkPlanExec]).isEmpty)
      }
      if (isSparkVersionGE("4.1")) {
        assert(find(plan)(_.getClass.getSimpleName == "OneRowRelationExec").isEmpty)
        val nativeRelations = collect(plan) {
          case relation: OneRowRelationExecTransformer => relation
        }
        assert(nativeRelations.nonEmpty)
        nativeRelations.foreach {
          relation =>
            assert(relation.output.isEmpty)
            val readRel = relation.transform(new SubstraitContext).root.toProtobuf.getRead
            assert(readRel.getBaseSchema.getNamesCount == 0)
            assert(readRel.getBaseSchema.getStruct.getTypesCount == 0)
            assert(!readRel.hasVirtualTable)
            assert(readRel.hasLocalFiles)
            assert(readRel.getLocalFiles.getItemsCount == 1)
        }
        val nativeStages = collect(plan) {
          case stage: WholeStageTransformer
              if stage.find(_.isInstanceOf[OneRowRelationExecTransformer]).isDefined =>
            stage
        }
        assert(nativeStages.nonEmpty)
        assert(nativeStages.forall(_.executeColumnar().getNumPartitions == 1))
        assert(find(plan)(_.isInstanceOf[RowToVeloxColumnarExec]).isEmpty)
        val outputTransitions = collect(plan) {
          case transition: VeloxColumnarToRowExec => transition
        }
        assert(outputTransitions.size == 1)
        assert(outputTransitions.head.metrics("numOutputRows").value == expected.size)
        assert(
          !collect(plan) {
            case node if FallbackTags.nonEmpty(node) => FallbackTags.get(node).reason()
          }
            .exists(_.contains("OneRowRelation")))
      } else {
        assert(find(plan)(_.isInstanceOf[RDDScanExec]).isDefined)
      }
      assert(find(plan)(_.isInstanceOf[ProjectExecTransformer]).isDefined)
    }

    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      Seq("true", "false").foreach {
        codegenEnabled =>
          Seq("true", "false").foreach {
            aqeEnabled =>
              withSQLConf(
                SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegenEnabled,
                SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled,
                SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> aqeEnabled
              ) {
                testCases.foreach { case (query, expected) => checkOneRowRelation(query, expected) }
              }
          }
      }
    }
  }

  test("test OneRowRelation alongside a multi-partition file scan") {
    assume(isSparkVersionGE("4.1"))
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "false",
      SQLConf.FILES_MAX_PARTITION_BYTES.key -> "1k"
    ) {
      withTempPath {
        path =>
          spark.range(0, 24, 1, 3).write.parquet(path.getCanonicalPath)

          withTempView("one_row_mixed_scan") {
            spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("one_row_mixed_scan")

            val scanOnly = sql("SELECT id FROM one_row_mixed_scan")
            scanOnly.collect()
            val scanOnlyNodes = collect(scanOnly.queryExecution.executedPlan) {
              case scan: FileSourceScanExecTransformer => scan
            }
            assert(scanOnlyNodes.size == 1)
            val scanPartitionCount = scanOnlyNodes.head.getPartitions.size
            assert(scanPartitionCount > 1)

            runQueryAndCompare("""
                                 |SELECT scan.id, one.marker
                                 |FROM one_row_mixed_scan scan
                                 |CROSS JOIN (SELECT 7 AS marker) one
                                 |""".stripMargin) {
              df =>
                val rows = df.collect()
                assert(rows.size == 24)
                assert(rows.forall(_.size == 2))
                assert(rows.map(_.getLong(0)).sorted.sameElements(0L until 24L))
                assert(rows.map(_.getLong(0)).sum == 276L)
                assert(rows.forall(_.getInt(1) == 7))

                val plan = df.queryExecution.executedPlan
                assert(find(plan)(_.getClass.getSimpleName == "OneRowRelationExec").isEmpty)
                assert(find(plan)(_.isInstanceOf[OneRowRelationExecTransformer]).isDefined)
                assert(find(plan)(_.isInstanceOf[RowToVeloxColumnarExec]).isEmpty)
                assert(
                  !collect(plan) {
                    case node if FallbackTags.nonEmpty(node) =>
                      FallbackTags.get(node).reason()
                  }
                    .exists(_.contains("OneRowRelation")))

                val scans = collect(plan) { case scan: FileSourceScanExecTransformer => scan }
                assert(scans.size == 1)
                assert(scans.head.getPartitions.size == scanPartitionCount)
            }
          }
      }
    }
  }

  test("test OneRowRelation with native union") {
    assume(isSparkVersionGE("4.1"))
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "false",
      GlutenConfig.NATIVE_UNION_ENABLED.key -> "true"
    ) {
      val df = sql("SELECT 1 UNION ALL SELECT 2")
      checkAnswer(df, Seq(Row(1), Row(2)))
      assert(df.count() == 2)

      val plan = df.queryExecution.executedPlan
      assert(plan.find(_.isInstanceOf[UnionExecTransformer]).isDefined)
      assert(plan.find(_.getClass.getSimpleName == "OneRowRelationExec").isEmpty)
      assert(plan.find(_.isInstanceOf[RowToVeloxColumnarExec]).isEmpty)
      val nativeStages = collect(plan) {
        case stage: WholeStageTransformer
            if stage.find(_.isInstanceOf[UnionExecTransformer]).isDefined =>
          stage
      }
      assert(nativeStages.size == 1)
      assert(nativeStages.head.executeColumnar().getNumPartitions == 1)
    }
  }

  test("test OneRowRelation as streamed side of broadcast joins") {
    assume(isSparkVersionGE("4.1"))
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "false"
    ) {
      withTempView("one_row_join_build") {
        spark.range(2).createOrReplaceTempView("one_row_join_build")

        def checkSinglePartitionStream(plan: SparkPlan): Unit = {
          assert(plan.find(_.isInstanceOf[OneRowRelationExecTransformer]).isDefined)
          assert(plan.find(_.isInstanceOf[RowToVeloxColumnarExec]).isEmpty)
          val nativeStages = collect(plan) {
            case stage: WholeStageTransformer
                if stage.find(_.isInstanceOf[OneRowRelationExecTransformer]).isDefined =>
              stage
          }
          assert(nativeStages.nonEmpty)
          assert(nativeStages.forall(_.executeColumnar().getNumPartitions == 1))
        }

        val hashJoin = sql("""
                             |SELECT /*+ BROADCAST(build) */ one.marker, build.id
                             |FROM (SELECT spark_partition_id() AS marker) one
                             |LEFT OUTER JOIN one_row_join_build build
                             |ON one.marker = build.id
                             |""".stripMargin)
        checkAnswer(hashJoin, Row(0, 0))
        val hashJoinPlan = hashJoin.queryExecution.executedPlan
        assert(
          hashJoinPlan.find(_.isInstanceOf[BroadcastHashJoinExecTransformer]).isDefined,
          hashJoinPlan)
        checkSinglePartitionStream(hashJoinPlan)

        val nestedLoopJoin = sql("""
                                   |SELECT /*+ BROADCAST(build) */ one.marker, build.id
                                   |FROM (SELECT 1 AS marker) one
                                   |LEFT OUTER JOIN one_row_join_build build
                                   |ON one.marker <= build.id
                                   |""".stripMargin)
        checkAnswer(nestedLoopJoin, Row(1, 1))
        val nestedLoopJoinPlan = nestedLoopJoin.queryExecution.executedPlan
        assert(
          nestedLoopJoinPlan.find(
            _.isInstanceOf[VeloxBroadcastNestedLoopJoinExecTransformer]).isDefined,
          nestedLoopJoinPlan)
        checkSinglePartitionStream(nestedLoopJoinPlan)
      }
    }
  }

  test("test OneRowRelation ordinary single-partition columnar input") {
    assume(isSparkVersionGE("4.1"))

    val relation = OneRowRelationExecTransformer()
    val inputs = relation.columnarInputRDDs
    assert(inputs.size == 1)
    assert(inputs.head.getNumPartitions == 1)
    val wrapper = new ColumnarInputRDDsWrapper(inputs)
    assert(wrapper.getDependencies.size == 1)
    assert(wrapper.getPartitionLength == 1)
    assert(wrapper.getPartitions(0).size == 1)

    Seq(1, 2).foreach {
      _ =>
        val batches = inputs.head.mapPartitions {
          iterator =>
            iterator.map {
              batch =>
                try {
                  (batch.numCols(), batch.numRows())
                } finally {
                  batch.close()
                }
            }
        }.collect()
        assert(batches.toSeq == Seq((0, 1)))
    }
  }

  test("test OneRowRelation transformer preserves Spark plan tags") {
    assume(isSparkVersionGE("4.1"))

    val source = sql("SELECT 1").queryExecution.sparkPlan
      .find(SparkShimLoader.getSparkShims.isOneRowRelationExec)
      .getOrElse(fail("Spark plan did not contain OneRowRelationExec"))
    val tag = TreeNodeTag[String]("one-row-relation-test-tag")
    source.setTagValue(tag, "preserved")

    val transformed =
      BackendsApiManager.getSparkPlanExecApiInstance.genOneRowRelationExecTransformer(source)
    assert(transformed ne source)
    assert(transformed.isInstanceOf[OneRowRelationExecTransformer])
    assert(transformed.getTagValue(tag).contains("preserved"))
  }

  test("test OneRowRelation with reused scalar subqueries") {
    assume(isSparkVersionGE("4.1"))
    Seq("false", "true").foreach {
      aqeEnabled =>
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled,
          SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> aqeEnabled,
          SQLConf.ANSI_ENABLED.key -> "false",
          "spark.sql.optimizer.optimizeOneRowRelationSubquery" -> "false",
          SQLConf.SUBQUERY_REUSE_ENABLED.key -> "true"
        ) {
          val df = sql("SELECT (SELECT 1) AS a, (SELECT 1) AS b")
          checkAnswer(df, Row(1, 1))
          assert(df.count() == 1)

          val plan = df.queryExecution.executedPlan
          assert(
            find(plan)(_.isInstanceOf[AdaptiveSparkPlanExec]).isDefined == aqeEnabled.toBoolean)
          val reusedSubqueries =
            collectWithSubqueries(plan) { case reused: ReusedSubqueryExec => reused }
          assert(reusedSubqueries.nonEmpty)
          assert(reusedSubqueries.forall(_.executeCollect().length == 1))

          assert(collectWithSubqueries(plan) {
            case node if node.getClass.getSimpleName == "OneRowRelationExec" => node
          }.isEmpty)
          assert(collectWithSubqueries(plan) {
            case relation: OneRowRelationExecTransformer => relation
          }.nonEmpty)
          assert(collectWithSubqueries(plan) {
            case transition: RowToVeloxColumnarExec => transition
          }.isEmpty)
          assert(!collectWithSubqueries(plan) {
            case node if FallbackTags.nonEmpty(node) => FallbackTags.get(node).reason()
          }.exists(_.contains("OneRowRelation")))
        }
    }
  }

  test("equal null safe") {
    runQueryAndCompare("""
                         |select l_quantity <=> 1000 from lineitem;
                         |""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("test overlay function") {
    runQueryAndCompare("""
                         |select overlay(l_shipdate placing '_' from 0) from lineitem limit 1;
                         |""".stripMargin) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("Improve the local sort ensure requirements") {
    withSQLConf(
      "spark.sql.autoBroadcastJoinThreshold" -> "-1",
      GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false") {
      withTable("t1", "t2") {
        sql("""
              |create table t1 using parquet as
              |select cast(id as int) as c1, cast(id as string) c2 from range(100)
              |""".stripMargin)
        sql("""
              |create table t2 using parquet as
              |select cast(id as int) as c1, cast(id as string) c2 from range(100) order by c1 desc;
              |""".stripMargin)

        runQueryAndCompare(
          """
            |select * from (select c1, max(c2) from t1 group by c1)t1
            |join t2 on t1.c1 = t2.c1 and t1.c1 > conv(t2.c1, 2, 10);
            |""".stripMargin
        ) {
          checkGlutenPlan[HashAggregateExecTransformer]
        }
      }
    }
  }

  test("Fix Generate fail when required child output is not same with child output") {
    withTable("t") {
      spark
        .range(10)
        .selectExpr("id as c1", "id as c2")
        .write
        .format("parquet")
        .saveAsTable("t")

      runQueryAndCompare("SELECT c1, explode(array(c2)) FROM t") {
        checkGlutenPlan[GenerateExecTransformer]
      }

      runQueryAndCompare("SELECT c1, explode(c3) FROM (SELECT c1, array(c2) as c3 FROM t)") {
        checkGlutenPlan[GenerateExecTransformer]
      }
    }
  }

  test("Validation should fail if unsupported expression is used for Generate.") {
    withTable("t") {
      spark
        .range(10)
        .selectExpr("id as c1", "id as c2")
        .write
        .format("parquet")
        .saveAsTable("t")

      // Add a simple UDF to generate the unsupported case
      val intToArrayFunc = udf((s: Int) => Array(s))
      spark.udf.register("intToArray", intToArrayFunc)

      // Testing unsupported case
      runQueryAndCompare("SELECT explode(intToArray(c1)) from t;") {
        df =>
          {
            getExecutedPlan(df).exists(plan => plan.find(_.isInstanceOf[GenerateExec]).isDefined)
          }
      }

      // Testing unsupported case in case when
      runQueryAndCompare("""
                           |SELECT explode(case when size(intToArray(c1)) > 0
                           |then array(c1) else array(c2) end) from t;
                           |""".stripMargin) {
        df =>
          {
            getExecutedPlan(df).exists(plan => plan.find(_.isInstanceOf[GenerateExec]).isDefined)
          }
      }
    }
  }

  test("Support get native plan tree string, Velox single aggregation") {
    runQueryAndCompare("""
                         |select l_partkey + 1, count(*)
                         |from (select /*+ repartition(2) */ * from lineitem) group by l_partkey + 1
                         |""".stripMargin) {
      df =>
        val wholeStageTransformers = collect(df.queryExecution.executedPlan) {
          case w: WholeStageTransformer => w
        }
        assert(wholeStageTransformers.size == 3)
        val nativePlanString = wholeStageTransformers.head.nativePlanString()
        assert(nativePlanString.matches("[\\s\\S]*Aggregation\\[\\d+]\\[SINGLE[\\s\\S]*"))
        assert(nativePlanString.contains("ValueStream"))
        assert(wholeStageTransformers(1).nativePlanString().contains("ValueStream"))
        assert(wholeStageTransformers.last.nativePlanString().contains("TableScan"))
    }
  }

  test("Support StreamingAggregate if child output ordering is satisfied") {
    withTable("t") {
      spark
        .range(10000)
        .selectExpr(s"id % 999 as c1", "id as c2")
        .write
        .saveAsTable("t")

      withSQLConf(
        GlutenConfig.COLUMNAR_PREFER_STREAMING_AGGREGATE.key -> "true",
        GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1"
      ) {
        val query =
          """
            |SELECT c1, count(*), sum(c2) FROM (
            |SELECT t1.c1, t2.c2 FROM t t1 JOIN t t2 ON t1.c1 = t2.c1
            |)
            |GROUP BY c1
            |""".stripMargin
        runQueryAndCompare(query) {
          df =>
            assert(
              find(df.queryExecution.executedPlan)(
                _.isInstanceOf[SortMergeJoinExecTransformer]).isDefined)
            assert(
              find(df.queryExecution.executedPlan)(
                _.isInstanceOf[HashAggregateExecTransformer]).isDefined)
        }
      }
    }
  }

  test("Verify parquet field name with special character") {
    withTable("t") {
      sql("create table t using parquet as select sum(l_partkey) from lineitem")
      runQueryAndCompare("select * from t") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
    }
  }

  test("test explode/posexplode function") {
    Seq("explode", "posexplode").foreach {
      f =>
        Seq(true, false).foreach {
          isOuter =>
            val func = if (isOuter) s"${f}_outer" else f
            // Literal: func(literal)
            runQueryAndCompare(s"""
                                  |SELECT $func(array(1, 2, 3));
                                  |""".stripMargin) {
              checkGlutenPlan[GenerateExecTransformer]
            }
            runQueryAndCompare(s"""
                                  |SELECT $func(map(1, 'a', 2, 'b'));
                                  |""".stripMargin) {
              checkGlutenPlan[GenerateExecTransformer]
            }
            runQueryAndCompare(
              s"""
                 |SELECT
                 |  $func(array(map(1, 'a', 2, 'b'), map(3, 'c', 4, 'd'), map(5, '', 6, null)));
                 |""".stripMargin) {
              checkGlutenPlan[GenerateExecTransformer]
            }
            runQueryAndCompare(s"""
                                  |SELECT $func(map(1, array(1, 2), 2, array(3, 4), 3, array()));
                                  |""".stripMargin) {
              checkGlutenPlan[GenerateExecTransformer]
            }

            // CreateArray/CreateMap: func(array(col)), func(map(k, v))
            withTempView("t1") {
              sql("""select * from values (1), (2), (3), (4), (null)
                    |as tbl(a)
         """.stripMargin).createOrReplaceTempView("t1")
              runQueryAndCompare(s"""
                                    |SELECT $func(array(a)) from t1;
                                    |""".stripMargin) {
                checkGlutenPlan[GenerateExecTransformer]
              }
              sql("""select * from values (1, 'a'), (2, 'b'), (3, null), (4, null)
                    |as tbl(a, b)
         """.stripMargin).createOrReplaceTempView("t1")
              runQueryAndCompare(s"""
                                    |SELECT $func(map(a, b)) from t1;
                                    |""".stripMargin) {
                checkGlutenPlan[GenerateExecTransformer]
              }
            }

            // AttributeReference: func(col)
            withTempView("t2") {
              sql("""select * from values
                    |  array(1, 2, 3),
                    |  array(4, null),
                    |  array(),
                    |  null
                    |as tbl(a)
         """.stripMargin).createOrReplaceTempView("t2")
              runQueryAndCompare(s"""
                                    |SELECT $func(a) from t2;
                                    |""".stripMargin) {
                df =>
                  if (!isOuter) {
                    // No ProjectExecTransformer is introduced.
                    checkSparkOperatorChainMatch[GenerateExecTransformer, FilterExecTransformer](df)
                  }
                  checkGlutenPlan[GenerateExecTransformer](df)
              }
              sql("""select * from values
                    |  map(1, 'a', 2, 'b', 3, null),
                    |  map(4, null),
                    |  map(),
                    |  null
                    |as tbl(a)
         """.stripMargin).createOrReplaceTempView("t2")
              runQueryAndCompare(s"""
                                    |SELECT $func(a) from t2;
                                    |""".stripMargin) {
                df =>
                  if (!isOuter) {
                    // No ProjectExecTransformer is introduced.
                    checkSparkOperatorChainMatch[GenerateExecTransformer, FilterExecTransformer](df)
                  }
                  checkGlutenPlan[GenerateExecTransformer](df)
              }

              runQueryAndCompare(
                s"""
                   |SELECT $func(${VeloxDummyExpression.VELOX_DUMMY_EXPRESSION}(a)) from t2;
                   |""".stripMargin) {
                checkGlutenPlan[GenerateExecTransformer]
              }
            }
        }
    }
  }

  test("test stack function") {
    withTempView("t1") {
      sql("""SELECT * from values
            |  (1, "james", 10, "lucy"),
            |  (2, "bond", 20, "lily")
            |as tbl(id, name, id1, name1)
         """.stripMargin).createOrReplaceTempView("t1")

      // Stack function with attributes as params.
      // Stack 4 attributes, no nulls need to be padded.
      runQueryAndCompare(s"""
                            |SELECT stack(2, id, name, id1, name1) from t1;
                            |""".stripMargin) {
        checkGlutenPlan[GenerateExecTransformer]
      }

      // Stack 3 attributes: there will be nulls.
      runQueryAndCompare(s"""
                            |SELECT stack(2, id, name, id1) from t1;
                            |""".stripMargin) {
        checkGlutenPlan[GenerateExecTransformer]
      }

      // Stack function with literals as params.
      runQueryAndCompare("SELECT stack(2, 1, 2, 3);") {
        checkGlutenPlan[GenerateExecTransformer]
      }

      // Stack function with params mixed with attributes and literals.
      runQueryAndCompare(s"""
                            |SELECT stack(2, id, name, 1) from t1;
                            |""".stripMargin) {
        checkGlutenPlan[GenerateExecTransformer]
      }
    }
  }

  test("LATERAL VIEW OUTER stack followed by hash shuffle") {
    // With OUTER, Velox's Unnest appends a trailing BOOLEAN marker column. The Stack path has
    // no pullOutPostProject branch to consume that marker (unlike explode/posexplode/inline),
    // so the native output is one column wider than the declared schema and every upstream
    // column shifts by one. When the exploded key drives a hash-partition shuffle, the int32
    // hash_partition_key that must sit at field 0 is displaced by the boolean marker and the
    // columnar shuffle writer aborts.
    //
    // The shuffle must be a *hash-partition* exchange feeding a SortMergeJoin (not a partial
    // aggregate, not a broadcast join) to reproduce the field-0 crash exactly as production
    // does: broadcasting the dim table hits a different serializer error, and inserting a
    // partial HashAggregate crashes earlier in the native input stream. Disable broadcast to
    // force the SortMergeJoin.
    withTempView("t1_stack", "t2_dim") {
      sql("""SELECT * from values
            |  (1, "james", 10, "lucy"),
            |  (2, "bond", 20, "lily")
            |as tbl(id, name, id1, name1)
         """.stripMargin).createOrReplaceTempView("t1_stack")
      sql("""SELECT * from values
            |  (1, "a"), (2, "b"), (10, "c"), (20, "d")
            |as tbl(k, tag)
         """.stripMargin).createOrReplaceTempView("t2_dim")

      withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "-1") {
        runQueryAndCompare(s"""
                              |SELECT j.eq_pos, t2.tag
                              |FROM (
                              |  SELECT eq_pos, val
                              |  FROM t1_stack
                              |  LATERAL VIEW OUTER stack(2, id, name, id1, name1) v AS eq_pos, val
                              |) j
                              |JOIN t2_dim t2 ON j.eq_pos = t2.k
                              |ORDER BY j.eq_pos, t2.tag
                              |""".stripMargin) {
          checkGlutenPlan[GenerateExecTransformer]
        }
      }
    }
  }

  test("test inline function") {
    Seq(true, false).foreach {
      isOuter =>
        val func = if (isOuter) "inline_outer" else "inline"

        // Literal: func(literal)
        runQueryAndCompare(s"""
                              |SELECT $func(array(
                              |  named_struct('c1', 0, 'c2', 1),
                              |  named_struct('c1', 2, 'c2', null)));
                              |""".stripMargin) {
          checkGlutenPlan[GenerateExecTransformer]
        }

        // CreateArray: func(array(col))
        withTempView("t1") {
          sql("""SELECT * from values
                |  (named_struct('c1', 0, 'c2', 1)),
                |  (named_struct('c1', 2, 'c2', null)),
                |  (null)
                |as tbl(a)
         """.stripMargin).createOrReplaceTempView("t1")
          runQueryAndCompare(s"""
                                |SELECT $func(array(a)) from t1;
                                |""".stripMargin) {
            checkGlutenPlan[GenerateExecTransformer]
          }
        }

        withTempView("t2") {
          sql("""SELECT * from values
                |  array(
                |    named_struct('c1', 0, 'c2', 1),
                |    null,
                |    named_struct('c1', 2, 'c2', 3)
                |  ),
                |  array(
                |    null,
                |    named_struct('c1', 0, 'c2', 1),
                |    named_struct('c1', 2, 'c2', 3)
                |  ),
                |  array(),
                |  null
                |as tbl(a)
         """.stripMargin).createOrReplaceTempView("t2")
          runQueryAndCompare(s"""
                                |SELECT $func(a) from t2;
                                |""".stripMargin) {
            checkGlutenPlan[GenerateExecTransformer]
          }
        }

        // array(struct(...), null) literal is not a sub-expression of generator.
        runQueryAndCompare(s"""
                              |SELECT $func(array(
                              |  named_struct('c1', 0, 'c2', 1),
                              |  named_struct('c1', 2, 'c2', null),
                              |  null));
                              |""".stripMargin) {
          checkGlutenPlan[GenerateExecTransformer]
        }
    }
  }

  test("test multi-generate") {
    withTable("t") {
      sql("CREATE TABLE t (col1 array<struct<a int, b string>>, col2 array<int>) using parquet")
      sql("INSERT INTO t VALUES (array(struct(1, 'a'), struct(2, 'b')), array(1, 2))")
      sql("INSERT INTO t VALUES (array(null, struct(3, 'c')), array(3, null))")

      runQueryAndCompare("""SELECT c1, c2, c3 FROM t
                           |LATERAL VIEW inline(col1) as c1, c2
                           |LATERAL VIEW explode(col2) as c3
                           |""".stripMargin) {
        checkGlutenPlan[GenerateExecTransformer]
      }
    }

    // More complex case which might cause projection name conflict.
    withTempView("script_trans") {
      sql("""SELECT * FROM VALUES
            |(1, 2, 3),
            |(4, 5, 6),
            |(7, 8, 9)
            |AS script_trans(a, b, c)
         """.stripMargin).createOrReplaceTempView("script_trans")
      runQueryAndCompare(s"""SELECT TRANSFORM(b, MAX(a), CAST(SUM(c) AS STRING), myCol, myCol2)
                            |  USING 'cat' AS (a STRING, b STRING, c STRING, d ARRAY<INT>, e STRING)
                            |FROM script_trans
                            |LATERAL VIEW explode(array(array(1,2,3))) myTable AS myCol
                            |LATERAL VIEW explode(myTable.myCol) myTable2 AS myCol2
                            |WHERE a <= 4
                            |GROUP BY b, myCol, myCol2
                            |HAVING max(a) > 1""".stripMargin) {
        checkSparkOperatorChainMatch[GenerateExecTransformer, FilterExecTransformer]
      }
    }
  }

  test("test array functions") {
    withTable("t") {
      sql("CREATE TABLE t (c1 ARRAY<INT>, c2 ARRAY<INT>, c3 STRING) using parquet")
      sql("INSERT INTO t VALUES (ARRAY(0, 1, 2, 3, 3), ARRAY(2, 2, 3, 4, 6), 'abc')")
      runQueryAndCompare("""
                           |SELECT array_except(c1, c2) FROM t;
                           |""".stripMargin) {
        checkGlutenPlan[ProjectExecTransformer]
      }
      runQueryAndCompare("""
                           |SELECT array_distinct(c1), array_distinct(c2) FROM t;
                           |""".stripMargin) {
        checkGlutenPlan[ProjectExecTransformer]
      }
      runQueryAndCompare("""
                           |SELECT array_position(c1, 3), array_position(c2, 2) FROM t;
                           |""".stripMargin) {
        checkGlutenPlan[ProjectExecTransformer]
      }
      runQueryAndCompare("""
                           |SELECT array_repeat(c3, 5) FROM t;
                           |""".stripMargin) {
        checkGlutenPlan[ProjectExecTransformer]
      }
      runQueryAndCompare("""
                           |SELECT array_remove(c1, 3) FROM t;
                           |""".stripMargin) {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  Seq("FLOAT", "DOUBLE").foreach {
    dataType =>
      testWithMaxSparkVersion(s"array_distinct preserves signed zeros in $dataType arrays", "4.1") {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          runAndCompare(
            s"""|SELECT id,
                |  size(array_distinct(array(-CAST(id AS $dataType), CAST(id AS $dataType))))
                |FROM range(0, 2)
                |""".stripMargin)
        }
      }

      testWithMaxSparkVersion(
        s"array_union, array_intersect and array_except preserve signed zeros in $dataType arrays",
        "4.1") {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          // One query per function, since a fallback of one would also cover the others.
          Seq(
            "array_union(array(-x), array(x))",
            "array_intersect(array(-x, 5), array(x, 5))",
            "array_except(array(-x, 5), array(x))").foreach {
            setOp =>
              runAndCompare(
                s"""|SELECT id, size($setOp)
                    |FROM (SELECT id, CAST(id AS $dataType) AS x FROM range(0, 2))
                    |""".stripMargin)
          }
        }
      }

      testWithMaxSparkVersion(s"array set operations fall back for nested $dataType", "4.1") {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
          // Spark 4.0.5+ and 4.1.4+ also return 0.0 for nested values (SPARK-59602). CI runs
          // earlier patch releases, so check the fallback instead of the result.
          Seq("array(%s)", "named_struct('a', %s)").foreach {
            nested =>
              Seq(
                "array_distinct(array(n, p))",
                "array_union(array(n), array(p))",
                "array_intersect(array(n, f), array(p, f))",
                "array_except(array(n, f), array(p))").foreach {
                setOp =>
                  runQueryAndCompare(
                    s"""|SELECT id, $setOp
                        |FROM (SELECT id, ${nested.format("-x")} AS n, ${nested.format("x")} AS p,
                        |  ${nested.format("5")} AS f
                        |  FROM (SELECT id, CAST(id AS $dataType) AS x FROM range(0, 2)))
                        |""".stripMargin)(checkSparkPlan[ProjectExec])
              }
          }
        }
      }
  }

  test("array_sort") {
    withTable("t") {
      sql("create table t (a array<string>) using parquet")
      sql("insert into t values (array('a', 'acds', 'bcedf', 'dc'))")
      runQueryAndCompare(
        "select array_sort(a, (x, y) -> " +
          "if(length(x) > length(y), 1, if(length(x) < length(y), -1, 0))) from t") {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("Support bool type filter in scan") {
    withTable("t") {
      sql("create table t (id int, b boolean) using parquet")
      sql("insert into t values (1, true), (2, false), (3, null)")
      runQueryAndCompare("select * from t where b = true") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
      runQueryAndCompare("select * from t where b = false") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
      runQueryAndCompare("select * from t where b is NULL") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
    }
  }

  test("Support short int type filter in scan") {
    withTable("short_table") {
      sql("create table short_table (a short, b int) using parquet")
      sql(
        s"insert into short_table values " +
          s"(1, 1), (null, 2), (${Short.MinValue}, 3), (${Short.MaxValue}, 4)")
      runQueryAndCompare("select * from short_table where a = 1") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }

      runQueryAndCompare("select * from short_table where a is NULL") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }

      runQueryAndCompare(s"select * from short_table where a != ${Short.MinValue}") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }

      runQueryAndCompare(s"select * from short_table where a != ${Short.MaxValue}") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
    }
  }

  test("Support int type filter in scan") {
    withTable("int_table") {
      sql("create table int_table (a int, b int) using parquet")
      sql(
        s"insert into int_table values " +
          s"(1, 1), (null, 2), (${Int.MinValue}, 3), (${Int.MaxValue}, 4)")
      runQueryAndCompare("select * from int_table where a = 1") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }

      runQueryAndCompare("select * from int_table where a is NULL") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }

      runQueryAndCompare(s"select * from int_table where a != ${Int.MinValue}") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }

      runQueryAndCompare(s"select * from int_table where a != ${Int.MaxValue}") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
    }
  }

  test("Fallback on timestamp column filter") {
    withTable("ts") {
      sql("create table ts (c1 int, c2 timestamp) using parquet")
      sql("insert into ts values (1, timestamp'2016-01-01 10:11:12.123456')")
      sql("insert into ts values (2, null)")
      sql("insert into ts values (3, timestamp'1965-01-01 10:11:12.123456')")

      runQueryAndCompare("select c1, c2 from ts where c1 = 1") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }

      // Fallback should only happen when there is a filter on timestamp column
      runQueryAndCompare(
        "select c1, c2 from ts where" +
          " c2 = timestamp'1965-01-01 10:11:12.123456'") { _ => }

      runQueryAndCompare(
        "select c1, c2 from ts where" +
          " c1 = 1 and c2 = timestamp'1965-01-01 10:11:12.123456'") { _ => }
    }
  }

  test("Test sample op") {
    withSQLConf(GlutenConfig.COLUMNAR_SAMPLE_ENABLED.key -> "true") {
      withTable("t") {
        sql("create table t (id int, b boolean) using parquet")
        sql("insert into t values (1, true), (2, false), (3, null), (4, true), (5, false)")
        runQueryAndCompare("select * from t TABLESAMPLE(20 PERCENT)", false) {
          checkGlutenPlan[SampleExecTransformer]
        }
      }
    }
  }

  test("Test sample op with a non-zero lower bound") {
    // `randomSplit` makes one Sample per piece, with the ranges [0, 0.5), [0.5, 0.8) and [0.8, 1.0)
    // and the same seed. Every piece must run natively and give the rows Spark gives.
    def split(): Array[DataFrame] =
      spark.range(0, 2000, 1, 4).toDF("id").randomSplit(Array(0.5, 0.3, 0.2), seed = 42)
    def ids(pieces: Array[DataFrame]): Array[Set[Long]] =
      pieces.map(_.collect().map(_.getLong(0)).toSet)

    // `withSQLConf` returns Unit before Spark 4, so take the result out through a variable.
    var expected: Array[Set[Long]] = Array.empty
    withSQLConf(GlutenCoreConfig.GLUTEN_ENABLED.key -> "false") { expected = ids(split()) }

    withSQLConf(GlutenConfig.COLUMNAR_SAMPLE_ENABLED.key -> "true") {
      val pieces = split()
      assert(pieces.length == 3)
      pieces.foreach(piece => checkGlutenPlan[SampleExecTransformer](piece))
      assert(pieces.forall(_.columns.sameElements(Array("id"))))

      val actual = ids(pieces)
      // The pieces do not overlap and cover the whole input.
      assert(actual(0).intersect(actual(1)).isEmpty)
      assert(actual(0).intersect(actual(2)).isEmpty)
      assert(actual(1).intersect(actual(2)).isEmpty)
      assert(actual.reduce(_ union _) == (0L until 2000L).toSet)
      // And each piece has the rows of Spark's sample.
      assert(actual.sameElements(expected))
    }
  }

  test("test cross join") {
    withTable("t1", "t2") {
      sql("""
            |create table t1 using parquet as
            |select cast(id as int) as c1, cast(id as string) c2 from range(100)
            |""".stripMargin)
      sql("""
            |create table t2 using parquet as
            |select cast(id as int) as c1, cast(id as string) c2 from range(100) order by c1 desc;
            |""".stripMargin)

      withSQLConf(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "true") {
        runQueryAndCompare(
          """
            |select * from t1 cross join t2 on t1.c1 = t2.c1;
            |""".stripMargin
        ) {
          checkGlutenPlan[ShuffledHashJoinExecTransformer]
        }
      }

      withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "1MB") {
        runQueryAndCompare(
          """
            |select * from t1 cross join t2 on t1.c1 = t2.c1;
            |""".stripMargin
        ) {
          checkGlutenPlan[BroadcastHashJoinExecTransformer]
        }
      }

      withSQLConf(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false") {
        runQueryAndCompare(
          """
            |select * from t1 cross join t2 on t1.c1 = t2.c1;
            |""".stripMargin
        ) {
          checkGlutenPlan[SortMergeJoinExecTransformer]
        }
      }

      withSQLConf(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false") {
        runQueryAndCompare(
          """
            |select * from t1 left semi join t2 on t1.c1 = t2.c1 and t1.c1 > 50;
            |""".stripMargin
        ) {
          checkGlutenPlan[SortMergeJoinExecTransformer]
        }
      }

      runQueryAndCompare(
        """
          |select * from t1 cross join t2;
          |""".stripMargin
      ) {
        checkGlutenPlan[CartesianProductExecTransformer]
      }

      runQueryAndCompare(
        """
          |select * from t1 cross join t2 on t1.c1 > t2.c1;
          |""".stripMargin
      ) {
        checkGlutenPlan[CartesianProductExecTransformer]
      }

      withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "1MB") {
        runQueryAndCompare(
          """
            |select * from t1 cross join t2 on 2*t1.c1 > 3*t2.c1;
            |""".stripMargin
        ) {
          checkGlutenPlan[BroadcastNestedLoopJoinExecTransformer]
        }
      }
    }
  }

  test("test sort merge join") {
    withTable("t1", "t2") {
      sql("""
            |create table t1 using parquet as
            |select cast(id as int) as c1, cast(id as string) c2 from range(100)
            |""".stripMargin)
      sql("""
            |create table t2 using parquet as
            |select cast(id as int) as c1, cast(id as string) c2 from range(100) order by c1 desc;
            |""".stripMargin)
      withSQLConf(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false") {
        runQueryAndCompare(
          """
            |select * from t1 inner join t2 on t1.c1 = t2.c1 and t1.c1 > 50;
            |""".stripMargin
        ) {
          checkGlutenPlan[SortMergeJoinExecTransformer]
        }
      }

      withSQLConf(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false") {
        runQueryAndCompare(
          """
            |select * from t1 left join t2 on t1.c1 = t2.c1 and t1.c1 > 50;
            |""".stripMargin
        ) {
          checkGlutenPlan[SortMergeJoinExecTransformer]
        }
      }

      withSQLConf(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false") {
        runQueryAndCompare(
          """
            |select * from t1 left semi join t2 on t1.c1 = t2.c1 and t1.c1 > 50;
            |""".stripMargin
        ) {
          checkGlutenPlan[SortMergeJoinExecTransformer]
        }
      }

      withSQLConf(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false") {
        runQueryAndCompare(
          """
            |select * from t1 right join t2 on t1.c1 = t2.c1 and t1.c1 > 50;
            |""".stripMargin
        ) {
          checkGlutenPlan[SortMergeJoinExecTransformer]
        }
      }

      withSQLConf(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false") {
        runQueryAndCompare(
          """
            |select * from t1 left anti join t2 on t1.c1 = t2.c1 and t1.c1 > 50;
            |""".stripMargin
        ) {
          checkGlutenPlan[SortMergeJoinExecTransformer]
        }
      }
    }
  }

  test("Fix incorrect path by decode") {
    val c = "?.+<_>|/"
    val path = rootPath + "/test +?.+<_>|"
    val key1 = s"${c}key1 $c$c"
    val key2 = s"${c}key2 $c$c"
    val valueA = s"${c}some$c${c}value${c}A"
    val valueB = s"${c}some$c${c}value${c}B"
    val valueC = s"${c}some$c${c}value${c}C"
    val valueD = s"${c}some$c${c}value${c}D"

    val df1 = spark.range(3).withColumn(key1, lit(valueA)).withColumn(key2, lit(valueB))
    val df2 = spark.range(4, 7).withColumn(key1, lit(valueC)).withColumn(key2, lit(valueD))
    val df = df1.union(df2)
    df.write.partitionBy(key1, key2).format("parquet").mode("overwrite").save(path)

    spark.read.format("parquet").load(path).createOrReplaceTempView("test")
    runQueryAndCompare("select * from test") {
      checkGlutenPlan[FileSourceScanExecTransformer]
    }
  }

  test("partitioned write column order") {
    // Get a dataframe with a limited/known set of values for c_mktsegment and c_nationkey
    // to test the directory structure created for partitioned writes
    val df = sql(
      "SELECT c_name, c_nationkey, c_mktsegment FROM customer " +
        "WHERE c_mktsegment IN ('HOUSEHOLD', 'AUTOMOBILE') " +
        "AND c_nationkey < 5")

    withTempDir {
      tempDir =>
        val tempDirPath = tempDir.getPath
        df.write
          .format("parquet")
          .partitionBy("c_mktsegment", "c_nationkey")
          .mode("overwrite")
          .save(tempDirPath)

        // We expect the directory structure to look like:
        // {tempDirPath}/c_mktsegment=AUTOMOBILE/c_nationkey=[0-4]/*.parquet
        // {tempDirPath}/c_mktsegment=HOUSEHOLD/c_nationkey=[0-4]/*.parquet
        val expectedDirs = for {
          dir <- Seq("c_mktsegment=HOUSEHOLD", "c_mktsegment=AUTOMOBILE")
          subDir <- 0 to 4
        } yield Paths.get(tempDirPath, dir, "c_nationkey=" + subDir.toString).toString

        // Each directory should have .parquet file(s)
        expectedDirs.foreach {
          dir =>
            val path = Paths.get(dir)
            assert(Files.exists(path) && Files.isDirectory(path))
            val files = Files.list(path).iterator().asScala.toSeq
            assert(files.nonEmpty)
            val parquetFiles = files.filter(file => file.toString.contains(".parquet"))
            assert(parquetFiles.nonEmpty && parquetFiles.size == files.size)
        }

    }
  }

  test("timestamp cast fallback") {
    withTempPath {
      path =>
        (0 to 3).toDF("x").write.parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare(s"""
                              |SELECT x FROM view
                              |WHERE cast(x as timestamp)
                              |IN ('1970-01-01 08:00:00.001','1970-01-01 08:00:00.2')
                              |""".stripMargin)(_ => ())
    }
  }

  test("Columnar cartesian product with other join") {
    withTable("cartesian1", "cartesian2") {
      spark.sql("""
                  |CREATE TABLE cartesian1 USING PARQUET
                  |AS SELECT id as c1, id % 3 as c2 FROM range(20)
                  |""".stripMargin)
      spark.sql("""
                  |CREATE TABLE cartesian2 USING PARQUET
                  |AS SELECT id as c1, id % 3 as c2 FROM range(20)
                  |""".stripMargin)

      runQueryAndCompare(
        """
          |SELECT * FROM (
          | SELECT /*+ shuffle_replicate_nl(cartesian1) */ cartesian1.c1, cartesian2.c2
          | FROM cartesian1 join cartesian2
          |)tmp
          |join cartesian2 on tmp.c1 = cartesian2.c1
          |""".stripMargin)(df => checkFallbackOperators(df, 0))
    }
  }

  test("Support multi-children count") {
    runQueryAndCompare(
      """
        |select l_orderkey, count(distinct l_partkey, l_comment)
        |from lineitem group by l_orderkey
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))

    runQueryAndCompare(
      """
        |select l_orderkey, count(l_shipdate, l_comment)
        |from lineitem group by l_orderkey
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))

    runQueryAndCompare(
      """
        |select l_orderkey, count(distinct l_partkey, l_comment), count(l_shipdate, l_comment)
        |from lineitem group by l_orderkey
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))

    runQueryAndCompare(
      """
        |select l_orderkey, count(distinct l_partkey), count(l_shipdate, l_comment)
        |from lineitem group by l_orderkey
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))

    runQueryAndCompare(
      """
        |select l_orderkey, count(distinct l_partkey, l_comment), count(l_shipdate)
        |from lineitem group by l_orderkey
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))
  }

  test("Support multi-children count with row construct") {
    // Spark before 4.3 (SPARK-58213) throws DIVIDE_BY_ZERO for corr on a column with zero variance
    // in ANSI mode, while Velox returns NULL as Spark 4.3 does. Run with ANSI mode disabled for
    // now, see https://github.com/apache/gluten/issues/13255.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      runQueryAndCompare(
        """
          |select l_orderkey, count(distinct l_partkey, l_comment), corr(l_partkey, l_partkey+1)
          |from lineitem group by l_orderkey
          |""".stripMargin
      )(df => checkFallbackOperators(df, 0))
    }
  }

  test("Remainder with non-foldable right side") {
    withTable("remainder") {
      spark.sql("""
                  |CREATE TABLE remainder USING PARQUET
                  |AS SELECT id as c1, id % 3 as c2 FROM range(3)
                  |""".stripMargin)
      spark.sql("INSERT INTO TABLE remainder VALUES(0, null)")

      runQueryAndCheck("SELECT c1 % c2 FROM remainder")(df => checkFallbackOperators(df, 0))
    }
  }

  test("Support Array type signature") {
    withTable("t1", "t2") {
      sql("CREATE TABLE t1(id INT, l ARRAY<INT>) USING PARQUET")
      sql("INSERT INTO t1 VALUES(1, ARRAY(1, 2)), (2, ARRAY(3, 4))")
      runQueryAndCompare("SELECT first(l) FROM t1")(df => checkFallbackOperators(df, 0))

      sql("CREATE TABLE t2(id INT, l ARRAY<STRUCT<k: INT, v: INT>>) USING PARQUET")
      sql("INSERT INTO t2 VALUES(1, ARRAY(STRUCT(1, 100))), (2, ARRAY(STRUCT(2, 200)))")
      runQueryAndCompare("SELECT first(l) FROM t2")(df => checkFallbackOperators(df, 0))
    }
  }

  test("Fall back multiple expressions") {
    runQueryAndCompare(
      """
        |select (l_partkey % 10 + 5)
        |from lineitem
        |""".stripMargin
    )(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      """
        |select l_partkey
        |from lineitem where (l_partkey % 10 + 5) > 6
        |""".stripMargin
    )(checkGlutenPlan[FilterExecTransformer])

    withSQLConf(GlutenConfig.COLUMNAR_FALLBACK_EXPRESSIONS_THRESHOLD.key -> "2") {
      runQueryAndCompare(
        """
          |select (l_partkey % 10 + 5)
          |from lineitem
          |""".stripMargin
      )(checkSparkPlan[ProjectExec])

      runQueryAndCompare(
        """
          |select l_partkey
          |from lineitem where (l_partkey % 10 + 5) > 6
          |""".stripMargin
      )(checkSparkPlan[FilterExec])
    }
  }

  test("test array literal") {
    withTable("array_table") {
      sql("create table array_table(a array<bigint>) using parquet")
      sql("insert into table array_table select array(1)")
      runQueryAndCompare("select size(coalesce(a, array())) from array_table") {
        df =>
          {
            assert(getExecutedPlan(df).count(_.isInstanceOf[ProjectExecTransformer]) == 1)
          }
      }
    }
  }

  test("test map literal") {
    withTable("map_table") {
      sql("create table map_table(a map<bigint, string>) using parquet")
      sql("insert into table map_table select map(1, 'hello')")
      runQueryAndCompare("select size(coalesce(a, map())) from map_table") {
        df =>
          {
            assert(getExecutedPlan(df).count(_.isInstanceOf[ProjectExecTransformer]) == 1)
          }
      }
    }
  }

  test("Support In list option contains non-foldable expression") {
    runQueryAndCompare(
      """
        |SELECT * FROM lineitem
        |WHERE l_orderkey in (1, 2, l_partkey, l_suppkey, l_linenumber)
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))

    runQueryAndCompare(
      """
        |SELECT * FROM lineitem
        |WHERE l_orderkey in (1, 2, l_partkey - 1, l_suppkey, l_linenumber)
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))

    runQueryAndCompare(
      """
        |SELECT * FROM lineitem
        |WHERE l_orderkey not in (1, 2, l_partkey, l_suppkey, l_linenumber)
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))

    runQueryAndCompare(
      """
        |SELECT * FROM lineitem
        |WHERE l_orderkey in (l_partkey, l_suppkey, l_linenumber)
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))

    runQueryAndCompare(
      """
        |SELECT * FROM lineitem
        |WHERE l_orderkey in (l_partkey + 1, l_suppkey, l_linenumber)
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))

    runQueryAndCompare(
      """
        |SELECT * FROM lineitem
        |WHERE l_orderkey not in (l_partkey, l_suppkey, l_linenumber)
        |""".stripMargin
    )(df => checkFallbackOperators(df, 0))
  }

  test("Support StructType in HashAggregate") {
    runQueryAndCompare("""
                         |select s, count(1) from (
                         |   select named_struct('id', cast(id as int),
                         |   'id_str', cast(id as string)) as s from range(100)
                         |) group by s
                         |""".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
  }

  test("test RoundRobin repartition with sort") {
    def checkRoundRobinOperators(df: DataFrame): Unit = {
      checkGlutenPlan[SortExecTransformer](df)
      checkGlutenPlan[ColumnarShuffleExchangeExec](df)
    }

    // scalastyle:off
    runQueryAndCompare("SELECT /*+ REPARTITION(3) */ l_orderkey, l_partkey FROM lineitem") {
      /*
        ColumnarExchange RoundRobinPartitioning(3), REPARTITION_BY_NUM, [l_orderkey#16L, l_partkey#17L)
        +- ^(2) ProjectExecTransformer [l_orderkey#16L, l_partkey#17L]
          +- ^(2) SortExecTransformer [hash_partition_key#302 ASC NULLS FIRST], false, 0
            +- ^(2) ProjectExecTransformer [hash(l_orderkey#16L, l_partkey#17L) AS hash_partition_key#302, l_orderkey#16L, l_partkey#17L]
                +- ^(2) BatchScanExecTransformer[l_orderkey#16L, l_partkey#17L] ParquetScan DataFilters: [], Format: parquet, Location: InMemoryFileIndex(1 paths)[..., PartitionFilters: [], PushedFilters: [], ReadSchema: struct<l_orderkey:bigint,l_partkey:bigint>, PushedFilters: [] RuntimeFilters: []
       */
      checkRoundRobinOperators
    }
    // scalastyle:on

    withSQLConf("spark.sql.execution.sortBeforeRepartition" -> "false") {
      runQueryAndCompare("""SELECT /*+ REPARTITION(3) */
                           | l_orderkey, l_partkey FROM lineitem""".stripMargin) {
        df =>
          {
            assert(getExecutedPlan(df).count(_.isInstanceOf[SortExecTransformer]) == 0)
          }
      }
    }

    // Gluten-5206: test repartition on map type
    runQueryAndCompare(
      "SELECT /*+ REPARTITION(3) */ l_orderkey, map(l_orderkey, l_partkey) FROM lineitem")(
      checkRoundRobinOperators)
  }

  test("Support Map type signature") {
    // test map<str,str>
    withTempView("t1") {
      Seq[(Int, Map[String, String])]((1, Map("byte1" -> "aaa")), (2, Map("byte2" -> "bbbb")))
        .toDF("c1", "map_c2")
        .createTempView("t1")
      runQueryAndCompare("""
                           |SELECT c1, collect_list(map_c2) FROM t1 group by c1;
                           |""".stripMargin) {
        checkGlutenPlan[HashAggregateExecTransformer]
      }
    }
    // test map<str,map<str,str>>
    withTempView("t2") {
      Seq[(Int, Map[String, Map[String, String]])](
        (1, Map("byte1" -> Map("test1" -> "aaaa"))),
        (2, Map("byte2" -> Map("test1" -> "bbbb"))))
        .toDF("c1", "map_c2")
        .createTempView("t2")
      runQueryAndCompare("""
                           |SELECT c1, collect_list(map_c2) FROM t2 group by c1;
                           |""".stripMargin) {
        checkGlutenPlan[HashAggregateExecTransformer]
      }
    }
    // test map<map<str,str>,map<str,str>>
    withTempView("t3") {
      Seq[(Int, Map[Map[String, String], Map[String, String]])](
        (1, Map(Map("byte1" -> "aaaa") -> Map("test1" -> "aaaa"))),
        (2, Map(Map("byte2" -> "bbbb") -> Map("test1" -> "bbbb"))))
        .toDF("c1", "map_c2")
        .createTempView("t3")
      runQueryAndCompare("""
                           |SELECT collect_list(map_c2) FROM t3 group by c1;
                           |""".stripMargin) {
        checkGlutenPlan[HashAggregateExecTransformer]
      }
    }
    // test map<str,list<str>>
    withTempView("t4") {
      Seq[(Int, Map[String, Array[String]])](
        (1, Map("test1" -> Array("test1", "test2"))),
        (2, Map("test2" -> Array("test1", "test2"))))
        .toDF("c1", "map_c2")
        .createTempView("t4")
      runQueryAndCompare("""
                           |SELECT collect_list(map_c2) FROM t4 group by c1;
                           |""".stripMargin) {
        checkGlutenPlan[HashAggregateExecTransformer]
      }
    }
  }

  test("Cast date to string") {
    withTempPath {
      path =>
        Seq("2023-01-01", "2023-01-02", "2023-01-03")
          .toDF("dateColumn")
          .select(to_date($"dateColumn", "yyyy-MM-dd").as("dateColumn"))
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare("SELECT cast(dateColumn as string) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("Cast string to date") {
    withTempView("view") {
      Seq("2023-01-01", "2023-01-02", "-1", "-111-01-01")
        .toDF("dateColumn")
        .createOrReplaceTempView("view")
      runQueryAndCheck("SELECT cast(dateColumn as date) from view") {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("Cast date to timestamp") {
    withTempPath {
      path =>
        Seq("2023-01-01", "2023-01-02", "2023-01-03")
          .toDF("dateColumn")
          .select(to_date($"dateColumn", "yyyy-MM-dd").as("dateColumn"))
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare("SELECT cast(dateColumn as timestamp) from view") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("cast date to timestamp with timezone") {
    sql("SET spark.sql.session.timeZone = America/Los_Angeles")
    val dfInLA = sql("SELECT cast(date'2023-01-02 01:01:01' as timestamp) as ts")

    sql("SET spark.sql.session.timeZone = Asia/Shanghai")
    val dfInSH = sql("SELECT cast(date'2023-01-02 01:01:01' as timestamp) as ts")

    // Casting date to timestamp considers configured local timezone.
    // There is 16-hour difference between America/Los_Angeles & Asia/Shanghai.
    val timeInMillisInLA = dfInLA.collect()(0).getTimestamp(0).getTime()
    val timeInMillisInSH = dfInSH.collect()(0).getTimestamp(0).getTime()
    assert(TimeUnit.MILLISECONDS.toHours(timeInMillisInLA - timeInMillisInSH) == 16)

    // check ProjectExecTransformer
    val plan1 = dfInLA.queryExecution.executedPlan
    val plan2 = dfInSH.queryExecution.executedPlan
    assert(plan1.find(_.isInstanceOf[ProjectExecTransformer]).isDefined)
    assert(plan2.find(_.isInstanceOf[ProjectExecTransformer]).isDefined)
  }

  test("cast date to timestamp with GMT session timezone") {
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "GMT") {
      runQueryAndCompare("SELECT cast(date'2023-01-02 01:01:01' as timestamp) as ts") {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("cast timestamp to date") {
    val query = "select cast(ts as date) from values (timestamp'2024-01-01 00:00:00') as tab(ts)"
    runQueryAndCompare(query) {
      checkGlutenPlan[ProjectExecTransformer]
    }
  }

  test("cast null type to complex type") {
    // An outer join whose right side turns out to be empty is replaced with a projection of a
    // null cast to the type of each of that side's output attributes. Here the right side is only
    // known to be empty once its stage has run, so AQE adds the casts after constant folding and
    // they reach the backend as casts from the null type rather than as typed null literals.
    val query =
      """
        |select l.l_orderkey, r.arr, r.m, r.s
        |from lineitem l left outer join (
        |  select l_orderkey, array(l_partkey) as arr, map('k', l_partkey) as m,
        |    struct(l_partkey as a) as s
        |  from lineitem where l_orderkey < 0
        |) r on l.l_orderkey = r.l_orderkey
        |""".stripMargin
    runQueryAndCompare(query) {
      df =>
        val plan = df.queryExecution.executedPlan
        val castsToComplexTypes = collect(plan) { case p: ProjectExecTransformer => p }
          .flatMap(_.projectList)
          .flatMap(_.collect { case c: Cast if c.child.dataType == NullType => c.dataType })
        assert(
          castsToComplexTypes.exists(_.isInstanceOf[ArrayType]),
          s"Expect the null casts to be offloaded in:\n$plan")
        // The casts must run natively rather than being split out to the JVM.
        assert(collect(plan) { case p: ColumnarPartialProjectExec => p }.isEmpty)
        assert(collect(plan) { case p: ProjectExec => p }.isEmpty)
    }
  }

  test("timestamp broadcast join") {
    spark.range(0, 5).createOrReplaceTempView("right")
    spark.sql("SELECT id, timestamp_micros(id) as ts from right").createOrReplaceTempView("left")
    val expected = spark.sql("SELECT unix_micros(ts) from left")
    val df = spark.sql(
      "SELECT unix_micros(ts)" +
        " FROM left RIGHT OUTER JOIN right ON left.id = right.id")
    // Verify there is not precision loss for timestamp columns after data broadcast.
    checkAnswer(df, expected)
  }

  test("Test json_tuple function") {
    withTempView("t") {
      Seq[(String)](("{\"a\":\"b\"}"), (null), ("{\"b\":\"a\"}"))
        .toDF("json_field")
        .createOrReplaceTempView("t")
      runQueryAndCompare(
        "SELECT * from t lateral view json_tuple(json_field, 'a', 'b') as fa, fb") {
        checkGlutenPlan[GenerateExecTransformer]
      }
    }

    withTempView("json_tuple_test") {
      Seq[(String)](("{\"a.b\":\"b\"}"))
        .toDF("json_field")
        .createOrReplaceTempView("json_tuple_test")
      runQueryAndCompare("SELECT json_tuple(json_field, 'a.b') from json_tuple_test") {
        checkGlutenPlan[GenerateExecTransformer]
      }
    }

    runQueryAndCompare(
      """
        |SELECT
        | l_orderkey,
        | json_tuple('{"a" : 1, "b" : 2}', CAST(NULL AS STRING), 'b', CAST(NULL AS STRING), 'a')
        |from lineitem
        |""".stripMargin) {
      checkGlutenPlan[GenerateExecTransformer]
    }
  }

  test("Fix shuffle with null type failure") {
    // single and other partitioning
    Seq("1", "2").foreach {
      numShufflePartitions =>
        withSQLConf("spark.sql.shuffle.partitions" -> numShufflePartitions) {
          def checkNullTypeRepartition(df: => DataFrame, numProject: Int): Unit = {
            var expected: Array[Row] = null
            withSQLConf("spark.sql.execution.sortBeforeRepartition" -> "false") {
              expected = df.collect()
            }
            val actual = df
            checkAnswer(actual, expected)
            assert(
              collect(actual.queryExecution.executedPlan) {
                case p: ProjectExec => p
              }.size == numProject
            )
            assert(
              collect(actual.queryExecution.executedPlan) {
                case shuffle: ColumnarShuffleExchangeExec => shuffle
              }.size == 1
            )
          }

          // hash
          checkNullTypeRepartition(
            spark
              .table("lineitem")
              .selectExpr("l_orderkey", "null as x")
              .repartition($"l_orderkey"),
            0
          )
          // range
          checkNullTypeRepartition(
            spark
              .table("lineitem")
              .selectExpr("l_orderkey", "null as x")
              .repartitionByRange($"l_orderkey"),
            0
          )
          // round robin
          checkNullTypeRepartition(
            spark.table("lineitem").selectExpr("l_orderkey", "null as x").repartition(),
            0
          )
          checkNullTypeRepartition(
            spark.table("lineitem").selectExpr("null as x", "null as y").repartition(),
            0
          )
        }
    }
  }

  test("fix non-deterministic filter executed twice when push down to scan") {
    val df = sql("select * from lineitem where rand() <= 0.5")
    // plan check
    val plan = df.queryExecution.executedPlan
    val scans = plan.collect { case scan: FileSourceScanExecTransformer => scan }
    val filters = plan.collect { case filter: FilterExecTransformer => filter }
    assert(scans.size == 1)
    assert(filters.size == 1)
    assert(scans.head.filterExprs().size == 1)
    val remainingFilters = FilterHandler.subtractFilters(
      splitConjunctivePredicates(filters.head.condition),
      scans.head.filterExprs())
    assert(remainingFilters.isEmpty)

    // result length check, table lineitem has 60,000 rows
    val resultLength = df.collect().length
    assert(resultLength > 25000 && resultLength < 35000)
  }

  test("Deduplicate sorting keys") {
    runQueryAndCompare("select * from lineitem order by l_orderkey, l_orderkey") {
      checkGlutenPlan[SortExecTransformer]
    }
  }

  // Enable the test after fixing https://github.com/apache/gluten/issues/6827
  ignore("Test round expression") {
    val df1 = runQueryAndCompare("SELECT round(cast(0.5549999999999999 as double), 2)") { _ => }
    checkLengthAndPlan(df1, 1)
    val df2 = runQueryAndCompare("SELECT round(cast(0.19324999999999998 as double), 2)") { _ => }
    checkLengthAndPlan(df2, 1)
  }

  test("Fix wrong rescale") {
    withTable("t") {
      sql("create table t (col0 decimal(10, 0), col1 decimal(10, 0)) using parquet")
      sql("insert into t values (0, 0)")
      runQueryAndCompare("select col0 / (col1 + 1E-8) from t") { _ => }
    }
  }

  test("Fix struct field case error") {
    val excludedRules = "org.apache.spark.sql.catalyst.optimizer.PushDownPredicates," +
      "org.apache.spark.sql.catalyst.optimizer.PushPredicateThroughNonJoin"
    withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> excludedRules) {
      withTempPath {
        path =>
          sql("select named_struct('A', a) as c1 from values (1), (2) as data(a)").write.parquet(
            path.getAbsolutePath)
          val df = spark.read
            .parquet(path.getAbsolutePath)
            .union(spark.read.parquet(path.getAbsolutePath))
            .filter("c1.A > 1")
            .select("c1.A")
          checkAnswer(df, Seq(Row(2), Row(2)))
      }
    }
  }

  // Since https://github.com/apache/gluten/pull/7330.
  test("field names contain non-ASCII characters") {
    withTempPath {
      path =>
        // scalastyle:off nonascii
        Seq((1, 2, 3, 4)).toDF("товары", "овары", "国ⅵ", "中文").write.parquet(path.getCanonicalPath)
        // scalastyle:on
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("view")
        runQueryAndCompare("select * from view") {
          checkGlutenPlan[FileSourceScanExecTransformer]
        }
    }

    withTempPath {
      path =>
        // scalastyle:off nonascii
        spark.range(10).toDF("中文").write.parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).filter("`中文`>1").createOrReplaceTempView("view")
        // scalastyle:on
        runQueryAndCompare("select * from view") {
          checkGlutenPlan[FileSourceScanExecTransformer]
        }
    }
  }

  test("test 'spark.gluten.enabled'") {
    withSQLConf(GlutenCoreConfig.GLUTEN_ENABLED.key -> "true") {
      runQueryAndCompare("select * from lineitem limit 1") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
      withSQLConf(GlutenCoreConfig.GLUTEN_ENABLED.key -> "false") {
        runQueryAndCompare("select * from lineitem limit 1") {
          checkSparkPlan[FileSourceScanExec]
        }
      }
      runQueryAndCompare("select * from lineitem limit 1") {
        checkGlutenPlan[FileSourceScanExecTransformer]
      }
    }
  }

  test("support null type in aggregate") {
    runQueryAndCompare("SELECT max(null), min(null) from range(10)".stripMargin) {
      checkGlutenPlan[HashAggregateExecTransformer]
    }
  }

  test("test get_struct_field with scalar function as input") {
    withSQLConf("spark.sql.json.enablePartialResults" -> "true") {
      withTable("t") {
        withTempPath {
          path =>
            Seq[String](
              "{\"a\":1,\"b\":[10, 11, 12]}",
              "{\"a\":2,\"b\":[20, 21, 22]}"
            ).toDF("json_str").write.parquet(path.getCanonicalPath)
            spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("t")

            val query =
              """
                | select
                |  from_json(json_str, 'a INT, b ARRAY<INT>').a,
                |  from_json(json_str, 'a INT, b ARRAY<INT>').b
                | from t
                |""".stripMargin

            runQueryAndCompare(query)(
              df => {
                val executedPlan = getExecutedPlan(df)
                assert(executedPlan.count(_.isInstanceOf[ProjectExec]) == 0)
                assert(executedPlan.count(_.isInstanceOf[ProjectExecTransformer]) == 1)
              })
        }
      }
    }
  }

  test("Blacklist expression can be handled by ColumnarPartialProject") {
    withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "regexp_replace") {
      runQueryAndCompare(
        "SELECT c_custkey, c_name, regexp_replace(c_comment, '\\w', 'something') FROM customer") {
        df =>
          val executedPlan = getExecutedPlan(df)
          assert(executedPlan.count(_.isInstanceOf[ProjectExec]) == 0)
          assert(executedPlan.count(_.isInstanceOf[ColumnarPartialProjectExec]) == 1)
      }
    }
  }

  test("Check VeloxResizeBatches is added in ShuffleRead") {
    Seq(true, false).foreach(
      coalesceEnabled => {
        withSQLConf(
          VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_OUTPUT.key -> "true",
          SQLConf.SHUFFLE_PARTITIONS.key -> "10",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> coalesceEnabled.toString
        ) {
          runQueryAndCompare(
            "SELECT l_orderkey, count(1) from lineitem group by l_orderkey".stripMargin) {
            df =>
              val executedPlan = getExecutedPlan(df)
              if (coalesceEnabled) {
                // VeloxResizeBatches(AQEShuffleRead(ShuffleQueryStage(ColumnarShuffleExchange)))
                assert(executedPlan.sliding(4).exists {
                  case Seq(
                        _: ColumnarShuffleExchangeExec,
                        _: ShuffleQueryStageExec,
                        _: AQEShuffleReadExec,
                        _: VeloxResizeBatchesExec
                      ) =>
                    true
                  case _ => false
                })
              } else {
                // VeloxResizeBatches(ShuffleQueryStage(ColumnarShuffleExchange))
                assert(executedPlan.sliding(3).exists {
                  case Seq(
                        _: ColumnarShuffleExchangeExec,
                        _: ShuffleQueryStageExec,
                        _: VeloxResizeBatchesExec) =>
                    true
                  case _ => false
                })
              }
          }
        }
      })
  }

  test("Check VeloxResizeBatches is added in ShuffleRead when cuDF is enabled") {
    Seq(true, false).foreach(
      coalesceEnabled => {
        withSQLConf(
          GlutenConfig.COLUMNAR_CUDF_ENABLED.key -> "true",
          VeloxConfig.CUDF_ENABLE_VALIDATION.key -> "false",
          VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_OUTPUT.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "10",
          SQLConf.COALESCE_PARTITIONS_ENABLED.key -> coalesceEnabled.toString
        ) {
          runQueryAndCompare(
            "SELECT l_orderkey, count(1) from lineitem group by l_orderkey".stripMargin) {
            df =>
              val executedPlan = getExecutedPlan(df)
              if (coalesceEnabled) {
                // VeloxResizeBatches(AQEShuffleRead(ShuffleQueryStage(ColumnarShuffleExchange)))
                assert(executedPlan.sliding(4).exists {
                  case Seq(
                        _: ColumnarShuffleExchangeExec,
                        _: ShuffleQueryStageExec,
                        ColumnarAQEShuffleReadExec(AQEShuffleReadExec(_, _), _),
                        _: VeloxResizeBatchesExec
                      ) =>
                    true
                  case _ => false
                })
              } else {
                // VeloxResizeBatches(ShuffleQueryStage(ColumnarShuffleExchange))
                assert(executedPlan.sliding(4).exists {
                  case Seq(
                        _: ColumnarShuffleExchangeExec,
                        _: ShuffleQueryStageExec,
                        ColumnarAQEShuffleReadExec(ShuffleQueryStageExec(_, _, _), _),
                        _: VeloxResizeBatchesExec) =>
                    true
                  case _ => false
                })
              }
          }
        }
      })
  }

  test("RowToVeloxColumnar preferredBatchBytes") {
    Seq("1", "80", "100000000").foreach(
      preferredBatchBytes => {
        withSQLConf(
          VeloxConfig.COLUMNAR_VELOX_PREFERRED_BATCH_BYTES.key -> preferredBatchBytes,
          // This test targets the RowToVeloxColumnarExec batching path, so the LocalTableScan
          // offload must stay disabled here; otherwise the local scan produces columnar batches
          // itself and no RowToVeloxColumnarExec node is inserted.
          GlutenConfig.COLUMNAR_LOCAL_TABLE_SCAN_ENABLED.key -> "false"
        ) {
          val df = Seq(1, 2, 3, 4, 5, 6, 7, 8, 9, 10).toDF("Col").select($"Col".plus(1))
          assert(df.collect().length == 10)
          val ops = collect(df.queryExecution.executedPlan) { case p: RowToVeloxColumnarExec => p }
          assert(ops.size == 1)
          val op = ops.head
          val metrics = op.metrics
          // Each row consumes 16 bytes as an UnsafeRow.
          val expectedNumBatches = preferredBatchBytes match {
            case "1" => 10
            case "80" => 2
            case _ => 1
          }
          assert(metrics("numOutputBatches").value == expectedNumBatches)
        }
      })
  }

  test("RowToVeloxColumnar nextBufferSize") {
    // Geometric 2x growth: (offset + sizeInBytes) * 2 rather than offset + sizeInBytes * 2.
    assert(RowToVeloxColumnarExec.nextBufferSize(1024L, 256, 10000L) == 2560L)

    // Capped at columnBatchBytes when doubling exceeds the batch byte limit.
    val limit32MiB = 32L << 20
    assert(RowToVeloxColumnarExec.nextBufferSize(16L << 20, 4 << 20, limit32MiB) == limit32MiB)

    // When the incoming row pushes the batch past columnBatchBytes, allocate exact required size.
    assert(
      RowToVeloxColumnarExec.nextBufferSize(16L << 20, 20 << 20, limit32MiB) ==
        (36L << 20))

    // Guard against Int overflow when sizeInBytes > Int.MaxValue / 2: widening via offset: Long
    // keeps the doubled size positive instead of overflowing Int multiplication.
    val largeRowBytes = (Int.MaxValue / 2) + 1
    assert(
      RowToVeloxColumnarExec.nextBufferSize(16L, largeRowBytes, 4L << 30) ==
        (16L + largeRowBytes) * 2L)
  }

  test("VeloxHashShuffleReader streamMerge preferredBatchBytes") {
    // A single-partition Range(64) with maxBatchSize=16 yields 4x16-row batches. With
    // bufferSize=2 and 2 hash partitions, VeloxHashShuffleWriter sets maxBatchSize_=4 after
    // the first batch and slices the remaining 3x16-row batches into 12x4-row (~2112 B)
    // payloads in the same shuffle stream (1x16 + 12x4 = 13 payloads total).
    Seq(("2500", 13L), ("5000", 7L), ("10000000", 4L)).foreach {
      case (preferredBatchBytes, expectedNumBatches) =>
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          GlutenConfig.COLUMNAR_RANGE_ENABLED.key -> "false",
          GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "16",
          GlutenConfig.SHUFFLE_WRITER_BUFFER_SIZE.key -> "2",
          GlutenConfig.SHUFFLE_WRITER_MERGE_THRESHOLD.key -> "0",
          VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_INPUT.key -> "false",
          VeloxConfig.COLUMNAR_VELOX_HASH_SHUFFLE_READER_STREAM_MERGE_ENABLED.key -> "true",
          VeloxConfig.COLUMNAR_VELOX_PREFERRED_BATCH_BYTES.key -> preferredBatchBytes
        ) {
          val df = spark
            .range(0, 64, 1, numPartitions = 1)
            .select(
              lit(0).as("k"),
              $"id",
              concat(lpad($"id".cast("string"), 4, "0"), lit("x" * 508)).as("payload")
            )
            .repartition(2, $"k")
          val rows = df.collect()
          assert(rows.length == 64)
          assert(rows.map(_.getLong(1)).sorted.sameElements(0L until 64L))

          val exchanges = collect(df.queryExecution.executedPlan) {
            case p: ColumnarShuffleExchangeExec => p
          }
          assert(exchanges.size == 1)
          assert(exchanges.head.numMappers == 1)

          val c2r = collect(df.queryExecution.executedPlan) {
            case p @ VeloxColumnarToRowExec(_: ColumnarShuffleExchangeExec) => p
          }
          assert(c2r.size == 1)
          assert(c2r.head.metrics("numInputBatches").value == expectedNumBatches)
        }
    }
  }

  test("range shuffle of TimestampNTZ produced by RowToVeloxColumnar") {
    // The Velox plan declares TimestampNTZ as TIMESTAMP_UTC. Batches converted from rows must use
    // the same type, otherwise passed-through R2C batches and batches the shuffle-input resizer
    // rebuilt from the declared type reach the shuffle writer with different row types.
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.SHUFFLE_PARTITIONS.key -> "4",
      GlutenConfig.COLUMNAR_RANGE_ENABLED.key -> "false",
      GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "4096",
      VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_INPUT.key -> "true",
      VeloxConfig.COLUMNAR_VELOX_RESIZE_BATCHES_SHUFFLE_INPUT_OUTPUT_MIN_SIZE.key -> "1024"
    ) {
      val start = java.time.LocalDateTime.of(2024, 1, 1, 0, 0)
      // A Scala UDF falls back, so its TimestampNTZ output enters native through
      // RowToVeloxColumnar. asNondeterministic() keeps CollapseProject from merging it into the
      // native Project above it.
      val toNtz = udf((i: Long) => start.plusSeconds(i)).asNondeterministic()
      // Each partition holds 9000 rows, converted into batches of 4096, 4096 and 808 rows. The
      // resizer passes the full batches through and rebuilds the short tail batch.
      val df = spark
        .range(0, 18000, 1, 2)
        .select(col("id"), toNtz(col("id")).as("ts"))
        .select(col("ts"), (col("id") * 2).as("k"))
        .orderBy(col("k"))

      val rows = df.collect()
      assert(rows.length == 18000)
      rows.zipWithIndex.foreach {
        case (row, i) =>
          assert(row.getLong(1) == i * 2L)
          assert(row.get(0) == start.plusSeconds(i))
      }
      val plan = df.queryExecution.executedPlan
      val exchange = plan.collectFirst {
        case e: ColumnarShuffleExchangeExec
            if e.outputPartitioning.isInstanceOf[RangePartitioning] =>
          e
      }.getOrElse(fail(s"Expected a columnar range shuffle:\n$plan"))
      exchange.child match {
        case VeloxResizeBatchesExec(WholeStageTransformer(project: ProjectExecTransformer, _), _) =>
          assert(project.exists(_.isInstanceOf[RowToVeloxColumnarExec]), plan.treeString)
        case _ =>
          fail(s"Expected the range shuffle to resize the native project's batches:\n$plan")
      }
    }
  }

  test("shuffle read preserves TimestampNTZ map keys and values") {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> "false",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"
    ) {
      val key = java.time.LocalDateTime.of(2024, 1, 1, 0, 0)
      val schema = new StructType()
        .add("id", LongType)
        .add("m", MapType(TimestampNTZType, TimestampNTZType))
      val input = Seq(Row(1L, Map(key -> key.plusSeconds(1))), Row(2L, Map(key -> null)))
      val df = spark
        .createDataFrame(spark.sparkContext.parallelize(input, 2), schema)
        .repartition(2, col("id"))
      val plan = df.queryExecution.executedPlan
      val exchange = plan.collectFirst {
        case e: ColumnarShuffleExchangeExec
            if e.outputPartitioning.isInstanceOf[HashPartitioning] =>
          e
      }.getOrElse(fail(s"Expected a columnar hash shuffle:\n$plan"))

      val batches = LoadArrowDataExec(exchange).executeColumnar().map {
        batch =>
          val fields = ArrowUtil.toSchema(batch).getFields.get(1).getChildren.get(0).getChildren
          val metadataKey = SparkArrowUtil.VeloxTimestampTypeMetadataKey
          val keyTag = fields.get(0).getMetadata.get(metadataKey)
          val valueTag = fields.get(1).getMetadata.get(metadataKey)
          (batch.numRows(), Option(keyTag), Option(valueTag))
      }.collect()
      assert(batches.map(_._1).sum == input.size)
      val utc = Some(SparkArrowUtil.VeloxTimestampUtcMetadataValue)
      batches.foreach {
        case (_, keyTag, valueTag) =>
          assert((keyTag, valueTag) == (utc, utc), "Expected TimestampNTZ tags on both map fields")
      }
      checkAnswer(df, input)
    }
  }

  testWithMinSparkVersion("Left single join should not result into exception", "4.0") {
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      spark.sql("create temp view x (x1, x2) as values (1, 1), (2, 2);")
      spark.sql("create temp view y (y1, y2) as values (2, 0), (3, -1);")

      runQueryAndCompare(
        "select *," +
          " (select count(*) from y where x1 = y1 and y2 + 10 = x1 + 1 group by y2) from x") {
        df =>
          assert(
            getExecutedPlan(df).collect {
              case join: BaseJoinExec if join.joinType.toString == "LeftSingle" => join
            }.size == 1
          )
      }
    }
  }

  test("GLUTEN-11539: unsupported spark.io.compression.codec throws with actionable message") {
    val conf = spark.sparkContext.getConf.clone().set("spark.io.compression.codec", "snappy")
    val ex = intercept[IllegalArgumentException] {
      GlutenShuffleUtils.getCompressionCodec(conf)
    }
    assert(ex.getMessage.contains("does not support codec 'snappy'"))
    assert(ex.getMessage.contains("spark.shuffle.compress=false"))
    assert(ex.getMessage.contains(GlutenConfig.COLUMNAR_SHUFFLE_CODEC.key))
  }

  test("GLUTEN-11539: spark.io.compression.codec=none throws pointing to spark.shuffle.compress") {
    val conf = spark.sparkContext.getConf.clone().set("spark.io.compression.codec", "none")
    val ex = intercept[IllegalArgumentException] {
      GlutenShuffleUtils.getCompressionCodec(conf)
    }
    assert(ex.getMessage.contains("spark.shuffle.compress=false"))
    assert(ex.getMessage.contains(GlutenConfig.COLUMNAR_SHUFFLE_CODEC.key))
  }

  test("GLUTEN-11539: supported spark.io.compression.codec is accepted") {
    Seq("lz4", "zstd").foreach {
      codec =>
        val conf = spark.sparkContext.getConf.clone().set("spark.io.compression.codec", codec)
        assert(GlutenShuffleUtils.getCompressionCodec(conf) === codec)
    }
  }

  test("native aggregation with spark.io.compression.codec set in upper case") {
    withSQLConf("spark.io.compression.codec" -> "ZSTD") {
      runQueryAndCompare("select l_returnflag, count(*) from lineitem group by l_returnflag") {
        checkGlutenPlan[HashAggregateExecTransformer]
      }
    }
  }

  test("exchange reuse with CTE lateral view explode") {
    // This test verifies the fix for Generate pre-project canonicalization.
    // When explode(split(col)) is used, a pre-project is inserted to compute the
    // split expression as an Alias before feeding it to the generator. Before the
    // fix, the generator use an alias expression as its sub-expression, but Spark's
    // doCanonicalize does not cope with it.
    // This caused structurally identical plans from different query
    // parts to have different canonicalized forms, preventing ReuseExchangeExec
    // from reusing exchanges.
    // With AQE on and shuffle partitions > 1, the self-join on the CTE produces
    // two identical shuffle exchanges that should be reused.
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      runQueryAndCompare("""
                           |WITH exploded AS (
                           |  SELECT l_orderkey, word
                           |  FROM lineitem
                           |  LATERAL VIEW explode(split(l_comment, ' ')) t AS word
                           |  WHERE l_orderkey < 10
                           |)
                           |SELECT count(*), sum(t1.l_orderkey + t2.l_orderkey)
                           |FROM exploded t1
                           |JOIN exploded t2 ON t1.word = t2.word
                           |""".stripMargin) {
        df =>
          val plan = df.queryExecution.executedPlan
          assert(
            collect(plan) { case p: GenerateExecTransformer => p }.nonEmpty,
            "Expected GenerateExecTransformer in the plan")
          assert(
            collect(plan) { case re: ReusedExchangeExec => re }.nonEmpty,
            "Expected ReusedExchangeExec in the plan")
      }
    }
  }
}
