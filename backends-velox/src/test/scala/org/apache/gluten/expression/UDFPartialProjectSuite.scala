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
package org.apache.gluten.expression

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{BasicScanExecTransformer, ColumnarPartialProjectExec, FilterExecTransformerBase, GenerateExecTransformer, ProjectExecTransformer, SortExecTransformer, WholeStageTransformerSuite}

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, ArrayTransform, AttributeReference, GreaterThan, ScalaUDF, Size, Upper}
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, NullPropagation, PushDownPredicates}
import org.apache.spark.sql.execution.{FilterExec, GenerateExec, ProjectExec}
import org.apache.spark.sql.execution.GlutenImplicits._
import org.apache.spark.sql.functions.udf

import java.io.File

case class MyStruct(a: Long, b: Array[Long])

case class MyStructWithNullValue(a: Option[Long], b: Array[Long])

class UDFPartialProjectSuite extends WholeStageTransformerSuite {
  disableFallbackCheck
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.files.maxPartitionBytes", "1g")
      .set("spark.sql.shuffle.partitions", "1")
      .set("spark.memory.offHeap.size", "2g")
      .set("spark.unsafe.exceptionOnMemoryLeak", "true")
      .set("spark.sql.autoBroadcastJoinThreshold", "-1")
      .set("spark.sql.sources.useV1SourceList", "avro")
      .set(
        "spark.sql.optimizer.excludedRules",
        ConstantFolding.ruleName + "," +
          NullPropagation.ruleName)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    val table = "lineitem"
    val tableDir = getClass.getResource(resourcePath).getFile
    val tablePath = new File(tableDir, table).getAbsolutePath
    val tableDF = spark.read.format(fileFormat).load(tablePath)
    tableDF.createOrReplaceTempView(table)

    val plusOne = udf((x: Long) => x + 1)
    spark.udf.register("plus_one", plusOne)
    val noArgument = udf(() => 15)
    spark.udf.register("no_argument", noArgument)
    val concat = udf((x: String) => x + "_concat")
    spark.udf.register("concat_concat", concat)
    val failIfLeFive = udf {
      (x: Long) =>
        if (x <= 5) throw new IllegalArgumentException(s"unexpected value $x")
        x % 2 == 0
    }
    spark.udf.register("fail_if_le_five", failIfLeFive)
    val splitUdf = udf {
      (s: String) => if (s == null) null else s.split(" ").filter(_.nonEmpty)
    }
    spark.udf.register("split_udf", splitUdf)
    val wordLengthsUdf = udf {
      (s: String) =>
        if (s == null) null else s.split(" ").filter(_.nonEmpty).map(w => w -> w.length).toMap
    }
    spark.udf.register("word_lengths_udf", wordLengthsUdf)
    val wordStructsUdf = udf {
      (s: String) =>
        if (s == null) null else s.split(" ").filter(_.nonEmpty).map(w => (w, w.length))
    }
    spark.udf.register("word_structs_udf", wordStructsUdf)

  }

  ignore("test plus_one") {
    runQueryAndCompare("SELECT sum(plus_one(cast(l_orderkey as long))) from lineitem") {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  ignore("test subquery") {
    runQueryAndCompare(
      "select plus_one(" +
        "(select plus_one(count(*)) from (values (1)) t0(inner_c))) as col " +
        "from (values (2),(3)) t1(outer_c)") {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  ignore("test plus_one with column used twice") {
    runQueryAndCompare(
      "SELECT sum(plus_one(cast(l_orderkey as long)) + hash(l_orderkey)) from lineitem") {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  ignore("test plus_one without cast") {
    runQueryAndCompare("SELECT sum(plus_one(l_orderkey) + hash(l_orderkey)) from lineitem") {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("record partial project rejection reason") {
    val rejected =
      runQueryAndCompare("SELECT plus_one(l_orderkey) FROM lineitem", noFallBack = false)(_ => {})
    assert(
      rejected.fallbackSummary().fallbackNodeToReason.flatMap(_.values).exists(_.contains(
        "Partial project rejected: " +
          "The partial projected expressions need all the columns in child output")))

    val accepted = runQueryAndCompare("SELECT plus_one(l_orderkey), l_partkey FROM lineitem") {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
    assert(
      !accepted.fallbackSummary().fallbackNodeToReason.flatMap(_.values)
        .exists(_.contains("Partial project rejected")))
  }

  test("record partial filter rejection reason") {
    val rejected = runQueryAndCompare(
      "SELECT l_orderkey FROM lineitem WHERE plus_one(l_orderkey) > 3",
      noFallBack = false)(_ => {})
    assert(
      rejected.fallbackSummary().fallbackNodeToReason.flatMap(_.values).exists(_.contains(
        "Partial filter rejected (partial project): " +
          "The partial projected expressions need all the columns in child output")))

    val accepted =
      runQueryAndCompare("SELECT l_partkey FROM lineitem WHERE plus_one(l_orderkey) > 3") {
        checkGlutenPlan[ColumnarPartialProjectExec]
      }
    assert(
      !accepted.fallbackSummary().fallbackNodeToReason.flatMap(_.values)
        .exists(_.contains("Partial filter rejected")))
  }

  test("test plus_one with many columns") {
    runQueryAndCompare(
      "SELECT sum(plus_one(cast(l_orderkey as long)) + hash(l_partkey))" +
        "from lineitem " +
        "where l_orderkey < 3") {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("test plus_one in nested project lists") {
    val sql = """
                |select plus_one(col1) as col2, l_partkey from (
                | select plus_one(l_orderkey) as col1, l_partkey from lineitem
                |)""".stripMargin
    runQueryAndCompare(sql) {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }

    val df = spark.sql(sql)
    assert(df.queryExecution.executedPlan.collect {
      case p: ColumnarPartialProjectExec => p
    }.size == 2)
  }

  test("eliminate local sort below partial project to keep collect_list order") {
    // A non-stable native sort on the grouping key would reorder collected values.
    runQueryAndCompare(
      """SELECT k, collect_list(concat_concat(v)) FROM (
        |  SELECT id % 10 AS k, cast(id AS string) AS v FROM range(0, 10000, 1, 1)
        |) GROUP BY k""".stripMargin) {
      df =>
        checkGlutenPlan[ColumnarPartialProjectExec](df)
        assert(getExecutedPlan(df).collect { case s: SortExecTransformer => s }.isEmpty)
    }
  }

  test("test plus_one with many columns in project") {
    runQueryAndCompare("SELECT plus_one(cast(l_orderkey as long)), hash(l_partkey) from lineitem") {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("lambda expression with nullable arrays uses partial project") {
    withTable("partial_project_arrays") {
      sql("""CREATE TABLE partial_project_arrays
            |(id BIGINT, items ARRAY<BIGINT>, extra BIGINT) USING PARQUET""".stripMargin)
      sql("""INSERT INTO partial_project_arrays VALUES
            |(1, array(1L, CAST(NULL AS BIGINT), 3L), 10), (2, array(), 20), (3, NULL, 30)
            |""".stripMargin)
      Seq("true", "false").foreach {
        nativeValidation =>
          withSQLConf(
            GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "true",
            GlutenConfig.NATIVE_VALIDATION_ENABLED.key -> nativeValidation) {
            runQueryAndCompare("""SELECT plus_one(id),
                                 |       transform(items, x -> x + 1) AS native_items,
                                 |       transform(items, x -> plus_one(x)) AS jvm_items,
                                 |       hash(extra)
                                 |FROM partial_project_arrays""".stripMargin) {
              df =>
                checkGlutenPlan[ColumnarPartialProjectExec](df)
                val nativeTransforms = getExecutedPlan(df).collect {
                  case p: ProjectExecTransformer =>
                    p.projectList.filter(_.exists(_.isInstanceOf[ArrayTransform])).map(_.name)
                }.flatten
                assert(nativeTransforms == Seq("native_items"))
            }
          }
      }

      withSQLConf(
        GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "true",
        GlutenConfig.NATIVE_VALIDATION_ENABLED.key -> "true") {
        // A non-literal sequence step is rejected by Velox, so the entire transform falls back.
        runQueryAndCompare("""SELECT size(transform(items, x -> sequence(1L, 10L, x))), hash(extra)
                             |FROM partial_project_arrays""".stripMargin) {
          df =>
            checkGlutenPlan[ColumnarPartialProjectExec](df)
            assert(getExecutedPlan(df).exists {
              case p: ProjectExecTransformer =>
                p.projectList.exists {
                  case Alias(Size(_: AttributeReference, _), _) => true
                  case _ => false
                }
              case _ => false
            })
        }
      }
    }
  }

  test("lambda expression with null map values uses partial project") {
    withTable("partial_project_maps") {
      sql("""CREATE TABLE partial_project_maps
            |(m MAP<INT, BIGINT>, extra BIGINT) USING PARQUET""".stripMargin)
      sql("""INSERT INTO partial_project_maps VALUES
            |(map(1, 10L, 2, CAST(NULL AS BIGINT)), 20L)""".stripMargin)

      withSQLConf(GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "true") {
        val df = sql("""SELECT transform_values(m, (k, v) -> plus_one(v)), extra + 1L
                       |FROM partial_project_maps""".stripMargin)
        checkAnswer(df, Row(Map(1 -> Long.box(11L), 2 -> null), 21L))
        checkGlutenPlan[ColumnarPartialProjectExec](df)
      }
    }
  }

  test("nested lambda with UDF and captured columns uses partial project") {
    withSQLConf(GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "true") {
      runQueryAndCompare("""SELECT transform(array(l_orderkey),
                           |         x -> transform(array(x, x + 1),
                           |           y -> plus_one(x + y + l_suppkey))), hash(l_partkey)
                           |FROM lineitem""".stripMargin) {
        checkGlutenPlan[ColumnarPartialProjectExec]
      }
    }
  }

  ignore("test function no argument") {
    runQueryAndCompare("""SELECT no_argument(), l_orderkey
                         | from lineitem limit 100""".stripMargin) {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("test nondeterministic function input_file_name") {
    val df = spark.sql("""SELECT input_file_name(), l_orderkey
                         | from lineitem limit 100""".stripMargin)
    df.collect()
    assert(
      df.queryExecution.executedPlan
        .find(p => p.isInstanceOf[ColumnarPartialProjectExec])
        .isEmpty)
  }

  test("udf in agg simple") {
    runQueryAndCheck(
      """select sum(hash(plus_one(l_extendedprice)) + hash(l_orderkey) ) as revenue
        | from   lineitem""".stripMargin) {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("udf in agg") {
    runQueryAndCompare("""select sum(hash(plus_one(l_extendedprice)) * l_discount
                         | + hash(l_orderkey) + hash(l_comment)) as revenue
                         | from   lineitem""".stripMargin) {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("test concat with string") {
    Seq("false", "true").foreach {
      useLargeVarTypes =>
        withSQLConf("spark.sql.execution.arrow.useLargeVarTypes" -> useLargeVarTypes) {
          runQueryAndCompare("SELECT concat_concat(l_comment), hash(l_partkey) from lineitem") {
            checkGlutenPlan[ColumnarPartialProjectExec]
          }
        }
    }
  }

  test("udf with array") {
    spark.udf.register("array_plus_one", udf((arr: Array[Int]) => arr.map(_ + 1)))
    runQueryAndCompare("""
                         |SELECT
                         |  l_partkey,
                         |  sort_array(array_plus_one(array_data)) as orderkey_arr_plus_one
                         |FROM (
                         | SELECT l_partkey, collect_list(l_orderkey) as array_data
                         | FROM lineitem
                         | GROUP BY l_partkey
                         |)
                         |""".stripMargin) {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("udf with map") {
    spark.udf.register(
      "map_value_plus_one",
      udf((m: Map[String, Long]) => m.map { case (key, value) => key -> (value + 1) }))
    runQueryAndCompare("""
                         |SELECT
                         |  l_partkey,
                         |  map_value_plus_one(map_data)
                         |FROM (
                         | SELECT l_partkey,
                         | map(
                         |   concat('hello', l_orderkey % 2), l_orderkey,
                         |   concat('world', l_orderkey % 2), l_orderkey
                         | ) as map_data
                         | FROM lineitem
                         |)
                         |""".stripMargin) {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("udf with struct and array") {
    spark.udf.register("struct_plus_one", udf((m: MyStruct) => MyStruct(m.a + 1, m.b.map(_ + 1))))
    runQueryAndCompare("""
                         |SELECT
                         |  l_partkey,
                         |  struct_plus_one(struct_data)
                         |FROM (
                         | SELECT l_partkey,
                         | struct(
                         |   l_orderkey % 2 as a,
                         |   array(l_orderkey % 2, l_orderkey % 2 + 1, l_orderkey % 2 + 2) as b
                         | ) as struct_data
                         | FROM lineitem
                         |)
                         |""".stripMargin) {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("GLUTEN-13655: posexplode ordinality with partial project") {
    withSQLConf(
      "spark.sql.ansi.enabled" -> "false",
      GlutenConfig.EXPRESSION_BLACK_LIST.key -> "cast",
      GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "true",
      GlutenConfig.COLUMNAR_GENERATE_ENABLED.key -> "true"
    ) {
      // Blacklisting cast makes the JVM partial project read the native ordinality.
      runQueryAndCompare("SELECT posexplode(array(l_orderkey, l_partkey)) FROM lineitem") {
        df =>
          checkGlutenPlan[GenerateExecTransformer](df)
          checkGlutenPlan[ColumnarPartialProjectExec](df)
      }
    }
  }

  // only SparkVersion >= 3.4 support columnar native writer
  testWithSpecifiedSparkVersion(
    "only the child and parent of the project both support Columnar," +
      "just add ColumnarPartialProjectExec for the project",
    "3.4",
    "3.5") {
    Seq("false", "true").foreach {
      enableNativeScanAndWriter =>
        withSQLConf(
          GlutenConfig.NATIVE_WRITER_ENABLED.key -> enableNativeScanAndWriter,
          GlutenConfig.COLUMNAR_BATCHSCAN_ENABLED.key -> enableNativeScanAndWriter
        ) {
          withTable("t1") {
            spark.sql("""
                        |create table if not exists t1 (revenue double) using parquet
                        |""".stripMargin)
            runQueryAndCompare(""" insert overwrite t1
                                 |    select (plus_one(l_extendedprice) * l_discount
                                 |      + hash(l_orderkey) + hash(l_comment)) as revenue
                                 |    from   lineitem
                                 |""".stripMargin) {

              if (enableNativeScanAndWriter.toBoolean) {
                checkGlutenPlan[ColumnarPartialProjectExec]
              } else {
                checkSparkPlan[ProjectExec]
              }
            }
          }
        }
    }
  }

  test("test struct data with null fields") {
    spark.udf.register(
      "struct_plus_one",
      udf(
        (m: MyStructWithNullValue) =>
          MyStructWithNullValue(if (m.a.isEmpty) None else Some(m.a.get + 1), m.b.map(_ + 1))))
    runQueryAndCompare("""
                         |SELECT
                         |  l_partkey,
                         |  struct_plus_one(struct_data)
                         |FROM (
                         | SELECT l_partkey,
                         | struct(
                         |   CASE WHEN l_orderkey % 2 == 0 THEN l_orderkey ELSE null END as a,
                         |   array(l_orderkey % 2, l_orderkey % 2 + 1, l_orderkey % 2 + 2) as b
                         | ) as struct_data
                         | FROM lineitem
                         |)
                         |""".stripMargin) {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("udf in filter") {
    runQueryAndCompare("SELECT l_partkey FROM lineitem WHERE plus_one(l_orderkey) > 3") {
      df =>
        checkGlutenPlan[ColumnarPartialProjectExec](df)
        checkGlutenPlan[FilterExecTransformerBase](df)
        assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
    }
  }

  test("udf in filter evaluates only rows that pass the other conjuncts") {
    runQueryAndCompare(
      "SELECT l_partkey FROM lineitem WHERE l_orderkey > 5 AND fail_if_le_five(l_orderkey)") {
      df =>
        checkGlutenPlan[ColumnarPartialProjectExec](df)
        assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
        val scanFilters = getExecutedPlan(df).collect {
          case s: BasicScanExecTransformer => s.filterExprs()
        }.flatten
        assert(scanFilters.exists {
          case GreaterThan(a: AttributeReference, _) => a.name == "l_orderkey"
          case _ => false
        })
    }
  }

  test("udf in filter is not evaluated on rows that an OR branch already accepts") {
    runQueryAndCompare(
      "SELECT l_partkey FROM lineitem WHERE l_orderkey <= 5 OR fail_if_le_five(l_orderkey)") {
      df =>
        checkGlutenPlan[ColumnarPartialProjectExec](df)
        assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
    }
  }

  test("udf in filter with several udf and native conjuncts") {
    runQueryAndCompare(
      "SELECT l_partkey FROM lineitem WHERE l_orderkey > 5 AND l_linenumber > 1 AND " +
        "plus_one(l_orderkey) > 3 AND concat_concat(l_comment) != ''") {
      df =>
        checkGlutenPlanCount[ColumnarPartialProjectExec](df, 1)
        assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
        val filters = getExecutedPlan(df).collect { case f: FilterExecTransformerBase => f }
        assert(filters.size == 2)
        val (preFilters, postFilters) =
          filters.partition(_.child.isInstanceOf[BasicScanExecTransformer])
        assert(preFilters.size == 1 && preFilters.head.cond.isInstanceOf[And])
        assert(postFilters.size == 1 && postFilters.head.cond.isInstanceOf[AttributeReference])
    }
  }

  test("udf conditions in filter short-circuit in order") {
    runQueryAndCompare(
      "SELECT l_partkey FROM lineitem WHERE plus_one(l_orderkey) > 6 AND " +
        "fail_if_le_five(l_orderkey)") {
      df =>
        checkGlutenPlanCount[ColumnarPartialProjectExec](df, 1)
        assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
    }
  }

  test("udf in project is not evaluated on rows an AND conjunct already rejects") {
    runQueryAndCompare(
      "SELECT l_orderkey > 5 AND fail_if_le_five(l_orderkey) AS flag, l_partkey FROM lineitem") {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  test("udf in filter under a non-native parent stays on Spark") {
    val query =
      "SELECT l_partkey, sum(l_orderkey) FROM lineitem WHERE plus_one(l_orderkey) > 3 " +
        "GROUP BY l_partkey"
    runQueryAndCompare(query) {
      df => assert(getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }.nonEmpty)
    }
    withSQLConf(GlutenConfig.COLUMNAR_HASHAGG_ENABLED.key -> "false") {
      runQueryAndCompare(query) {
        df =>
          assert(getExecutedPlan(df).collect { case f: FilterExec => f }.nonEmpty)
          assert(getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }.isEmpty)
      }
    }
  }

  test("udf in filter with nullable input") {
    runQueryAndCompare("""
                         |SELECT l_partkey
                         |FROM (
                         |  SELECT l_partkey, CASE WHEN l_orderkey % 2 = 0 THEN l_orderkey END AS k
                         |  FROM lineitem
                         |)
                         |WHERE plus_one(k) > 3
                         |""".stripMargin) {
      df =>
        checkGlutenPlan[ColumnarPartialProjectExec](df)
        assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
    }
  }

  test("non-deterministic filter condition falls back") {
    val df =
      spark.sql("SELECT l_partkey FROM lineitem WHERE plus_one(l_orderkey) > 3 AND rand() > 0.5")
    df.collect()
    assert(getExecutedPlan(df).collect { case f: FilterExec => f }.nonEmpty)
    assert(getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }.isEmpty)
  }

  test("udf in filter with a non-offloadable built-in conjunct") {
    // Filter on aggregate outputs so Spark does not push the unsupported regex into BatchScan.
    runQueryAndCompare("""
                         |SELECT l_partkey
                         |FROM (
                         |  SELECT l_partkey, count(*) AS cnt, max(l_orderkey) AS max_k,
                         |    max(l_comment) AS c
                         |  FROM lineitem
                         |  GROUP BY l_partkey
                         |)
                         |WHERE max_k > 5 AND plus_one(cnt) > 1 AND c RLIKE '(?<=a)[a-z]+'
                         |""".stripMargin) {
      df =>
        checkGlutenPlanCount[ColumnarPartialProjectExec](df, 1)
        assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
        val filters = getExecutedPlan(df).collect { case f: FilterExecTransformerBase => f }
        assert(filters.size == 2)
    }
  }

  test("udf in filter above a project with a udf") {
    // The shuffle keeps the Filter above the inner Project.
    withSQLConf(
      "spark.sql.optimizer.excludedRules" -> Seq(
        ConstantFolding.ruleName,
        NullPropagation.ruleName,
        PushDownPredicates.ruleName).mkString(",")) {
      runQueryAndCompare("""
                           |SELECT l_partkey
                           |FROM (
                           |  SELECT plus_one(l_orderkey) AS x, l_partkey
                           |  FROM (SELECT /*+ REPARTITION(1) */ * FROM lineitem)
                           |)
                           |WHERE plus_one(x) > 3
                           |""".stripMargin) {
        df =>
          checkGlutenPlanCount[ColumnarPartialProjectExec](df, 2)
          assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
          assert(getExecutedPlan(df).collect { case p: ProjectExec => p }.isEmpty)
      }
    }
  }

  test("udf in filter and in the project above it") {
    runQueryAndCompare(
      "SELECT plus_one(l_partkey) FROM lineitem WHERE plus_one(l_orderkey) > 3") {
      df =>
        checkGlutenPlanCount[ColumnarPartialProjectExec](df, 2)
        assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
        assert(getExecutedPlan(df).collect { case p: ProjectExec => p }.isEmpty)
    }
  }

  test("blacklisted expression in filter") {
    withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "rlike") {
      runQueryAndCompare("SELECT l_partkey FROM lineitem WHERE l_comment RLIKE 'ly.*ss'") {
        df =>
          checkGlutenPlan[ColumnarPartialProjectExec](df)
          assert(getExecutedPlan(df).collect { case f: FilterExec => f }.isEmpty)
      }
    }
  }

  test("udf in filter that needs all child columns falls back") {
    runQueryAndCompare("SELECT l_orderkey FROM lineitem WHERE plus_one(l_orderkey) > 3") {
      df => assert(getExecutedPlan(df).collect { case f: FilterExec => f }.nonEmpty)
    }
  }

  test("partial project for filter is disabled with columnar filter") {
    withSQLConf(GlutenConfig.COLUMNAR_FILTER_ENABLED.key -> "false") {
      runQueryAndCompare("SELECT l_partkey FROM lineitem WHERE plus_one(l_orderkey) > 3") {
        df =>
          assert(getExecutedPlan(df).collect { case f: FilterExec => f }.nonEmpty)
          assert(getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }.isEmpty)
      }
    }
  }

  test("partial project for filter is disabled with partial project") {
    withSQLConf(GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "false") {
      runQueryAndCompare("SELECT l_partkey FROM lineitem WHERE plus_one(l_orderkey) > 3") {
        df =>
          assert(getExecutedPlan(df).collect { case f: FilterExec => f }.nonEmpty)
          assert(getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }.isEmpty)
      }
    }
  }

  private def checkPartialGenerate(df: DataFrame): Unit = {
    checkGlutenPlan[GenerateExecTransformer](df)
    checkGlutenPlan[ColumnarPartialProjectExec](df)
    assert(getExecutedPlan(df).collect { case g: GenerateExec => g }.isEmpty)
  }

  private def checkVanillaGenerate(df: DataFrame): Unit = {
    assert(getExecutedPlan(df).collect { case g: GenerateExec => g }.nonEmpty)
    assert(getExecutedPlan(df).collect { case g: GenerateExecTransformer => g }.isEmpty)
    assert(getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }.isEmpty)
  }

  private val nullableWords =
    "CASE WHEN length(l_comment) % 3 = 0 THEN split_udf(l_comment) " +
      "WHEN length(l_comment) % 3 = 1 THEN split_udf(substr(l_comment, 1, 0)) END"

  test("udf in explode") {
    runQueryAndCompare("SELECT l_partkey, explode(split_udf(l_comment)) FROM lineitem") {
      df =>
        checkPartialGenerate(df)
        assert(getExecutedPlan(df).collect { case p: ProjectExecTransformer => p }.isEmpty)
    }
  }

  test("udf in posexplode and outer generators") {
    Seq(
      "posexplode(split_udf(l_comment))",
      s"explode_outer($nullableWords)",
      s"posexplode_outer($nullableWords)"
    ).foreach {
      generator =>
        runQueryAndCompare(s"SELECT l_partkey, $generator FROM lineitem") {
          checkPartialGenerate
        }
    }
  }

  test("udf in explode of a map") {
    runQueryAndCompare("SELECT l_partkey, explode(word_lengths_udf(l_comment)) FROM lineitem") {
      checkPartialGenerate
    }
  }

  test("udf in inline") {
    val nullableStructs =
      "CASE WHEN length(l_comment) % 3 = 0 THEN word_structs_udf(l_comment) " +
        "WHEN length(l_comment) % 3 = 1 THEN word_structs_udf(substr(l_comment, 1, 0)) END"
    Seq(
      "inline(word_structs_udf(l_comment))",
      s"inline_outer($nullableStructs)"
    ).foreach {
      generator =>
        runQueryAndCompare(s"SELECT l_partkey, $generator FROM lineitem") {
          checkPartialGenerate
        }
    }
  }

  test("blacklisted expression in explode") {
    withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "from_json") {
      runQueryAndCompare(
        "SELECT l_partkey, " +
          "explode(from_json(concat('[\"', l_comment, '\",\"x\"]'), 'array<string>')) " +
          "FROM lineitem") {
        df =>
          checkPartialGenerate(df)
          assert(df.collect().nonEmpty)
      }
    }
  }

  test("record partial generate rejection reason") {
    val rejected = runQueryAndCompare(
      "SELECT explode(split_udf(l_comment)) FROM lineitem",
      noFallBack = false) {
      checkVanillaGenerate
    }
    assert(
      rejected.fallbackSummary().fallbackNodeToReason.flatMap(_.values).exists(_.contains(
        "Partial generate rejected (partial project): " +
          "The partial projected expressions need all the columns in child output")))

    val accepted =
      runQueryAndCompare("SELECT l_partkey, explode(split_udf(l_comment)) FROM lineitem") {
        checkPartialGenerate
      }
    assert(
      !accepted.fallbackSummary().fallbackNodeToReason.flatMap(_.values)
        .exists(_.contains("Partial generate rejected")))
  }

  test("udf in project below a udf in explode with partial generate disabled") {
    withSQLConf(GlutenConfig.ENABLE_COLUMNAR_PARTIAL_GENERATE.key -> "false") {
      runQueryAndCompare(
        "SELECT l_partkey, explode(split_udf(c)) " +
          "FROM (SELECT l_partkey, concat_concat(l_comment) AS c FROM lineitem)") {
        df =>
          checkPartialGenerate(df)
          assert(getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }.size == 2)
          assert(getExecutedPlan(df).collect { case p: ProjectExec => p }.isEmpty)
      }
    }
  }

  test("udf mixed with native expressions in explode") {
    runQueryAndCompare(
      "SELECT l_partkey, explode(array(concat_concat(l_comment), upper(l_comment))) " +
        "FROM lineitem") {
      df =>
        checkPartialGenerate(df)
        val plan = getExecutedPlan(df)
        val partialProjects = plan.collect { case p: ColumnarPartialProjectExec => p }
        val replaced = partialProjects.flatMap(_.replacedAlias)
        assert(replaced.size == 1)
        assert(replaced.head.child.isInstanceOf[ScalaUDF])
        assert(plan.exists {
          case p: ProjectExecTransformer =>
            p.projectList.exists(_.find(_.isInstanceOf[Upper]).isDefined)
          case _ => false
        })
    }
  }

  test("udf in project above a udf in explode") {
    runQueryAndCompare(
      "SELECT l_partkey, concat_concat(w) " +
        "FROM (SELECT l_partkey, explode(split_udf(l_comment)) AS w FROM lineitem)") {
      df =>
        checkPartialGenerate(df)
        assert(getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }.size == 2)
        assert(getExecutedPlan(df).collect { case p: ProjectExec => p }.isEmpty)
    }
  }

  test("udf in generator over a vanilla child stays vanilla") {
    // Selecting every column the filter outputs keeps a native column-pruning project out of
    // the way, so the generate's child is the vanilla filter.
    withSQLConf(GlutenConfig.COLUMNAR_FILTER_ENABLED.key -> "false") {
      runQueryAndCompare(
        "SELECT l_orderkey, l_partkey, explode(split_udf(l_comment)) FROM lineitem " +
          "WHERE l_orderkey > 5",
        noFallBack = false) {
        checkVanillaGenerate
      }
    }
  }

  test("udf in explode with a lambda over its result") {
    runQueryAndCompare(
      "SELECT l_partkey, explode(transform(split_udf(l_comment), x -> upper(x))) FROM lineitem") {
      checkPartialGenerate
    }
  }

  test("non-deterministic generator input stays vanilla") {
    val df = spark.sql(
      "SELECT l_partkey, explode(split_udf(concat(l_comment, cast(rand(1) as string)))) " +
        "FROM lineitem")
    df.collect()
    checkVanillaGenerate(df)
  }

  test("explode without udf is unchanged") {
    runQueryAndCompare("SELECT l_partkey, explode(array(l_orderkey, l_partkey)) FROM lineitem") {
      df =>
        checkGlutenPlan[GenerateExecTransformer](df)
        assert(getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }.isEmpty)
    }
  }

  test("partial project for generate can be disabled") {
    Seq(
      Seq(GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "false"),
      Seq(GlutenConfig.COLUMNAR_GENERATE_ENABLED.key -> "false"),
      Seq(GlutenConfig.COLUMNAR_PROJECT_ENABLED.key -> "false"),
      Seq(GlutenConfig.COLUMNAR_SCAN_ONLY_ENABLED.key -> "true")
    ).foreach {
      confs =>
        withSQLConf(confs: _*) {
          runQueryAndCompare(
            "SELECT l_partkey, explode(split_udf(l_comment)) FROM lineitem",
            noFallBack = false) {
            checkVanillaGenerate
          }
        }
    }
  }
}
