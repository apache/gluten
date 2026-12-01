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
import org.apache.gluten.execution.{ColumnarPartialProjectExec, GenerateExecTransformer, ProjectExecTransformer, SortExecTransformer, WholeStageTransformerSuite}
import org.apache.gluten.utils.Arm

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.{Alias, ArrayTransform, AttributeReference, Size}
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, NullPropagation}
import org.apache.spark.sql.execution.GlutenImplicits._
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.functions.udf

import java.io.ByteArrayOutputStream
import java.io.File
import java.io.ObjectOutputStream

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

  test("partial project RDD does not serialize the enclosing operator") {
    val df = spark.sql(
      "SELECT plus_one(cast(l_orderkey as long)), hash(l_partkey) FROM lineitem")
    val partialProjects = getExecutedPlan(df).collect {
      case project: ColumnarPartialProjectExec => project
    }
    assert(partialProjects.size == 1)

    val partialProject = partialProjects.head
    val rdd = partialProject.executeColumnar()
    val stream = new ObjectOutputStream(new ByteArrayOutputStream()) {
      enableReplaceObject(true)

      override protected def replaceObject(value: AnyRef): AnyRef = {
        assert(value ne partialProject, "The RDD closure retained its ColumnarPartialProjectExec")
        value
      }
    }
    Arm.withResource(stream)(_.writeObject(rdd))
  }
}
