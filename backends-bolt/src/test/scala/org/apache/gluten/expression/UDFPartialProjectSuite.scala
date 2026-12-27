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
import org.apache.gluten.execution.{ColumnarPartialProjectExec, FilterExecTransformer, WholeStageTransformerSuite}

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, NullPropagation}
import org.apache.spark.sql.execution.{FilterExec, ProjectExec}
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

  test("partial filter evaluates a blacklisted OR predicate on one column") {
    withSQLConf(GlutenConfig.FALLBACK_REGEXP_EXPRESSIONS.key -> "true") {
      runQueryAndCompare("""
                           |SELECT l_partkey, l_orderkey, l_comment FROM lineitem
                           |WHERE l_orderkey > 5 AND
                           |  (split(l_comment, ' ')[0] = 'the' OR split(l_comment, ' ')[0] = 'a')
                           |""".stripMargin) {
        df =>
          val plan = getExecutedPlan(df)
          val partial = plan.collect { case p: ColumnarPartialProjectExec => p }
          assert(partial.size == 1)
          assert(partial.head.projectList.last.references.map(_.name).toSet == Set("l_comment"))
          checkGlutenPlan[FilterExecTransformer](df)
          assert(!plan.exists(_.isInstanceOf[FilterExec]))
      }
    }
  }

  test("partial filter skips rows rejected before a UDF and preserves short-circuiting") {
    spark.udf.register(
      "above_five",
      (key: Long) => {
        require(key > 5)
        key > 10
      })
    Seq("l_orderkey > 5", "plus_one(l_orderkey) > 6").foreach {
      guard =>
        runQueryAndCompare(
          s"SELECT l_partkey FROM lineitem WHERE $guard AND above_five(l_orderkey)") {
          df =>
            checkGlutenPlan[ColumnarPartialProjectExec](df)
            assert(!getExecutedPlan(df).exists(_.isInstanceOf[FilterExec]))
        }
    }
  }

  test("partial filter applies a guard on an aggregate result before the UDF") {
    spark.udf.register(
      "guarded_sum",
      (total: Long) => {
        require(total > 5)
        total > 10
      })
    runQueryAndCompare("""
                         |SELECT l_orderkey, l_partkey + 1
                         |FROM (
                         |  SELECT l_orderkey, l_partkey, sum(l_linenumber) AS total
                         |  FROM lineitem GROUP BY l_orderkey, l_partkey
                         |)
                         |WHERE total > 5 AND guarded_sum(total)
                         |""".stripMargin) {
      df =>
        val partial = getExecutedPlan(df).collect { case p: ColumnarPartialProjectExec => p }
        assert(partial.size == 1)
        assert(partial.head.child.exists(_.isInstanceOf[FilterExecTransformer]))
        assert(!getExecutedPlan(df).exists(_.isInstanceOf[FilterExec]))
    }
  }

  test("partial filter skips a second UDF when the first returns null") {
    spark.udf.register(
      "nullable_guard",
      (key: Long) => if (key <= 5) null else java.lang.Boolean.TRUE)
    spark.udf.register(
      "checked_key",
      (key: Long) => {
        require(key > 5)
        key > 10
      })
    runQueryAndCompare("""
                         |SELECT l_partkey FROM lineitem
                         |WHERE nullable_guard(l_orderkey) AND checked_key(l_orderkey)
                         |""".stripMargin) {
      df => checkGlutenPlan[ColumnarPartialProjectExec](df)
    }
  }

  test("partial filter keeps a trailing native predicate behind a nullable UDF") {
    spark.udf.register(
      "skip_first",
      (key: Long) => if (key == 1) null else java.lang.Boolean.TRUE)
    runQueryAndCompare("""
                         |SELECT l_orderkey, l_partkey + 1 FROM lineitem
                         |WHERE skip_first(l_orderkey) AND
                         |  element_at(array(l_partkey), IF(l_orderkey = 1, 0, 1)) > 0
                         |""".stripMargin) {
      df =>
        val plan = getExecutedPlan(df)
        val partial = plan.collect { case p: ColumnarPartialProjectExec => p }
        assert(partial.size == 1)
        assert(partial.head.projectList.last.references.map(_.name).toSet == Set("l_orderkey"))
        assert(plan.exists {
          case f: FilterExecTransformer => f.condition.references.exists(_.name == "l_partkey")
          case _ => false
        })
    }
  }

  test("partial filter respects the partial project switch") {
    withSQLConf(GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "false") {
      runQueryAndCompare("SELECT l_partkey FROM lineitem WHERE plus_one(l_orderkey) > 3") {
        df =>
          checkSparkPlan[FilterExec](df)
          assert(!getExecutedPlan(df).exists(_.isInstanceOf[ColumnarPartialProjectExec]))
      }
    }
  }

  test("test plus_one with many columns") {
    runQueryAndCompare(
      "SELECT sum(plus_one(cast(l_orderkey as long)) + hash(l_partkey))" +
        "from lineitem " +
        "where l_orderkey < 3") {
      checkGlutenPlan[ColumnarPartialProjectExec]
    }
  }

  ignore("test plus_one in nested project lists") {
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

  test("test plus_one with many columns in project") {
    runQueryAndCompare("SELECT plus_one(cast(l_orderkey as long)), hash(l_partkey) from lineitem") {
      checkGlutenPlan[ColumnarPartialProjectExec]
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
    runQueryAndCompare("""select sum(hash(plus_one(l_extendedprice)) + hash(l_orderkey) ) as revenue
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
}
