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
package org.apache.gluten.execution.python

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ArrowColumnarToVeloxColumnarExec, LoadArrowDataExec, OffloadArrowDataExec, WholeStageTransformerSuite}

import org.apache.spark.SparkConf
import org.apache.spark.api.python.ColumnarArrowEvalPythonExec
import org.apache.spark.sql.{DataFrame, IntegratedUDFTestUtils, Row}
import org.apache.spark.sql.execution.python.UserDefinedPythonFunction
import org.apache.spark.sql.functions.{count, max, sum}
import org.apache.spark.sql.types.{DataType, LongType, StringType}
import org.apache.spark.util.SparkVersionUtil

class ArrowEvalPythonExecSuite extends WholeStageTransformerSuite {

  import IntegratedUDFTestUtils._
  import testImplicits.localSeqToDatasetHolder
  import testImplicits.newProductEncoder

  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"
  private val pyarrowTestUDFString =
    newTestScalarPandasUDF(name = "pyarrowUDF", returnType = Some(StringType))
  private val pyarrowTestUDFLong =
    newTestScalarPandasUDF(name = "pyarrowUDF", returnType = Some(LongType))
  // Spark exposes these values through a package-private PythonEvalType object.
  private val SQL_BATCHED_UDF = 100
  private val SQL_ARROW_BATCHED_UDF = 101
  private lazy val arrowBatchedTestUDFString =
    newTestArrowBatchedPythonUDF(name = "arrowBatchedUDF", returnType = Some(StringType))

  override def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.sql.shuffle.partitions", "1")
      .set("spark.default.parallelism", "1")
      .set("spark.executor.cores", "1")
  }

  // TODO: fix on spark-4.1
  testWithMaxSparkVersion("arrow_udf test: without projection", "4.0") {
    lazy val base =
      Seq(("1", 1), ("1", 2), ("2", 1), ("2", 2), ("3", 1), ("3", 2), ("0", 1), ("3", 0))
        .toDF("a", "b")
    lazy val expected = Seq(
      ("1", "1"),
      ("1", "1"),
      ("2", "2"),
      ("2", "2"),
      ("3", "3"),
      ("3", "3"),
      ("0", "0"),
      ("3", "3")
    ).toDF("a", "p_a")

    val df2 = base.select("a").withColumn("p_a", pyarrowTestUDFString(base("a")))
    checkSparkPlan[ColumnarArrowEvalPythonExec](df2)
    checkAnswer(df2, expected)
  }

  // TODO: fix on spark-4.1
  testWithMaxSparkVersion("arrow_udf test: with unrelated projection", "4.0") {
    lazy val base =
      Seq(("1", 1), ("1", 2), ("2", 1), ("2", 2), ("3", 1), ("3", 2), ("0", 1), ("3", 0))
        .toDF("a", "b")
    lazy val expected = Seq(
      ("1", 1, "1", 2),
      ("1", 2, "1", 4),
      ("2", 1, "2", 2),
      ("2", 2, "2", 4),
      ("3", 1, "3", 2),
      ("3", 2, "3", 4),
      ("0", 1, "0", 2),
      ("3", 0, "3", 0)
    ).toDF("a", "b", "p_a", "d_b")

    val df =
      base.withColumn("p_a", pyarrowTestUDFString(base("a"))).withColumn("d_b", base("b") * 2)
    checkSparkPlan[ColumnarArrowEvalPythonExec](df)
    checkAnswer(df, expected)
  }

  // TODO: fix on spark-4.1
  testWithMaxSparkVersion("arrow_udf test: with preprojection", "4.0") {
    lazy val base =
      Seq(("1", 1), ("1", 2), ("2", 1), ("2", 2), ("3", 1), ("3", 2), ("0", 1), ("3", 0))
        .toDF("a", "b")
    lazy val expected = Seq(
      ("1", 1, 2, "1", 2),
      ("1", 2, 4, "1", 4),
      ("2", 1, 2, "2", 2),
      ("2", 2, 4, "2", 4),
      ("3", 1, 2, "3", 2),
      ("3", 2, 4, "3", 4),
      ("0", 1, 2, "0", 2),
      ("3", 0, 0, "3", 0)
    ).toDF("a", "b", "d_b", "p_a", "p_b")
    val df = base
      .withColumn("d_b", base("b") * 2)
      .withColumn("p_a", pyarrowTestUDFString(base("a")))
      .withColumn("p_b", pyarrowTestUDFLong(base("b") * 2))
    checkAnswer(df, expected)
  }

  testWithMinSparkVersion("arrow_udf test: chained UDFs over small batches with nulls", "4.0") {
    withSQLConf("spark.gluten.sql.columnar.maxBatchSize" -> "64") {
      val base = spark
        .range(0, 1000, 1, 2)
        .selectExpr(
          "id",
          "if(id % 11 = 0, null, cast(id % 7 as string)) as s",
          "if(id % 5 = 0, null, id * 1.5) as d")
      // Velox operators both below and above the UDF, over many small batches.
      def query(): DataFrame = base
        .filter("id > 10")
        .withColumn("p_s", pyarrowTestUDFString(base("s")))
        .filter("p_s <> '3'")
        .groupBy("p_s")
        .agg(sum("d").as("sum_d"), count("*").as("cnt"))
      var expected: Seq[Row] = Seq.empty
      withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
        expected = query().collect().toSeq
      }
      val df = query()
      checkAnswer(df, expected)
      checkSparkPlan[ColumnarArrowEvalPythonExec](df)
      // The UDFs take and produce Velox batches, so no Arrow transitions are needed around them.
      val plan = getExecutedPlan(df)
      val udfs = plan.collect { case p: ColumnarArrowEvalPythonExec => p }
      assert(udfs.size == 2, plan)
      assert(udfs.forall(!_.child.isInstanceOf[LoadArrowDataExec]), plan)
      val offloadedUdfs = plan.collect {
        case p: OffloadArrowDataExec if p.child.isInstanceOf[ColumnarArrowEvalPythonExec] => p
      }
      assert(offloadedUdfs.isEmpty, plan)
    }
  }

  testWithMinSparkVersion("arrow batched python udf over parquet scan", "4.0") {
    withTempPath {
      f =>
        Seq(("MAIL", 1), ("RAIL", 2), ("SHIP", 3)).toDF("shipmode", "id").write.parquet(
          f.getCanonicalPath)
        val base = spark.read.parquet(f.getCanonicalPath)
        val arrowUdfCol = arrowBatchedTestUDFString(base("shipmode")).as("shipmode_arrow")
        val df = base.select(arrowUdfCol).agg(max("shipmode_arrow").as("max_shipmode"))
        val expected = Seq(Tuple1("SHIP")).toDF("max_shipmode")

        checkAnswer(df, expected)
        checkSparkPlan[ColumnarArrowEvalPythonExec](df)
    }
  }

  test("arrow_udf test: empty input and empty partitions") {
    withTempPath {
      f =>
        (0 until 20).map(i => (i.toLong, s"v$i")).toDF("id", "s").write.parquet(f.getCanonicalPath)
        val base = spark.read.parquet(f.getCanonicalPath)
        // No row at all: every partition's input is empty.
        val none = base.filter("id < 0").withColumn("p_s", pyarrowTestUDFString(base("s")))
        checkAnswer(none, Seq.empty[Row])
        // Some partitions have rows and some don't.
        val some = base
          .filter("id < 3")
          .repartition(8)
          .withColumn("p_s", pyarrowTestUDFString(base("s")))
        checkAnswer(some, (0 until 3).map(i => Row(i.toLong, s"v$i", s"v$i")))
        checkSparkPlan[ColumnarArrowEvalPythonExec](some)
    }
  }

  test("arrow_udf test: several batches in one partition") {
    withSQLConf(GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "16") {
      withTempPath {
        f =>
          (0 until 100).map(i => (i.toLong, s"v$i")).toDF("id", "s").coalesce(1).write.parquet(
            f.getCanonicalPath)
          val base = spark.read.parquet(f.getCanonicalPath)
          assert(base.rdd.getNumPartitions == 1)
          val df = base.withColumn("p_s", pyarrowTestUDFString(base("s")))
          checkAnswer(df, (0 until 100).map(i => Row(i.toLong, s"v$i", s"v$i")))
          val udfs = getExecutedPlan(df).collect { case p: ColumnarArrowEvalPythonExec => p }
          assert(udfs.size == 1)
          assert(udfs.head.metrics("numOutputBatches").value > 1)
      }
    }
  }

  test("arrow_udf test: input columns of many types pass through natively") {
    // Only the column the UDF reads is loaded to Java. The others stay in Velox and are merged
    // with the UDF result natively, so check every type survives that unchanged.
    withTempPath {
      f =>
        spark
          .range(0, 300, 1, 2)
          .selectExpr(
            "id",
            "cast(id as int) as i",
            "if(id % 7 = 0, null, id * 1.25) as d",
            "cast(id as decimal(20, 4)) as dec",
            "if(id % 5 = 0, null, concat('s', cast(id as string))) as s",
            "date_add(date'2020-01-01', cast(id as int)) as dt",
            "array(id, if(id % 3 = 0, null, id + 1)) as arr",
            "named_struct('a', id, 'b', cast(id as string)) as st",
            "map(cast(id as string), id) as m",
            "id % 2 = 0 as b"
          )
          .write
          .parquet(f.getCanonicalPath)
        val base = spark.read.parquet(f.getCanonicalPath)
        def query(): DataFrame = base.withColumn("p_s", pyarrowTestUDFString(base("s")))
        val df = assertMatchesVanilla(query())
        assertNoArrowTransitions(df)
    }
  }

  test("arrow_udf test: several UDFs reading columns out of order") {
    withSQLConf(GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "32") {
      withTempPath {
        f =>
          spark
            .range(0, 200, 1, 2)
            .selectExpr("id", "cast(id * 2 as string) as s", "if(id % 4 = 0, null, id % 9) as n")
            .write
            .parquet(f.getCanonicalPath)
          val base = spark.read.parquet(f.getCanonicalPath)
          // The UDFs read the last and the first column, in that order, and one column twice.
          def query(): DataFrame = base
            .withColumn("p_n", pyarrowTestUDFLong(base("n")))
            .withColumn("p_id", pyarrowTestUDFLong(base("id")))
            .withColumn("p_n2", pyarrowTestUDFLong(base("n")))
          val df = assertMatchesVanilla(query())
          assertNoArrowTransitions(df)
      }
    }
  }

  test("arrow_udf test: filtered (dictionary encoded) input vectors") {
    withSQLConf(GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "32") {
      withTempPath {
        f =>
          spark
            .range(0, 200, 1, 1)
            .selectExpr("id", "concat('v', cast(id as string)) as s")
            .write
            .parquet(f.getCanonicalPath)
          val base = spark.read.parquet(f.getCanonicalPath)
          // The filter leaves Velox dictionary vectors, which the UDF input selection and the
          // native merge must both handle.
          def query(): DataFrame = {
            val filtered = base.filter("id % 3 = 0")
            filtered.withColumn("p_s", pyarrowTestUDFString(filtered("s")))
          }
          val df = assertMatchesVanilla(query())
          assertNoArrowTransitions(df)
      }
    }
  }

  private def assertMatchesVanilla(query: => DataFrame): DataFrame = {
    var expected: Seq[Row] = Seq.empty
    withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
      expected = query.collect().toSeq
    }
    val df = query
    checkAnswer(df, expected)
    checkSparkPlan[ColumnarArrowEvalPythonExec](df)
    df
  }

  /** The UDFs take and produce Velox batches, so no Arrow transitions are needed around them. */
  private def assertNoArrowTransitions(df: DataFrame): Unit = {
    val plan = getExecutedPlan(df)
    assert(plan.exists(_.isInstanceOf[ColumnarArrowEvalPythonExec]), plan)
    assert(
      !plan.exists {
        p =>
          p.isInstanceOf[LoadArrowDataExec] || p.isInstanceOf[OffloadArrowDataExec] ||
          p.isInstanceOf[ArrowColumnarToVeloxColumnarExec]
      },
      plan)
  }

  private def newTestArrowBatchedPythonUDF(
      name: String,
      returnType: Option[DataType] = None): UserDefinedPythonFunction = {
    val pythonUDF =
      newTestPythonUDF(name, returnType, Some(SQL_ARROW_BATCHED_UDF))
    val udf = pythonUDF.getClass
      .getMethod("udf")
      .invoke(pythonUDF)
      .asInstanceOf[UserDefinedPythonFunction]
    if (SparkVersionUtil.gteSpark41) {
      udf
    } else {
      udf.copy(
        udf.name,
        udf.func,
        udf.dataType,
        SQL_ARROW_BATCHED_UDF,
        udf.udfDeterministic)
    }
  }

  private def newTestPythonUDF(
      name: String,
      returnType: Option[DataType] = None,
      pythonEvalType: Option[Int] = None): TestPythonUDF = {
    if (SparkVersionUtil.gteSpark41) {
      classOf[TestPythonUDF]
        .getConstructor(
          classOf[String],
          classOf[Option[DataType]],
          Integer.TYPE,
          java.lang.Boolean.TYPE)
        .newInstance(
          name,
          returnType,
          pythonEvalType.getOrElse(SQL_BATCHED_UDF).asInstanceOf[Integer],
          java.lang.Boolean.TRUE)
    } else if (SparkVersionUtil.gteSpark40) {
      // After https://github.com/apache/spark/pull/42864 which landed in Spark 4.0, the return
      // type of the UDF must be explicitly specified when creating the UDF instance with column
      // expressions as parameter.
      classOf[TestPythonUDF]
        .getConstructor(classOf[String], classOf[Option[DataType]])
        .newInstance(name, returnType)
    } else {
      TestPythonUDF(name)
    }
  }

  private def newTestScalarPandasUDF(
      name: String,
      returnType: Option[DataType] = None): TestScalarPandasUDF = {
    if (SparkVersionUtil.gteSpark40) {
      // After https://github.com/apache/spark/pull/42864 which landed in Spark 4.0, the return
      // type of the UDF must be explicitly specified when creating the UDF instance with column
      // expressions as parameter.
      classOf[TestScalarPandasUDF]
        .getConstructor(classOf[String], classOf[Option[DataType]])
        .newInstance(name, returnType)
    } else {
      TestScalarPandasUDF(name)
    }
  }
}
