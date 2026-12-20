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

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.{SparkConf, SparkException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.CheckOverflowInTableInsert
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.internal.SQLConf

import org.apache.hadoop.fs.Path

class VeloxTableInsertCastSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "placeholder"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.sql.shuffle.partitions", "1")
      .set("spark.memory.offHeap.size", "2g")
      .set("spark.unsafe.exceptionOnMemoryLeak", "true")
  }

  private def withAssignment(policy: String, ansiEnabled: Boolean = false)(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString,
      GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key -> "false",
      SQLConf.STORE_ASSIGNMENT_POLICY.key -> policy) {
      f
    }
  }

  private def source(from: String, values: String): Unit = {
    sql(s"CREATE TABLE insert_cast_src (v $from) USING PARQUET")
    sql(s"INSERT INTO insert_cast_src VALUES $values").collect()
  }

  private def tableFiles(path: Path): Set[String] = {
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    val files = fs.listFiles(path, true)
    val names = Set.newBuilder[String]
    while (files.hasNext) {
      names += files.next().getPath.toString
    }
    names.result()
  }

  private def checkInsert(
      from: String,
      to: String,
      value: String,
      expected: Any,
      ansiEnabled: Boolean = false): Unit = {
    withAssignment("ANSI", ansiEnabled) {
      withTable("insert_cast_src", "insert_cast_dst") {
        source(from, s"($value), (NULL)")
        sql(s"CREATE TABLE insert_cast_dst (v $to) USING PARQUET")
        val insert = sql("INSERT INTO insert_cast_dst SELECT v FROM insert_cast_src")
        insert.collect()
        checkGlutenPlan[ProjectExecTransformer](insert)
        checkAnswer(spark.table("insert_cast_dst"), Seq(Row(expected), Row(null)))
      }
    }
  }

  test("ANSI insert uses native scalar casts with session ANSI off") {
    checkInsert("BIGINT", "INT", "2147483647L", Int.MaxValue)
    checkInsert("BIGINT", "INT", "-2147483648L", Int.MinValue)
    checkInsert("FLOAT", "DECIMAL(10,4)", "1.1", BigDecimal("1.1000").bigDecimal)
    checkInsert("DOUBLE", "DECIMAL(10,2)", "12.345", BigDecimal("12.35").bigDecimal)
    checkInsert("DECIMAL(12,3)", "DECIMAL(5,2)", "999.994", BigDecimal("999.99").bigDecimal)
  }

  test("scalar table-insert casts also offload when session ANSI is enabled") {
    checkInsert("BIGINT", "INT", "2147483647L", Int.MaxValue, ansiEnabled = true)
    checkInsert(
      "DOUBLE",
      "DECIMAL(10,2)",
      "12.345",
      BigDecimal("12.35").bigDecimal,
      ansiEnabled = true)
  }

  test("optimized conditional ANSI inserts preserve native routing and selected values") {
    withAssignment("ANSI") {
      withTable("insert_cast_src", "insert_cast_dst") {
        sql("CREATE TABLE insert_cast_src (p BOOLEAN, v DOUBLE, k INT) USING PARQUET")
        sql("INSERT INTO insert_cast_src VALUES " +
          "(true, 12.345D, 127), (false, 1000D, 1000), " +
          "(true, NULL, -128), (NULL, 1000D, -1000)").collect()
        sql("CREATE TABLE insert_cast_dst (v DECIMAL(5,2), k TINYINT) USING PARQUET")
        val insert = sql("INSERT INTO insert_cast_dst SELECT " +
          "IF(p, v, 0D), CASE WHEN p THEN k WHEN k < 0 THEN NULL ELSE 0 END " +
          "FROM insert_cast_src")
        insert.collect()
        checkGlutenPlan[ProjectExecTransformer](insert)
        val fallback = getExecutedPlan(insert).collect {
          case project: ProjectExec
              if project.projectList.exists(_.exists(_.isInstanceOf[CheckOverflowInTableInsert])) =>
            project
        }
        assert(fallback.isEmpty, insert.queryExecution.executedPlan.toString)
        checkAnswer(
          spark.table("insert_cast_dst"),
          Seq(
            Row(BigDecimal("12.35").bigDecimal, 127.toByte),
            Row(BigDecimal("0.00").bigDecimal, 0.toByte),
            Row(null, (-128).toByte),
            Row(BigDecimal("0.00").bigDecimal, null)
          )
        )
      }
    }
  }

  test("optimized conditional ANSI overflow leaves destination contents unchanged") {
    withAssignment("ANSI") {
      withTable("insert_cast_src", "insert_cast_dst") {
        sql("CREATE TABLE insert_cast_src (p BOOLEAN, v DOUBLE) USING PARQUET")
        sql("INSERT INTO insert_cast_src VALUES (true, 999.995D)").collect()
        sql("CREATE TABLE insert_cast_dst (v DECIMAL(5,2)) USING PARQUET")
        sql("INSERT INTO insert_cast_dst VALUES (1)").collect()
        val before = spark.table("insert_cast_dst").collect().toSeq
        val location = new Path(spark.sessionState.catalog
          .getTableMetadata(TableIdentifier("insert_cast_dst")).location)
        val beforeFiles = tableFiles(location)
        Seq("IF(p, v, 0D)", "CASE WHEN p THEN v ELSE 0D END").foreach {
          expression =>
            val error = intercept[SparkException] {
              sql(s"INSERT INTO insert_cast_dst SELECT $expression FROM insert_cast_src").collect()
            }
            val causes = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toSeq
            assert(causes.exists(_.getClass.getName.contains("GlutenException")), error.toString)
            checkAnswer(spark.table("insert_cast_dst"), before)
            assert(tableFiles(location) == beforeFiles)
        }
      }
    }
  }

  test("native ANSI overflow aborts the append without committing invalid rows") {
    val cases = Seq(
      ("BIGINT", "INT", "2147483648L"),
      ("BIGINT", "INT", "-2147483649L"),
      // Keep the BIGINT and DECIMAL overflow values from Spark's InsertSuite as well.
      ("DOUBLE", "BIGINT", s"${java.lang.Math.nextUp(Long.MaxValue.toDouble)}D"),
      ("DOUBLE", "BIGINT", s"${java.lang.Math.nextDown(Long.MinValue.toDouble)}D"),
      ("DECIMAL(5,2)", "DECIMAL(3,2)", "123.45"),
      ("DOUBLE", "DECIMAL(5,2)", "1000.0"),
      ("DECIMAL(12,3)", "DECIMAL(5,2)", "999.995"),
      ("DOUBLE", "DECIMAL(5,2)", "CAST('NaN' AS DOUBLE)"),
      ("DOUBLE", "DECIMAL(5,2)", "CAST('Infinity' AS DOUBLE)")
    )
    withAssignment("ANSI") {
      cases.foreach {
        case (from, to, value) =>
          withTable("insert_cast_src", "insert_cast_dst") {
            source(from, s"($value)")
            sql(s"CREATE TABLE insert_cast_dst (v $to) USING PARQUET")
            sql("INSERT INTO insert_cast_dst VALUES (1)").collect()
            val before = spark.table("insert_cast_dst").collect().toSeq
            val location = new Path(spark.sessionState.catalog
              .getTableMetadata(TableIdentifier("insert_cast_dst")).location)
            val fs = location.getFileSystem(spark.sessionState.newHadoopConf())
            val beforeFiles = tableFiles(location)
            assert(beforeFiles.nonEmpty)
            val error = intercept[SparkException] {
              sql("INSERT INTO insert_cast_dst SELECT v FROM insert_cast_src").collect()
            }
            val causes = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toSeq
            assert(causes.exists(_.getClass.getName.contains("GlutenException")), error.toString)
            val message = causes.map(_.getMessage).mkString(" ").toLowerCase(java.util.Locale.ROOT)
            assert(
              Seq("overflow", "out of range", "cannot cast", "cannot convert", "not finite")
                .exists(message.contains),
              message)
            checkAnswer(spark.table("insert_cast_dst"), before)
            assert(
              !fs.exists(new Path(location, "_temporary")),
              s"Failed append left a staging directory under $location")
            assert(
              tableFiles(location) == beforeFiles,
              s"Failed append changed destination files under $location")

            // A valid append must still work after the aborted task, using a persisted input
            // column so the same native cast and writer path execute again.
            sql(s"INSERT OVERWRITE insert_cast_src SELECT CAST(2 AS $from)").collect()
            val retry = sql("INSERT INTO insert_cast_dst SELECT v FROM insert_cast_src")
            retry.collect()
            checkGlutenPlan[ProjectExecTransformer](retry)
            val expected = sql(s"SELECT CAST(2 AS $to)").collect().toSeq
            checkAnswer(spark.table("insert_cast_dst"), before ++ expected)
            assert(
              !fs.exists(new Path(location, "_temporary")),
              s"Successful retry left a staging directory under $location")
          }
      }
    }
  }

  test("legacy assignment retains NULL-on-overflow behavior") {
    withAssignment("LEGACY") {
      withTable("insert_cast_src", "insert_cast_dst") {
        source("DOUBLE", "(1000.0)")
        sql("CREATE TABLE insert_cast_dst (v DECIMAL(5,2)) USING PARQUET")
        val insert = sql("INSERT INTO insert_cast_dst SELECT v FROM insert_cast_src")
        insert.collect()
        checkGlutenPlan[ProjectExecTransformer](insert)
        checkAnswer(spark.table("insert_cast_dst"), Row(null))
      }
    }
  }
}
