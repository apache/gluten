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

class GlutenInputFileExpressionSuite extends WholeStageTransformerSuite {

  override protected val resourcePath: String = "N/A"
  override protected val fileFormat: String = "N/A"

  private def checkRows(rows: Array[org.apache.spark.sql.Row]): Unit = {
    val sorted = rows.sortBy(_.getInt(1))
    assert(sorted.map(_.getInt(1)).toSeq == Seq(1, 2, 3), sorted.mkString(", "))
    assert(sorted.take(2).forall(_.getString(0).endsWith(".parquet")), sorted.mkString(", "))
    assert(sorted(2).getString(0) == "", sorted.mkString(", "))
  }

  // Each union branch selects the function itself: the branch over a non-file source is left
  // alone, and the branch over the parquet file gets a project that produces the path.
  test("input_file_name in each union branch") {
    withTempPath {
      dir =>
        import testImplicits._
        Seq(1, 2).toDF("a").write.parquet(dir.getCanonicalPath)
        withTempView("t") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("t")
          val df = spark.sql(
            """SELECT input_file_name() AS f, a FROM t
              |UNION ALL
              |SELECT input_file_name() AS f, a FROM VALUES (3) v(a)
              |""".stripMargin)
          checkRows(df.collect())
        }
    }
  }

  // The function is evaluated above the union, so the union's children only carry `a`.
  test("input_file_name above a union of a file branch and a non-file branch") {
    withTempPath {
      dir =>
        import testImplicits._
        Seq(1, 2).toDF("a").write.parquet(dir.getCanonicalPath)
        withTempView("t") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("t")
          val df = spark.sql(
            """SELECT input_file_name() AS f, a
              |FROM (SELECT a FROM t UNION ALL SELECT a FROM VALUES (3) v(a))
              |""".stripMargin)
          checkRows(df.collect())
        }
    }
  }

  // The non-file side below a join is a project, the shape that used to get dangling references
  // to the injected attributes.
  test("input_file_name above a join with a non-file side") {
    withTempPath {
      dir =>
        import testImplicits._
        Seq(1, 2).toDF("a").write.parquet(dir.getCanonicalPath)
        withTempView("t") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("t")
          val rows = spark
            .sql(
              """SELECT input_file_name() AS f, t.a FROM t
                |JOIN (SELECT id + 1 AS b FROM range(3)) r ON t.a = r.b
                |""".stripMargin)
            .collect()
            .sortBy(_.getInt(1))
          assert(rows.map(_.getInt(1)).toSeq == Seq(1, 2), rows.mkString(", "))
          assert(rows.forall(_.getString(0).endsWith(".parquet")), rows.mkString(", "))
        }
    }
  }

  // With no file open the offset is -1 in vanilla Spark, matching Literal(-1L).
  test("input_file_block_start above a union of a file branch and a non-file branch") {
    withTempPath {
      dir =>
        import testImplicits._
        Seq(1, 2).toDF("a").write.parquet(dir.getCanonicalPath)
        withTempView("t") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("t")
          val rows = spark
            .sql(
              """SELECT input_file_block_start() AS s, a
                |FROM (SELECT a FROM t UNION ALL SELECT a FROM VALUES (3) v(a))
                |""".stripMargin)
            .collect()
            .sortBy(_.getInt(1))
          assert(rows.map(_.getInt(1)).toSeq == Seq(1, 2, 3), rows.mkString(", "))
          assert(rows.take(2).forall(_.getLong(0) >= 0), rows.mkString(", "))
          assert(rows(2).getLong(0) == -1L, rows.mkString(", "))
        }
    }
  }
}
