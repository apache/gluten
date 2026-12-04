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

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{Alias, InputFileName}
import org.apache.spark.sql.execution.{LocalTableScanExec, ProjectExec}

/**
 * The input file functions are pushed down to the scan that supplies the rows. Where a project
 * above a union or a join calls them, a branch with no file source has to produce the attribute
 * too, or the union's children end up with different numbers of columns.
 */
class GlutenInputFileExpressionSuite extends WholeStageTransformerSuite {

  override protected val resourcePath: String = "N/A"
  override protected val fileFormat: String = "N/A"

  private def withParquetTable(query: String => Unit): Unit = {
    withTempPath {
      dir =>
        import testImplicits._
        Seq(1, 2).toDF("a").write.parquet(dir.getCanonicalPath)
        withTempView("t") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("t")
          query(dir.getCanonicalPath)
        }
    }
  }

  private def sortByA(rows: Array[Row]): Seq[Row] = rows.sortBy(_.getInt(1)).toSeq

  /** Whether a branch that reads no file produces the injected attribute as an input file call. */
  private def hasInjectedInputFileCall(df: DataFrame): Boolean =
    df.queryExecution.executedPlan.collect { case p: ProjectExec => p }.exists {
      p =>
        p.child.isInstanceOf[LocalTableScanExec] && p.projectList.exists {
          case Alias(_: InputFileName, _) => true
          case _ => false
        }
    }

  private def checkNameRows(rows: Array[Row]): Unit = {
    val sorted = sortByA(rows)
    assert(sorted.map(_.getInt(1)) == Seq(1, 2, 3), sorted.mkString(", "))
    assert(sorted.take(2).forall(_.getString(0).endsWith(".parquet")), sorted.mkString(", "))
    assert(sorted(2).getString(0) == "", sorted.mkString(", "))
  }

  // Control: each branch calls the function itself, which the rule already handled before the
  // fix. It does not exercise the union case and is kept to catch a regression in that path.
  test("input_file_name in each union branch") {
    withParquetTable {
      _ =>
        val df = spark.sql(
          """SELECT input_file_name() AS f, a FROM t
            |UNION ALL
            |SELECT input_file_name() AS f, a FROM VALUES (3) v(a)
            |""".stripMargin)
        checkNameRows(df.collect())
    }
  }

  test("input_file_name above a union of a file branch and a non-file branch") {
    withParquetTable {
      _ =>
        val df = spark.sql(
          """SELECT input_file_name() AS f, a
            |FROM (SELECT a FROM t UNION ALL SELECT a FROM VALUES (3) v(a))
            |""".stripMargin)
        checkNameRows(df.collect())
        // The non-file branch must produce the attribute as an input file function call; vanilla
        // Spark returns "" where no file is open, and an RDD-backed branch returns the real path.
        assert(hasInjectedInputFileCall(df), df.queryExecution.executedPlan.toString)
    }
  }

  // The union takes its output from the first child, so this order is the one where the literal
  // attribute has to keep the exprId the project above the union refers to.
  test("input_file_name above a union whose first child has no file source") {
    withParquetTable {
      _ =>
        val df = spark.sql(
          """SELECT input_file_name() AS f, a
            |FROM (SELECT a FROM VALUES (3) v(a) UNION ALL SELECT a FROM t)
            |""".stripMargin)
        checkNameRows(df.collect())
    }
  }

  // Control: the injected attribute is supplied by the file side, and the non-file side only has
  // to keep its own columns. This shape already worked before the fix.
  test("input_file_name above a join with a non-file side") {
    withParquetTable {
      _ =>
        val rows = spark
          .sql(
            """SELECT input_file_name() AS f, t.a FROM t
              |JOIN (SELECT id + 1 AS b FROM range(3)) r ON t.a = r.b
              |""".stripMargin)
          .collect()
        val sorted = sortByA(rows)
        assert(sorted.map(_.getInt(1)) == Seq(1, 2), sorted.mkString(", "))
        assert(sorted.forall(_.getString(0).endsWith(".parquet")), sorted.mkString(", "))
    }
  }

  // The offsets are read from the scan for file rows; with no file open they are -1, as in
  // vanilla Spark.
  test("input file offsets above a union with a non-file branch") {
    withParquetTable {
      _ =>
        val rows = spark
          .sql(
            """SELECT input_file_block_start() AS s, input_file_block_length() AS l, a
              |FROM (SELECT a FROM t UNION ALL SELECT a FROM VALUES (3) v(a))
              |""".stripMargin)
          .collect()
        val sorted = rows.sortBy(_.getInt(2)).toSeq
        assert(sorted.map(_.getInt(2)) == Seq(1, 2, 3), sorted.mkString(", "))
        assert(
          sorted.take(2).forall(r => r.getLong(0) == 0L && r.getLong(1) > 0L),
          sorted.mkString(", "))
        assert(sorted(2).getLong(0) == -1L && sorted(2).getLong(1) == -1L, sorted.mkString(", "))
    }
  }

  // An aggregate above the scan does not pass an extra column through. The union still needs the
  // column on every child, and the value is whatever vanilla Spark returns above the aggregate.
  // AQE is off so the scan stays in the same plan: with a query stage in between, the rule does
  // not see the union.
  test("input_file_name above a union with an aggregate branch") {
    withParquetTable {
      _ =>
        val sql =
          """SELECT input_file_name() AS f, c FROM (
            |  SELECT count(*) AS c FROM t
            |  UNION ALL
            |  SELECT 1
            |)
            |""".stripMargin
        withSQLConf("spark.sql.adaptive.enabled" -> "false") {
          val glutenRows = spark.sql(sql).collect().sortBy(_.getLong(1))
          var vanillaRows: Array[Row] = Array.empty
          withSQLConf("spark.gluten.enabled" -> "false") {
            vanillaRows = spark.sql(sql).collect().sortBy(_.getLong(1))
          }
          assert(glutenRows.map(_.getLong(1)).toSeq == Seq(1L, 2L), glutenRows.mkString(", "))
          assert(
            glutenRows.map(r => (r.getString(0), r.getLong(1))).toSeq ==
              vanillaRows.map(r => (r.getString(0), r.getLong(1))).toSeq,
            s"gluten: ${glutenRows.mkString(", ")}; vanilla: ${vanillaRows.mkString(", ")}"
          )
        }
    }
  }

  // A distinct aggregate reads its input through an expand, which drops the injected column
  // before the aggregate does. The file block is closed by the time the rows reach the project
  // above, so the value is what vanilla Spark returns.
  test("input_file_name above a union with a distinct aggregate branch") {
    withParquetTable {
      _ =>
        val sql =
          """SELECT input_file_name() AS f, c, d FROM (
            |  SELECT count(DISTINCT a) AS c, count(DISTINCT a + 1) AS d FROM t
            |  UNION ALL
            |  SELECT 1, 2
            |)
            |""".stripMargin
        withSQLConf("spark.sql.adaptive.enabled" -> "false") {
          val glutenRows = spark.sql(sql).collect().sortBy(_.getLong(1))
          var vanillaRows: Array[Row] = Array.empty
          withSQLConf("spark.gluten.enabled" -> "false") {
            vanillaRows = spark.sql(sql).collect().sortBy(_.getLong(1))
          }
          assert(glutenRows.length == 2, glutenRows.mkString(", "))
          assert(
            glutenRows.map(r => (r.getString(0), r.getLong(1), r.getLong(2))).toSeq ==
              vanillaRows.map(r => (r.getString(0), r.getLong(1), r.getLong(2))).toSeq,
            s"gluten: ${glutenRows.mkString(", ")}; vanilla: ${vanillaRows.mkString(", ")}"
          )
        }
    }
  }

  // The predicate on the function stays above the union: it is non-deterministic, so Spark does
  // not push it down. The filter entry therefore reaches the same union walk as the project entry.
  test("input_file_name in a filter above a union with a non-file branch") {
    withParquetTable {
      _ =>
        val rows = spark
          .sql(
            """SELECT a FROM (SELECT a FROM t UNION ALL SELECT a FROM VALUES (3) v(a))
              |WHERE input_file_name() LIKE '%.parquet'
              |""".stripMargin)
          .collect()
          .sortBy(_.getInt(0))
        assert(rows.map(_.getInt(0)).toSeq == Seq(1, 2), rows.mkString(", "))
    }
  }

  // Without a union, a single aggregate between the project and the scan does not pass the
  // injected attribute through either. The filter on the aggregate result keeps the project from
  // being folded into the aggregate, so the rule's project entry really runs. AQE is off so the
  // scan stays in the same plan.
  test("input_file_name above an aggregate") {
    withParquetTable {
      _ =>
        val sql =
          """SELECT input_file_name() AS f, c
            |FROM (SELECT a, count(*) AS c FROM t GROUP BY a) WHERE c > 0
            |""".stripMargin
        withSQLConf("spark.sql.adaptive.enabled" -> "false") {
          val glutenRows = spark.sql(sql).collect().sortBy(_.getLong(1))
          var vanillaRows: Array[Row] = Array.empty
          withSQLConf("spark.gluten.enabled" -> "false") {
            vanillaRows = spark.sql(sql).collect().sortBy(_.getLong(1))
          }
          assert(glutenRows.map(_.getLong(1)).toSeq == Seq(1L, 1L), glutenRows.mkString(", "))
          assert(
            glutenRows.map(r => (r.getString(0), r.getLong(1))).toSeq ==
              vanillaRows.map(r => (r.getString(0), r.getLong(1))).toSeq,
            s"gluten: ${glutenRows.mkString(", ")}; vanilla: ${vanillaRows.mkString(", ")}"
          )
        }
    }
  }

  // The union is the build side of the join: its output crosses a BroadcastExchange before the
  // probe task runs. The rule does not cross exchange boundaries, so it leaves this plan alone.
  // The function evaluates in the probe task with no file open and returns "" for every row.
  // AQE is off so the exchange is visible to the rule.
  test("input_file_name above a union used as a broadcast build side") {
    withParquetTable {
      _ =>
        val sql =
          """SELECT /*+ BROADCAST(s) */ input_file_name() AS f, u.a
            |FROM (SELECT a FROM t UNION ALL SELECT a FROM VALUES (3) v(a)) s
            |JOIN (SELECT a FROM VALUES (1), (2), (3) u(a)) u ON s.a = u.a
            |ORDER BY u.a
            |""".stripMargin
        withSQLConf("spark.sql.adaptive.enabled" -> "false") {
          val glutenRows = spark.sql(sql).collect().sortBy(_.getInt(1))
          var vanillaRows: Array[Row] = Array.empty
          withSQLConf("spark.gluten.enabled" -> "false") {
            vanillaRows = spark.sql(sql).collect().sortBy(_.getInt(1))
          }
          assert(glutenRows.map(_.getInt(1)).toSeq == Seq(1, 2, 3), glutenRows.mkString(", "))
          assert(
            glutenRows.map(r => (r.getString(0), r.getInt(1))).toSeq ==
              vanillaRows.map(r => (r.getString(0), r.getInt(1))).toSeq,
            s"gluten: ${glutenRows.mkString(", ")}; vanilla: ${vanillaRows.mkString(", ")}"
          )
        }
    }
  }

  // A union child that is a join (no project on top) injects the metadata column at an
  // intermediate position inside the join's output. The other child appends it to the tail.
  // normalizeInjectedCols moves it to the tail on both sides so the union aligns by position.
  test("input_file_name above a union where one child is a join") {
    withParquetTable {
      _ =>
        val sql =
          """SELECT input_file_name() AS f, a, a2
            |FROM (
            |  SELECT t.a, v.a2 FROM t JOIN (SELECT * FROM VALUES (1),(2) v(a2)) v ON t.a = v.a2
            |  UNION ALL
            |  SELECT 3, 30
            |)
            |""".stripMargin
        withSQLConf("spark.sql.adaptive.enabled" -> "false") {
          val glutenRows = spark.sql(sql).collect().sortBy(_.getInt(1))
          var vanillaRows: Array[Row] = Array.empty
          withSQLConf("spark.gluten.enabled" -> "false") {
            vanillaRows = spark.sql(sql).collect().sortBy(_.getInt(1))
          }
          assert(glutenRows.map(_.getInt(1)).toSeq == Seq(1, 2, 3), glutenRows.mkString(", "))
          assert(
            glutenRows.map(r => (r.getString(0), r.getInt(1), r.getInt(2))).toSeq ==
              vanillaRows.map(r => (r.getString(0), r.getInt(1), r.getInt(2))).toSeq,
            s"gluten: ${glutenRows.mkString(", ")}; vanilla: ${vanillaRows.mkString(", ")}"
          )
        }
    }
  }
}
