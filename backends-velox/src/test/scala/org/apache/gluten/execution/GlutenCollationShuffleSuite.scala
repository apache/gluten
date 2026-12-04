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

import org.apache.spark.SparkConf
import org.apache.spark.sql.execution.ColumnarShuffleExchangeExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.internal.SQLConf

class GlutenCollationShuffleSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = ""
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
    .set(SQLConf.ANSI_ENABLED.key, "false")
    .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
    .set(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key, "-1")
    .set(SQLConf.SHUFFLE_PARTITIONS.key, "17")
    .set(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key, "false")

  testWithMinSparkVersion("mixed shuffle joins strings with an explicit collation", "4.0") {
    withTable("binary_keys", "lcase_keys") {
      spark.sql("CREATE TABLE binary_keys (k STRING) USING parquet")
      spark.sql("CREATE TABLE lcase_keys (k STRING COLLATE UTF8_LCASE) USING parquet")
      spark.sql("INSERT INTO binary_keys VALUES ('A'), ('B')")
      spark.sql("INSERT INTO lcase_keys VALUES ('a'), ('b')")

      runQueryAndCompare(
        """SELECT /*+ MERGE(l, r) */ l.k, r.k
          |FROM binary_keys l JOIN lcase_keys r
          |ON l.k COLLATE UTF8_LCASE = r.k""".stripMargin) {
        df =>
          val plan = df.queryExecution.executedPlan
          val join = plan.collectFirst { case j: SortMergeJoinExec => j }
            .getOrElse(fail(plan.treeString))
          assert(join.left.exists(_.isInstanceOf[ColumnarShuffleExchangeExec]), plan.treeString)
      }
    }
  }

  testWithMinSparkVersion("mixed shuffle joins NaN keys", "4.0") {
    // Keeping the collated label in the output forces the right shuffle to run on Spark.
    val query =
      """WITH t AS (
        |  SELECT id, sqrt(CAST(id AS DOUBLE)) AS k,
        |         CAST(id AS STRING) COLLATE UTF8_LCASE AS label
        |  FROM range(-1, 2, 1, 2)
        |)
        |SELECT /*+ MERGE(l, r) */ l.id, r.id, r.label
        |FROM t l JOIN t r ON l.k = r.k""".stripMargin
    runQueryAndCompare(query) {
      df =>
        val plan = df.queryExecution.executedPlan
        val join = plan.collectFirst { case j: SortMergeJoinExec => j }
          .getOrElse(fail(plan.treeString))
        assert(join.left.exists(_.isInstanceOf[ColumnarShuffleExchangeExec]), plan.treeString)
        assert(join.right.exists(_.isInstanceOf[ShuffleExchangeExec]), plan.treeString)
    }
  }
}
