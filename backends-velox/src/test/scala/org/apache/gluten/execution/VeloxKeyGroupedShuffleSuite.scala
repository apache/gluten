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
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.execution.ColumnarShuffleExchangeExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.SparkShimVersionUtil

class VeloxKeyGroupedShuffleSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "placeholder"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)
      .set(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key, "false")
      .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
      .set(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key, "-1")
      .set(SQLConf.SHUFFLE_PARTITIONS.key, "5")
      .set(SQLConf.V2_BUCKETING_ENABLED.key, "true")
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
  }

  testWithMinSparkVersion(
    "key grouped shuffle compares binary keys by content",
    "4.0") {
    val partitionedTable = "testcat.ns.binary_partitioned"
    val unpartitionedTable = "testcat.ns.binary_unpartitioned"
    withTable(partitionedTable, unpartitionedTable) {
      sql(
        s"CREATE TABLE $partitionedTable (id BINARY, value INT) " +
          "USING parquet PARTITIONED BY (id)")
      sql(s"INSERT INTO $partitionedTable VALUES (X'01', 10), (X'02', 20)")
      sql(s"CREATE TABLE $unpartitionedTable (id BINARY, value INT) USING parquet")
      sql(
        s"INSERT INTO $unpartitionedTable VALUES " +
          "(X'01', 100), (X'01', 101), (X'02', 200), (X'03', 300), (X'03', 301)")

      withSQLConf("spark.sql.sources.v2.bucketing.shuffle.enabled" -> "true") {
        val df = sql(
          s"""
             |SELECT /*+ MERGE(p, u) */ hex(p.id), p.value, u.value
             |FROM $partitionedTable p
             |JOIN $unpartitionedTable u
             |ON p.id = u.id
             |ORDER BY p.value, u.value
             |""".stripMargin)
        val joins = collect(df.queryExecution.executedPlan) {
          case join: SortMergeJoinExecTransformer => join
          case join: SortMergeJoinExec => join
        }
        val shuffles = joins.flatMap(
          join =>
            collect(join) {
              case shuffle: ColumnarShuffleExchangeExec => shuffle
              case shuffle: ShuffleExchangeExec => shuffle
            })

        assert(shuffles.size == 1, "only the unpartitioned side should shuffle")
        val supportsNative = Set((4, 0), (4, 1), (4, 2))
          .contains(SparkShimVersionUtil.sparkMajorMinorVersion())
        if (supportsNative) {
          assert(shuffles.head.isInstanceOf[ColumnarShuffleExchangeExec])
        } else {
          assert(shuffles.head.isInstanceOf[ShuffleExchangeExec])
        }
        assert(
          SparkShimLoader.getSparkShims.isKeyGroupedPartitioning(
            shuffles.head.outputPartitioning))
        checkAnswer(df, Seq(Row("01", 10, 100), Row("01", 10, 101), Row("02", 20, 200)))

        val unmatched = sql(
          s"""
             |SELECT hex(u.id), count(*)
             |FROM $partitionedTable p
             |RIGHT JOIN $unpartitionedTable u
             |ON p.id = u.id
             |GROUP BY u.id
             |ORDER BY hex(u.id)
             |""".stripMargin)
        checkAnswer(unmatched, Seq(Row("01", 2), Row("02", 1), Row("03", 2)))
      }
    }
  }
}
