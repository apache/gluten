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
package org.apache.spark.sql.connector

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{BroadcastHashJoinExecTransformerBase, ColumnarUnionExec, GlutenPlan, ShuffledHashJoinExecTransformerBase, SortExecTransformer, SortMergeJoinExecTransformer, SortMergeJoinExecTransformerBase, WindowExecTransformer}

import org.apache.spark.SparkConf
import org.apache.spark.rdd.SortedMergeCoalescedRDD
import org.apache.spark.sql.{DataFrame, GlutenSQLTestsBaseTrait, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.{SortOrder => CatalystSortOrder, TransformExpression}
import org.apache.spark.sql.catalyst.plans.physical.KeyedPartitioning
import org.apache.spark.sql.connector.catalog.{Column, Identifier, InMemoryTableCatalog}
import org.apache.spark.sql.connector.distributions.Distributions
import org.apache.spark.sql.connector.expressions.{FieldReference, NullOrdering, SortDirection, SortOrder, Transform}
import org.apache.spark.sql.connector.expressions.Expressions.{bucket, days, identity, sort, years}
import org.apache.spark.sql.execution.{ColumnarShuffleExchangeExec, RDDScanExec, RDDScanTransformer, SortExec, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, GroupPartitionsExec}
import org.apache.spark.sql.execution.exchange.{ShuffleExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.{ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.functions.{col, max}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import java.sql.Timestamp
import java.util.Collections

class GlutenKeyGroupedPartitioningSuite
  extends KeyGroupedPartitioningSuite
  with GlutenSQLTestsBaseTrait {
  override def sparkConf: SparkConf = {
    // Native SQL configs
    super.sparkConf
      .set(GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key, "false")
      .set("spark.sql.adaptive.enabled", "false")
      .set("spark.sql.shuffle.partitions", "5")
  }

  private val emptyProps: java.util.Map[String, String] = {
    Collections.emptyMap[String, String]
  }

  private val columns: Array[Column] = Array(
    Column.create("id", IntegerType),
    Column.create("data", StringType),
    Column.create("ts", TimestampType))

  private val columns2: Array[Column] = Array(
    Column.create("store_id", IntegerType),
    Column.create("dept_id", IntegerType),
    Column.create("data", StringType))

  private def createTable(
      table: String,
      columns: Array[Column],
      partitions: Array[Transform],
      ordering: Array[SortOrder] = Array.empty,
      catalog: InMemoryTableCatalog = catalog): Unit = {
    catalog.createTable(
      Identifier.of(Array("ns"), table),
      columns,
      partitions,
      emptyProps,
      Distributions.unspecified(),
      ordering,
      None,
      None,
      numRowsPerSplit = 1)
  }

  private def collectColumnarShuffleExchangeExec(
      plan: SparkPlan): Seq[ColumnarShuffleExchangeExec] = {
    // here we skip collecting shuffle operators that are not associated with SMJ
    collect(plan) {
      case s: SortMergeJoinExecTransformer => s
      case s: SortMergeJoinExec => s
    }.flatMap(smj => collect(smj) { case s: ColumnarShuffleExchangeExec => s })
  }

  override protected def collectShuffles(plan: SparkPlan): Seq[ShuffleExchangeLike] = {
    // here we skip collecting shuffle operators that are not associated with SMJ
    collect(plan) {
      case s: SortMergeJoinExec => s
      case s: SortMergeJoinExecTransformer => s
    }.flatMap(
      smj =>
        collect(smj) {
          case s: ShuffleExchangeExec => s
          case s: ColumnarShuffleExchangeExec => s
        })
  }.toSet.toSeq

  override protected def collectGroupPartitions(plan: SparkPlan): Seq[GroupPartitionsExec] = {
    // here we skip collecting group partitions operators that are not associated with SMJ
    collect(plan) {
      case s: SortMergeJoinExec => s
      case s: SortMergeJoinExecTransformer => s
    }.flatMap(smj => collect(smj) { case g: GroupPartitionsExec => g })
  }.toSet.toSeq

  override protected def collectAllShuffles(plan: SparkPlan): Seq[ShuffleExchangeLike] = {
    collect(plan) {
      case s: ShuffleExchangeExec => s
      case s: ColumnarShuffleExchangeExec => s
    }
  }

  private def collectAllColumnarShuffles(plan: SparkPlan): Seq[ColumnarShuffleExchangeExec] = {
    collect(plan) { case s: ColumnarShuffleExchangeExec => s }
  }

  private def collectVanillaShuffles(plan: SparkPlan): Seq[ShuffleExchangeExec] = {
    collect(plan) { case s: ShuffleExchangeExec => s }
  }

  private def selectWithMergeJoinHint(t1: String, t2: String): String = {
    s"SELECT /*+ MERGE($t1, $t2) */ "
  }

  private def createJoinTestDF(
      keys: Seq[(String, String)],
      extraColumns: Seq[String] = Nil,
      joinType: String = ""): DataFrame = {
    val extraColList = if (extraColumns.isEmpty) "" else extraColumns.mkString(", ", ", ", "")
    sql(s"""
           |${selectWithMergeJoinHint("i", "p")}
           |id, name, i.price as purchase_price, p.price as sale_price $extraColList
           |FROM testcat.ns.$items i $joinType JOIN testcat.ns.$purchases p
           |ON ${keys.map(k => s"i.${k._1} = p.${k._2}").mkString(" AND ")}
           |ORDER BY id, purchase_price, sale_price $extraColList
           |""".stripMargin)
  }

  private val customers: String = "customers"
  private val customersColumns: Array[Column] = Array(
    Column.create("customer_name", StringType),
    Column.create("customer_age", IntegerType),
    Column.create("customer_id", LongType))

  private val orders: String = "orders"
  private val ordersColumns: Array[Column] =
    Array(Column.create("order_amount", DoubleType), Column.create("customer_id", LongType))

  private def testWithCustomersAndOrders(
      customers_partitions: Array[Transform],
      orders_partitions: Array[Transform],
      expectedNumOfShuffleExecs: Int): Unit = {
    createTable(customers, customersColumns, customers_partitions)
    sql(
      s"INSERT INTO testcat.ns.$customers VALUES " +
        s"('aaa', 10, 1), ('bbb', 20, 2), ('ccc', 30, 3)")

    createTable(orders, ordersColumns, orders_partitions)
    sql(
      s"INSERT INTO testcat.ns.$orders VALUES " +
        s"(100.0, 1), (200.0, 1), (150.0, 2), (250.0, 2), (350.0, 2), (400.50, 3)")

    val df = sql(
      "SELECT customer_name, customer_age, order_amount " +
        s"FROM testcat.ns.$customers c JOIN testcat.ns.$orders o " +
        "ON c.customer_id = o.customer_id ORDER BY c.customer_id, order_amount")

    val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
    assert(shuffles.length == expectedNumOfShuffleExecs)

    checkAnswer(
      df,
      Seq(
        Row("aaa", 10, 100.0),
        Row("aaa", 10, 200.0),
        Row("bbb", 20, 150.0),
        Row("bbb", 20, 250.0),
        Row("bbb", 20, 350.0),
        Row("ccc", 30, 400.50)))
  }

  testGluten("partitioned join: only one side reports partitioning") {
    val customers_partitions = Array(bucket(4, "customer_id"))
    val orders_partitions = Array(bucket(2, "customer_id"))

    testWithCustomersAndOrders(customers_partitions, orders_partitions, 2)
  }
  testGluten("partitioned join: exact distribution (same number of buckets) from both sides") {
    val customers_partitions = Array(bucket(4, "customer_id"))
    val orders_partitions = Array(bucket(4, "customer_id"))

    testWithCustomersAndOrders(customers_partitions, orders_partitions, 0)
  }

  private val items: String = "items"
  private val itemsColumns: Array[Column] = Array(
    Column.create("id", LongType),
    Column.create("name", StringType),
    Column.create("price", FloatType),
    Column.create("arrive_time", TimestampType))
  private val purchases: String = "purchases"
  private val purchasesColumns: Array[Column] = Array(
    Column.create("item_id", LongType),
    Column.create("price", FloatType),
    Column.create("time", TimestampType))

  testGluten(
    "SPARK-41413: partitioned join: partition values" +
      " from one side are subset of those from the other side") {
    val items_partitions = Array(bucket(4, "id"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(bucket(4, "item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)

    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
          val df = sql(
            "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
              s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
              "ON i.id = p.item_id ORDER BY id, purchase_price, sale_price")

          val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
          if (pushDownValues) {
            assert(shuffles.isEmpty, "should not add shuffle when partition values mismatch")
          } else {
            assert(
              shuffles.nonEmpty,
              "should add shuffle when partition values mismatch, and " +
                "pushing down partition values is not enabled")
          }

          checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5)))
        }
    }
  }

  testGluten("SPARK-41413: partitioned join: partition values from both sides overlaps") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(2, 19.5, cast('2020-02-01' as timestamp)), " +
        "(4, 30.0, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
          val df = sql(
            "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
              s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
              "ON i.id = p.item_id ORDER BY id, purchase_price, sale_price")

          val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
          if (pushDownValues) {
            assert(shuffles.isEmpty, "should not add shuffle when partition values mismatch")
          } else {
            assert(
              shuffles.nonEmpty,
              "should add shuffle when partition values mismatch, and " +
                "pushing down partition values is not enabled")
          }

          checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(2, "bb", 10.0, 19.5)))
        }
    }
  }

  testGluten("SPARK-41413: partitioned join: non-overlapping partition values from both sides") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(4, 42.0, cast('2020-01-01' as timestamp)), " +
        "(5, 19.5, cast('2020-02-01' as timestamp)), " +
        "(6, 30.0, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
          val df = sql(
            "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
              s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
              "ON i.id = p.item_id ORDER BY id, purchase_price, sale_price")

          val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
          if (pushDownValues) {
            assert(shuffles.isEmpty, "should not add shuffle when partition values mismatch")
          } else {
            assert(
              shuffles.nonEmpty,
              "should add shuffle when partition values mismatch, and " +
                "pushing down partition values is not enabled")
          }

          checkAnswer(df, Seq.empty)
        }
    }
  }

  testGluten(
    "SPARK-42038: partially clustered:" +
      " with same partition keys and one side fully clustered") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 50.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(("true", 5), ("false", 3)).foreach {
          case (enable, expected) =>
            withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable
            ) {
              val df = sql(
                "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
                  s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
                  "ON i.id = p.item_id ORDER BY id, purchase_price, sale_price")

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              assert(shuffles.isEmpty, "should not contain any shuffle")
              if (pushDownValues) {
                val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                  .map(_.outputPartitioning.numPartitions)
                assert(
                  groupPartitions.nonEmpty && groupPartitions.forall(_ == expected),
                  s"Expected $expected but got $groupPartitions")
              }
              checkAnswer(
                df,
                Seq(
                  Row(1, "aa", 40.0, 45.0),
                  Row(1, "aa", 40.0, 50.0),
                  Row(2, "bb", 10.0, 15.0),
                  Row(2, "bb", 10.0, 20.0),
                  Row(3, "cc", 15.5, 20.0)))
            }
        }
    }
  }

  testGluten(
    "SPARK-42038: partially clustered:" +
      " with same partition keys and both sides partially clustered") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 50.0, cast('2020-01-02' as timestamp)), " +
        s"(1, 55.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 22.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(("true", 7), ("false", 3)).foreach {
          case (enable, expected) =>
            withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable
            ) {
              val df = sql(
                "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
                  s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
                  "ON i.id = p.item_id ORDER BY id, purchase_price, sale_price")

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              assert(shuffles.isEmpty, "should not contain any shuffle")
              if (pushDownValues) {
                val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                  .map(_.outputPartitioning.numPartitions)
                assert(
                  groupPartitions.nonEmpty && groupPartitions.forall(_ == expected),
                  s"Expected $expected but got $groupPartitions")
              }
              checkAnswer(
                df,
                Seq(
                  Row(1, "aa", 40.0, 45.0),
                  Row(1, "aa", 40.0, 50.0),
                  Row(1, "aa", 40.0, 55.0),
                  Row(1, "aa", 41.0, 45.0),
                  Row(1, "aa", 41.0, 50.0),
                  Row(1, "aa", 41.0, 55.0),
                  Row(2, "bb", 10.0, 15.0),
                  Row(2, "bb", 10.0, 20.0),
                  Row(2, "bb", 10.0, 22.0),
                  Row(3, "cc", 15.5, 20.0)
                )
              )
            }
        }
    }
  }

  testGluten(
    "SPARK-42038: partially clustered: with different" +
      " partition keys and both sides partially clustered") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
        s"(4, 'dd', 18.0, cast('2023-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 50.0, cast('2020-01-02' as timestamp)), " +
        s"(1, 55.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 25.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 30.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(("true", 10), ("false", 5)).foreach {
          case (enable, expected) =>
            withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable
            ) {
              val df = sql(
                "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
                  s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
                  "ON i.id = p.item_id ORDER BY id, purchase_price, sale_price")

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              if (pushDownValues) {
                assert(shuffles.isEmpty, "should not contain any shuffle")
                val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                  .map(_.outputPartitioning.numPartitions)
                assert(
                  groupPartitions.nonEmpty && groupPartitions.forall(_ == expected),
                  s"Expected $expected but got $groupPartitions")
              } else {
                assert(
                  shuffles.nonEmpty,
                  "should contain shuffle when not pushing down partition values")
              }
              checkAnswer(
                df,
                Seq(
                  Row(1, "aa", 40.0, 45.0),
                  Row(1, "aa", 40.0, 50.0),
                  Row(1, "aa", 40.0, 55.0),
                  Row(1, "aa", 41.0, 45.0),
                  Row(1, "aa", 41.0, 50.0),
                  Row(1, "aa", 41.0, 55.0),
                  Row(2, "bb", 10.0, 15.0),
                  Row(2, "bb", 10.0, 20.0),
                  Row(2, "bb", 10.0, 25.0),
                  Row(2, "bb", 10.0, 30.0),
                  Row(3, "cc", 15.5, 20.0)
                )
              )
            }
        }
    }
  }

  testGluten(
    "SPARK-42038: partially clustered: with different" +
      " partition keys and missing keys on left-hand side") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
        s"(4, 'dd', 18.0, cast('2023-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 50.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 25.0, cast('2020-01-03' as timestamp)), " +
        s"(2, 30.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(("true", 9), ("false", 5)).foreach {
          case (enable, expected) =>
            withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable
            ) {
              val df = sql(
                "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
                  s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
                  "ON i.id = p.item_id ORDER BY id, purchase_price, sale_price")

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              if (pushDownValues) {
                assert(shuffles.isEmpty, "should not contain any shuffle")
                val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                  .map(_.outputPartitioning.numPartitions)
                assert(
                  groupPartitions.nonEmpty && groupPartitions.forall(_ == expected),
                  s"Expected $expected but got $groupPartitions")
              } else {
                assert(
                  shuffles.nonEmpty,
                  "should contain shuffle when not pushing down partition values")
              }
              checkAnswer(
                df,
                Seq(
                  Row(1, "aa", 40.0, 45.0),
                  Row(1, "aa", 40.0, 50.0),
                  Row(1, "aa", 41.0, 45.0),
                  Row(1, "aa", 41.0, 50.0),
                  Row(3, "cc", 15.5, 20.0)))
            }
        }
    }
  }

  testGluten(
    "SPARK-42038: partially clustered:" +
      " with different partition keys and missing keys on right-hand side") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(2, 15.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-03' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(4, 25.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(("true", 6), ("false", 5)).foreach {
          case (enable, expected) =>
            withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable
            ) {
              val df = sql(
                "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
                  s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
                  "ON i.id = p.item_id ORDER BY id, purchase_price, sale_price")

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              if (pushDownValues) {
                assert(shuffles.isEmpty, "should not contain any shuffle")
                val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                  .map(_.outputPartitioning.numPartitions)
                assert(
                  groupPartitions.nonEmpty && groupPartitions.forall(_ == expected),
                  s"Expected $expected but got $groupPartitions")
              } else {
                assert(
                  shuffles.nonEmpty,
                  "should contain shuffle when not pushing down partition values")
              }
              checkAnswer(
                df,
                Seq(Row(2, "bb", 10.0, 15.0), Row(2, "bb", 10.0, 20.0), Row(3, "cc", 15.5, 20.0)))
            }
        }
    }
  }

  testGluten("SPARK-42038: partially clustered: left outer join") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 15.0, cast('2020-01-02' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(2, 20.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(4, 25.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    // In a left-outer join, and when the left side has larger stats, partially clustered
    // distribution should kick in and pick the right hand side to replicate partitions.
    Seq(true, false).foreach {
      pushDownValues =>
        Seq(("true", 7), ("false", 5)).foreach {
          case (enable, expected) =>
            withSQLConf(
              SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> false.toString,
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable
            ) {
              val df = sql(
                "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
                  s"FROM testcat.ns.$items i LEFT JOIN testcat.ns.$purchases p " +
                  "ON i.id = p.item_id AND i.arrive_time = p.time " +
                  "ORDER BY id, purchase_price, sale_price")

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              if (pushDownValues) {
                assert(shuffles.isEmpty, "should not contain any shuffle")
                val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                  .map(_.outputPartitioning.numPartitions)
                assert(
                  groupPartitions.nonEmpty && groupPartitions.forall(_ == expected),
                  s"Expected $expected but got $groupPartitions")
              } else {
                assert(
                  shuffles.nonEmpty,
                  "should contain shuffle when not pushing down partition values")
              }
              checkAnswer(
                df,
                Seq(
                  Row(1, "aa", 40.0, null),
                  Row(1, "aa", 41.0, null),
                  Row(2, "bb", 10.0, 20.0),
                  Row(2, "bb", 15.0, null),
                  Row(3, "cc", 15.5, 20.0)))
            }
        }
    }
  }

  testGluten("SPARK-42038: partially clustered: right outer join") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 20.0, cast('2020-02-01' as timestamp)), " +
        s"(4, 25.0, cast('2020-02-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    // The left-hand side is picked as the side to replicate partitions based on stats, but since
    // this is right outer join, partially clustered distribution won't kick in, and Spark should
    // only push down partition values on both side.
    Seq(true, false).foreach {
      pushDownValues =>
        Seq(("true", 5), ("false", 5)).foreach {
          case (enable, expected) =>
            withSQLConf(
              SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> false.toString,
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable
            ) {
              val df = sql(
                "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
                  s"FROM testcat.ns.$items i RIGHT JOIN testcat.ns.$purchases p " +
                  "ON i.id = p.item_id AND i.arrive_time = p.time " +
                  "ORDER BY id, purchase_price, sale_price")

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              if (pushDownValues) {
                assert(shuffles.isEmpty, "should not contain any shuffle")
                val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                  .map(_.outputPartitioning.numPartitions)
                assert(
                  groupPartitions.nonEmpty && groupPartitions.forall(_ == expected),
                  s"Expected $expected but got $groupPartitions")
              } else {
                assert(
                  shuffles.nonEmpty,
                  "should contain shuffle when not pushing down partition values")
              }
              checkAnswer(
                df,
                Seq(
                  Row(null, null, null, 25.0),
                  Row(null, null, null, 30.0),
                  Row(1, "aa", 40.0, 45.0),
                  Row(2, "bb", 10.0, 15.0),
                  Row(2, "bb", 10.0, 20.0),
                  Row(3, "cc", 15.5, 20.0)))
            }
        }
    }
  }

  testGluten("SPARK-42038: partially clustered: full outer join is not applicable") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 45.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 15.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 20.0, cast('2020-01-02' as timestamp)), " +
        s"(3, 20.0, cast('2020-01-01' as timestamp)), " +
        s"(4, 25.0, cast('2020-01-01' as timestamp)), " +
        s"(5, 30.0, cast('2023-01-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(("true", 5), ("false", 5)).foreach {
          case (enable, expected) =>
            withSQLConf(
              SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> false.toString,
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> enable
            ) {
              val df = sql(
                "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
                  s"FROM testcat.ns.$items i FULL OUTER JOIN testcat.ns.$purchases p " +
                  "ON i.id = p.item_id AND i.arrive_time = p.time " +
                  "ORDER BY id, purchase_price, sale_price")

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              if (pushDownValues) {
                assert(shuffles.isEmpty, "should not contain any shuffle")
                val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                  .map(_.outputPartitioning.numPartitions)
                assert(
                  groupPartitions.nonEmpty && groupPartitions.forall(_ == expected),
                  s"Expected $expected but got $groupPartitions")
              } else {
                assert(
                  shuffles.nonEmpty,
                  "should contain shuffle when not pushing down partition values")
              }
              checkAnswer(
                df,
                Seq(
                  Row(null, null, null, 20.0),
                  Row(null, null, null, 25.0),
                  Row(null, null, null, 30.0),
                  Row(1, "aa", 40.0, 45.0),
                  Row(1, "aa", 41.0, null),
                  Row(2, "bb", 10.0, 15.0),
                  Row(3, "cc", 15.5, 20.0)
                )
              )
            }
        }
    }
  }

  testGluten("SPARK-44641: duplicated records when SPJ is not triggered") {
    val items_partitions = Array(bucket(8, "id"))
    createTable(items, itemsColumns, items_partitions)
    sql(s"""
        INSERT INTO testcat.ns.$items VALUES
        (1, 'aa', 40.0, cast('2020-01-01' as timestamp)),
        (1, 'aa', 41.0, cast('2020-01-15' as timestamp)),
        (2, 'bb', 10.0, cast('2020-01-01' as timestamp)),
        (2, 'bb', 10.5, cast('2020-01-01' as timestamp)),
        (3, 'cc', 15.5, cast('2020-02-01' as timestamp))""")

    val purchases_partitions = Array(bucket(8, "item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(s"""INSERT INTO testcat.ns.$purchases VALUES
        (1, 42.0, cast('2020-01-01' as timestamp)),
        (1, 44.0, cast('2020-01-15' as timestamp)),
        (1, 45.0, cast('2020-01-15' as timestamp)),
        (2, 11.0, cast('2020-01-01' as timestamp)),
        (3, 19.5, cast('2020-02-01' as timestamp))""")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(true, false).foreach {
          partiallyClusteredEnabled =>
            withSQLConf(
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                partiallyClusteredEnabled.toString
            ) {

              // join keys are not the same as the partition keys, therefore SPJ is not triggered.
              val df = sql(s"""
               SELECT id, name, i.price as purchase_price, p.item_id, p.price as sale_price
               FROM testcat.ns.$items i JOIN testcat.ns.$purchases p
               ON i.arrive_time = p.time ORDER BY id, purchase_price, p.item_id, sale_price
               """)

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              assert(shuffles.nonEmpty, "shuffle should exist when SPJ is not used")

              checkAnswer(
                df,
                Seq(
                  Row(1, "aa", 40.0, 1, 42.0),
                  Row(1, "aa", 40.0, 2, 11.0),
                  Row(1, "aa", 41.0, 1, 44.0),
                  Row(1, "aa", 41.0, 1, 45.0),
                  Row(2, "bb", 10.0, 1, 42.0),
                  Row(2, "bb", 10.0, 2, 11.0),
                  Row(2, "bb", 10.5, 1, 42.0),
                  Row(2, "bb", 10.5, 2, 11.0),
                  Row(3, "cc", 15.5, 3, 19.5)
                )
              )
            }
        }
    }
  }

  testGluten("partitioned join:  join with two partition keys and matching & sorted partitions") {
    val items_partitions = Array(bucket(8, "id"), days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 19.5, cast('2020-02-01' as timestamp))")

    val df = sql(
      "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
        s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
        "ON i.id = p.item_id AND i.arrive_time = p.time ORDER BY id, purchase_price, sale_price")

    val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
    assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
    checkAnswer(
      df,
      Seq(
        Row(1, "aa", 40.0, 42.0),
        Row(1, "aa", 41.0, 44.0),
        Row(1, "aa", 41.0, 45.0),
        Row(2, "bb", 10.0, 11.0),
        Row(2, "bb", 10.5, 11.0),
        Row(3, "cc", 15.5, 19.5)))
  }

  testGluten("partitioned join: join with two partition keys and unsorted partitions") {
    val items_partitions = Array(bucket(8, "id"), days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
        s"(3, 19.5, cast('2020-02-01' as timestamp))")

    val df = sql(
      "SELECT id, name, i.price as purchase_price, p.price as sale_price " +
        s"FROM testcat.ns.$items i JOIN testcat.ns.$purchases p " +
        "ON i.id = p.item_id AND i.arrive_time = p.time ORDER BY id, purchase_price, sale_price")

    val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
    assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
    checkAnswer(
      df,
      Seq(
        Row(1, "aa", 40.0, 42.0),
        Row(1, "aa", 41.0, 44.0),
        Row(1, "aa", 41.0, 45.0),
        Row(2, "bb", 10.0, 11.0),
        Row(2, "bb", 10.5, 11.0),
        Row(3, "cc", 15.5, 19.5)))
  }

  testGluten("partitioned join: join with two partition keys and different # of partition keys") {
    val items_partitions = Array(bucket(8, "id"), days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 11.0, cast('2020-01-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        withSQLConf(SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
          val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
          val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
          if (pushDownValues) {
            assert(shuffles.isEmpty, "should not add shuffle when partition values mismatch")
          } else {
            assert(
              shuffles.nonEmpty,
              "should add shuffle when partition values mismatch, and " +
                "pushing down partition values is not enabled")
          }

          checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(2, "bb", 10.0, 11.0)))
        }
    }
  }

  testGluten("data source partitioning + dynamic partition filtering") {
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
      SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
      SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10"
    ) {
      val items_partitions = Array(identity("id"))
      createTable(items, itemsColumns, items_partitions)
      sql(
        s"INSERT INTO testcat.ns.$items VALUES " +
          s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
          s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
          s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
          s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
          s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

      val purchases_partitions = Array(identity("item_id"))
      createTable(purchases, purchasesColumns, purchases_partitions)
      sql(
        s"INSERT INTO testcat.ns.$purchases VALUES " +
          s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
          s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
          s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
          s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
          s"(3, 19.5, cast('2020-02-01' as timestamp))")

      Seq(true, false).foreach {
        pushDownValues =>
          withSQLConf(
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString) {
            // number of unique partitions changed after dynamic filtering - the gap
            // should be filled with empty partitions and the job should still succeed
            var df = sql(
              s"SELECT sum(p.price) from testcat.ns.$items i, testcat.ns.$purchases p " +
                "WHERE i.id = p.item_id AND i.price > 40.0")
            checkAnswer(df, Seq(Row(131)))

            // dynamic filtering doesn't change partitioning so storage-partitioned join should kick
            // in
            df = sql(
              s"SELECT sum(p.price) from testcat.ns.$items i, testcat.ns.$purchases p " +
                "WHERE i.id = p.item_id AND i.price >= 10.0")
            val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
            assert(shuffles.isEmpty, "should not add shuffle for both sides of the join")
            checkAnswer(df, Seq(Row(303.5)))
          }
      }
    }
  }

  testGluten(
    "SPARK-41471: shuffle one side: only one side reports partitioning with two identity") {
    val items_partitions = Array(identity("id"), identity("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach {
      shuffle =>
        withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
          val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          if (shuffle) {
            assert(shuffles.size == 1, "only shuffle one side not report partitioning")
          } else {
            assert(
              shuffles.size == 2,
              "should add two side shuffle when bucketing shuffle one side" +
                " is not enabled")
          }

          checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0)))
        }
    }
  }

  testGluten(
    "GLUTEN-10992: KeyGroupedPartitioning shuffle falls back to vanilla Spark") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp))")

    // With V2 bucketing shuffle enabled and only one side reporting partitioning, Spark
    // shuffles the other side with a ShuffleExchangeExec whose output partitioning is
    // KeyGroupedPartitioning. Gluten native shuffle does not support it, so the exchange
    // must fall back to vanilla Spark. Offloading it to ColumnarShuffleExchangeExec would
    // crash with a scala.MatchError in ExecUtil.genShuffleDependency (GLUTEN-10992).
    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      val df = createJoinTestDF(Seq("id" -> "item_id"))
      val plan = df.queryExecution.executedPlan

      val keyGroupedShuffles = collect(plan) {
        case s: ShuffleExchangeExec
            if s.outputPartitioning.isInstanceOf[KeyedPartitioning] =>
          s
      }
      assert(
        keyGroupedShuffles.nonEmpty,
        "KeyGroupedPartitioning shuffle should fall back to a vanilla ShuffleExchangeExec")

      val columnarKeyGroupedShuffles = collectAllColumnarShuffles(plan)
        .filter(_.outputPartitioning.isInstanceOf[KeyedPartitioning])
      assert(
        columnarKeyGroupedShuffles.isEmpty,
        "KeyGroupedPartitioning must not be offloaded to ColumnarShuffleExchangeExec")

      checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5)))
    }
  }

  testGluten("SPARK-41471: shuffle one side: only one side reports partitioning") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach {
      shuffle =>
        withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
          val df = createJoinTestDF(Seq("id" -> "item_id"))
          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          if (shuffle) {
            assert(shuffles.size == 1, "only shuffle one side not report partitioning")
          } else {
            assert(
              shuffles.size == 2,
              "should add two side shuffle when bucketing shuffle one side" +
                " is not enabled")
          }

          checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5)))
        }
    }
  }

  testGluten("SPARK-41471: shuffle one side: shuffle side has more partition value") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp)), " +
        "(5, 26.0, cast('2023-01-01' as timestamp)), " +
        "(6, 50.0, cast('2023-02-01' as timestamp))")

    Seq(true, false).foreach {
      shuffle =>
        withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
          Seq("", "LEFT OUTER", "RIGHT OUTER", "FULL OUTER").foreach {
            joinType =>
              val df = createJoinTestDF(Seq("id" -> "item_id"), joinType = joinType)
              val shuffles = collectShuffles(df.queryExecution.executedPlan)
              if (shuffle) {
                assert(shuffles.size == 1, "only shuffle one side not report partitioning")
              } else {
                assert(
                  shuffles.size == 2,
                  "should add two side shuffle when bucketing shuffle one " +
                    "side is not enabled")
              }
              joinType match {
                case "" =>
                  checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 19.5)))
                case "LEFT OUTER" =>
                  checkAnswer(
                    df,
                    Seq(
                      Row(1, "aa", 40.0, 42.0),
                      Row(3, "bb", 10.0, 19.5),
                      Row(4, "cc", 15.5, null)))
                case "RIGHT OUTER" =>
                  checkAnswer(
                    df,
                    Seq(
                      Row(null, null, null, 26.0),
                      Row(null, null, null, 50.0),
                      Row(1, "aa", 40.0, 42.0),
                      Row(3, "bb", 10.0, 19.5)))
                case "FULL OUTER" =>
                  checkAnswer(
                    df,
                    Seq(
                      Row(null, null, null, 26.0),
                      Row(null, null, null, 50.0),
                      Row(1, "aa", 40.0, 42.0),
                      Row(3, "bb", 10.0, 19.5),
                      Row(4, "cc", 15.5, null)))
              }
          }
        }
    }
  }

  testGluten("SPARK-41471: shuffle one side: partitioning with transform") {
    val items_partitions = Array(years("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'cc', 15.5, cast('2021-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(3, 19.5, cast('2021-02-01' as timestamp))")

    Seq(true, false).foreach {
      shuffle =>
        withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> shuffle.toString) {
          val df = createJoinTestDF(Seq("arrive_time" -> "time"))
          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          if (shuffle) {
            assert(shuffles.size == 1, "partitioning with transform should trigger SPJ")
          } else {
            assert(
              shuffles.size == 2,
              "should add two side shuffle when bucketing shuffle one side" +
                " is not enabled")
          }

          checkAnswer(
            df,
            Seq(Row(1, "aa", 40.0, 42.0), Row(3, "bb", 10.0, 42.0), Row(4, "cc", 15.5, 19.5)))
        }
    }
  }

  testGluten(
    "SPARK-44647: SPJ: test join key is subset of cluster key " +
      "with push values and partially-clustered") {
    val table1 = "tab1e1"
    val table2 = "table2"
    val partition = Array(identity("id"), identity("data"))
    createTable(table1, columns, partition)
    sql(
      s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(1, 'aa', cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', cast('2020-01-01' as timestamp)), " +
        "(2, 'cc', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp)), " +
        "(3, 'dd', cast('2020-01-01' as timestamp)), " +
        "(3, 'ee', cast('2020-01-01' as timestamp)), " +
        "(3, 'ee', cast('2020-01-01' as timestamp))")

    createTable(table2, columns, partition)
    sql(
      s"INSERT INTO testcat.ns.$table2 VALUES " +
        "(4, 'zz', cast('2020-01-01' as timestamp)), " +
        "(4, 'zz', cast('2020-01-01' as timestamp)), " +
        "(3, 'yy', cast('2020-01-01' as timestamp)), " +
        "(3, 'yy', cast('2020-01-01' as timestamp)), " +
        "(3, 'xx', cast('2020-01-01' as timestamp)), " +
        "(3, 'xx', cast('2020-01-01' as timestamp)), " +
        "(2, 'ww', cast('2020-01-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(true, false).foreach {
          filter =>
            Seq(true, false).foreach {
              partiallyClustered =>
                Seq(true, false).foreach {
                  allowJoinKeysSubsetOfPartitionKeys =>
                    withSQLConf(
                      SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
                      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
                      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                        partiallyClustered.toString,
                      SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> filter.toString,
                      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
                        allowJoinKeysSubsetOfPartitionKeys.toString
                    ) {
                      val df = sql(s"""
                                      |${selectWithMergeJoinHint("t1", "t2")}
                                      |t1.id AS id, t1.data AS t1data, t2.data AS t2data
                                      |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                                      |ON t1.id = t2.id ORDER BY t1.id, t1data, t2data
                                      |""".stripMargin)
                      val shuffles =
                        collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
                      if (allowJoinKeysSubsetOfPartitionKeys) {
                        assert(shuffles.isEmpty, "SPJ should be triggered")
                      } else {
                        assert(shuffles.nonEmpty, "SPJ should not be triggered")
                      }

                      val groupPartitions = collectGroupPartitions(df.queryExecution.executedPlan)
                        .map(_.outputPartitioning.numPartitions)
                      (allowJoinKeysSubsetOfPartitionKeys, partiallyClustered, filter) match {
                        // SPJ, partially-clustered, with filter
                        case (true, true, true) => assert(groupPartitions == Seq(6, 6))

                        // SPJ, partially-clustered, no filter
                        case (true, true, false) => assert(groupPartitions == Seq(8, 8))

                        // SPJ and not partially-clustered, with filter
                        case (true, false, true) => assert(groupPartitions == Seq(2, 2))

                        // SPJ and not partially-clustered, no filter
                        case (true, false, false) => assert(groupPartitions == Seq(4, 4))

                        // No SPJ
                        case _ => assert(groupPartitions.isEmpty)
                      }

                      checkAnswer(
                        df,
                        Seq(
                          Row(2, "bb", "ww"),
                          Row(2, "cc", "ww"),
                          Row(3, "dd", "xx"),
                          Row(3, "dd", "xx"),
                          Row(3, "dd", "xx"),
                          Row(3, "dd", "xx"),
                          Row(3, "dd", "yy"),
                          Row(3, "dd", "yy"),
                          Row(3, "dd", "yy"),
                          Row(3, "dd", "yy"),
                          Row(3, "ee", "xx"),
                          Row(3, "ee", "xx"),
                          Row(3, "ee", "xx"),
                          Row(3, "ee", "xx"),
                          Row(3, "ee", "yy"),
                          Row(3, "ee", "yy"),
                          Row(3, "ee", "yy"),
                          Row(3, "ee", "yy")
                        )
                      )
                    }
                }
            }
        }
    }
  }

  testGluten("SPARK-44647: test join key is the second cluster key") {
    val table1 = "tab1e1"
    val table2 = "table2"
    val partition = Array(identity("id"), identity("data"))
    createTable(table1, columns, partition)
    sql(
      s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(1, 'aa', cast('2020-01-01' as timestamp)), " +
        "(2, 'bb', cast('2020-01-02' as timestamp)), " +
        "(3, 'cc', cast('2020-01-03' as timestamp))")

    createTable(table2, columns, partition)
    sql(
      s"INSERT INTO testcat.ns.$table2 VALUES " +
        "(4, 'aa', cast('2020-01-01' as timestamp)), " +
        "(5, 'bb', cast('2020-01-02' as timestamp)), " +
        "(6, 'cc', cast('2020-01-03' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(true, false).foreach {
          partiallyClustered =>
            Seq(true, false).foreach {
              allowJoinKeysSubsetOfPartitionKeys =>
                withSQLConf(
                  SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
                  SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key ->
                    pushDownValues.toString,
                  SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                    partiallyClustered.toString,
                  SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
                    allowJoinKeysSubsetOfPartitionKeys.toString
                ) {

                  val df = sql(s"""
                                  |${selectWithMergeJoinHint("t1", "t2")}
                                  |t1.id AS t1id, t2.id as t2id, t1.data AS data
                                  |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                                  |ON t1.data = t2.data
                                  |ORDER BY t1id, t1id, data
                                  |""".stripMargin)
                  checkAnswer(df, Seq(Row(1, 4, "aa"), Row(2, 5, "bb"), Row(3, 6, "cc")))

                  val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
                  if (allowJoinKeysSubsetOfPartitionKeys) {
                    assert(shuffles.isEmpty, "SPJ should be triggered")
                  } else {
                    assert(shuffles.nonEmpty, "SPJ should not be triggered")
                  }

                  val partitions = collectGroupPartitions(df.queryExecution.executedPlan)
                    .map(_.outputPartitioning.numPartitions)
                  (pushDownValues, allowJoinKeysSubsetOfPartitionKeys, partiallyClustered) match {
                    // SPJ and partially-clustered
                    case (_, true, _) => assert(partitions == Seq(3, 3))
                    // non-SPJ or SPJ/partially-clustered
                    case _ => assert(partitions.isEmpty)
                  }
                }
            }
        }
    }
  }

  testGluten("SPARK-44647: test join key is the second partition key and a transform") {
    val items_partitions = Array(bucket(8, "id"), days("arrive_time"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(2, 'bb', 10.5, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    val purchases_partitions = Array(bucket(8, "item_id"), days("time"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        s"(1, 42.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 44.0, cast('2020-01-15' as timestamp)), " +
        s"(1, 45.0, cast('2020-01-15' as timestamp)), " +
        s"(2, 11.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 19.5, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach {
      pushDownValues =>
        Seq(true, false).foreach {
          partiallyClustered =>
            Seq(true, false).foreach {
              allowJoinKeysSubsetOfPartitionKeys =>
                withSQLConf(
                  SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
                  SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushDownValues.toString,
                  SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                    partiallyClustered.toString,
                  SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
                    allowJoinKeysSubsetOfPartitionKeys.toString
                ) {
                  val df =
                    createJoinTestDF(Seq("arrive_time" -> "time"), extraColumns = Seq("p.item_id"))
                  // Currently SPJ for case where join key not same as partition key
                  // only supported when push-part-values enabled
                  val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
                  if (allowJoinKeysSubsetOfPartitionKeys) {
                    assert(shuffles.isEmpty, "SPJ should be triggered")
                  } else {
                    assert(shuffles.nonEmpty, "SPJ should not be triggered")
                  }

                  val partitions = collectGroupPartitions(df.queryExecution.executedPlan)
                    .map(_.outputPartitioning.numPartitions)
                  (allowJoinKeysSubsetOfPartitionKeys, partiallyClustered) match {
                    // SPJ and partially-clustered
                    case (true, true) => assert(partitions == Seq(5, 5))
                    // SPJ and not partially-clustered
                    case (true, false) => assert(partitions == Seq(3, 3))
                    // No SPJ
                    case _ => assert(partitions.isEmpty)
                  }

                  checkAnswer(
                    df,
                    Seq(
                      Row(1, "aa", 40.0, 11.0, 2),
                      Row(1, "aa", 40.0, 42.0, 1),
                      Row(1, "aa", 41.0, 44.0, 1),
                      Row(1, "aa", 41.0, 45.0, 1),
                      Row(2, "bb", 10.0, 11.0, 2),
                      Row(2, "bb", 10.0, 42.0, 1),
                      Row(2, "bb", 10.5, 11.0, 2),
                      Row(2, "bb", 10.5, 42.0, 1),
                      Row(3, "cc", 15.5, 19.5, 3)
                    )
                  )
                }
            }
        }
    }
  }

  testGluten("SPARK-44647: shuffle one side and join keys are less than partition keys") {
    val items_partitions = Array(identity("id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(1, 'aa', 30.0, cast('2020-01-02' as timestamp)), " +
        "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(1, 89.0, cast('2020-01-03' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp)), " +
        "(5, 26.0, cast('2023-01-01' as timestamp)), " +
        "(6, 50.0, cast('2023-02-01' as timestamp))")

    Seq(true, false).foreach {
      pushdownValues =>
        withSQLConf(
          SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
          SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushdownValues.toString,
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true"
        ) {
          val df = createJoinTestDF(Seq("id" -> "item_id"))
          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.size == 1, "SPJ should be triggered")
          checkAnswer(
            df,
            Seq(
              Row(1, "aa", 30.0, 42.0),
              Row(1, "aa", 30.0, 89.0),
              Row(1, "aa", 40.0, 42.0),
              Row(1, "aa", 40.0, 89.0),
              Row(3, "bb", 10.0, 19.5)))
        }
    }
  }

  testGluten(
    "SPARK-47094: Compatible buckets does not support SPJ with " +
      "push-down values or partially-clustered") {
    val table1 = "tab1e1"
    val table2 = "table2"

    val partition1 = Array(bucket(4, "store_id"), bucket(2, "dept_id"))
    val partition2 = Array(bucket(2, "store_id"), bucket(2, "dept_id"))

    createTable(table1, columns2, partition1)
    sql(
      s"INSERT INTO testcat.ns.$table1 VALUES " +
        "(0, 0, 'aa'), " +
        "(1, 1, 'bb'), " +
        "(2, 2, 'cc')"
    )

    createTable(table2, columns2, partition2)
    sql(
      s"INSERT INTO testcat.ns.$table2 VALUES " +
        "(0, 0, 'aa'), " +
        "(1, 1, 'bb'), " +
        "(2, 2, 'cc')"
    )

    Seq(true, false).foreach {
      allowPushDown =>
        Seq(true, false).foreach {
          partiallyClustered =>
            withSQLConf(
              SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> allowPushDown.toString,
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key ->
                partiallyClustered.toString,
              SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
              SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true"
            ) {
              val df = sql(s"""
                              |${selectWithMergeJoinHint("t1", "t2")}
                              |t1.store_id, t1.store_id, t1.dept_id, t2.dept_id, t1.data, t2.data
                              |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                              |ON t1.store_id = t2.store_id AND t1.dept_id = t2.dept_id
                              |ORDER BY t1.store_id, t1.dept_id, t1.data, t2.data
                              |""".stripMargin)

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              val partitions = collectGroupPartitions(df.queryExecution.executedPlan)
                .map(_.outputPartitioning.numPartitions)

              (allowPushDown, partiallyClustered) match {
                case (true, false) =>
                  assert(shuffles.isEmpty, "SPJ should be triggered")
                  assert(partitions == Seq(2, 2))
                case (_, _) =>
                  assert(shuffles.nonEmpty, "SPJ should not be triggered")
                  assert(partitions.isEmpty)
              }

              checkAnswer(
                df,
                Seq(
                  Row(0, 0, 0, 0, "aa", "aa"),
                  Row(1, 1, 1, 1, "bb", "bb"),
                  Row(2, 2, 2, 2, "cc", "cc")
                ))
            }
        }
    }
  }

  testGluten(
    "SPARK-47094: SPJ: Does not trigger when incompatible number of buckets on both side") {
    val table1 = "tab1e1"
    val table2 = "table2"

    Seq(
      (2, 3),
      (3, 4)
    ).foreach {
      case (table1buckets1, table2buckets1) =>
        catalog.clearTables()

        val partition1 = Array(bucket(table1buckets1, "store_id"))
        val partition2 = Array(bucket(table2buckets1, "store_id"))

        Seq((table1, partition1), (table2, partition2)).foreach {
          case (tab, part) =>
            createTable(tab, columns2, part)
            val insertStr = s"INSERT INTO testcat.ns.$tab VALUES " +
              "(0, 0, 'aa'), " +
              "(1, 0, 'ab'), " + // duplicate partition key
              "(2, 2, 'ac'), " +
              "(3, 3, 'ad'), " +
              "(4, 2, 'bc') "

            sql(insertStr)
        }

        Seq(true, false).foreach {
          allowJoinKeysSubsetOfPartitionKeys =>
            withSQLConf(
              SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
              SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
              SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key ->
                allowJoinKeysSubsetOfPartitionKeys.toString,
              SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true"
            ) {
              val df = sql(s"""
                              |${selectWithMergeJoinHint("t1", "t2")}
                              |t1.store_id, t1.dept_id, t1.data, t2.data
                              |FROM testcat.ns.$table1 t1 JOIN testcat.ns.$table2 t2
                              |ON t1.store_id = t2.store_id AND t1.dept_id = t2.dept_id
                              |""".stripMargin)

              val shuffles = collectColumnarShuffleExchangeExec(df.queryExecution.executedPlan)
              assert(shuffles.nonEmpty, "SPJ should not be triggered")
            }
        }
    }
  }

  testGluten("SPARK-48655: order by on partition keys should not introduce additional shuffle") {
    val items_partitions = Array(identity("price"), identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        s"(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        s"(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
        s"(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        s"(3, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
        s"(null, 'cc', 15.5, cast('2020-02-01' as timestamp)), " +
        s"(3, 'cc', null, cast('2020-02-01' as timestamp))")

    Seq(true, false).foreach {
      sortingEnabled =>
        withSQLConf(SQLConf.V2_BUCKETING_SORTING_ENABLED.key -> sortingEnabled.toString) {

          def verifyShuffle(cmd: String, answer: Seq[Row]): Unit = {
            val df = sql(cmd)
            if (sortingEnabled) {
              assert(
                collectAllShuffles(df.queryExecution.executedPlan).isEmpty,
                "should contain no shuffle when sorting by partition values")
            } else {
              assert(
                collectAllShuffles(df.queryExecution.executedPlan).size == 1,
                "should contain one shuffle when optimization is disabled")
            }
            checkAnswer(df, answer)
          }: Unit

          verifyShuffle(
            s"SELECT price, id FROM testcat.ns.$items ORDER BY price ASC, id ASC",
            Seq(
              Row(null, 3),
              Row(10.0, 2),
              Row(15.5, null),
              Row(15.5, 3),
              Row(40.0, 1),
              Row(41.0, 1))
          )

          verifyShuffle(
            s"SELECT price, id FROM testcat.ns.$items " +
              s"ORDER BY price ASC NULLS LAST, id ASC NULLS LAST",
            Seq(
              Row(10.0, 2),
              Row(15.5, 3),
              Row(15.5, null),
              Row(40.0, 1),
              Row(41.0, 1),
              Row(null, 3))
          )

          verifyShuffle(
            s"SELECT price, id FROM testcat.ns.$items ORDER BY price DESC, id ASC",
            Seq(
              Row(41.0, 1),
              Row(40.0, 1),
              Row(15.5, null),
              Row(15.5, 3),
              Row(10.0, 2),
              Row(null, 3))
          )

          verifyShuffle(
            s"SELECT price, id FROM testcat.ns.$items ORDER BY price DESC, id DESC",
            Seq(
              Row(41.0, 1),
              Row(40.0, 1),
              Row(15.5, 3),
              Row(15.5, null),
              Row(10.0, 2),
              Row(null, 3))
          )

          verifyShuffle(
            s"SELECT price, id FROM testcat.ns.$items " +
              s"ORDER BY price DESC NULLS FIRST, id DESC NULLS FIRST",
            Seq(
              Row(null, 3),
              Row(41.0, 1),
              Row(40.0, 1),
              Row(15.5, null),
              Row(15.5, 3),
              Row(10.0, 2))
          )
        }
    }
  }

  testGluten("SPARK-48012: one-side shuffle with partition transforms") {
    val items_partitions = Array(bucket(2, "id"), identity("arrive_time"))
    val items_partitions2 = Array(identity("arrive_time"), bucket(2, "id"))

    Seq(items_partitions, items_partitions2).foreach {
      partition =>
        catalog.clearTables()

        createTable(items, itemsColumns, partition)
        sql(
          s"INSERT INTO testcat.ns.$items VALUES " +
            "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
            "(1, 'bb', 30.0, cast('2020-01-01' as timestamp)), " +
            "(1, 'cc', 30.0, cast('2020-01-02' as timestamp)), " +
            "(3, 'dd', 10.0, cast('2020-01-01' as timestamp)), " +
            "(4, 'ee', 15.5, cast('2020-02-01' as timestamp)), " +
            "(5, 'ff', 32.1, cast('2020-03-01' as timestamp))")

        createTable(purchases, purchasesColumns, Array.empty)
        sql(
          s"INSERT INTO testcat.ns.$purchases VALUES " +
            "(1, 42.0, cast('2020-01-01' as timestamp)), " +
            "(2, 10.7, cast('2020-01-01' as timestamp))," +
            "(3, 19.5, cast('2020-02-01' as timestamp))," +
            "(4, 56.5, cast('2020-02-01' as timestamp))")

        withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
          val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
          val shuffles = collectShuffles(df.queryExecution.executedPlan)
          assert(shuffles.size == 1, "only shuffle side that does not report partitioning")

          checkAnswer(
            df,
            Seq(Row(1, "bb", 30.0, 42.0), Row(1, "aa", 40.0, 42.0), Row(4, "ee", 15.5, 56.5)))
        }
    }
  }

  testGluten("SPARK-48012: one-side shuffle with partition transforms and pushdown values") {
    val items_partitions = Array(bucket(2, "id"), identity("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(1, 'bb', 30.0, cast('2020-01-01' as timestamp)), " +
        "(1, 'cc', 30.0, cast('2020-01-02' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(2, 10.7, cast('2020-01-01' as timestamp))")

    Seq(true, false).foreach {
      pushDown =>
        {
          withSQLConf(
            SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key ->
              pushDown.toString) {
            val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
            val shuffles = collectShuffles(df.queryExecution.executedPlan)
            assert(shuffles.size == 1, "only shuffle side that does not report partitioning")

            checkAnswer(df, Seq(Row(1, "bb", 30.0, 42.0), Row(1, "aa", 40.0, 42.0)))
          }
        }
    }
  }

  testGluten(
    "SPARK-48012: one-side shuffle with partition transforms " +
      "with fewer join keys than partition kes") {
    val items_partitions = Array(bucket(2, "id"), identity("name"))
    createTable(items, itemsColumns, items_partitions)

    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
        "(1, 'aa', 30.0, cast('2020-01-02' as timestamp)), " +
        "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
        "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 42.0, cast('2020-01-01' as timestamp)), " +
        "(1, 89.0, cast('2020-01-03' as timestamp)), " +
        "(3, 19.5, cast('2020-02-01' as timestamp)), " +
        "(5, 26.0, cast('2023-01-01' as timestamp)), " +
        "(6, 50.0, cast('2023-02-01' as timestamp))")

    withSQLConf(
      SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
      SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "false",
      SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true"
    ) {
      val df = createJoinTestDF(Seq("id" -> "item_id"))
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.size == 1, "SPJ should be triggered")
      checkAnswer(
        df,
        Seq(
          Row(1, "aa", 30.0, 42.0),
          Row(1, "aa", 30.0, 89.0),
          Row(1, "aa", 40.0, 42.0),
          Row(1, "aa", 40.0, 89.0),
          Row(3, "bb", 10.0, 19.5)))
    }
  }

  testGluten("SPARK-53322: checkpointed scans avoid shuffles for aggregates") {
    withTempDir {
      dir =>
        spark.sparkContext.setCheckpointDir(dir.getPath)
        val itemsPartitions = Array(identity("id"))
        createTable(items, itemsColumns, itemsPartitions)
        sql(
          s"INSERT INTO testcat.ns.$items VALUES " +
            "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
            "(1, 'aa', 41.0, cast('2020-01-02' as timestamp)), " +
            "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
            "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

        val scanDF = spark.read.table(s"testcat.ns.$items").checkpoint()
        val df = scanDF.groupBy("id").agg(max("price").as("res")).select("res")
        checkAnswer(df.sort("res"), Seq(Row(10.0), Row(15.5), Row(41.0)))

        val shuffles = collectAllShuffles(df.queryExecution.executedPlan)
        assert(
          shuffles.isEmpty,
          "should not contain shuffle when not grouping by partition values")
        val groupPartitions = collectAllGroupPartitions(df.queryExecution.executedPlan)
        assert(groupPartitions.size === 1)
        assert(groupPartitions.head.outputPartitioning.numPartitions == 3)
    }
  }

  testGluten("SPARK-53322: checkpointed scans are used for SPJ") {
    withTempDir {
      dir =>
        spark.sparkContext.setCheckpointDir(dir.getPath)
        val itemsPartitions = Array(identity("id"))
        createTable(items, itemsColumns, itemsPartitions)
        sql(
          s"INSERT INTO testcat.ns.$items VALUES " +
            "(1, 'aa', 41.0, cast('2020-01-01' as timestamp)), " +
            "(2, 'bb', 10.0, cast('2020-01-02' as timestamp)), " +
            "(3, 'cc', 15.5, cast('2020-01-03' as timestamp))")

        val purchasePartitions = Array(identity("item_id"))
        createTable(purchases, purchasesColumns, purchasePartitions)
        sql(
          s"INSERT INTO testcat.ns.$purchases VALUES " +
            "(1, 40.0, cast('2020-01-01' as timestamp)), " +
            "(3, 25.5, cast('2020-01-03' as timestamp)), " +
            "(4, 20.0, cast('2020-01-04' as timestamp))")

        for {
          pushdownValues <- Seq(true, false)
          checkpointBothScans <- Seq(true, false)
        } {
          withSQLConf(
            SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushdownValues.toString) {
            val scanDF1 = spark.read.table(s"testcat.ns.$items").checkpoint().as("i")
            val scanDF2 = if (checkpointBothScans) {
              spark.read.table(s"testcat.ns.$purchases").checkpoint().as("p")
            } else {
              spark.read.table(s"testcat.ns.$purchases").as("p")
            }

            val df = scanDF1
              .join(scanDF2, col("id") === col("item_id"))
              .selectExpr("id", "name", "i.price AS purchase_price", "p.price AS sale_price")
              .orderBy("id", "purchase_price", "sale_price")
            checkAnswer(df, Seq(Row(1, "aa", 41.0, 40.0), Row(3, "cc", 15.5, 25.5)))

            val plan = df.queryExecution.executedPlan
            if (pushdownValues) {
              // 1 shuffle for SORT and 2 group partitions for JOIN are expected.
              assert(collectAllShuffles(plan).length === 1)
              assert(collectAllGroupPartitions(plan).length === 2)
            } else {
              // 1 shuffle for SORT and 2 shuffles for JOIN are expected.
              assert(collectAllShuffles(plan).length === 3)
              assert(collectAllGroupPartitions(plan).isEmpty)
            }
          }
        }
    }
  }

  testGluten("SPARK-53322: checkpointed scans can shuffle other children on SPJ") {
    withTempDir {
      dir =>
        spark.sparkContext.setCheckpointDir(dir.getPath)
        val itemsPartitions = Array(identity("id"))
        createTable(items, itemsColumns, itemsPartitions)
        sql(
          s"INSERT INTO testcat.ns.$items VALUES " +
            "(1, 'aa', 41.0, cast('2020-01-01' as timestamp)), " +
            "(2, 'bb', 10.0, cast('2020-01-02' as timestamp)), " +
            "(3, 'cc', 15.5, cast('2020-01-03' as timestamp))")

        createTable(purchases, purchasesColumns, Array.empty)
        sql(
          s"INSERT INTO testcat.ns.$purchases VALUES " +
            "(1, 40.0, cast('2020-01-01' as timestamp)), " +
            "(3, 25.5, cast('2020-01-03' as timestamp)), " +
            "(4, 20.0, cast('2020-01-04' as timestamp))")

        Seq(true, false).foreach {
          pushdownValues =>
            withSQLConf(
              SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
              SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
              SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushdownValues.toString
            ) {
              val scanDF1 = spark.read.table(s"testcat.ns.$items").checkpoint().as("i")
              val scanDF2 = spark.read.table(s"testcat.ns.$purchases").as("p")

              val df = scanDF1
                .join(scanDF2, col("id") === col("item_id"))
                .selectExpr("id", "name", "i.price AS purchase_price", "p.price AS sale_price")
                .orderBy("id", "purchase_price", "sale_price")
              checkAnswer(df, Seq(Row(1, "aa", 41.0, 40.0), Row(3, "cc", 15.5, 25.5)))

              val plan = df.queryExecution.executedPlan
              // 1 shuffle for SORT and 1 shuffle for JOIN are expected.
              assert(collectAllShuffles(plan).length === 2)
              // The JOIN shuffle has KeyedPartitioning and falls back to vanilla Spark
              // (GLUTEN-10992). The SORT shuffle is native.
              assert(collectVanillaShuffles(plan).length === 1)
              assert(collectAllColumnarShuffles(plan).length === 1)
              // 0 group partitions are expected because both sides of the join are clustered
              assert(collectAllGroupPartitions(plan).isEmpty)
            }
        }
    }
  }

  testGluten("SPARK-55848: checkpointed partially-clustered join with dedup") {
    withTempDir {
      dir =>
        spark.sparkContext.setCheckpointDir(dir.getPath)
        val items_partitions = Array(identity("id"))
        createTable(items, itemsColumns, items_partitions)
        sql(
          s"INSERT INTO testcat.ns.$items VALUES " +
            "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
            "(1, 'aa', 41.0, cast('2020-01-15' as timestamp)), " +
            "(2, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
            "(3, 'cc', 15.5, cast('2020-02-01' as timestamp))")

        val purchases_partitions = Array(identity("item_id"))
        createTable(purchases, purchasesColumns, purchases_partitions)
        sql(
          s"INSERT INTO testcat.ns.$purchases VALUES " +
            "(1, 42.0, cast('2020-01-01' as timestamp)), " +
            "(1, 50.0, cast('2020-01-02' as timestamp)), " +
            "(2, 11.0, cast('2020-01-01' as timestamp)), " +
            "(3, 19.5, cast('2020-02-01' as timestamp))")

        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> true.toString
        ) {
          // Checkpoint the JOIN result (not the scan) so the checkpoint node carries the
          // partially-clustered KeyGroupedPartitioning. The dedup on top must still insert
          // the required grouping operator because partially-clustered partitioning does not
          // satisfy ClusteredDistribution.
          val joinedDf = sql(s"""${selectWithMergeJoinHint("i", "p")} i.id, i.name, i.price
                                |FROM testcat.ns.$items i
                                |JOIN testcat.ns.$purchases p ON i.id = p.item_id""".stripMargin)
          val checkpointedDf = joinedDf.checkpoint()
          val df = checkpointedDf.select("id").distinct()
          checkAnswer(df, Seq(Row(1), Row(2), Row(3)))

          // Gluten offloads the checkpoint's RDDScanExec to an RDDScanTransformer, which keeps
          // the output partitioning of the RDDScanExec.
          val checkpointScans = collect(df.queryExecution.executedPlan) {
            case r: RDDScanExec => r
            case r: RDDScanTransformer => r
          }
          assert(
            checkpointScans.exists(_.outputPartitioning match {
              case kp: KeyedPartitioning => !kp.isGrouped
              case _ => false
            }),
            "checkpoint scan should have ungrouped KeyedPartitioning"
          )

          val allGroupPartitions = collectAllGroupPartitions(df.queryExecution.executedPlan)
          assert(
            allGroupPartitions.size === 1,
            "expected 1 GroupPartitionsExec above the checkpointed join for dedup")
        }
    }
  }

  testGluten("SPARK-54439: KeyGroupedPartitioning and join key size mismatch") {
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(3, 'bb', 10.0, cast('2020-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2020-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2020-02-01' as timestamp))")

    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      // `time` and `item_id` in the required `ClusteredDistribution` for `purchases`, but `item` is
      // storage partitioned only by `id`
      val df = createJoinTestDF(Seq("arrive_time" -> "time", "id" -> "item_id"))
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.size == 1, "only shuffle one side not report partitioning")

      checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0)))
    }
  }

  testGluten("SPARK-54439: KeyGroupedPartitioning with transform and join key size mismatch") {
    // Do not use `bucket()` in "one side partition" tests as its implementation in
    // `InMemoryBaseTable` conflicts with `BucketFunction`
    val items_partitions = Array(years("arrive_time"))
    createTable(items, itemsColumns, items_partitions)

    sql(s"INSERT INTO testcat.ns.$items VALUES " +
      "(1, 'aa', 40.0, cast('2020-01-01' as timestamp)), " +
      "(1, 'bb', 10.0, cast('2021-01-01' as timestamp)), " +
      "(4, 'cc', 15.5, cast('2021-02-01' as timestamp))")

    createTable(purchases, purchasesColumns, Array.empty)
    sql(s"INSERT INTO testcat.ns.$purchases VALUES " +
      "(1, 42.0, cast('2020-01-01' as timestamp)), " +
      "(3, 19.5, cast('2021-02-01' as timestamp))")

    withSQLConf(SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true") {
      // `item_id` and `time` in the required `ClusteredDistribution` for `purchases`, but `item` is
      // storage partitioned only by `year(arrive_time)`
      val df = createJoinTestDF(Seq("id" -> "item_id", "arrive_time" -> "time"))
      val shuffles = collectShuffles(df.queryExecution.executedPlan)
      assert(shuffles.size == 1, "only shuffle one side not report partitioning")

      checkAnswer(df, Seq(Row(1, "aa", 40.0, 42.0)))
    }
  }

  private def assertNoSortBeforeSortMergeJoin(plan: SparkPlan): Unit = {
    val smjs = collect(plan) { case j: SortMergeJoinExecTransformer => j }
    assert(smjs.nonEmpty, "expected SortMergeJoinExecTransformer in plan")
    smjs.foreach {
      smj =>
        val sorts = smj.children.flatMap {
          child =>
            collect(child) {
              case s: SortExec => s
              case s: SortExecTransformer => s
            }
        }
        assert(sorts.isEmpty, s"should not add a sort before SMJ, but found: $sorts")
    }
  }

  testGluten(
    "SPARK-56241: GroupPartitionsExec non-coalescing passes through child ordering, " +
      "no pre-join SortExec needed before SortMergeJoin") {
    // Non-identical key sets force GroupPartitionsExec to be inserted on both sides align them,
    // but each group has exactly one partition — no coalescing.
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 10.0, cast('2021-01-01' as timestamp)), " +
        "(2, 'bb', 20.0, cast('2021-01-01' as timestamp)), " +
        "(3, 'cc', 30.0, cast('2021-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 100.0, cast('2021-01-01' as timestamp)), " +
        "(2, 200.0, cast('2021-01-01' as timestamp))")

    // GroupPartitionsExec passes through the child's key-derived outputOrdering.
    // EnsureRequirements checks outputOrdering directly so no sort should be inserted before
    // the SMJ.
    withSQLConf(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true") {
      val df = sql(s"""
                      |${selectWithMergeJoinHint("i", "p")}
                      |i.id, i.name
                      |FROM testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.item_id = i.id
                      |""".stripMargin)

      checkAnswer(df, Seq(Row(1, "aa"), Row(2, "bb")))

      val plan = df.queryExecution.executedPlan
      val groupPartitions = collectGroupPartitions(plan)
      assert(groupPartitions.nonEmpty, "expected GroupPartitionsExec in plan")
      assert(
        groupPartitions.forall(_.groupedPartitions.forall(_._2.size <= 1)),
        "expected non-coalescing GroupPartitionsExec")
      assertNoSortBeforeSortMergeJoin(plan)
    }
  }

  testGluten(
    "SPARK-56241: GroupPartitionsExec coalescing derives ordering from key expressions, " +
      "no pre-join SortExec needed before SortMergeJoin") {
    // Duplicate key 1 on both sides causes coalescing.
    val items_partitions = Array(identity("id"))
    createTable(items, itemsColumns, items_partitions)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(1, 'aa', 10.0, cast('2021-01-01' as timestamp)), " +
        "(1, 'ab', 11.0, cast('2021-06-01' as timestamp)), " +
        "(2, 'bb', 20.0, cast('2021-01-01' as timestamp))")

    val purchases_partitions = Array(identity("item_id"))
    createTable(purchases, purchasesColumns, purchases_partitions)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(1, 100.0, cast('2021-01-01' as timestamp)), " +
        "(1, 110.0, cast('2021-06-01' as timestamp)), " +
        "(2, 200.0, cast('2021-01-01' as timestamp))")

    // GroupPartitionsExec derives outputOrdering from the key expressions after coalescing.
    // EnsureRequirements checks outputOrdering directly so no sort should be inserted before
    // the SMJ.
    withSQLConf(
      SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "true") {
      val df = sql(s"""
                      |${selectWithMergeJoinHint("i", "p")}
                      |i.id, i.name
                      |FROM testcat.ns.$items i JOIN testcat.ns.$purchases p ON p.item_id = i.id
                      |""".stripMargin)

      checkAnswer(df, Seq(Row(1, "aa"), Row(1, "aa"), Row(1, "ab"), Row(1, "ab"), Row(2, "bb")))

      val plan = df.queryExecution.executedPlan
      val groupPartitions = collectGroupPartitions(plan)
      assert(groupPartitions.nonEmpty, "expected GroupPartitionsExec in plan")
      assert(
        groupPartitions.exists(_.groupedPartitions.exists(_._2.size > 1)),
        "expected coalescing GroupPartitionsExec")
      assertNoSortBeforeSortMergeJoin(plan)
    }
  }

  // Gluten offloads the Filter/Project between the scan and a GroupPartitionsExec. Gluten
  // operators are not SafeForKWayMerge, so the GroupPartitionsExec then can't use the sorted merge
  // (SortedMergeCoalescedRDD): it concatenates the coalesced splits and reports only the ordering
  // that survives that, and Gluten's EnsureLocalSortRequirements adds a sort before the sort-merge
  // join. Turning the offload off keeps that subtree vanilla, so that the sorted merge is used.
  private def groupPartitionsChildConfs(offload: Boolean): Seq[(String, String)] = Seq(
    GlutenConfig.COLUMNAR_FILTER_ENABLED.key -> offload.toString,
    GlutenConfig.COLUMNAR_PROJECT_ENABLED.key -> offload.toString)

  testGluten("SPARK-55715: Custom metrics of sorted-merge coalesced partitions") {
    // items has id=1 on three splits with interleaved arrive_times -- out of order across splits.
    // purchases has item_id=1 on two splits, also out of order. Both sides coalesce under SMJ,
    // using SortedMergeCoalescedRDD with multiple concurrent readers per task. This test verifies
    // that all rows from both tables (5 + 4 = 9) are accounted for in the per-scan metrics.
    val itemOrdering = Array(
      sort(FieldReference("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("arrive_time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    )
    createTable(items, itemsColumns, Array(identity("id")), itemOrdering)
    // Rows inserted out of order: id=1 lands on partitions 1, 3, 4 with arrive_times
    // [2022-03-10, 2021-05-20, 2025-09-01] -- out of order.
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(3, 'dd', 40.0, cast('2024-01-01' as timestamp)), " +
        "(1, 'bb', 20.0, cast('2022-03-10' as timestamp)), " +
        "(2, 'cc', 30.0, cast('2023-06-15' as timestamp)), " +
        "(1, 'aa', 10.0, cast('2021-05-20' as timestamp)), " +
        "(1, 'ee', 50.0, cast('2025-09-01' as timestamp))")

    val purchaseOrdering = Array(
      sort(FieldReference("item_id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    )
    createTable(purchases, purchasesColumns, Array(identity("item_id")), purchaseOrdering)
    // item_id=1 lands on partitions 1 and 3 with times [2022-03-10, 2021-05-20] -- out of order.
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(2, 30.0, cast('2023-06-15' as timestamp)), " +
        "(1, 20.0, cast('2022-03-10' as timestamp)), " +
        "(3, 40.0, cast('2024-01-01' as timestamp)), " +
        "(1, 10.0, cast('2021-05-20' as timestamp))")

    withSQLConf(
      (groupPartitionsChildConfs(offload = false) ++ Seq(
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true"
      )): _*) {
      val metrics = runAndFetchMetrics {
        val df = sql(s"""${selectWithMergeJoinHint("i", "p")}
                        |i.id, i.name
                        |FROM testcat.ns.$items i
                        |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
                        |""".stripMargin)
        checkAnswer(df, Seq(Row(1, "aa"), Row(1, "bb"), Row(2, "cc"), Row(3, "dd")))
        val plan = df.queryExecution.executedPlan
        assert(
          collect(plan) { case j: SortMergeJoinExecTransformer => j }.nonEmpty,
          "expected SortMergeJoinExecTransformer")
        val groupPartitions = collectAllGroupPartitions(plan)
        val coalescingGP = groupPartitions.filter(_.groupedPartitions.exists(_._2.size > 1))
        assert(coalescingGP.nonEmpty, "expected a coalescing GroupPartitionsExec")
        coalescingGP.foreach {
          gp =>
            assert(
              gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
              "should use SortedMergeCoalescedRDD when preserve-ordering config is enabled")
        }
      }
      assert(metrics.collect {
        case ((_, "BatchScan testcat.ns.items", "number of rows read"), v) => v
      } === Seq("5"))
      assert(metrics.collect {
        case ((_, "BatchScan testcat.ns.purchases", "number of rows read"), v) => v
      } === Seq("4"))
    }
  }

  testGluten("SPARK-55715: preserve outputOrdering when coalescing partitions with sorted merge") {
    // Both tables are partitioned by their id column and report ordering [id ASC, arrive_time ASC]
    // via SupportsReportOrdering. Each has two rows with id=1 (two splits), so GroupPartitionsExec
    // must coalesce them. We join on (id, arrive_time) = (item_id, time) using SMJ.
    //
    // With config enabled:  SortedMergeCoalescedRDD performs a k-way merge preserving the full
    //   [id ASC, arrive_time ASC] ordering -> EnsureRequirements is satisfied -> no SortExec added.
    // With config disabled: simple CoalescedRDD concatenates the splits and only the key-derived
    //   [id ASC] ordering survives -> arrive_time ordering is lost -> SortExec is added.
    // With the GroupPartitionsExec child offloaded, Gluten always falls back to the latter.
    val itemOrdering = Array(
      sort(FieldReference("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("arrive_time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    )
    createTable(items, itemsColumns, Array(identity("id")), itemOrdering)
    // Rows inserted out of order: id values are interleaved and arrive_time is not monotone
    // within each id group, so ordering by [id ASC, arrive_time ASC] is non-trivial.
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(2, 'cc', 30.0, cast('2023-06-15' as timestamp)), " +
        "(1, 'bb', 20.0, cast('2022-03-10' as timestamp)), " +
        "(3, 'dd', 40.0, cast('2024-01-01' as timestamp)), " +
        "(1, 'aa', 10.0, cast('2021-05-20' as timestamp)), " +
        "(2, 'ee', 50.0, cast('2025-09-01' as timestamp))")

    val purchaseOrdering = Array(
      sort(FieldReference("item_id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    )
    createTable(purchases, purchasesColumns, Array(identity("item_id")), purchaseOrdering)
    // Also inserted out of order
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(2, 50.0, cast('2025-09-01' as timestamp)), " +
        "(1, 10.0, cast('2021-05-20' as timestamp)), " +
        "(3, 40.0, cast('2024-01-01' as timestamp)), " +
        "(2, 30.0, cast('2023-06-15' as timestamp)), " +
        "(1, 20.0, cast('2022-03-10' as timestamp))")

    for (offloadChild <- Seq(false, true); preserveOrdering <- Seq(true, false)) {
      withSQLConf(
        (groupPartitionsChildConfs(offloadChild) ++ Seq(
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
          SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
          SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key ->
            preserveOrdering.toString
        )): _*) {
        val df = sql(s"""
                        |${selectWithMergeJoinHint("i", "p")}
                        |i.id, i.name
                        |FROM testcat.ns.$items i
                        |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
                        |""".stripMargin)
        checkAnswer(df, Seq(Row(1, "aa"), Row(1, "bb"), Row(2, "cc"), Row(2, "ee"), Row(3, "dd")))

        val plan = df.queryExecution.executedPlan
        assert(
          collect(plan) { case s: ShuffleExchangeLike => s }.isEmpty,
          "should not contain any shuffle")

        val groupPartitions = collectAllGroupPartitions(plan)
        assert(groupPartitions.nonEmpty, "should contain GroupPartitionsExec for coalescing")
        assert(
          groupPartitions.exists(_.groupedPartitions.exists(_._2.size > 1)),
          "expected coalescing GroupPartitionsExec")

        val smjs = collect(plan) { case j: SortMergeJoinExecTransformer => j }
        assert(smjs.nonEmpty, "expected SortMergeJoinExecTransformer in plan")
        smjs.foreach {
          smj =>
            val sorts = smj.children.flatMap(
              child =>
                collect(child) {
                  case s: SortExec => s
                  case s: SortExecTransformer => s
                })
            if (preserveOrdering && !offloadChild) {
              assert(
                sorts.isEmpty,
                "config enabled: SortedMergeCoalescedRDD preserves [id ASC, arrive_time ASC], " +
                  "no sort should be added before SMJ")

              // Also verify the k-way merge RDD is actually used
              val coalescingGP = groupPartitions.filter(_.groupedPartitions.exists(_._2.size > 1))
              coalescingGP.foreach {
                gp =>
                  assert(
                    gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
                    "config enabled: should use SortedMergeCoalescedRDD")
              }
            } else {
              assert(
                sorts.nonEmpty,
                "config disabled or child offloaded: simple coalescing loses arrive_time " +
                  "ordering, a sort should be added before SMJ")
            }
        }
      }
    }
  }

  testGluten("SPARK-55715: preserve outputOrdering when coalescing transform-partitioned splits") {
    // Both tables are partitioned by years("arrive_time") / years("time") and report ordering
    // [arrive_time ASC] / [time ASC]. Two rows share the same year bucket (2022 and 2023), so
    // GroupPartitionsExec coalesces two splits per year. We join solely on
    // p.time = i.arrive_time (the partition key expression) using SMJ.
    //
    // With config enabled:  SortedMergeCoalescedRDD k-way merge preserves [arrive_time ASC]
    //   ordering -> EnsureRequirements is satisfied -> no SortExec added.
    // With config disabled: simple CoalescedRDD only preserves the key-derived year ordering ->
    //   arrive_time ordering within a year is lost -> SortExec is added.
    // With the GroupPartitionsExec child offloaded, Gluten always falls back to the latter.
    val itemOrdering = Array(
      sort(FieldReference("arrive_time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(items, itemsColumns, Array(years("arrive_time")), itemOrdering)
    // Inserted out of order: within year 2022, September is before March in insertion order
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(2, 'bb', 20.0, cast('2022-09-20' as timestamp)), " +
        "(4, 'dd', 40.0, cast('2023-11-05' as timestamp)), " +
        "(1, 'aa', 10.0, cast('2022-03-15' as timestamp)), " +
        "(3, 'cc', 30.0, cast('2023-01-10' as timestamp))")

    val purchaseOrdering = Array(
      sort(FieldReference("time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
    createTable(purchases, purchasesColumns, Array(years("time")), purchaseOrdering)
    // Also inserted out of order
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(2, 20.0, cast('2022-09-20' as timestamp)), " +
        "(4, 40.0, cast('2023-11-05' as timestamp)), " +
        "(1, 10.0, cast('2022-03-15' as timestamp)), " +
        "(3, 30.0, cast('2023-01-10' as timestamp))")

    for (offloadChild <- Seq(false, true); preserveOrdering <- Seq(true, false)) {
      withSQLConf(
        (groupPartitionsChildConfs(offloadChild) :+
          (SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key ->
            preserveOrdering.toString)): _*) {
        val df = sql(s"""
                        |${selectWithMergeJoinHint("i", "p")}
                        |i.id, i.name
                        |FROM testcat.ns.$items i
                        |JOIN testcat.ns.$purchases p ON p.time = i.arrive_time
                        |""".stripMargin)
        checkAnswer(df, Seq(Row(1, "aa"), Row(2, "bb"), Row(3, "cc"), Row(4, "dd")))

        val plan = df.queryExecution.executedPlan
        assert(
          collect(plan) { case s: ShuffleExchangeLike => s }.isEmpty,
          "should not contain any shuffle")

        val groupPartitions = collectAllGroupPartitions(plan)
        assert(groupPartitions.nonEmpty, "should contain GroupPartitionsExec for coalescing")
        assert(
          groupPartitions.exists(_.groupedPartitions.exists(_._2.size > 1)),
          "expected coalescing GroupPartitionsExec")

        val smjs = collect(plan) { case j: SortMergeJoinExecTransformer => j }
        assert(smjs.nonEmpty, "expected SortMergeJoinExecTransformer in plan")
        smjs.foreach {
          smj =>
            val sorts = smj.children.flatMap(
              child =>
                collect(child) {
                  case s: SortExec => s
                  case s: SortExecTransformer => s
                })
            if (preserveOrdering && !offloadChild) {
              assert(
                sorts.isEmpty,
                "config enabled: SortedMergeCoalescedRDD preserves [arrive_time ASC], " +
                  "no sort should be added before SMJ")

              val coalescingGP = groupPartitions.filter(_.groupedPartitions.exists(_._2.size > 1))
              coalescingGP.foreach {
                gp =>
                  assert(
                    gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
                    "config enabled: should use SortedMergeCoalescedRDD")
              }
            } else {
              assert(
                sorts.nonEmpty,
                "config disabled or child offloaded: simple coalescing loses arrive_time " +
                  "ordering within a year, a sort should be added before SMJ"
              )
            }
        }
      }
    }
  }

  testGluten("SPARK-56549: k-way merge enabled only when parent requires ordering") {
    // Both tables are partitioned by id/item_id and report a two-column ordering.
    // Key 1 appears on two splits on each side, so GroupPartitionsExec must coalesce.
    //
    // Dynamic gate: with the config enabled, k-way merge must be activated only when the parent
    // actually requires ordering (SMJ), and must stay off when the parent does not (hash join).
    val itemOrdering = Array(
      sort(FieldReference("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("arrive_time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    )
    createTable(items, itemsColumns, Array(identity("id")), itemOrdering)
    sql(
      s"INSERT INTO testcat.ns.$items VALUES " +
        "(2, 'cc', 30.0, cast('2023-06-15' as timestamp)), " +
        "(1, 'bb', 20.0, cast('2022-03-10' as timestamp)), " +
        "(3, 'dd', 40.0, cast('2024-01-01' as timestamp)), " +
        "(1, 'aa', 10.0, cast('2021-05-20' as timestamp)), " +
        "(2, 'ee', 50.0, cast('2025-09-01' as timestamp))")

    val purchaseOrdering = Array(
      sort(FieldReference("item_id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    )
    createTable(purchases, purchasesColumns, Array(identity("item_id")), purchaseOrdering)
    sql(
      s"INSERT INTO testcat.ns.$purchases VALUES " +
        "(2, 50.0, cast('2025-09-01' as timestamp)), " +
        "(1, 10.0, cast('2021-05-20' as timestamp)), " +
        "(3, 40.0, cast('2024-01-01' as timestamp)), " +
        "(2, 30.0, cast('2023-06-15' as timestamp)), " +
        "(1, 20.0, cast('2022-03-10' as timestamp))")

    withSQLConf(
      (groupPartitionsChildConfs(offload = false) ++ Seq(
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true")): _*) {
      val hashDf =
        sql(s"""
               |SELECT /*+ SHUFFLE_HASH(i, p) */ i.id, i.name
               |FROM testcat.ns.$items i
               |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
               |""".stripMargin)
      checkAnswer(hashDf, Seq(Row(1, "aa"), Row(1, "bb"), Row(2, "cc"), Row(2, "ee"), Row(3, "dd")))
      val hashPlan = hashDf.queryExecution.executedPlan
      assert(
        collect(hashPlan) { case j: ShuffledHashJoinExecTransformerBase => j }.nonEmpty,
        "expected ShuffledHashJoinExecTransformer")
      assert(
        collect(hashPlan) { case s: ShuffleExchangeLike => s }.isEmpty,
        "should not shuffle for compatible partitioning")
      val hashCoalescing =
        collectAllGroupPartitions(hashPlan).filter(_.groupedPartitions.exists(_._2.size > 1))
      assert(hashCoalescing.nonEmpty, "expected coalescing GroupPartitionsExec")
      hashCoalescing.foreach {
        gp =>
          assert(
            !gp.enableSortedMerge,
            "hash join does not require ordering: enableSortedMerge must stay false")
          assert(
            !gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
            "hash join does not require ordering: must use simple CoalescedRDD")
      }

      val smjDf =
        sql(s"""
               |${selectWithMergeJoinHint("i", "p")}
               |i.id, i.name
               |FROM testcat.ns.$items i
               |JOIN testcat.ns.$purchases p ON p.item_id = i.id AND p.time = i.arrive_time
               |""".stripMargin)
      checkAnswer(smjDf, Seq(Row(1, "aa"), Row(1, "bb"), Row(2, "cc"), Row(2, "ee"), Row(3, "dd")))
      val smjPlan = smjDf.queryExecution.executedPlan
      assert(
        collect(smjPlan) { case j: SortMergeJoinExecTransformer => j }.nonEmpty,
        "expected SortMergeJoinExecTransformer")
      assert(
        collect(smjPlan) { case s: ShuffleExchangeLike => s }.isEmpty,
        "should not shuffle for compatible partitioning")
      val smjCoalescing =
        collectAllGroupPartitions(smjPlan).filter(_.groupedPartitions.exists(_._2.size > 1))
      assert(smjCoalescing.nonEmpty, "expected coalescing GroupPartitionsExec")
      smjCoalescing.foreach {
        gp =>
          assert(
            gp.enableSortedMerge,
            "sort-merge join requires ordering: enableSortedMerge must be true")
          assert(
            gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
            "sort-merge join requires ordering: must use SortedMergeCoalescedRDD")
      }
    }
  }

  private val structA = new StructType().add("a", IntegerType)
  private val structB = new StructType().add("b", IntegerType)

  private def createBucketedIdTable(name: String, numBuckets: Int): Unit = {
    createTable(
      name,
      Array(Column.create("id", LongType), Column.create("data", StringType)),
      Array(bucket(numBuckets, "id")))
    sql(
      s"INSERT INTO testcat.ns.$name VALUES " +
        (0 until 12).map(i => s"($i, 'v$i')").mkString(", "))
  }

  // Gluten offloads the union to ColumnarUnionExec, which must report the merged partitioning.
  private def columnarUnion(plan: SparkPlan): ColumnarUnionExec = {
    val unions = collect(plan) { case u: ColumnarUnionExec => u }
    assert(unions.size == 1, plan)
    unions.head
  }

  private def keyedPartitioning(union: ColumnarUnionExec): KeyedPartitioning =
    union.outputPartitioning match {
      case kp: KeyedPartitioning => kp
      case other => fail(s"Expected the union to report KeyedPartitioning, got $other")
    }

  private val unionJoinSql: String =
    """SELECT /*+ MERGE(u, t3) */ u.id, u.data, t3.data AS t3data
      |FROM (
      |  SELECT id, data FROM testcat.ns.t1
      |  UNION ALL
      |  SELECT id, data FROM testcat.ns.t2
      |) u
      |JOIN testcat.ns.t3 ON u.id = t3.id
      |""".stripMargin

  private def createUnionJoinTables(
      partitions: Array[Transform],
      t1: Seq[Int],
      t2: Seq[Int],
      t3: Seq[Int]): Unit = {
    val cols = Array(Column.create("id", LongType), Column.create("data", StringType))
    Seq("t1" -> ("a", t1), "t2" -> ("b", t2), "t3" -> ("c", t3)).foreach {
      case (table, (prefix, ids)) =>
        createTable(table, cols, partitions)
        sql(
          s"INSERT INTO testcat.ns.$table VALUES " +
            ids.map(i => s"($i, '$prefix$i')").mkString(", "))
    }
  }

  testGluten("SPARK-59121: a union does not merge an already reduced partitioning") {
    Seq(12, 8).foreach(n => createBucketedIdTable(s"bucket$n", n))
    // The join side's keys are reduced to `id % 4`, so merging the union's children into one
    // `bucket(12, id)` partitioning would group unrelated keys in the aggregate above.
    withSQLConf(
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_ALLOW_COMPATIBLE_TRANSFORMS.key -> "true") {
      val df = sql(
        "SELECT id, count(*) AS c FROM (" +
          "SELECT b12.id FROM testcat.ns.bucket12 b12 " +
          "JOIN testcat.ns.bucket8 b8 ON b12.id = b8.id " +
          "UNION ALL SELECT id FROM testcat.ns.bucket12) GROUP BY id")
      checkAnswer(df, (0 until 12).map(i => Row(i.toLong, 2L)))
      val union = columnarUnion(df.queryExecution.executedPlan)
      assert(
        !union.outputPartitioning.isInstanceOf[KeyedPartitioning],
        "the union must not claim a key-grouped partitioning it cannot describe")
    }
  }

  testGluten(
    "SPARK-59187: a union of a key that repeats across children under two namings joins right") {
    withTable("t1", "t2", "s4") {
      createTable("t1", Array(Column.create("k1", structA)), Array(identity("k1")))
      sql("INSERT INTO testcat.ns.t1 VALUES (named_struct('a', 1)), (named_struct('a', 2))")
      createTable("t2", Array(Column.create("k2", structB)), Array(identity("k2")))
      sql("INSERT INTO testcat.ns.t2 VALUES (named_struct('b', 1))")
      createTable(
        "s4",
        Array(Column.create("k4", structB), Column.create("w", StringType)),
        Array.empty)
      sql(
        "INSERT INTO testcat.ns.s4 VALUES " +
          "(named_struct('b', 1), 'x'), (named_struct('b', 2), 'y')")

      withSQLConf(
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true",
        SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
        val unionSql =
          """SELECT k1 AS k FROM testcat.ns.t1
            |UNION ALL
            |SELECT k2 AS k FROM testcat.ns.t2
            |""".stripMargin
        val df = sql(s"SELECT u.k, s.w FROM ($unionSql) u JOIN testcat.ns.s4 s ON u.k = s.k4")
        checkAnswer(df, Seq(Row(Row(1), "x"), Row(Row(1), "x"), Row(Row(2), "y")))

        // The key `t1` and `t2` share is in the merged list twice, however each named it.
        val kp = keyedPartitioning(columnarUnion(sql(unionSql).queryExecution.executedPlan))
        assert(kp.numPartitions === 3, "two children's keys, concatenated")
        assert(!kp.isGrouped)
      }
    }
  }

  testGluten(
    "SPARK-57881: storage-partitioned join over union: compatible expressions, " +
      "disjoint child partition keys") {
    withTable("t1", "t2", "t3") {
      createUnionJoinTables(Array(identity("id")), Seq(1, 2), Seq(3, 4), Seq(1, 2, 3, 4))
      withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
        val df = sql(unionJoinSql)
        val plan = df.queryExecution.executedPlan
        val kp = keyedPartitioning(columnarUnion(plan))
        assert(kp.numPartitions == 4, "one key per physical partition of the concatenation")
        assert(kp.isGrouped, "disjoint child keys merge without duplicates")
        assert(collectShuffles(plan).isEmpty, "no shuffle: merged grouped keys match t3")
        assert(
          collectGroupPartitions(plan).isEmpty,
          "no GroupPartitionsExec: merged keys are already grouped and aligned")
        checkAnswer(
          df,
          Seq(
            Row(1, "a1", "c1"),
            Row(2, "a2", "c2"),
            Row(3, "b3", "c3"),
            Row(4, "b4", "c4")))
      }
    }
  }

  testGluten(
    "SPARK-57881: storage-partitioned join over union: compatible expressions, " +
      "union keys are a strict subset of the other leg") {
    withTable("t1", "t2", "t3") {
      createUnionJoinTables(Array(identity("id")), Seq(1, 2), Seq(2, 3), Seq(1, 2, 3, 4, 5))
      Seq(true, false).foreach {
        pushPartValues =>
          withSQLConf(
            SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
            SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> pushPartValues.toString) {
            val df = sql(unionJoinSql)
            val plan = df.queryExecution.executedPlan
            // Key 2 is in both children, so the merged keys are not grouped.
            assert(!keyedPartitioning(columnarUnion(plan)).isGrouped)
            val shuffles = collectShuffles(plan)
            val groupPartitions = collectGroupPartitions(plan)
            if (pushPartValues) {
              assert(shuffles.isEmpty, "no shuffle: superset of keys pushed to both legs")
              assert(
                groupPartitions.nonEmpty &&
                  groupPartitions.forall(_.outputPartitioning.numPartitions === 5),
                "both legs aligned to the 5-key superset")
            } else {
              assert(shuffles.length == 2, "both legs shuffled when the keys mismatch")
              assert(groupPartitions.isEmpty)
            }
            checkAnswer(
              df,
              Seq(
                Row(1, "a1", "c1"),
                Row(2, "a2", "c2"),
                Row(2, "b2", "c2"),
                Row(3, "b3", "c3")))
          }
      }
    }
  }

  testGluten("SPARK-57881: storage-partitioned join over union: bucket transform partitioning") {
    withTable("t1", "t2", "t3") {
      createUnionJoinTables(Array(bucket(4, "id")), Seq(1, 2), Seq(2, 3), Seq(1, 2, 3))
      withSQLConf(SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true") {
        val df = sql(unionJoinSql)
        val plan = df.queryExecution.executedPlan
        val kp = keyedPartitioning(columnarUnion(plan))
        assert(
          kp.expressions.length == 1 && kp.expressions.head.isInstanceOf[TransformExpression],
          "merged KeyedPartitioning carries the bucket transform expression")
        assert(collectShuffles(plan).isEmpty, "no shuffle: SPJ over the bucket transform")
        checkAnswer(
          df,
          Seq(
            Row(1, "a1", "c1"),
            Row(2, "a2", "c2"),
            Row(2, "b2", "c2"),
            Row(3, "b3", "c3")))
      }
    }
  }

  testGluten(
    "SPARK-57881: storage-partitioned join over union: a union leg is entirely " +
      "runtime-pruned") {
    withSQLConf(
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.UNION_OUTPUT_PARTITIONING.key -> "true",
      SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
      SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "false",
      SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10"
    ) {
      withTable("t1", "t2", "t3") {
        createUnionJoinTables(Array(identity("id")), Seq(1, 2), Seq(3, 4), Seq(1, 2, 3, 4))
        val df = sql(unionJoinSql + "WHERE t3.data IN ('c3', 'c4')")
        val plan = df.queryExecution.executedPlan
        val union = columnarUnion(plan)
        // The merged keys come from both legs' unfiltered partitions, whatever is pruned later.
        assert(keyedPartitioning(union).numPartitions == 4)
        assert(collectShuffles(plan).isEmpty, "no shuffle: merged grouped keys match t3")
        checkAnswer(df, Seq(Row(3, "b3", "c3"), Row(4, "b4", "c4")))
        val unionScans = collect(union) { case s: BatchScanExec => s }
        assert(
          unionScans.exists(_.filteredPartitions.forall(_.isEmpty)),
          "one union leg must be entirely pruned to None while its keys remain in the union")
      }
    }
  }

  // Each key is a function of `b` other than `b` itself. A check on the leaves of the key would
  // reject `b + 1` for its literal, but not `-b`, so both are tested.
  Seq("p.b + 1" -> ((b: Long) => b + 1), "-p.b" -> ((b: Long) => -b)).foreach {
    case (key, keyOf) =>
      testGluten(
        "SPARK-59887: a broadcast join's layout over a join key is not paired as it is " +
          s"($key)") {
        createTable("plain", Array(Column.create("b", LongType)), Array.empty)
        sql("INSERT INTO testcat.ns.plain VALUES " + (0 until 8).map(b => s"($b)").mkString(", "))
        createTable("keys", Array(Column.create("id", LongType)), Array(bucket(4, "id")))
        sql(
          "INSERT INTO testcat.ns.keys VALUES " +
            (0 until 8).map(b => s"(${keyOf(b)})").mkString(", "))
        createTable(
          "bucket4",
          Array(Column.create("id", LongType), Column.create("data", StringType)),
          Array(bucket(4, "id")))
        sql(
          "INSERT INTO testcat.ns.bucket4 VALUES " +
            (0 until 8).map(i => s"($i, 'v$i')").mkString(", "))

        // The native broadcast join reports the streamed side's layout over the build side's join
        // key too. The second join clusters `plain` on `b`, so pairing that layout with
        // `bucket(4, id)` as it stands puts a row with `b = id` on a different partition on each
        // side.
        val df = sql(s"""SELECT /*+ BROADCAST(p) */ k.id, p.b, t.id FROM testcat.ns.keys k
                        |JOIN testcat.ns.plain p ON k.id = $key
                        |JOIN testcat.ns.bucket4 t ON p.b = t.id""".stripMargin)
        checkAnswer(df, (0 until 8).map(b => Row(keyOf(b), b.toLong, b.toLong)))
        assert(
          collect(df.queryExecution.executedPlan) {
            case j: BroadcastHashJoinExecTransformerBase => j
          }.nonEmpty,
          "the first join is a native broadcast join")
      }
  }

  testGluten(
    "SPARK-59187: a shuffled side keeps its own struct field names over shared empty keys") {
    withTable("a1", "b1", "c1") {
      createTable("a1", Array(Column.create("id", structA)), Array(identity("id")))
      sql("INSERT INTO testcat.ns.a1 VALUES (named_struct('a', 1))")
      createTable("b1", Array(Column.create("id", structA)), Array(identity("id")))
      sql("INSERT INTO testcat.ns.b1 VALUES (named_struct('a', 2))")
      createTable("c1", Array(Column.create("k", structB)), Array.empty)
      sql("INSERT INTO testcat.ns.c1 VALUES (named_struct('b', 1))")

      withSQLConf(
        SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_FILTER_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_SHUFFLE_ENABLED.key -> "true"
      ) {
        // The GROUP BY is what asks the join for its `outputPartitioning`.
        val joined = "SELECT a1.id AS id FROM testcat.ns.a1 JOIN testcat.ns.b1 ON a1.id = b1.id"
        val df = sql(s"""SELECT id, count(*) FROM (
                        |  SELECT j.id, c1.k FROM ($joined) j JOIN testcat.ns.c1 ON j.id = c1.k
                        |) GROUP BY id
                        |""".stripMargin)
        val plan = df.queryExecution.executedPlan
        val members =
          keyedPartitioningsOf(collect(plan) { case j: SortMergeJoinExecTransformer => j })
        assert(
          members.map(_.expressions).distinct.size > 1,
          "test setup: a join reports the two sides' expressions over one layout")
        assert(
          members.map(_.keyDataTypes).distinct.size === 1,
          "and they answer for one key space, whatever each side calls its struct field")
        checkAnswer(df, Nil)
      }
    }
  }

  // Gluten variants of the k-way merge tests (SPARK-59279, SPARK-59995, SPARK-60044) and of the
  // partially clustered join tests under an EnsureRequirements re-run (SPARK-58996). The queries
  // and expected answers are the upstream ones. The SPARK-58996 variants turn AQE back on, which
  // the upstream tests rely on. The k-way merge variants run with the GroupPartitionsExec subtree
  // kept vanilla, where the merge runs as in Spark, and offloaded, where Gluten replaces the merge
  // with a local sort.

  private val idDataColumns: Array[Column] =
    Array(Column.create("id", LongType), Column.create("data", StringType))

  private def sortNodes(plan: SparkPlan): Seq[SparkPlan] =
    collect(plan) {
      case s: SortExec => s
      case s: SortExecTransformer => s
    }

  private def sortMergeJoins(plan: SparkPlan): Seq[SparkPlan] =
    collect(plan) {
      case j: SortMergeJoinExec => j
      case j: SortMergeJoinExecTransformerBase => j
    }

  private def isLocalSort(plan: SparkPlan): Boolean = plan match {
    case s: SortExec => !s.global
    case s: SortExecTransformer => !s.global
    case _ => false
  }

  private def orderingConsumers(plan: SparkPlan): Seq[SparkPlan] =
    collect(plan) {
      case j: SortMergeJoinExec => j
      case j: SortMergeJoinExecTransformerBase => j
      case w: WindowExec => w
      case w: WindowExecTransformer => w
    }

  private def coalescingGroupPartitions(plan: SparkPlan): Seq[GroupPartitionsExec] =
    collectAllGroupPartitions(plan).filter(_.groupedPartitions.exists(_._2.size > 1))

  private def scannedTables(plan: SparkPlan): Seq[String] =
    collect(plan) { case s: BatchScanExec => s.table.name() }

  private def readsTable(plan: SparkPlan, table: String): Boolean =
    scannedTables(plan).exists(_.endsWith(s".$table"))

  /**
   * Asserts Gluten's plan without the merge on the join or window input that reads `table`: its
   * coalescing `GroupPartitionsExec` concatenates over an offloaded child, no shuffle replaces the
   * key-grouped layout, and a local sort above the grouping restores the ordering the join or
   * window requires.
   */
  private def assertMergeReplacedBySort(plan: SparkPlan, table: String): Unit = {
    val inputs = orderingConsumers(plan)
      .flatMap(c => c.children.zip(c.requiredChildOrdering))
      .filter { case (input, _) => readsTable(input, table) }
    assert(inputs.size == 1, s"expected one join or window input reading $table:\n$plan")
    val (input, required) = inputs.head
    val coalescing = coalescingGroupPartitions(input)
    assert(coalescing.size == 1, s"expected one coalescing grouping over $table:\n$plan")
    val gp = coalescing.head
    assert(!gp.enableSortedMerge, s"the k-way merge over $table must be dropped:\n$plan")
    assert(
      gp.child.exists(_.isInstanceOf[GlutenPlan]),
      s"test setup: Gluten offloads below the grouping over $table:\n$plan")
    assert(collectAllShuffles(input).isEmpty, s"no shuffle may replace the grouping:\n$plan")
    val sorts = collect(input) { case s if isLocalSort(s) => s }
      .filter(s => collectAllGroupPartitions(s).exists(_ eq gp))
    assert(
      sorts.exists(s => CatalystSortOrder.orderingSatisfies(s.outputOrdering, required)),
      s"a local sort above the grouping over $table must restore $required:\n$plan"
    )
    assert(
      CatalystSortOrder.orderingSatisfies(input.outputOrdering, required),
      s"the input reading $table must deliver $required:\n$plan")
  }

  // The upstream tests run with AQE on (the Spark default), whose re-optimization converts the
  // second branch's join to a shuffled hash join and re-runs EnsureRequirements over the plan. The
  // Gluten suite turns AQE off, which leaves that branch a shuffled sort-merge join whose shuffles
  // `collectShuffles` counts, so the variants turn AQE back on.
  private def partiallyClusteredConfs(extra: (String, String)*): Seq[(String, String)] =
    Seq(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.V2_BUCKETING_PARTIALLY_CLUSTERED_DISTRIBUTION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "100m"
    ) ++ extra

  private def createUnpartitionedBranch(): Unit = {
    createTable("np1", idDataColumns, Array.empty)
    sql("INSERT INTO testcat.ns.np1 VALUES (7, 'x')")
    createTable("np2", idDataColumns, Array.empty)
    sql("INSERT INTO testcat.ns.np2 VALUES (7, 'y')")
  }

  private def unpartitionedJoins(plan: SparkPlan): Seq[SparkPlan] =
    collect(plan) {
      case j: SortMergeJoinExec => j
      case j: SortMergeJoinExecTransformerBase => j
      case j: ShuffledHashJoinExec => j
      case j: ShuffledHashJoinExecTransformerBase => j
    }.filter(readsTable(_, "np1"))

  /** Runs df and checks that AQE re-planned the unpartitioned branch's join. */
  private def checkAnswerWithAdaptiveReplan(df: DataFrame, expected: Seq[Row]): Unit = {
    val initial = unpartitionedJoins(df.queryExecution.executedPlan)
    assert(
      initial.nonEmpty && initial.forall(_.isInstanceOf[SortMergeJoinExec]),
      s"test setup: the unpartitioned branch starts as a sort-merge join:\n" +
        df.queryExecution.executedPlan
    )
    checkAnswer(df, expected)
    val plan = df.queryExecution.executedPlan
    val replanned = unpartitionedJoins(plan)
    assert(
      replanned.nonEmpty && replanned.forall {
        case _: ShuffledHashJoinExec | _: ShuffledHashJoinExecTransformerBase => true
        case _ => false
      },
      s"AQE must re-plan the unpartitioned branch as a shuffled hash join:\n$plan"
    )
  }

  /**
   * Asserts the upstream checks plus the layout the tests exist for: after the AQE re-plan the
   * storage-partitioned join stayed partially clustered, one side distributing its splits and the
   * other replicated. Returns the distributing and replicated groupings.
   */
  private def assertPartiallyClusteredSpj(
      df: DataFrame,
      checkNoStackedGroupings: Boolean): (GroupPartitionsExec, GroupPartitionsExec) = {
    val plan = df.queryExecution.executedPlan
    assert(
      collectShuffles(plan).isEmpty,
      s"the storage-partitioned join must stay shuffle-free:\n$plan")
    val groupPartitions = collectGroupPartitions(plan)
    assert(
      groupPartitions.size == 2,
      s"the storage-partitioned join must keep one grouping per side:\n$plan")
    groupPartitions.foreach {
      g =>
        assert(g.expectedPartitionKeys.isDefined, s"expected an aligned grouping:\n$plan")
        assert(
          g.outputPartitioning.numPartitions > g.expectedPartitionKeys.get.size,
          s"a partially clustered key must span several partitions:\n$plan")
        if (checkNoStackedGroupings) {
          assert(
            collectAllGroupPartitions(g.child).isEmpty,
            s"a GroupPartitionsExec must not be stacked over another:\n${g.treeString}")
        }
    }
    val (distributing, replicated) = groupPartitions.partition(_.distributePartitions)
    assert(
      distributing.size == 1 && replicated.size == 1,
      s"one side must distribute and the other replicate:\n$plan")
    (distributing.head, replicated.head)
  }

  private def scannedTable(g: GroupPartitionsExec): String =
    scannedTables(g).head

  testGluten(
    "SPARK-58996: partially clustered join keeps its row count when EnsureRequirements " +
      "re-runs") {
    createTable("sp1", idDataColumns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.sp1 VALUES (1, 'aa'), (1, 'ab'), (2, 'bb')")
    createTable("sp2", idDataColumns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.sp2 VALUES (1, 'p'), (2, 'q')")
    createUnpartitionedBranch()

    withSQLConf(partiallyClusteredConfs(): _*) {
      val df = sql("""
                     |SELECT /*+ MERGE(a, b) */ a.id AS k
                     |FROM testcat.ns.sp1 a JOIN testcat.ns.sp2 b ON a.id = b.id
                     |UNION ALL
                     |SELECT c.id AS k
                     |FROM testcat.ns.np1 c JOIN testcat.ns.np2 d ON c.id = d.id
                     |""".stripMargin)
      checkAnswerWithAdaptiveReplan(df, Seq(Row(1L), Row(1L), Row(2L), Row(7L)))
      assertPartiallyClusteredSpj(df, checkNoStackedGroupings = true)
    }
  }

  testGluten(
    "SPARK-58996: partially clustered join keeps its replicate-side choice when " +
      "EnsureRequirements re-runs") {
    createTable("sp_small", idDataColumns, Array(identity("id")))
    sql(
      "INSERT INTO testcat.ns.sp_small VALUES " +
        "(1, 'a1'), (1, 'a2'), (1, 'a3'), (1, 'a4'), (1, 'a5'), (2, 'b')")
    createTable("sp_large", idDataColumns, Array(identity("id")))
    sql(
      "INSERT INTO testcat.ns.sp_large VALUES " +
        "(1, 'p'), (2, 'q1'), (2, 'q2'), (2, 'q3'), (2, 'q4'), (2, 'q5'), (3, 'r')")
    createUnpartitionedBranch()

    withSQLConf(partiallyClusteredConfs(): _*) {
      val df = sql("""
                     |SELECT /*+ MERGE(a, b) */ a.id AS k
                     |FROM testcat.ns.sp_small a JOIN testcat.ns.sp_large b ON a.id = b.id
                     |UNION ALL
                     |SELECT c.id AS k
                     |FROM testcat.ns.np1 c JOIN testcat.ns.np2 d ON c.id = d.id
                     |""".stripMargin)
      checkAnswerWithAdaptiveReplan(df, Seq.fill(5)(Row(1L)) ++ Seq.fill(5)(Row(2L)) :+ Row(7L))
      val (distributing, replicated) =
        assertPartiallyClusteredSpj(df, checkNoStackedGroupings = false)
      // The smaller side is replicated, as chosen from plan statistics on the first pass.
      assert(scannedTable(replicated).endsWith("sp_small"), replicated.treeString)
      assert(scannedTable(distributing).endsWith("sp_large"), distributing.treeString)
    }
  }

  testGluten(
    "SPARK-58996: partially clustered subset-key join keeps its join key positions when " +
      "EnsureRequirements re-runs") {
    createTable(
      "multi_part",
      Array(
        Column.create("id", LongType),
        Column.create("extra", LongType),
        Column.create("data", StringType)),
      Array(identity("extra"), identity("id"))
    )
    sql("INSERT INTO testcat.ns.multi_part VALUES (1, 10, 'x'), (1, 11, 'x2'), (2, 20, 'y')")
    createTable("single_part", idDataColumns, Array(identity("id")))
    sql("INSERT INTO testcat.ns.single_part VALUES (1, 'p'), (2, 'q')")
    createUnpartitionedBranch()

    withSQLConf(
      partiallyClusteredConfs(
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false"): _*) {
      val df = sql("""
                     |SELECT /*+ MERGE(a, b) */ a.id AS k, a.extra AS e
                     |FROM testcat.ns.multi_part a JOIN testcat.ns.single_part b ON a.id = b.id
                     |UNION ALL
                     |SELECT c.id AS k, 0L AS e
                     |FROM testcat.ns.np1 c JOIN testcat.ns.np2 d ON c.id = d.id
                     |""".stripMargin)
      checkAnswerWithAdaptiveReplan(
        df,
        Seq(Row(1L, 10L), Row(1L, 11L), Row(2L, 20L), Row(7L, 0L)))
      assertPartiallyClusteredSpj(df, checkNoStackedGroupings = false)
    }
  }

  private def checkKWayMergeBeforeTransform(
      joinCondition: String,
      expectedOrdering: Seq[String],
      confs: Seq[(String, String)]): Unit = {
    sql(
      "INSERT INTO testcat.ns.items VALUES " +
        "(1, 'aa', 10.0, cast('2021-01-01' as timestamp)), " +
        "(1, 'ab', 11.0, cast('2022-01-01' as timestamp)), " +
        "(2, 'bb', 20.0, cast('2021-01-01' as timestamp))")
    Seq(false, true).foreach {
      offload =>
        withSQLConf(groupPartitionsChildConfs(offload) ++ confs: _*) {
          withClue(s"filterProjectOffload=$offload: ") {
            val df = sql(s"""
                            |${selectWithMergeJoinHint("i", "p")}
                            |i.id, i.name, i.arrive_time
                            |FROM testcat.ns.items i JOIN testcat.ns.purchases p ON $joinCondition
                            |""".stripMargin)
            checkAnswer(
              df,
              Seq(
                Row(1, "aa", Timestamp.valueOf("2021-01-01 00:00:00")),
                Row(1, "ab", Timestamp.valueOf("2022-01-01 00:00:00")),
                Row(2, "bb", Timestamp.valueOf("2021-01-01 00:00:00"))
              )
            )
            val plan = df.queryExecution.executedPlan
            if (offload) {
              assertMergeReplacedBySort(plan, "items")
            } else {
              val merging = collectAllGroupPartitions(plan).filter(_.enableSortedMerge)
              assert(merging.length == 1, s"expected one k-way merge:\n$plan")
              assert(
                merging.head.child.output.exists(_.name == "arrive_time"),
                "test setup: arrive_time stays in the scan output")
              assert(merging.head.outputOrdering.map(_.child.sql) == expectedOrdering)
              assert(merging.head.execute().isInstanceOf[SortedMergeCoalescedRDD[_]])
            }
          }
        }
    }
  }

  testGluten("SPARK-59995: k-way merge over a reported ordering with a partition transform") {
    val itemOrdering = Array(
      sort(FieldReference("id"), SortDirection.ASCENDING),
      sort(FieldReference("name"), SortDirection.ASCENDING),
      sort(years("arrive_time"), SortDirection.ASCENDING)
    )
    createTable("items", itemsColumns, Array(identity("id")), itemOrdering)
    createTable(
      "purchases",
      Array(Column.create("item_id", LongType), Column.create("name", StringType)),
      Array(identity("item_id")))
    sql("INSERT INTO testcat.ns.purchases VALUES (1, 'aa'), (1, 'ab'), (2, 'bb')")

    checkKWayMergeBeforeTransform(
      "p.item_id = i.id AND p.name = i.name",
      Seq("id", "name"),
      Seq(
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true")
    )
  }

  testGluten("SPARK-59995: k-way merge over an ordering derived from a partition transform key") {
    createTable("items", itemsColumns, Array(identity("id"), days("arrive_time")))
    createTable("purchases", purchasesColumns, Array(identity("item_id")))
    sql(
      "INSERT INTO testcat.ns.purchases VALUES " +
        "(1, 10.0, cast('2021-01-01' as timestamp)), " +
        "(2, 20.0, cast('2021-01-01' as timestamp))")

    checkKWayMergeBeforeTransform(
      "p.item_id = i.id",
      Seq("id"),
      Seq(
        SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
        SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
        SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true",
        SQLConf.V2_BUCKETING_PRESERVE_KEY_ORDERING_ON_COALESCE_ENABLED.key -> "false"
      )
    )
  }

  private def createOrderedIdTables(): Unit = {
    val itemOrdering = Array(
      sort(FieldReference("id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("arrive_time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    )
    createTable("items", itemsColumns, Array(identity("id")), itemOrdering)
    sql(
      "INSERT INTO testcat.ns.items VALUES " +
        "(2, 'cc', 30.0, cast('2023-06-15' as timestamp)), " +
        "(1, 'bb', 20.0, cast('2022-03-10' as timestamp)), " +
        "(3, 'dd', 40.0, cast('2024-01-01' as timestamp)), " +
        "(1, 'aa', 10.0, cast('2021-05-20' as timestamp)), " +
        "(2, 'ee', 50.0, cast('2025-09-01' as timestamp))")
    val purchaseOrdering = Array(
      sort(FieldReference("item_id"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST),
      sort(FieldReference("time"), SortDirection.ASCENDING, NullOrdering.NULLS_FIRST)
    )
    createTable("purchases", purchasesColumns, Array(identity("item_id")), purchaseOrdering)
    sql(
      "INSERT INTO testcat.ns.purchases VALUES " +
        "(2, 50.0, cast('2025-09-01' as timestamp)), " +
        "(1, 10.0, cast('2021-05-20' as timestamp)), " +
        "(3, 40.0, cast('2024-01-01' as timestamp)), " +
        "(2, 30.0, cast('2023-06-15' as timestamp)), " +
        "(1, 20.0, cast('2022-03-10' as timestamp))")
  }

  private val orderedIdJoinRows =
    Seq(Row(1, "aa"), Row(1, "bb"), Row(2, "cc"), Row(2, "ee"), Row(3, "dd"))

  testGluten("SPARK-59279: a planned k-way merge survives a later config change") {
    createOrderedIdTables()

    for (offload <- Seq(false, true); aqeEnabled <- Seq(true, false)) {
      withSQLConf(
        groupPartitionsChildConfs(offload) ++ Seq(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString,
          SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
          SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true"
        ): _*) {
        withClue(s"filterProjectOffload=$offload aqe=$aqeEnabled: ") {
          val df = sql(s"""
                          |${selectWithMergeJoinHint("i", "p")}
                          |i.id, i.name
                          |FROM testcat.ns.items i
                          |JOIN testcat.ns.purchases p
                          |ON p.item_id = i.id AND p.time = i.arrive_time
                          |""".stripMargin)
          val plan = df.queryExecution.executedPlan
          assert(collectAllShuffles(plan).isEmpty, s"should not shuffle:\n$plan")
          val coalescing = coalescingGroupPartitions(plan)
          assert(coalescing.nonEmpty, s"expected coalescing GroupPartitionsExec:\n$plan")
          assert(sortMergeJoins(plan).nonEmpty, s"expected a sort-merge join:\n$plan")
          // Without AQE the plan is final, and offloading has already dropped the merge. With AQE
          // the plan is the initial vanilla one until the query runs.
          val mergePlanned = !offload || aqeEnabled
          if (mergePlanned) {
            coalescing.foreach(
              gp => assert(gp.enableSortedMerge, s"expected a k-way merge:\n$plan"))
            assert(
              sortMergeJoins(plan).flatMap(_.children).forall(c => sortNodes(c).isEmpty),
              s"the k-way merge satisfies the ordering, so no sort should be added:\n$plan"
            )
          } else {
            Seq("items", "purchases").foreach(assertMergeReplacedBySort(plan, _))
          }

          withSQLConf(SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "false") {
            QueryTest.checkAnswer(df, orderedIdJoinRows, checkToRDD = false)
            val executedPlan = df.queryExecution.executedPlan
            val executed = coalescingGroupPartitions(executedPlan)
            assert(
              executed.size == coalescing.size,
              s"every input keeps its coalescing GroupPartitionsExec:\n$executedPlan")
            assert(collectAllShuffles(executedPlan).isEmpty, s"should not shuffle:\n$executedPlan")
            if (offload) {
              Seq("items", "purchases").foreach(assertMergeReplacedBySort(executedPlan, _))
            } else {
              assert(
                sortMergeJoins(executedPlan).nonEmpty,
                s"expected a sort-merge join:\n$executedPlan")
              assert(
                sortMergeJoins(executedPlan).flatMap(_.children).forall(c => sortNodes(c).isEmpty),
                s"the k-way merge still satisfies the ordering, no sort:\n$executedPlan"
              )
              executed.foreach {
                gp =>
                  assert(
                    gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
                    s"the planned k-way merge must survive the config change:\n$executedPlan")
              }
            }
          }
        }
      }
    }
  }

  private def createKWayMergeWindowQuery(): String = {
    createTable(
      "items",
      itemsColumns,
      Array(identity("id"), days("arrive_time"), identity("name")))
    sql(
      "INSERT INTO testcat.ns.items VALUES " +
        "(1, 'bb', 10.0, cast('2021-01-01' as timestamp)), " +
        "(1, 'aa', 20.0, cast('2022-01-01' as timestamp)), " +
        "(2, 'cc', 30.0, cast('2021-01-01' as timestamp))")
    """SELECT id, name, arrive_time, ROW_NUMBER() OVER (PARTITION BY id ORDER BY name) AS rn
      |FROM testcat.ns.items
      |""".stripMargin
  }

  private val kWayMergeWindowConfs = Seq(
    SQLConf.V2_BUCKETING_ALLOW_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true",
    SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "true",
    SQLConf.V2_BUCKETING_PRESERVE_ORDERING_ON_COALESCE_ENABLED.key -> "true"
  )

  private val kWayMergeWindowRows = Seq(
    Row(1, "aa", Timestamp.valueOf("2022-01-01 00:00:00"), 1),
    Row(1, "bb", Timestamp.valueOf("2021-01-01 00:00:00"), 2),
    Row(2, "cc", Timestamp.valueOf("2021-01-01 00:00:00"), 1)
  )

  private def fullOrdering(gp: GroupPartitionsExec): Seq[(String, String, String)] =
    gp.outputOrdering.map(o => (o.child.sql, o.direction.toString, o.nullOrdering.toString))

  testGluten(
    "SPARK-60044: a planned k-way merge keeps its ordering after a later config change") {
    val query = createKWayMergeWindowQuery()
    for (offload <- Seq(false, true); aqeEnabled <- Seq(true, false)) {
      withSQLConf(
        (groupPartitionsChildConfs(offload) :+
          (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqeEnabled.toString)) ++
          kWayMergeWindowConfs: _*) {
        withClue(s"filterProjectOffload=$offload aqe=$aqeEnabled: ") {
          val df = sql(query)
          val plan = df.queryExecution.executedPlan
          val mergePlanned = !offload || aqeEnabled
          val merging = collectAllGroupPartitions(plan).filter(_.enableSortedMerge)
          if (mergePlanned) {
            assert(merging.length == 1, s"expected one k-way merge:\n$plan")
            assert(merging.head.outputOrdering.map(_.child.sql) == Seq("id", "name"))
            assert(
              sortNodes(plan).isEmpty,
              s"the k-way merge satisfies the window's ordering, so no sort is added:\n$plan")
          } else {
            assertMergeReplacedBySort(plan, "items")
          }
          val plannedOrdering = merging.map(fullOrdering)

          withSQLConf(SQLConf.V2_BUCKETING_PARTITION_KEY_ORDERING_ENABLED.key -> "false") {
            merging.foreach {
              gp =>
                assert(
                  gp.child.outputOrdering.isEmpty,
                  "test setup: the scan no longer derives an ordering from its keys")
            }
            QueryTest.checkAnswer(df, kWayMergeWindowRows, checkToRDD = false)
            val executedPlan = df.queryExecution.executedPlan
            if (offload) {
              assertMergeReplacedBySort(executedPlan, "items")
            } else {
              val executed = collectAllGroupPartitions(executedPlan)
              assert(
                sortNodes(executedPlan).isEmpty,
                s"the k-way merge still satisfies the window's ordering:\n$executedPlan")
              executed.foreach {
                gp =>
                  assert(
                    gp.execute().isInstanceOf[SortedMergeCoalescedRDD[_]],
                    s"the planned k-way merge must run:\n$executedPlan")
              }
              assert(
                executed.forall(_.enableSortedMerge),
                s"the planned k-way merge must stay planned:\n$executedPlan")
              assert(
                executed.map(fullOrdering) == plannedOrdering,
                s"the planned k-way merge must keep the ordering it was planned with:\n" +
                  executedPlan)
            }
          }
        }
      }
    }
  }

  testGluten("SPARK-60044: the debug() helper runs a planned k-way merge") {
    import org.apache.spark.sql.execution.debug._
    val query = createKWayMergeWindowQuery()
    // `debug()` wraps every node in a `DebugExec`, also the children of a `WholeStageTransformer`,
    // which can only compile `TransformSupport` children, so it runs with the window kept vanilla.
    // With the window offloaded, the merge runs under a `DebugExec` child on its own.
    for (offloadWindow <- Seq(false, true)) {
      withSQLConf(
        (groupPartitionsChildConfs(offload = false) ++ Seq(
          GlutenConfig.COLUMNAR_WINDOW_ENABLED.key -> offloadWindow.toString,
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) ++
          kWayMergeWindowConfs: _*) {
        withClue(s"offloadWindow=$offloadWindow: ") {
          val df = sql(query)
          val plan = df.queryExecution.executedPlan
          assert(
            collectAllGroupPartitions(plan).exists(_.enableSortedMerge),
            s"test setup: the plan has a k-way merge:\n$plan")
          assert(
            collect(plan) { case w: WindowExecTransformer => w }.nonEmpty == offloadWindow,
            s"test setup: the window offload:\n$plan")
          if (!offloadWindow) {
            df.debug()
          }

          val planned = collectAllGroupPartitions(plan).filter(_.enableSortedMerge).head
          val wrapped = planned.withNewChildren(Seq(DebugExec(planned.child)))
          assert(wrapped.execute().isInstanceOf[SortedMergeCoalescedRDD[_]])
          val idIndex = wrapped.output.indexWhere(_.name == "id")
          val nameIndex = wrapped.output.indexWhere(_.name == "name")
          val partitions = wrapped
            .execute()
            .map(r => (r.getLong(idIndex), r.getUTF8String(nameIndex).toString))
            .glom()
            .collect()
            .filter(_.nonEmpty)
            .map(_.toSeq)
            .toSeq
            .sortBy(_.head._1)
          assert(
            partitions == Seq(Seq((1L, "aa"), (1L, "bb")), Seq((2L, "cc"))),
            "the merge orders each coalesced partition by name")
          QueryTest.checkAnswer(df, kWayMergeWindowRows, checkToRDD = false)
        }
      }
    }
  }
}
