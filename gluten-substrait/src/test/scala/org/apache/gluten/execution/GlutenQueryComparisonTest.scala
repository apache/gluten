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

/**
 * This test utility allows developer compares the test result with vanilla Spark easily, and can
 * check the fallback status.
 */
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.sql.shims.{SparkShimDescriptor, SparkShimLoader}
import org.apache.gluten.test.FallbackUtil

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, GlutenQueryTest, Row}
import org.apache.spark.sql.internal.SQLConf

import java.util.concurrent.atomic.AtomicBoolean

import scala.util.Try

abstract class GlutenQueryComparisonTest extends GlutenQueryTest {

  private val isFallbackCheckDisabled0 = new AtomicBoolean(false)

  final protected def disableFallbackCheck: Boolean =
    isFallbackCheckDisabled0.compareAndSet(false, true)

  protected def needCheckFallback: Boolean = !isFallbackCheckDisabled0.get()

  protected def vanillaSparkConfs(): Seq[(String, String)] = {
    val confs = List((GlutenConfig.GLUTEN_ENABLED.key, "false"))
    if (SparkShimDescriptor(SparkShimLoader.getSparkVersion) == SparkShimDescriptor(4, 3, 0)) {
      // Spark 4.3.0's generated code of higher-order functions such as `transform`, `filter`,
      // `exists` and `aggregate` reads each array element before checking whether it is null
      // (SPARK-63234, fixed in 4.3.1). For a null element of a dictionary-encoded Parquet array
      // read into an `OffHeapColumnVector`, the dictionary id is uninitialized memory, so vanilla
      // Spark can fail with an `ArrayIndexOutOfBoundsException` while computing the expected
      // answer. A new on-heap column vector zero-initializes it.
      // TODO: Remove once the Spark 4.3 profile moves to 4.3.1.
      confs :+ (SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> "false")
    } else {
      confs
    }
  }

  /**
   * Some rule on LogicalPlan will not only apply in select query, the total df.load() should in
   * spark environment with gluten disabled config.
   *
   * @param sql
   * @return
   */
  protected def runAndCompare(sql: String): DataFrame = {
    var expected: Seq[Row] = null
    withSQLConf(vanillaSparkConfs(): _*) {
      expected = spark.sql(sql).collect()
    }
    val df = spark.sql(sql)
    checkAnswer(df, expected)
    df
  }

  protected def runQueryAndCompare(
      sqlStr: String,
      compareResult: Boolean = true,
      noFallBack: Boolean = true,
      cache: Boolean = false)(customCheck: DataFrame => Unit): DataFrame = {

    compareDfResultsAgainstVanillaSpark(
      () => spark.sql(sqlStr),
      compareResult,
      customCheck,
      noFallBack,
      cache)
  }

  /**
   * Like `runQueryAndCompare`, but in ANSI mode also accepts a query that fails on vanilla Spark,
   * which happens when ANSI mode rejects its input (for example, a malformed string cast to a
   * number). In that case, checks that Gluten fails too.
   */
  protected def runQueryAndCheck(
      sqlStr: String,
      compareResult: Boolean = true,
      noFallBack: Boolean = true,
      cache: Boolean = false)(customCheck: DataFrame => Unit): Unit = {
    if (spark.sessionState.conf.ansiEnabled) {
      // withSQLConf returns Unit before Spark 4.0, so the result is captured in a var.
      var vanillaFailed = false
      withSQLConf(vanillaSparkConfs(): _*) {
        vanillaFailed = Try(spark.sql(sqlStr).collect()).isFailure
      }
      if (vanillaFailed) {
        // TODO: Also compare the error class once native errors are translated into Spark
        // exceptions.
        withClue(s"Vanilla Spark failed but Gluten did not for query: $sqlStr\n") {
          intercept[Exception](spark.sql(sqlStr).collect())
        }
        return
      }
    }
    runQueryAndCompare(sqlStr, compareResult, noFallBack, cache)(customCheck)
  }

  protected def compareResultsAgainstVanillaSpark(
      sql: String,
      compareResult: Boolean = true,
      customCheck: DataFrame => Unit,
      noFallBack: Boolean = true,
      cache: Boolean = false): DataFrame = {
    compareDfResultsAgainstVanillaSpark(
      () => spark.sql(sql),
      compareResult,
      customCheck,
      noFallBack,
      cache)
  }

  /**
   * run a query with native engine as well as vanilla spark then compare the result set for
   * correctness check
   */
  protected def compareDfResultsAgainstVanillaSpark(
      dataframe: () => DataFrame,
      compareResult: Boolean = true,
      customCheck: DataFrame => Unit,
      noFallBack: Boolean = true,
      cache: Boolean = false): DataFrame = {
    var expected: Seq[Row] = null
    withSQLConf(vanillaSparkConfs(): _*) {
      val df = dataframe()
      expected = df.collect()
    }
    val df = dataframe()
    if (cache) {
      df.cache()
    }
    try {
      if (compareResult) {
        checkAnswer(df, expected)
      } else {
        df.collect()
      }
    } finally {
      if (cache) {
        df.unpersist()
      }
    }
    checkDataFrame(noFallBack, customCheck, df)
    df
  }

  protected def checkDataFrame(
      noFallBack: Boolean,
      customCheck: DataFrame => Unit,
      df: DataFrame): Unit = {
    if (needCheckFallback) {
      GlutenQueryComparisonTest.checkFallBack(df, noFallBack)
    }
    customCheck(df)
  }

}

object GlutenQueryComparisonTest extends Logging {

  def checkFallBack(
      df: DataFrame,
      noFallback: Boolean = true,
      skipAssert: Boolean = false): Unit = {
    // When noFallBack is true, it means there is no fallback plan,
    // otherwise there must be some fallback plans.
    val hasFallbacks = FallbackUtil.hasFallback(df.queryExecution.executedPlan)
    if (!skipAssert) {
      assert(
        !hasFallbacks == noFallback,
        s"FallBack $noFallback check error: ${df.queryExecution.executedPlan}")
    } else {
      logWarning(s"FallBack $noFallback check error: ${df.queryExecution.executedPlan}")
    }
  }
}
