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

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.expression.{ExpressionNames, ExpressionTransformer}

import org.apache.spark.SparkConf
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Alias, AttributeReference, Expression, If, IsNull, KnownNotNull, LessThanOrEqual, Literal, Substring, UnaryMinus}
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, NullPropagation}
import org.apache.spark.sql.classic.ClassicColumn
import org.apache.spark.sql.execution.GlutenImplicits._
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.functions.{col, typedLit}
import org.apache.spark.sql.types.{IntegerType, StringType}

class VeloxStringFunctionsSuite extends VeloxWholeStageTransformerSuite {

  protected val rootPath: String = getClass.getResource("/").getPath
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  import testImplicits._

  final val NULL_STR_COL: String = "nullStringColumn"
  final val LINEITEM_TABLE: String = "lineitem_nullStringColumn"
  final val LENGTH = 1000

  override def beforeAll(): Unit = {
    super.beforeAll()
    createTPCHNotNullTables()
    spark
      .table("lineitem")
      .select(col("*"), ClassicColumn(Alias(Literal(null, StringType), NULL_STR_COL)()))
      .createOrReplaceTempView(LINEITEM_TABLE)
  }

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

  test("ascii") {
    runQueryAndCompare(
      s"select l_orderkey, ascii(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, ascii($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("concat") {
    runQueryAndCompare(
      s"select l_orderkey, concat(l_comment, 'hello') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, concat(l_comment, 'hello', 'world') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("extract") {
    runQueryAndCompare(
      s"select l_orderkey, l_shipdate, " +
        s"extract(doy FROM DATE'2019-08-12') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("day") {
    runQueryAndCompare(
      s"select l_orderkey, l_shipdate, day(l_shipdate) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, day($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("dayofmonth") {
    runQueryAndCompare(
      s"select l_orderkey, l_shipdate, dayofmonth(l_shipdate) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, dayofmonth($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("day_of_year") {
    runQueryAndCompare(
      s"select l_orderkey, l_shipdate, dayofyear(l_shipdate) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, dayofyear($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("dayofweek") {
    runQueryAndCompare(
      s"select l_orderkey, l_shipdate, dayofweek(l_shipdate) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, dayofweek($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("weekday") {
    runQueryAndCompare(
      s"select l_orderkey, l_shipdate, weekday(l_shipdate) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, weekday($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("month") {
    runQueryAndCompare(
      s"select l_orderkey, l_shipdate, month(l_shipdate) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, month($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("quarter") {
    runQueryAndCompare(
      s"select l_orderkey, l_shipdate, quarter(l_shipdate) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, quarter($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("year") {
    runQueryAndCompare(
      s"select l_orderkey, l_shipdate, year(l_shipdate) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, year($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("instr") {
    runQueryAndCompare(
      s"select l_orderkey, instr(l_comment, 'h') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, instr(l_comment, $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, instr($NULL_STR_COL, 'h') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("length") {
    runQueryAndCompare(
      s"select l_orderkey, length(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, length($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, CHAR_LENGTH(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, CHAR_LENGTH($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, CHARACTER_LENGTH(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, CHARACTER_LENGTH($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("md5") {
    runQueryAndCompare(
      s"select l_orderkey, md5(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, md5($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("sha1") {
    runQueryAndCompare(
      s"select l_orderkey, sha1(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, sha1($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("sha2") {
    Seq(-1, 0, 1, 224, 256, 384, 512).foreach {
      bitLength =>
        runQueryAndCompare(
          s"select l_orderkey, sha2(l_comment, $bitLength) " +
            s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    }
    runQueryAndCompare(
      s"select l_orderkey, sha2($NULL_STR_COL, 256) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, sha2(l_comment, $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("crc32") {
    runQueryAndCompare(
      s"select l_orderkey, crc32(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, crc32($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("lower") {
    runQueryAndCompare(
      s"select l_orderkey, lower(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, lower($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("upper") {
    runQueryAndCompare(
      s"select l_orderkey, upper(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, upper($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("lcase") {
    runQueryAndCompare(
      s"select l_orderkey, lcase(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, lcase($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("ucase") {
    runQueryAndCompare(
      s"select l_orderkey, ucase(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, ucase($NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("locate") {
    runQueryAndCompare(
      s"select l_orderkey, locate(l_comment, 'a', 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, locate($NULL_STR_COL, 'a', 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("trim") {
    runQueryAndCompare(
      s"select l_orderkey, trim(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, trim('. abcdefg', l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, trim($NULL_STR_COL), " +
        s"trim($NULL_STR_COL, l_comment), trim('. abcdefg', $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("ltrim") {
    runQueryAndCompare(
      s"select l_orderkey, ltrim(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, ltrim('. abcdefg', l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, ltrim($NULL_STR_COL), " +
        s"ltrim($NULL_STR_COL, l_comment), ltrim('. abcdefg', $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("rtrim") {
    runQueryAndCompare(
      s"select l_orderkey, rtrim(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, rtrim('. abcdefg', l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, rtrim($NULL_STR_COL), " +
        s"rtrim($NULL_STR_COL, l_comment), rtrim('. abcdefg', $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("btrim") {
    runQueryAndCompare(
      s"select l_orderkey, btrim(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, btrim('. abcdefg', l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, btrim($NULL_STR_COL), " +
        s"btrim($NULL_STR_COL, l_comment), btrim('. abcdefg', $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("lpad") {
    runQueryAndCompare(
      s"select l_orderkey, lpad($NULL_STR_COL, 80) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, lpad(l_comment, 80) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, lpad(l_comment, 80, '??') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, lpad(l_comment, $NULL_STR_COL, '??') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, lpad(l_comment, 80, $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("rpad") {
    runQueryAndCompare(
      s"select l_orderkey, rpad($NULL_STR_COL, 80) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, rpad(l_comment, 80) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, rpad(l_comment, 80, '??') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, rpad(l_comment, $NULL_STR_COL, '??') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, rpad(l_comment, 80, $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("like") {
    runQueryAndCompare(
      """select l_orderkey, like(l_comment, '%\%') """ +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, like(l_comment, 'a_%b') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, like(l_comment, 'a\\__b') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, like(l_comment, 'abc_') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, like(l_comment, ' ') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, like($NULL_STR_COL, '%a%') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, like(l_comment, '%a%') " +
        s"from $LINEITEM_TABLE where l_comment like '%a%' limit $LENGTH") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare(
      s"select l_orderkey, like(l_comment, ' ') " +
        s"from $LINEITEM_TABLE where l_comment like ''  limit $LENGTH") { _ => }
    runQueryAndCompare(
      s"select l_orderkey, like($NULL_STR_COL, '%a%') " +
        s"from $LINEITEM_TABLE where l_comment like '%$$##@@#&&' limit $LENGTH") { _ => }
  }

  test("rlike") {
    runQueryAndCompare(
      s"select l_orderkey, l_comment, rlike(l_comment, 'a*') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, rlike(l_comment, ' ') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, rlike($NULL_STR_COL, '%a%') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, l_comment " +
        s"from $LINEITEM_TABLE where l_comment rlike '%a%' limit $LENGTH") { _ => }
    runQueryAndCompare(
      s"select l_orderkey, like(l_comment, ' ') " +
        s"from $LINEITEM_TABLE where l_comment rlike ''  limit $LENGTH") { _ => }
    runQueryAndCompare(
      s"select l_orderkey, like($NULL_STR_COL, '%a%') " +
        s"from $LINEITEM_TABLE where l_comment rlike '%$$##@@#&&' limit $LENGTH") { _ => }
  }

  test("ilike") {
    runQueryAndCompare(
      s"select l_orderkey, l_comment, ilike(l_comment, 'a*') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, ilike(l_comment, ' ') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, ilike($NULL_STR_COL, '%a%') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("regexp") {
    runQueryAndCompare(
      s"select l_orderkey, l_comment, regexp(l_comment, 'a*') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, regexp(l_comment, ' ') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, regexp($NULL_STR_COL, '%a%') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, l_comment " +
        s"from $LINEITEM_TABLE where l_comment regexp '%a%' limit $LENGTH") { _ => }
    runQueryAndCompare(
      s"select l_orderkey, l_comment " +
        s"from $LINEITEM_TABLE where l_comment regexp ''  limit $LENGTH") { _ => }
    runQueryAndCompare(
      s"select l_orderkey, l_comment " +
        s"from $LINEITEM_TABLE where l_comment regexp '%$$##@@#&&' limit $LENGTH") { _ => }
  }

  test("regexp_like") {
    runQueryAndCompare(
      s"select l_orderkey, l_comment, regexp_like(l_comment, 'a*') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, regexp_like(l_comment, ' ') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, regexp_like($NULL_STR_COL, '%a%') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("regexp_extract") {
    runQueryAndCompare(
      s"select l_orderkey, regexp_extract(l_comment, '([a-z])', 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, regexp_extract($NULL_STR_COL, '([a-z])', 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("regexp_extract_all") {
    runQueryAndCompare(
      s"select l_orderkey, regexp_extract_all(l_comment, '([a-z])', 1) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])
    // fall back because of unsupported cast(array)
    runQueryAndCompare(
      s"select l_orderkey, l_comment, " +
        s"regexp_extract_all(l_comment, '([a-z]+)', 0) " +
        s"from $LINEITEM_TABLE limit 5") { _ => }
  }

  test("regexp_replace") {
    runQueryAndCompare(
      s"select l_orderkey, regexp_replace(l_comment, '([a-z])', '1') " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, regexp_replace(l_comment, '([a-z])', '1', 1) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, regexp_replace(l_comment, '([a-z])', '1', 10) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("regexp_replace at the end does not replace an empty suffix") {
    val input = "concat('a', cast(id AS string))"
    // RE2 reads \123 as an octal escape, Java as a backreference followed by digits.
    for (pattern <- Seq("^", "", "(?m)^", "(?im:^)", """(a?)\\123?""")) {
      runQueryAndCompare(
        s"SELECT regexp_replace($input, '$pattern', '|', 3) FROM range(2)",
        noFallBack = false)(checkSparkPlan[ProjectExec])
    }
    // The native conversion reads a field of a struct literal as a literal pattern.
    compareDfResultsAgainstVanillaSpark(
      () =>
        spark
          .range(2)
          .select(col("id"), typedLit(Tuple1("^")).as("t"))
          .selectExpr(s"regexp_replace($input, t._1, '|', 3)"),
      customCheck = checkSparkPlan[ProjectExec],
      noFallBack = false
    )
    // Java cannot compile this pattern, which must fall back instead of failing the query.
    runQueryAndCompare(
      s"SELECT IF(id < 0, regexp_replace($input, '(?P<x>a?)', '|', 3), 'ok') FROM range(2)",
      noFallBack = false)(checkSparkPlan[ProjectExec])
    // The guard only applies after the first position, which keeps its existing behavior.
    runQueryAndCompare(
      s"SELECT regexp_replace($input, '(?m)^', '|', 1) FROM range(2)")(
      checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"SELECT regexp_replace($input, '[0-9]', '|', 2) FROM range(2)")(
      checkGlutenPlan[ProjectExecTransformer])
  }

  test("regexp_replace validation does not backtrack on the empty string") {
    // In Java, checking the first two on the empty string takes over a minute: it tries every
    // combination of the empty groups, or repeats ^ 10^10 times, before \b fails. The third is
    // longer than the check allows, and the fourth and fifth fall back only for a counted
    // repetition, which the fifth hides behind an empty \Q\E. The strings are too short for
    // Spark to run the regex.
    val start = System.nanoTime()
    val count = "{100000}"
    val patterns = Seq("(|)" * 32, s"(?:(?:^)$count)$count", "()" * 500, "a{2}", """a{\\Q\\E2}""")
    for (pattern <- patterns) {
      runQueryAndCompare(
        s"SELECT regexp_replace(concat('a', cast(id AS string)), '$pattern\\\\b', '|', 3) " +
          "FROM range(2)",
        noFallBack = false)(checkSparkPlan[ProjectExec])
    }
    val seconds = (System.nanoTime() - start) / 1e9
    assert(seconds < 60, s"The queries took $seconds seconds")
  }

  test("regexp_replace with partial projection") {
    withSQLConf(GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "true") {
      withTempPath {
        path =>
          spark
            .sql("SELECT * FROM VALUES (1, array('x'), 0, 'a0', '['), " +
              "(0, array('x'), 1, 'a1', '1') AS t(k, a, i, s, p)")
            .write
            .parquet(path.getCanonicalPath)
          val table = s"parquet.`${path.getCanonicalPath}`"
          // element_at(a, 0) must not run on the row that skips the replacement.
          runQueryAndCompare(
            s"""SELECT named_struct('r', IF(k = 0,
               |  regexp_replace(element_at(a, i), '(?m)^', '|', 2), NULL)), k + 1
               |FROM $table""".stripMargin,
            noFallBack = false
          )(checkSparkPlan[ProjectExec])
          // The pattern '[' must not be compiled for the row that skips the replacement.
          runQueryAndCompare(
            s"""SELECT named_struct('r', IF(k = 0, regexp_replace(s, p, '|', 2), NULL)), k + 1
               |FROM $table""".stripMargin,
            noFallBack = false
          )(checkSparkPlan[ProjectExec])
          // A replacement that can stay native must not make the whole projection fall back.
          runQueryAndCompare(
            s"""SELECT k + 1, concat(regexp_replace(s, 'a', 'b'),
               |  regexp_extract(s, '(?=a)', 0)) FROM $table""".stripMargin,
            noFallBack = false)(checkGlutenPlan[ColumnarPartialProjectExec])
      }
      // Without native validation, nothing rejects a regex column at a position that partial
      // projection computes in Spark.
      withSQLConf(
        GlutenConfig.NATIVE_VALIDATION_ENABLED.key -> "false",
        GlutenConfig.EXPRESSION_BLACK_LIST.key -> "abs") {
        withTempPath {
          path =>
            spark
              .sql("SELECT * FROM VALUES ('a', 'x*', 1L, 0), ('bc', 'q?', 2L, 0) " +
                "AS t(s, p, n, k)")
              .write
              .parquet(path.getCanonicalPath)
            for (pattern <- Seq("p", "'x*'")) {
              runQueryAndCompare(
                s"""SELECT s, n, k FROM parquet.`${path.getCanonicalPath}`
                   |WHERE concat(regexp_replace(s, $pattern, '|', abs(2)), abs(n)) <> concat(s, n)
                   |""".stripMargin,
                noFallBack = false
              )(_ => {})
            }
        }
      }
    }
  }

  test("regex invalid") {
    // Positive lookahead
    runQueryAndCompare(
      s"""select regexp_replace(l_returnflag, "(?=N)", "Y") from $LINEITEM_TABLE limit 5""",
      true,
      false)(_ => {})
    // Negative lookahead
    runQueryAndCompare(
      s"""select regexp_replace(l_returnflag, "(?!N)", "Y") from $LINEITEM_TABLE limit 5""",
      true,
      false)(_ => {})
    // Positive lookbehind
    runQueryAndCompare(
      s"""select rlike(l_returnflag, "(?<=N)") from $LINEITEM_TABLE limit 5""",
      true,
      false)(_ => {})
    // Negative lookbehind
    runQueryAndCompare(
      s"""select rlike(l_returnflag, "(?<!N)") from $LINEITEM_TABLE limit 5""",
      true,
      false)(_ => {})
  }

  test("regex with character class intersection falls back") {
    // Java reads "&&" inside a character class as intersection, RE2 as two literal '&'.
    // The last pattern also covers a ']' right after "[^", which is a class member.
    Seq(
      s"select l_orderkey, rlike(l_comment, '[a&&d]') from $LINEITEM_TABLE limit $LENGTH",
      s"select l_orderkey, regexp_extract(l_comment, '[a-z&&l-p]', 0) " +
        s"from $LINEITEM_TABLE limit $LENGTH",
      s"select l_orderkey, regexp_replace(l_comment, '[^]&&x]', '') " +
        s"from $LINEITEM_TABLE limit $LENGTH"
    ).foreach {
      query =>
        val df = runQueryAndCompare(query, noFallBack = false)(_ => {})
        val reasons = df.fallbackSummary().fallbackNodeToReason.flatMap(_.values)
        assert(reasons.exists(_.contains("Not support character class")), reasons.mkString("\n"))
    }
    // A single '&' is an ordinary class member in both engines, so this stays native.
    runQueryAndCompare(
      s"select l_orderkey, rlike(l_comment, '[a&d]') from $LINEITEM_TABLE limit $LENGTH")(
      checkGlutenPlan[ProjectExecTransformer])
  }

  test("replace") {
    runQueryAndCompare(
      s"select l_orderkey, replace(l_comment, ' ', 'hello') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, replace(l_comment, 'ha') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, replace(l_comment, ' ', $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, replace(l_comment, $NULL_STR_COL, 'hello') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("reverse") {
    runQueryAndCompare(
      s"select l_orderkey, l_comment, reverse(l_comment) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])

    // fall back because of unsupported cast(array)
    runQueryAndCompare(
      s"select l_orderkey, l_comment, reverse(array(l_comment, l_comment)) " +
        s"from $LINEITEM_TABLE limit 5") { _ => }
  }

  // TODO: fix on spark-4.1
  testWithSpecifiedSparkVersion("split", "3.4", "3.5") {
    runQueryAndCompare(
      s"select l_orderkey, l_comment, split(l_comment, '') " +
        s"from $LINEITEM_TABLE limit 5") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare(
      s"select l_orderkey, l_comment, split(l_comment, '', 1) " +
        s"from $LINEITEM_TABLE limit 5") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    runQueryAndCompare(
      s"select l_orderkey, l_comment, split(l_comment, ',') " +
        s"from $LINEITEM_TABLE limit 5") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare(
      s"select l_orderkey, l_comment, split(l_comment, ',', 10) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, split(l_comment, ' ') " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, l_comment, split(l_comment, ' ', 3) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, l_comment, split(l_comment, '[a-z]+') " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, l_comment, split(l_comment, '[a-z]+', 3) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, split(l_comment, '[1-9]+', -2) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, split(l_comment, '[1-9]+', 0) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, l_comment, split(l_comment, 'h') " +
        s"from $LINEITEM_TABLE limit 5") {
      checkGlutenPlan[ProjectExecTransformer]
    }
    runQueryAndCompare(
      s"select l_orderkey, l_comment, split(l_comment, '[a]', 3) " +
        s"from $LINEITEM_TABLE limit 5")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("substr") {
    runQueryAndCompare(
      s"select l_orderkey, substr(l_comment, 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substr(l_comment, 1, 3) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substr($NULL_STR_COL, 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substr($NULL_STR_COL, 1, 3) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substr(l_comment, $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substr(l_comment, $NULL_STR_COL, 3) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("substring") {
    runQueryAndCompare(
      s"select l_orderkey, substring(l_comment, 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substring(l_comment, 1, 3) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substring($NULL_STR_COL, 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substring($NULL_STR_COL, 1, 3) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substring(l_comment, $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
    runQueryAndCompare(
      s"select l_orderkey, substring(l_comment, $NULL_STR_COL, 3) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("left") {
    runQueryAndCompare(
      s"select l_orderkey, left(l_comment, 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, left($NULL_STR_COL, 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, left(l_comment, $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  private def withRightTable(body: => Unit): Unit = {
    withTempPath {
      path =>
        // scalastyle:off nonascii
        spark
          .sql("""
                 |SELECT * FROM VALUES
                 |  (1, 'Spark SQL', 3),
                 |  (2, CAST(NULL AS STRING), 3),
                 |  (3, 'abc', CAST(NULL AS INT)),
                 |  (4, 'abc', -1),
                 |  (5, 'abc', 0),
                 |  (6, 'abc', 2),
                 |  (7, 'abc', 4),
                 |  (8, 'abc', -2147483648),
                 |  (9, 'abc', 2147483647),
                 |  (10, '', 2),
                 |  (11, '\u00e9a\u4e2d', 1),
                 |  (12, 'A\uD83D\uDE42B', 2),
                 |  (13, 'e\u0301x', 2)
                 |AS t(id, s, n)
                 |""".stripMargin)
          // scalastyle:on nonascii
          .write
          .parquet(path.getCanonicalPath)
        withTempView("right_tbl") {
          spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("right_tbl")
          body
        }
    }
  }

  private def checkNativeRight(expected: Boolean)(df: DataFrame): Unit = {
    val plan = collectWithSubqueries(df.queryExecution.executedPlan) {
      case stage: WholeStageTransformer => stage.substraitPlanJson
    }.mkString("\n")
    assert(plan.contains("\"right:") == expected, plan)
  }

  test("right") {
    runQueryAndCompare(
      s"select l_orderkey, right(l_comment, 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, right($NULL_STR_COL, 1) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])

    runQueryAndCompare(
      s"select l_orderkey, right(l_comment, $NULL_STR_COL) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])

    withRightTable {
      // Spark replaces right with if/substring; Gluten converts that back to right.
      Seq("right(s, n)", "right(s, CAST(n AS STRING))").foreach {
        call =>
          runQueryAndCompare(s"SELECT id, $call FROM right_tbl") {
            df =>
              checkGlutenPlan[ProjectExecTransformer](df)
              checkNativeRight(expected = true)(df)
          }
      }
    }
  }

  test("right is not converted when a function it uses is blacklisted") {
    withRightTable {
      Seq("right", "substring", "is_null", "if", "negative", "lte").foreach {
        name =>
          withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> name) {
            runQueryAndCompare("SELECT id, right(s, n) FROM right_tbl", noFallBack = false) {
              checkNativeRight(expected = false)
            }
          }
      }
    }
  }

  test("right respects the literal blacklist for nullable attribute operands") {
    withRightTable {
      val query = "SELECT id, right(s, n) FROM right_tbl"
      withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "") {
        runQueryAndCompare(query) {
          df =>
            checkGlutenPlan[ProjectExecTransformer](df)
            checkNativeRight(expected = true)(df)
        }
      }
      Seq(false, true).foreach {
        partialProject =>
          withSQLConf(
            GlutenConfig.EXPRESSION_BLACK_LIST.key -> ExpressionNames.LITERAL,
            GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> partialProject.toString) {
            runQueryAndCompare(query, noFallBack = false) {
              df =>
                if (partialProject) {
                  checkGlutenPlan[ColumnarPartialProjectExec](df)
                } else {
                  checkSparkPlan[ProjectExec](df)
                }
                checkNativeRight(expected = false)(df)
            }
          }
      }
    }
  }

  test("right respects blacklisting of stripped KnownNotNull wrappers") {
    val str = AttributeReference("s", StringType, nullable = true)()
    val len = AttributeReference("n", IntegerType, nullable = true)()
    val api = BackendsApiManager.getSparkPlanExecApiInstance
    def convert(substringStr: Expression): Option[ExpressionTransformer] = {
      val replacement = If(
        IsNull(str),
        Literal.create(null, StringType),
        If(
          LessThanOrEqual(len, Literal(0)),
          Literal(""),
          Substring(substringStr, UnaryMinus(len, failOnError = false), Literal(Int.MaxValue)))
      )
      api.extraExpressionConverter(ExpressionNames.IF, replacement, Seq(str, len))
    }

    Seq(
      (str, true),
      (KnownNotNull(str), false),
      (KnownNotNull(KnownNotNull(str)), false)
    ).foreach {
      case (substringStr, expectedWhenBlacklisted) =>
        withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "") {
          val converted = convert(substringStr)
          assert(converted.exists(_.children.last.substraitExprName == ExpressionNames.RIGHT))
        }
        withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> ExpressionNames.KNOWN_NOT_NULL) {
          val converted = convert(substringStr)
          if (expectedWhenBlacklisted) {
            assert(converted.exists(_.children.last.substraitExprName == ExpressionNames.RIGHT))
          } else {
            assert(converted.isEmpty)
          }
        }
    }
  }

  test("right is not converted from expressions that differ from Spark's replacement") {
    // Fold the untyped NULL in the handwritten expressions into a string literal, as in Spark's
    // replacement.
    withSQLConf("spark.sql.optimizer.excludedRules" -> "") {
      withRightTable {
        val replacement = "IF(s IS NULL, NULL, IF(n <= 0, '', substring(s, -n, 2147483647)))"
        runQueryAndCompare(s"SELECT id, $replacement FROM right_tbl")(
          checkNativeRight(expected = true))

        Seq(
          "IF(s IS NULL, NULL, IF(n <= 1, '', substring(s, -n, 2147483647)))",
          "IF(s IS NULL, NULL, IF(n <= 0, 'x', substring(s, -n, 2147483647)))",
          "IF(s IS NULL, NULL, IF(n <= 0, '', substring(s, -n, 1)))",
          "IF(s IS NULL, NULL, IF(n <= 0, '', substring(concat(s, 'x'), -n, 2147483647)))",
          "IF(s IS NULL, NULL, IF(n <= 0, '', substring(s, -id, 2147483647)))"
        ).foreach {
          expr =>
            runQueryAndCompare(s"SELECT id, $expr FROM right_tbl")(
              checkNativeRight(expected = false))
        }

        // Nondeterministic expressions are never semantically equal, so they are not converted.
        val df = spark.sql(
          "SELECT right(s, CAST(monotonically_increasing_id() AS INT) + 1) FROM right_tbl")
        df.collect()
        checkNativeRight(expected = false)(df)
      }
    }
  }

  testWithMinSparkVersion("luhn_check", "3.5") {
    runQueryAndCompare(
      s"select l_orderkey, luhn_check(l_comment) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  test("base64 and unbase64") {
    runQueryAndCompare(
      s"select l_orderkey, unbase64(base64(l_comment)) " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  // Regression test: Java \\uXXXX Unicode escapes must be translated to RE2 \\x{XXXX} syntax so
  // that patterns using them run natively on Velox instead of falling back to the JVM.
  test("rlike with Java Unicode escape runs natively") {
    // SQL literal parsing consumes one level of backslashes (spark.sql.parser.escapedStringLiterals
    // is false by default) and would turn a single-backslash escape into the character itself
    // before Gluten sees it, so double them to hand the translator a real escape.
    val pattern = "[\\\\u0041-\\\\u005A]+"
    runQueryAndCompare(
      s"select l_orderkey, rlike(l_comment, '$pattern') " +
        s"from $LINEITEM_TABLE limit $LENGTH")(checkGlutenPlan[ProjectExecTransformer])
  }

  // Java surrogate pair escapes (backslash-u high + low) must be combined into one RE2 code point.
  test("rlike with Java surrogate pair escape runs natively") {
    // Back the input with parquet: a LocalRelation is folded by the optimizer
    // (ConvertToLocalRelation) before the projection ever reaches Gluten.
    withTempPath {
      dir =>
        // scalastyle:off nonascii
        val data = Seq("a\uD83D\uDE00b", "plain", "\uD83D\uDE4F")
        // scalastyle:on nonascii
        data.toDF("s").write.parquet(dir.getCanonicalPath)
        withTempView("emoji_t") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("emoji_t")
          // SQL literal parsing consumes one level of backslashes, so double them.
          val pattern = "[\\\\uD83D\\\\uDE00-\\\\uD83D\\\\uDE4F]"
          runQueryAndCompare(s"select s, rlike(s, '$pattern') from emoji_t")(
            checkGlutenPlan[ProjectExecTransformer])
        }
    }
  }

  // An escaped backslash followed by u0041 is literal text, not a unicode escape.
  test("rlike with escaped backslash before u is not translated") {
    withTempPath {
      dir =>
        Seq("\\u0041", "A").toDF("s").write.parquet(dir.getCanonicalPath)
        withTempView("bs_t") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("bs_t")
          runQueryAndCompare("select s, rlike(s, '\\\\\\\\u0041') from bs_t")(
            checkGlutenPlan[ProjectExecTransformer])
        }
    }
  }

  // Regression test: a quoted section is literal text in Java and RE2, so a Java unicode escape
  // inside it must not be translated: it keeps matching the text backslash-u0041, not "A".
  test("rlike with unicode escape inside a quoted section is not translated") {
    withTempPath {
      dir =>
        Seq("\\u0041", "A", "\\x{0041}").toDF("s").write.parquet(dir.getCanonicalPath)
        withTempView("quoted_t") {
          spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("quoted_t")
          runQueryAndCompare("select s, rlike(s, '\\\\Q\\\\u0041\\\\E') from quoted_t")(
            checkGlutenPlan[ProjectExecTransformer])
        }
    }
  }

  // Regression test: lookbehind patterns have no RE2 equivalent and must still fall back
  // gracefully to the Spark JVM engine rather than crashing or producing wrong results.
  test("rlike with lookbehind falls back to JVM") {
    val df = runQueryAndCompare(
      s"""select rlike(l_comment, "(?<=x)y") from $LINEITEM_TABLE limit 5""",
      compareResult = true,
      noFallBack = false)(_ => {})
    // The fallback must come from rewriteRegexPattern rejecting the pattern; a query that
    // ran natively would emit no such reason. Read it synchronously from the plan rather than
    // from the async fallback event, which can arrive after the assertion runs.
    val reasons = df.fallbackSummary().fallbackNodeToReason.flatMap(_.values)
    assert(
      reasons.exists(_.contains("lookahead/lookbehind")),
      s"Expected a lookahead/lookbehind fallback reason but got: ${reasons.mkString("\n")}")
  }
}
