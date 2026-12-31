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
package org.apache.gluten.functions

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ColumnarPartialProjectExec, FilterExecTransformer, ProjectExecTransformer}
import org.apache.gluten.expression.CollapsedGetJsonObject

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.internal.SQLConf

class JsonFunctionsValidateSuite extends FunctionsValidateSuite {

  disableFallbackCheck
  import testImplicits._

  private def withNestedJsonTable(f: => Unit): Unit = {
    withTempPath {
      path =>
        Seq(
          (1, """{"a":{"c":1},"a":{"b":2}}"""),
          (2, """{"a":[{"b":1},{"b":2}]}"""),
          (3, """{"a":"{\"b\":3}"}"""),
          (4, """{"a":{"b":4}}"""))
          .toDF("id", "txt")
          .write
          .parquet(path.getCanonicalPath)
        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")
        withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true")(f)
    }
  }

  private def nestedJsonQuery(input: String = "txt"): String =
    s"select id, get_json_object(get_json_object($input, '$$.a'), '$$.b'), " +
      s"get_json_object(get_json_object($input, '$$.a[*]'), '$$.b') from tbl"

  private def hasCollapsedLookup(df: DataFrame): Boolean =
    df.queryExecution.optimizedPlan.find {
      _.expressions.exists(_.find(_.isInstanceOf[CollapsedGetJsonObject]).isDefined)
    }.isDefined

  private def checkCollapsedProject(partial: Boolean = false)(df: DataFrame): Unit = {
    checkGlutenPlan[ProjectExecTransformer](df)
    checkGlutenPlanCount[ColumnarPartialProjectExec](df, if (partial) 1 else 0)
    assert(hasCollapsedLookup(df))
    assert(df.queryExecution.executedPlan.collect {
      case p: ProjectExecTransformer => p.projectList
    }.flatten.exists(_.find(_.isInstanceOf[CollapsedGetJsonObject]).isDefined))
  }

  test("get_json_object") {
    runQueryAndCompare(
      "SELECT get_json_object(string_field1, '$.a') " +
        "from datatab limit 1;") {
      checkGlutenPlan[ProjectExecTransformer]
    }

    withTempPath {
      path =>
        Seq[String](
          """{"a":"b"}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select get_json_object(txt, '$.a') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }

    // Invalid UTF-8 encoding.
    spark.sql(
      "CREATE TABLE t USING parquet SELECT concat('{\"a\": 2, \"'," +
        " string(X'80'), '\": 3, \"c\": 100}') AS c1")
    withTable("t") {
      runQueryAndCompare("SELECT get_json_object(c1, '$.c') FROM t;") {
        checkGlutenPlan[ProjectExecTransformer]
      }
    }
  }

  test("nested get_json_object reads a JSON string value") {
    withTempPath {
      path =>
        Seq("""{"a":{"v":1}}""", """{"a":"{\"v\":2}"}""", """{"a":{}}""")
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
          runQueryAndCompare(
            "select get_json_object(get_json_object(txt, '$.a'), '$.v') from tbl")(
            checkCollapsedProject())
        }
    }
  }

  test("nested get_json_object with native and Spark-evaluated inputs") {
    withNestedJsonTable {
      spark.udf.register("id_udf", (s: String) => s)
      // Spark's combined path would match the second key "a" or expand the wildcard.
      runQueryAndCompare(nestedJsonQuery())(checkCollapsedProject())
      runQueryAndCompare(nestedJsonQuery("id_udf(txt)"))(checkCollapsedProject(partial = true))
      withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "regexp_replace") {
        runQueryAndCompare(nestedJsonQuery("regexp_replace(txt, ' ', '')"))(
          checkCollapsedProject(partial = true))
      }
      withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "coalesce") {
        runQueryAndCompare(nestedJsonQuery()) {
          df =>
            checkGlutenPlan[ProjectExecTransformer](df)
            checkGlutenPlanCount[ColumnarPartialProjectExec](df, 0)
            assert(!hasCollapsedLookup(df))
        }
      }
    }
  }

  test("nested get_json_object respects the JSON expression blacklist") {
    withNestedJsonTable {
      withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "get_json_object") {
        runQueryAndCompare(
          "select id, id as copy1, id as copy2, " +
            "get_json_object(get_json_object(txt, '$.a'), '$.b'), " +
            "get_json_object(get_json_object(txt, '$.a[*]'), '$.b') from tbl") {
          df =>
            checkGlutenPlan[ColumnarPartialProjectExec](df)
            assert(!hasCollapsedLookup(df))
        }
      }
    }
  }

  test("nested get_json_object over a natively rejected input") {
    withNestedJsonTable {
      // Java accepts lookahead, but RE2 rejects it during native validation.
      runQueryAndCompare(nestedJsonQuery("regexp_replace(txt, '(?=z)z', 'z')"))(
        checkCollapsedProject(partial = true))
    }
  }

  test("nested get_json_object respects blacklist changes after optimization") {
    withNestedJsonTable {
      val df = spark.sql(
        "select id, id as copy1, id as copy2, " +
          "get_json_object(get_json_object(txt, '$.a'), '$.b'), " +
          "get_json_object(get_json_object(txt, '$.a[*]'), '$.b') from tbl")
      assert(hasCollapsedLookup(df))
      withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> "get_json_object") {
        checkAnswer(
          df,
          Seq(
            Row(1, 1, 1, null, null),
            Row(2, 2, 2, null, null),
            Row(3, 3, 3, "3", null),
            Row(4, 4, 4, "4", null)))
      }
    }
  }

  Seq(
    ("project disabled", GlutenConfig.COLUMNAR_PROJECT_ENABLED.key, "false"),
    ("expression depth", GlutenConfig.COLUMNAR_FALLBACK_EXPRESSIONS_THRESHOLD.key, "3")
  )
    .foreach {
      case (reason, key, value) =>
        test(s"nested get_json_object keeps Spark semantics on fallback: $reason") {
          withNestedJsonTable {
            withSQLConf(key -> value) {
              runQueryAndCompare(nestedJsonQuery()) {
                df =>
                  checkSparkPlan[ProjectExec](df)
                  assert(hasCollapsedLookup(df))
              }
            }
          }
        }
    }

  Seq("parent", "sibling").foreach {
    location =>
      test(s"nested get_json_object under a Spark-evaluated filter with a UDF $location") {
        withNestedJsonTable {
          spark.udf.register("id_udf", (s: String) => s)
          val value = "get_json_object(get_json_object(txt, '$.a'), '$.b')"
          val wildcard = "get_json_object(get_json_object(txt, '$.a[*]'), '$.b')"
          val condition = if (location == "parent") {
            s"id_udf($value) = '2' OR id_udf($wildcard) = '[1,2]' OR id_udf($value) = '3'"
          } else {
            s"$value = '2' OR $wildcard = '[1,2]' OR id_udf(txt) = 'never' OR $value = '4'"
          }
          runQueryAndCompare(s"select id from tbl where $condition") {
            df =>
              checkGlutenPlan[ColumnarPartialProjectExec](df)
              assert(hasCollapsedLookup(df))
          }
        }
      }
  }

  test("nested get_json_object retries in a native filter") {
    withNestedJsonTable {
      runQueryAndCompare(
        "select id from tbl where get_json_object(get_json_object(txt, '$.a'), '$.b') = '3'") {
        df =>
          checkGlutenPlan[FilterExecTransformer](df)
          checkGlutenPlanCount[ColumnarPartialProjectExec](df, 0)
          assert(hasCollapsedLookup(df))
      }
    }
  }

  test("nested get_json_object retries inlined JSON chains under other functions") {
    withNestedJsonTable {
      withTempPath {
        path =>
          Seq("""{"x":"{\"y\":{\"a\":{\"b\":4}}}"}""")
            .toDF("doc")
            .write
            .parquet(path.getCanonicalPath)
          withTempView("inlined_json") {
            spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("inlined_json")
            withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
              runQueryAndCompare(
                """select a.txt from tbl a join (
                  |  select coalesce(get_json_object(get_json_object(doc, '$.x'), '$.y'),
                  |    '{"a":{"b":0}}') as k from inlined_json
                  |) b on a.txt = b.k
                  |where get_json_object(get_json_object(a.txt, '$.a'), '$.b') = '4'
                  |""".stripMargin) {
                df =>
                  checkGlutenPlan[FilterExecTransformer](df)
                  checkGlutenPlanCount[ColumnarPartialProjectExec](df, 0)
                  assert(hasCollapsedLookup(df))
              }
            }
          }
      }
    }
  }

  test("json_array_length") {
    runQueryAndCompare(
      s"select *, json_array_length(string_field1) " +
        s"from datatab limit 5")(checkGlutenPlan[ProjectExecTransformer])
    withTempPath {
      path =>
        Seq[String](
          "[1,2,3,4]",
          null.asInstanceOf[String]
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select json_array_length(txt) from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function bool") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":0}""",
          """{"id":0.0}""",
          """{"id":true}""",
          """{"id":false}""",
          """{"id":"true"}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select txt, from_json(txt, 'id BOOLEAN') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function small int") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":100000000}""",
          """{"id":11.0}""",
          """{"id":'true'}""",
          """{"id":true}""",
          """{"id":'12'}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select txt, from_json(txt, 'id SHORT') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function int") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":10}""",
          """{"id":11.0}""",
          """{"id":"true"}""",
          """{"id":true}""",
          """{"id":"12"}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select txt, from_json(txt, 'id INT') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function big int") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":100000000}""",
          """{"id":11.0}""",
          """{"id":'true'}""",
          """{"id":true}""",
          """{"id":'12'}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select txt, from_json(txt, 'id LONG') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function float") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":10}""",
          """{"id":11.0}""",
          """{"id":"12.0"}""",
          """{"id":"test"}""",
          """{"id":"12"}""",
          """{"id":"-INF"}""",
          """{"id":"NaN"}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select txt, from_json(txt, 'id FLOAT') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function double") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":10}""",
          """{"id":11.0}""",
          """{"id":"12.0"}""",
          """{"id":"test"}""",
          """{"id":"12"}""",
          """{"id":"+INF"}""",
          """{"id":"NaN"}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select txt, from_json(txt, 'id DOUBLE') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function string") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":10}""",
          """{"id":false}""",
          """{"id":"00010"}""",
          """{"id":[1,2]}""",
          """{"id":{"a":1}}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select txt, from_json(txt, 'id STRING') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function array") {
    withTempPath {
      path =>
        Seq[String](
          """[]""",
          """[1, 3]""",
          """[1, 2, 3.0]"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select from_json(txt, 'array<int>') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function map") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":10, "value":11}""",
          """{"id":11, "value":11.0}""",
          """{"id":10, "Id":11}""",
          """{4:10, "Id":11}""",
          """{}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select from_json(txt, 'map<string,int>') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function row") {
    withTempPath {
      path =>
        Seq[String](
          """{"Id":"10", "Value":"11"}""",
          """{"Id":"11", "Value":"11.0"}""",
          """{"Id":"10", "Value":"11"}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select from_json(txt, 'Id STRING, Value STRING') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function with mixed-case field names") {
    withTempPath {
      path =>
        Seq[String](
          """{"Id":"10", "Nested":{"InnerA":1, "innerB":[{"DeepX":2}]}}""",
          """{"id":"11", "Nested":{"innera":3, "innerB":[{"deepx":4}]}}""",
          """{"Id":"12", "nested":{"InnerA":5}}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare(
          "select from_json(txt, 'Id STRING, " +
            "Nested STRUCT<InnerA: INT, innerB: ARRAY<STRUCT<DeepX: INT>>>') from tbl") {
          checkGlutenPlan[ProjectExecTransformer]
        }
    }
  }

  test("from_json function CORRUPT_RECORD") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":00010}""",
          """{"id":1.0}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare(
          "select txt, from_json(txt, 'id INT, _corrupt_record STRING') from tbl") {
          checkSparkPlan[ProjectExec]
        }
    }
  }

  test("from_json function duplicate key") {
    withTempPath {
      path =>
        Seq[String](
          """{"id":1,"Id":2}""",
          """{"id":3,"Id":4}"""
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select txt, from_json(txt, 'id INT, Id INT') from tbl") {
          checkSparkPlan[ProjectExec]
        }

        runQueryAndCompare("select txt, from_json(txt, 'id INT, id INT') from tbl") {
          checkSparkPlan[ProjectExec]
        }

        runQueryAndCompare("select txt, from_json(txt, 'id INT') from tbl") {
          checkSparkPlan[ProjectExecTransformer]
        }
    }
  }

  test("json_object_keys") {
    withTempPath {
      path =>
        Seq[String](
          """""",
          """200""",
          """{}""",
          """{"key": 1}""",
          """{"key": "value", "key2": 2}""",
          """{"arrayKey": [1, 2, 3]}""",
          """{"key":[1,2,3,{"key":"value"},[1,2,3]]}""",
          """{"f1":"abc","f2":{"f3":"a", "f4":"b"}}""",
          """{"k1": [1, 2, {"key": 5}], "k2": {"key2": [1, 2]}}""",
          """[1, 2, 3]""",
          """{[1,2]}""",
          """{"key": 45, "random_string"}""",
          null.asInstanceOf[String]
        )
          .toDF("txt")
          .write
          .parquet(path.getCanonicalPath)

        spark.read.parquet(path.getCanonicalPath).createOrReplaceTempView("tbl")

        runQueryAndCompare("select txt, json_object_keys(txt) from tbl") {
          checkSparkPlan[ProjectExecTransformer]
        }
    }
  }

  test("to_json function") {
    withTable("t") {
      spark.sql(
        """
          |create table t (a int, b string, c array<int>, d map<int, string>, e struct<aA: int>)
          |using parquet
          |""".stripMargin)
      spark.sql("""insert into t values (1, 'str', array(1,2,3), map(1, 'v'), struct(1)),
                  |(2, 'str2', array(), map(1, 'v1', 2, 'v2'), struct(2)),
                  |(3, '', array(1), map(), struct(null))
                  |""".stripMargin)

      runQueryAndCompare("select to_json(named_struct('a', a, 'b', b, 'c', c, 'd', d)) from t") {
        checkGlutenPlan[ProjectExecTransformer]
      }

      runQueryAndCompare("select to_json(c) from t") {
        checkGlutenPlan[ProjectExecTransformer]
      }

      runQueryAndCompare("select to_json(d) from t") {
        checkGlutenPlan[ProjectExecTransformer]
      }

      runQueryAndCompare("select to_json(e) from t") {
        checkSparkPlan[ProjectExec]
      }

      runQueryAndCompare("select to_json(Array(named_struct('aA', a))) from t") {
        checkSparkPlan[ProjectExec]
      }
    }
  }
}
