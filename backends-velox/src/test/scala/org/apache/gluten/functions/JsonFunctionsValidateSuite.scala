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
import org.apache.gluten.execution.ProjectExecTransformer
import org.apache.gluten.expression.VeloxToJsonInputTransformer.{CAST_MATCH_STRUCT_BY_NAME, JSON_IGNORE_NULL_FIELDS}

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.expressions.{Expression, StructsToJson}
import org.apache.spark.sql.catalyst.expressions.objects.StructsToJsonInvoke
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{IntegerType, MetadataBuilder, StructField, StructType}

class JsonFunctionsValidateSuite extends FunctionsValidateSuite {

  disableFallbackCheck
  import testImplicits._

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
        checkToJsonNative
      }

      runQueryAndCompare("select to_json(e) from t") {
        checkToJsonNative
      }

      runQueryAndCompare("select to_json(array(named_struct('aA', a))) from t") {
        checkToJsonNative
      }

      runQueryAndCompare(
        "select to_json(named_struct('outer', named_struct('UserId', a, 'userid', b))) from t") {
        checkToJsonFallback
      }

      runQueryAndCompare(
        "select to_json(named_struct('outer', named_struct('UserId', a, 'userid', a + 1))) from t") {
        checkToJsonNative
      }

      runQueryAndCompare("select to_json(map('key', named_struct('UserId', a))) from t") {
        checkToJsonFallback
      }

      val mixedCaseMap =
        runQueryAndCompare("select to_json(map(1, named_struct('UserId', a))) from t")(
          checkToJsonFallback)
      checkAnswer(mixedCaseMap, (1 to 3).map(i => Row(s"""{"1":{"UserId":$i}}""")))

      runQueryAndCompare("select to_json(e, map('ignoreNullFields', 'false')) from t") {
        checkSparkPlan[ProjectExec]
      }

      Seq("""A"B""", """a"b""").foreach {
        fieldName =>
          runQueryAndCompare(s"select to_json(named_struct('$fieldName', a)) from t") {
            checkSparkPlan[ProjectExec]
          }
      }

      withSQLConf(CAST_MATCH_STRUCT_BY_NAME -> "true") {
        runQueryAndCompare("select to_json(e) from t") {
          checkToJsonFallback
        }
      }
    }
  }

  test("to_json escapes backslash-only struct field names on Spark") {
    val sql = """SELECT to_json(named_struct(r'a\b', id)) FROM range(1)"""
    val result = runQueryAndCompare(sql)(checkToJsonFallback)
    checkAnswer(result, Row("""{"a\\b":0}"""))
  }

  test("to_json restores field names only when native struct casts are positional") {
    val mixedCase = "SELECT to_json(named_struct('X', id)) FROM range(1)"
    val lowerCase = "SELECT to_json(named_struct('x', id)) FROM range(1)"
    withSQLConf("spark.sql.caseSensitive" -> "false") {
      checkAnswer(
        runQueryAndCompare(mixedCase)(checkToJsonNative),
        Row("""{"X":0}"""))
      Seq("false", "FaLsE", "0", " 00 ", "off").foreach {
        value =>
          withClue(s"$CAST_MATCH_STRUCT_BY_NAME=$value: ") {
            withSQLConf(CAST_MATCH_STRUCT_BY_NAME -> value) {
              checkAnswer(
                runQueryAndCompare(mixedCase)(checkToJsonNative),
                Row("""{"X":0}"""))
            }
          }
      }
      Seq("true", "1", "unknown").foreach {
        value =>
          withClue(s"$CAST_MATCH_STRUCT_BY_NAME=$value: ") {
            withSQLConf(CAST_MATCH_STRUCT_BY_NAME -> value) {
              checkAnswer(runQueryAndCompare(mixedCase)(checkToJsonFallback), Row("""{"X":0}"""))
              checkAnswer(
                runQueryAndCompare(lowerCase)(checkToJsonNative),
                Row("""{"x":0}"""))
            }
          }
      }
    }
    withSQLConf("spark.sql.caseSensitive" -> "true", CAST_MATCH_STRUCT_BY_NAME -> "1") {
      checkAnswer(
        runQueryAndCompare(mixedCase)(checkToJsonNative),
        Row("""{"X":0}"""))
    }
  }

  test("to_json keeps Spark decimal formatting when a nested field needs renaming") {
    withTable("json_decimal") {
      withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
        spark.sql("""
                    |CREATE TABLE json_decimal USING parquet AS
                    |SELECT CAST(0.0000001 AS DECIMAL(8, 7)) AS d FROM range(1)
                    |""".stripMargin)
      }
      withSQLConf("spark.sql.caseSensitive" -> "false") {
        val result = runQueryAndCompare(
          "SELECT to_json(array(named_struct('Amount', d))) FROM json_decimal")(checkToJsonFallback)
        checkAnswer(result, Row("""[{"Amount":1E-7}]"""))
      }
    }
  }

  test("to_json keeps Spark replacement of malformed UTF-8 when a field needs renaming") {
    withTable("json_invalid_utf8") {
      withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
        spark.sql("""
                    |CREATE TABLE json_invalid_utf8 USING parquet AS
                    |SELECT CAST(X'FF' AS STRING) AS s FROM range(1)
                    |""".stripMargin)
      }
      withSQLConf("spark.sql.caseSensitive" -> "false") {
        val result = runQueryAndCompare(
          "SELECT hex(to_json(named_struct('S', s))) FROM json_invalid_utf8")(checkToJsonFallback)
        checkAnswer(result, Row("7B2253223A22EFBFBD227D"))
      }
    }
  }

  test("to_json keeps Spark null fields with existence defaults when a field needs renaming") {
    withTempPath {
      path =>
        withTempView("json_defaults") {
          withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
            spark.sql("SELECT named_struct('UserId', CAST(NULL AS INT)) AS s FROM range(1)")
              .write
              .parquet(path.getCanonicalPath)
          }
          val default = new MetadataBuilder().putString("EXISTS_DEFAULT", "1").build()
          val struct = StructType(Seq(StructField("UserId", IntegerType, metadata = default)))
          val schema = new StructType().add("s", struct)
          spark.read.schema(schema).parquet(path.getCanonicalPath).createOrReplaceTempView(
            "json_defaults")
          withSQLConf(
            "spark.sql.caseSensitive" -> "false",
            "spark.sql.jsonGenerator.ignoreNullFields" -> "true",
            "spark.sql.jsonGenerator.writeNullIfWithDefaultValue" -> "true") {
            val result = runQueryAndCompare("SELECT to_json(s) FROM json_defaults")(
              checkToJsonFallback)
            checkAnswer(result, Row("""{"UserId":null}"""))
          }
        }
    }
  }

  test("to_json keeps Spark formatting of struct map keys when a field needs renaming") {
    withTable("json_map_keys") {
      withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
        spark.sql("""
                    |CREATE TABLE json_map_keys USING parquet AS
                    |SELECT map(named_struct('KeyId', id), 1) AS m FROM range(11, 12)
                    |""".stripMargin)
      }
      // Keep Spark's struct-key string deterministic instead of using ColumnarRow's identity.
      withSQLConf(
        "spark.sql.caseSensitive" -> "false",
        "spark.sql.parquet.enableVectorizedReader" -> "false") {
        val result = runQueryAndCompare("SELECT to_json(m) FROM json_map_keys")(checkToJsonFallback)
        checkAnswer(result, Row("""{"[0,b]":1}"""))
      }
    }
  }

  test("to_json keeps Spark null handling when a Velox override disagrees") {
    val query = "SELECT to_json(named_struct('X', IF(id = 0, NULL, id), 'y', id)) FROM range(1)"
    val sparkSetting = SQLConf.JSON_GENERATOR_IGNORE_NULL_FIELDS.key
    withSQLConf("spark.sql.caseSensitive" -> "false") {
      withSQLConf(sparkSetting -> "true", JSON_IGNORE_NULL_FIELDS -> "0") {
        checkAnswer(runQueryAndCompare(query)(checkToJsonFallback), Row("""{"y":0}"""))
      }
      withSQLConf(sparkSetting -> "false", JSON_IGNORE_NULL_FIELDS -> "1") {
        checkAnswer(runQueryAndCompare(query)(checkToJsonFallback), Row("""{"X":null,"y":0}"""))
      }
      withSQLConf(sparkSetting -> "false", JSON_IGNORE_NULL_FIELDS -> "off") {
        checkAnswer(runQueryAndCompare(query)(checkToJsonNative), Row("""{"X":null,"y":0}"""))
      }
    }
  }

  test("to_json keeps Spark key order for map_zip_with under a restored field name") {
    val sql = "SELECT to_json(named_struct('X', " +
      "map_zip_with(map(2, id), map(1, id), (k, l, r) -> k))) FROM range(1)"
    checkToJsonMapFallback(sql, """{"X":{"2":2,"1":1}}""")
  }

  test("to_json keeps Spark output for flat maps with a restored field name") {
    withSQLConf(
      "spark.gluten.sql.columnar.backend.velox.generate_constant_maps_as_flat_maps" -> "true") {
      val sql = "SELECT to_json(map(1, named_struct('UserId', id))) FROM range(1)"
      checkToJsonMapFallback(sql, """{"1":{"UserId":0}}""")
    }
  }

  private def checkToJsonMapFallback(sql: String, expected: String): Unit = {
    withSQLConf(
      SQLConf.CASE_SENSITIVE.key -> "false",
      SQLConf.ANSI_ENABLED.key -> "false",
      GlutenConfig.ENABLE_COLUMNAR_PARTIAL_PROJECT.key -> "false") {
      withSQLConf(GlutenConfig.GLUTEN_ENABLED.key -> "false") {
        checkAnswer(spark.sql(sql), Row(expected))
      }
      val result = spark.sql(sql)
      withClue(s"Gluten plan:\n${result.queryExecution.executedPlan}\n") {
        checkAnswer(result, Row(expected))
        checkToJsonFallback(result)
      }
    }
  }

  private def checkToJsonFallback(df: DataFrame): Unit = checkToJsonPlan(df, native = false)

  private def checkToJsonNative(df: DataFrame): Unit = checkToJsonPlan(df, native = true)

  private def checkToJsonPlan(df: DataFrame, native: Boolean): Unit = {
    val plan = getExecutedPlan(df)
    val inSpark = plan.exists {
      case project: ProjectExec => project.projectList.exists(_.exists(isToJson))
      case _ => false
    }
    val inVelox = plan.exists {
      case project: ProjectExecTransformer => project.projectList.exists(_.exists(isToJson))
      case _ => false
    }
    assert(inSpark == !native && inVelox == native, s"Unexpected to_json projection: $plan")
  }

  private def isToJson(expr: Expression): Boolean = expr match {
    case _: StructsToJson | StructsToJsonInvoke(_, _, _) => true
    case _ => false
  }

  test("to_json falls back when restoring field names requires a timestamp cast") {
    withTable("json_events") {
      spark.sql("""
                  |CREATE TABLE json_events USING parquet AS
                  |SELECT id, timestamp_micros(id) AS event_time FROM range(3)
                  |""".stripMargin)
      withSQLConf("spark.sql.caseSensitive" -> "false") {
        runQueryAndCompare(
          "SELECT to_json(named_struct('eventid', id, 'eventtime', event_time)) FROM json_events") {
          checkGlutenPlan[ProjectExecTransformer]
        }

        // Keep the fallback for timestamp children, which native cast validation also rejects.
        runQueryAndCompare(
          "SELECT to_json(named_struct('eventId', id, 'eventTime', event_time)) FROM json_events") {
          checkToJsonFallback
        }
      }
    }
  }
}
