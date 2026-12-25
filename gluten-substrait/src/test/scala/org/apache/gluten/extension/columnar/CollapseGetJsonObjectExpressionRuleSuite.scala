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
package org.apache.gluten.extension.columnar

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.expression.CollapsedGetJsonObject

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.optimizer.SimplifyConditionals
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan, OneRowRelation, Project}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

class CollapseGetJsonObjectExpressionRuleSuite extends SharedSparkSession {

  private def lookup(json: Expression, paths: String*): Expression =
    paths.foldLeft(json)((input, path) => GetJsonObject(input, Literal(path)))

  private def evalNativeRetry(expr: Expression): Any =
    expr.transformUp {
      case c: CollapsedGetJsonObject => Coalesce(Seq(c.collapsed, c.original))
    }.eval()

  private def checkExpression(expr: Expression, path: String): Boolean = {
    expr match {
      case g: GetJsonObject
          if g.path.isInstanceOf[Literal] && g.path.dataType.isInstanceOf[StringType] =>
        g.path.asInstanceOf[Literal].value.toString.equals(path) || g.children.exists(
          c => checkExpression(c, path))
      case _ =>
        if (expr.children.isEmpty) {
          false
        } else {
          expr.children.exists(c => checkExpression(c, path))
        }
    }
  }

  private def checkPlan(plan: LogicalPlan, path: String): Boolean = plan match {
    case p: Project =>
      p.projectList.exists(x => checkExpression(x, path)) || checkPlan(p.child, path)
    case f: Filter =>
      checkExpression(f.condition, path) || checkPlan(f.child, path)
    case _ =>
      if (plan.children.isEmpty) {
        false
      } else {
        plan.children.exists(c => checkPlan(c, path))
      }
  }

  /** Apply the rule and check if the given path exists in the resulting plan. */
  private def checkPathAfterRule(sql: String, path: String): Boolean = {
    val df = spark.sql(sql)
    val rule = CollapseGetJsonObjectExpressionRule(spark)
    val optimized = rule.apply(df.queryExecution.analyzed)
    checkPlan(optimized, path)
  }

  private def withJsonTestTable(f: => Unit): Unit = {
    val schema = StructType(
      Array(
        StructField("double_field1", DoubleType, true),
        StructField("int_field1", IntegerType, true),
        StructField("string_field1", StringType, true)
      ))
    val data = Seq(
      Row(1.025, 1, """{"a":"b"}"""),
      Row(1.035, 2, null),
      Row(1.045, 3, """{"1a":"b"}"""),
      Row(1.011, 4, """{"a 2":"b"}"""),
      Row(1.011, 5, """{"a_2":"b"}"""),
      Row(1.011, 5, """{"a":"b", "x":{"i":1}}"""),
      Row(1.011, 5, """{"a":"b", "x":{"i":2}}"""),
      Row(1.011, 5, """{"a":1, "x":{"i":2}}"""),
      Row(1.0, 5, """{"a":"{\"x\":5}"}"""),
      Row(1.0, 6, """{"a":{"y": 5, "z": {"m":1, "n": {"p": "k"}}}}"""),
      Row(1.0, 7, """{"a":[{"y": 5}, {"z":[{"m":1, "n":{"p":"k"}}]}]}""")
    )
    spark.createDataFrame(sparkContext.parallelize(data), schema)
      .createOrReplaceTempView("json_test")
    try {
      f
    } finally {
      spark.catalog.dropTempView("json_test")
    }
  }

  test("GLUTEN-8304: Optimize nested get_json_object") {
    withJsonTestTable {
      withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
        // Basic two-level nesting: GJO(GJO(col, '$.a'), '$.y') => GJO(col, '$.a.y')
        assert(
          checkPathAfterRule(
            "select get_json_object(get_json_object(string_field1, '$.a'), '$.y') " +
              " from json_test where int_field1 = 6",
            "$.a.y"))

        // Bracket notation with quoted keys: $['a'] and $['y']
        // Both Spark and Velox/CH support quoted bracket notation $['key'].
        assert(
          checkPathAfterRule(
            "select get_json_object(get_json_object(string_field1, " +
              "\"$['a']\"), \"$['y']\") from json_test where int_field1 = 6",
            "$['a']['y']"))

        // Three-level nesting
        assert(
          checkPathAfterRule(
            "select get_json_object(get_json_object(get_json_object(string_field1, " +
              "'$.a'), '$.y'), '$.z') from json_test where int_field1 = 6",
            "$.a.y.z"))

        // Non-literal path in middle GJO: GJO(GJO(GJO(col, '$.a'), col), '$.z')
        // The inner GJO(col, '$.a') can't merge with the non-literal path,
        // so '$.a' and '$.z' should remain separate.
        val sql4 =
          "select get_json_object(get_json_object(get_json_object(string_field1, '$.a')," +
            " string_field1), '$.z') from json_test where int_field1 = 6"
        assert(checkPathAfterRule(sql4, "$.a"))
        assert(checkPathAfterRule(sql4, "$.z"))

        // Non-literal path in innermost GJO
        assert(
          checkPathAfterRule(
            "select get_json_object(get_json_object(get_json_object(string_field1, " +
              " string_field1), '$.a'), '$.z') from json_test where int_field1 = 6",
            "$.a.z"
          ))

        // Non-GJO expression (substring) as input to innermost GJO
        assert(
          checkPathAfterRule(
            "select get_json_object(get_json_object(get_json_object(" +
              " substring(string_field1, 10), '$.a'), '$.z'), string_field1) " +
              " from json_test where int_field1 = 6",
            "$.a.z"
          ))

        // Array index in path
        assert(
          checkPathAfterRule(
            "select get_json_object(get_json_object(string_field1, '$.a[0]'), '$.y') " +
              " from json_test where int_field1 = 7",
            "$.a[0].y"))

        // Multi-level array index
        assert(
          checkPathAfterRule(
            "select get_json_object(get_json_object(get_json_object(string_field1, " +
              " '$.a[1]'), '$.z[1]'), '$.n') from json_test where int_field1 = 7",
            "$.a[1].z[1].n"
          ))

        // GJO in Filter condition
        assert(
          checkPathAfterRule(
            "select * from json_test where " +
              " get_json_object(get_json_object(get_json_object(string_field1, '$.a'), " +
              "'$.y'), '$.z') != null",
            "$.a.y.z"))
      }
    }
  }

  test("CollapseGetJsonObject preserves dollar signs in field names") {
    withJsonTestTable {
      withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
        assert(
          checkPathAfterRule(
            """select get_json_object(get_json_object(string_field1, '$.a$b'), "$['key$']")
              |from json_test""".stripMargin,
            "$.a$b['key$']"))
        assert(
          checkPathAfterRule(
            "select get_json_object(string_field1, '$.a$b') from json_test",
            "$.a$b"))
      }
    }
  }

  test("CollapseGetJsonObject leaves root-only and rootless paths intact") {
    withJsonTestTable {
      withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
        assert(
          checkPathAfterRule("select get_json_object(string_field1, '$') from json_test", "$"))
        val invalid =
          "select get_json_object(get_json_object(string_field1, 'a'), '$.y') from json_test"
        assert(checkPathAfterRule(invalid, "a"))
        assert(!checkPathAfterRule(invalid, "$a.y"))
      }
    }
  }

  test("CollapseGetJsonObject preserves lookups through JSON strings") {
    withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
      val rule = CollapseGetJsonObjectExpressionRule(spark)
      val cases = Seq(
        ("""{"a":"{\"v\":1}"}""", Seq("$.a", "$.v"), "$.a.v"),
        ("""{"a$b":"{\"v\":1}"}""", Seq("$.a$b", "$.v"), "$.a$b.v"),
        ("""{"a":{"b":"{\"v$\":1}"}}""", Seq("$.a", "$.b", "$['v$']"), "$.a.b['v$']"),
        ("""{"a":"[1]"}""", Seq("$.a", "$[0]"), "$.a[0]")
      )
      for ((json, paths, collapsed) <- cases) {
        val value = lookup(Literal(json), paths: _*)
        val plan = Project(Seq(Alias(value, "value")()), OneRowRelation())
        val optimized = rule(plan).asInstanceOf[Project]
        assert(checkPlan(optimized, collapsed))
        assert(optimized.projectList.head.asInstanceOf[Alias].child.eval() == Literal("1").value)
        assert(
          evalNativeRetry(optimized.projectList.head.asInstanceOf[Alias].child) == Literal(
            "1").value)

        val filter = rule(Filter(EqualTo(value, Literal("1")), OneRowRelation()))
        assert(filter.asInstanceOf[Filter].condition.eval() == true)
        assert(checkPlan(filter, collapsed))
        assert(rule(filter) == filter)
      }
    }
  }

  test("CollapseGetJsonObject preserves Spark fallback semantics") {
    withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
      val rule = CollapseGetJsonObjectExpressionRule(spark)
      val cases = Seq(
        ("""{"a":{"c":1},"a":{"b":2}}""", Seq("$.a", "$.b")),
        ("""{"a":[{"b":1},{"b":2}]}""", Seq("$.a[*]", "$.b")),
        ("""{"a":"{\"b\":3}"}""", Seq("$.a", "$.b")))
      cases.foreach {
        case (json, paths) =>
          val original = lookup(Literal(json), paths: _*)
          val plan = Project(Seq(Alias(original, "value")()), OneRowRelation())
          val rewritten = rule(plan).expressions.head.children.head
          val expected = original.eval()
          assert(rewritten.eval() == expected)
          val generated = UnsafeProjection.create(Seq(rewritten))
          assert(generated(InternalRow.empty).getUTF8String(0) == expected)
      }
    }
  }

  test("CollapseGetJsonObject does not rewrite its fallback again") {
    withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
      val rule = CollapseGetJsonObjectExpressionRule(spark)
      val doc = AttributeReference("doc", StringType)()
      val j = AttributeReference("j", StringType)()
      val once = rule(Filter(EqualTo(lookup(j, "$.b", "$.c"), Literal("1")), LocalRelation(doc, j)))
      // As if another optimizer rule inlined j = get_json_object(doc, '$.a').
      val inlined = once.transformExpressions { case `j` => lookup(doc, "$.a") }
      val twice = rule(inlined)
      val paths = twice.expressions.flatMap(_.collect {
        case GetJsonObject(_, Literal(path, _)) => String.valueOf(path)
      })
      assert(paths.count(_ == "$.a.b.c") == 1, paths)
      val json = Literal("""{"a":{"b":"{\"c\":1}"}}""")
      assert(twice.asInstanceOf[Filter].condition.transform { case `doc` => json }.eval() == true)
    }
  }

  test("CollapseGetJsonObject retries inlined JSON chains under other functions") {
    withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
      val rule = CollapseGetJsonObjectExpressionRule(spark)
      val doc = AttributeReference("doc", StringType)()
      val j = AttributeReference("j", StringType)()
      val input = Coalesce(Seq(j, Literal("""{"a":{"b":"0"}}""")))
      val once =
        rule(Filter(EqualTo(lookup(input, "$.a", "$.b"), Literal("1")), LocalRelation(doc, j)))
      val inlined = once.transformExpressions { case `j` => lookup(doc, "$.x", "$.y") }
      val twice = rule(inlined)
      val json = Literal("""{"x":"{\"y\":{\"a\":{\"b\":\"1\"}}}"}""")
      val condition = twice.asInstanceOf[Filter].condition.transform { case `doc` => json }
      assert(condition.eval() == true)
      assert(evalNativeRetry(condition) == true)
      assert(rule(twice) == twice)
    }
  }

  test("CollapseGetJsonObject respects expression blacklists") {
    withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
      val json = AttributeReference("json", StringType)()
      val plan =
        Project(Seq(Alias(lookup(json, "$.a", "$.b"), "value")()), LocalRelation(json))
      Seq("coalesce", "get_json_object", " COALESCE ", "regexp_replace,Get_Json_Object").foreach {
        blacklist =>
          withSQLConf(GlutenConfig.EXPRESSION_BLACK_LIST.key -> blacklist) {
            assert(CollapseGetJsonObjectExpressionRule(spark)(plan) == plan)
          }
      }
    }
  }

  test("CollapseGetJsonObject keeps the path of a lookup on a rewritten chain") {
    withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
      val rule = CollapseGetJsonObjectExpressionRule(spark)
      def optimize(value: Expression): Expression =
        rule(Project(Seq(Alias(value, "value")()), OneRowRelation())).expressions.head.children.head
      val json = Literal("""{"a":{"b":{"c":"1"}}}""")
      val rewritten = optimize(GetJsonObject(optimize(lookup(json, "$.a", "$.b")), Literal("$.c")))
      assert(rewritten.isInstanceOf[GetJsonObject])
      assert(rewritten.children.head.isInstanceOf[CollapsedGetJsonObject])
      assert(rewritten.eval() == Literal("1").value)
      assert(evalNativeRetry(rewritten) == Literal("1").value)
    }
  }

  test("CollapseGetJsonObject reaches a fixed point with other optimizer rules") {
    withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
      val s = AttributeReference("s", StringType)()
      val c = AttributeReference("c", BooleanType)()
      val ab = lookup(s, "$.a", "$.b")
      // SimplifyConditionals rebuilds the fallback of the rule between passes.
      val input = If(c, ab, ab)
      val plan = Filter(EqualTo(lookup(input, "$.c", "$.d"), Literal("1")), LocalRelation(s, c))
      val optimizer = new RuleExecutor[LogicalPlan] {
        override protected def batches: Seq[Batch] = Seq(
          Batch(
            "Collapse",
            FixedPoint(10),
            CollapseGetJsonObjectExpressionRule(spark),
            SimplifyConditionals))
      }
      val optimized = optimizer.execute(plan)
      assert(optimized.expressions.forall(_.find(_.isInstanceOf[If]).isEmpty))
      val json = Literal("""{"a":{"b":{"c":{"d":"1"}}}}""")
      val condition = optimized.asInstanceOf[Filter].condition.transform { case `s` => json }
      assert(condition.eval() == true)
      assert(evalNativeRetry(condition) == true)
      assert(optimizer.execute(optimized) == optimized)
    }
  }

  test("CollapseGetJsonObject still optimizes independent lookups inside coalesce") {
    withJsonTestTable {
      withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
        val query =
          """SELECT * FROM json_test WHERE coalesce(
            |  get_json_object(get_json_object(string_field1, '$.a'), '$.x'),
            |  get_json_object(get_json_object(string_field1, '$.a'), '$.y')) = '5'""".stripMargin
        assert(checkPathAfterRule(query, "$.a.x"))
        assert(checkPathAfterRule(query, "$.a.y"))
      }
    }
  }

  test("CollapseGetJsonObject does not duplicate a nondeterministic input") {
    withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
      val query =
        "SELECT get_json_object(get_json_object(cast(rand() AS string), '$.a'), '$.x')"
      assert(!checkPathAfterRule(query, "$.a.x"))

      // A deterministic input of a nondeterministic lookup can still be collapsed.
      val j = AttributeReference("j", StringType)()
      val path = If(LessThan(Rand(Literal(0L)), Literal(0.5)), Literal("$.x"), Literal("$.y"))
      val value = GetJsonObject(lookup(j, "$.a", "$.b"), path)
      val plan = Project(Seq(Alias(value, "value")()), LocalRelation(j))
      val optimized = CollapseGetJsonObjectExpressionRule(spark)(plan)
      assert(checkPlan(optimized, "$.a.b"))
      assert(optimized.expressions.flatMap(_.collect { case r: Rand => r }).size == 1)

      // Invoke is deterministic even if its receiver is not.
      val trimmed = Invoke(Cast(Rand(Literal(17L)), StringType), "trim", StringType)
      val invoked = Project(Seq(Alias(lookup(trimmed, "$.a", "$.b"), "value")()), OneRowRelation())
      val rewritten = CollapseGetJsonObjectExpressionRule(spark)(invoked)
      assert(rewritten.expressions.flatMap(_.collect { case r: Rand => r }).size == 1)
    }
  }

  test("CollapseGetJsonObject does not duplicate a subquery") {
    withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
      val query =
        """SELECT get_json_object(get_json_object(
          |  (SELECT max(v) FROM VALUES (1, '{}') AS t2(k, v) WHERE t2.k = t1.k), '$.a'), '$.b')
          |FROM VALUES (1) AS t1(k)""".stripMargin
      val analyzed = spark.sql(query).queryExecution.analyzed
      val plan = CollapseGetJsonObjectExpressionRule(spark)(analyzed)
      assert(plan.expressions.flatMap(_.collect { case s: SubqueryExpression => s }).size == 1)
    }
  }

  test("CollapseGetJsonObject should not merge paths across non-GJO expressions") {
    withJsonTestTable {
      withSQLConf(GlutenConfig.ENABLE_COLLAPSE_GET_JSON_OBJECT.key -> "true") {
        // GJO(substring(GJO(col, '$.a'), 1), '$.y') should NOT merge paths
        assert(
          !checkPathAfterRule(
            "select get_json_object(" +
              "substring(get_json_object(string_field1, '$.a'), 1)," +
              " '$.y') from json_test where int_field1 = 6",
            "$.a.y"),
          "Path $.a should NOT merge with $.y across substring"
        )

        // GJO(concat(GJO(col, '$.a'), ''), '$.y') should NOT merge paths
        assert(
          !checkPathAfterRule(
            "select get_json_object(" +
              "concat(get_json_object(string_field1, '$.a'), '')," +
              " '$.y') from json_test where int_field1 = 6",
            "$.a.y"),
          "Path $.a should NOT merge with $.y across concat"
        )

        // GJO(substring(GJO(GJO(col, '$.a'), '$.z'), 1), '$.m')
        // Inner GJOs should still be collapsed to '$.a.z',
        // but outer '$.m' must NOT merge across substring.
        val sql3 =
          "select get_json_object(" +
            "substring(get_json_object(get_json_object(string_field1, '$.a'), '$.z'), 1)," +
            " '$.m') from json_test where int_field1 = 6"
        assert(
          checkPathAfterRule(sql3, "$.a.z"),
          "Inner nested GJOs should be collapsed to $.a.z")
        assert(
          !checkPathAfterRule(sql3, "$.a.z.m"),
          "Outer path $.m should NOT merge across substring to form $.a.z.m")
      }
    }
  }
}
