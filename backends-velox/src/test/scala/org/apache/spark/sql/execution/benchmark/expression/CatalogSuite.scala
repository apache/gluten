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
package org.apache.spark.sql.execution.benchmark.expression

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.types.{IntegerType, StringType}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

class CatalogSuite extends SparkFunSuite {
  import Catalog._

  private def table(rows: String*): String =
    ("| case | inputs | expression | description |" +: "| --- | --- | --- | --- |" +: rows)
      .mkString("# f\n\nExplanation.\n\n", "\n", "\n")

  test("parses cases, inputs and escaped pipes with source locations") {
    val cases = parseMarkdown(
      "f",
      "f.md",
      table(
        "| a | `s = string(length = 4, trailingSpaces = 1); n = int(nullPercent = 10)` | " +
          "`concat_ws('\\|', s, n)` | First. |",
        "| b | `none` | `1 + 1` | Second. |"
      )
    )
    assert(cases.map(_.id) == Seq("f/a", "f/b"))
    assert(cases.head.sql == "concat_ws('|', s, n)")
    assert(
      cases.head.inputs == Seq(
        Binding(
          "s",
          "string",
          Seq("length" -> LongArgument(4), "trailingSpaces" -> LongArgument(1))),
        Binding("n", "int", Seq("nullPercent" -> LongArgument(10)))))
    assert(cases(1).inputs.isEmpty)
    assert(cases.head.sourceLocation.file == "f.md")
    assert(cases.head.sourceLocation.line == 7)
  }

  test("rejects malformed tables with the case location") {
    def error(text: String): String =
      intercept[IllegalArgumentException](parseMarkdown("f", "f.md", text)).getMessage

    assert(error(table("| a | `none` | `1` |")).contains("Expected four columns"))
    assert(
      error(table("| a | `none` | `1` | x |", "| a | `none` | `2` | y |")).contains("Duplicate"))
    assert(error(table("| A | `none` | `1` | x |")).contains("Invalid case ID"))
    assert(error(table("| a | none | `1` | x |")).contains("code span"))
    assert(error(table("| a | `none` | `1` | x |") + "\n[link](x)\n").contains("Only plain"))
    assert(error(table()).contains("Empty case table"))
    assert(error("# f\n\nno table\n").contains("Expected exactly one case table"))
  }

  test("reports original line numbers for invalid and duplicate index entries") {
    val invalid = intercept[IllegalArgumentException] {
      parseIndex("abs.md\n\nbad/name.md\n", "cases/index.txt")
    }
    assert(invalid.getMessage.contains("cases/index.txt:3:1"))

    val duplicate = intercept[IllegalArgumentException] {
      parseIndex("abs.md\n\nabs.md\n", "cases/index.txt")
    }
    assert(duplicate.getMessage.contains("cases/index.txt:3:1"))
  }

  test("rejects invalid input bindings") {
    Seq(
      "s = string(" -> "Expected an identifier",
      "s = string(length = \"x)" -> "Unterminated string",
      "s = string(length = 1.5)" -> "Expected ')'",
      "s = string(length = x)" -> "Invalid argument value",
      "s = string() s" -> "Expected ';'",
      "s = unknown()" -> "Unknown generator",
      "s = long(length = 3)" -> "Unknown argument",
      "s = long(nullPercent = 101)" -> "nullPercent",
      "s = long(nullPercent = 1, nullPercent = 2)" -> "Duplicate argument",
      "s = long(); S = int()" -> "Duplicate binding",
      "s = string(length = 0)" -> "length",
      "s = string(length = 2, trailingSpaces = 3)" -> "trailingSpaces",
      "s = string(length = true)" -> "must be an int"
    ).foreach {
      case (inputs, message) =>
        val error = intercept[IllegalArgumentException](parseInputs(inputs))
        assert(error.getMessage.contains(message), s"$inputs: ${error.getMessage}")
    }
  }

  test("generated inputs are deterministic and honor their arguments") {
    val inputs = "s = string(length = 6, trailingSpaces = 2); n = int()"
    val plan = Data.compile(parseInputs(inputs))
    val again = Data.compile(parseInputs(inputs))
    assert(plan.schema.map(_.dataType) == Seq(StringType, IntegerType))
    assert(plan.schema.forall(!_.nullable))
    val context = Data.Context(rows = 10, seed = 3L)
    val generatedRows = (0L until 10L).map(plan.row(context, _))
    assert(generatedRows == (0L until 10L).map(again.row(context, _)))
    assert(generatedRows.forall(_.getUTF8String(0).toString.matches("[0-9a-f]{4}  ")))
    val reseeded = Data.Context(rows = 10, seed = 4L)
    assert((0L until 10L).exists(i => generatedRows(i.toInt) != again.row(reseeded, i)))
    intercept[IllegalArgumentException](plan.row(context, 10L))

    val nulls = Data.compile(parseInputs("n = long(nullPercent = 100)"))
    assert(nulls.schema.head.nullable)
    assert((0L until 10L).forall(nulls.row(context, _).isNullAt(0)))
  }

  test("conversion budgets serialized rows while admission covers retained heap objects") {
    val plan = Data.compile(parseInputs("n = long(); i = int(); s = string(length = 9)"))
    val context = Data.Context(rows = 4, seed = 0L)
    val serializedBytes = Data.materializeRows(plan, context).map(_.getSizeInBytes.toLong).sum
    assert(Data.estimatedConversionBufferBytes(plan, context.rows, Int.MaxValue) == serializedBytes)
    val retained = Data.estimatedRetainedRowBytes(plan, context.rows)
    val empty = Data.estimatedRetainedRowBytes(plan, 0)
    assert(retained - empty >= serializedBytes + 80L * context.rows)

    val requiredBudget = 2 * (retained + serializedBytes).toLong
    Data.admit(plan, context, Some(requiredBudget), Some(context.rows))
    val error = intercept[IllegalArgumentException] {
      Data.admit(plan, context, Some(requiredBudget - 1), Some(context.rows))
    }
    assert(error.getMessage.contains("Native inputs and conversion buffer"))
  }

  test("bounds retained native batches before materializing benchmark inputs") {
    val plan = Data.compile(parseInputs("n = long()"))
    val rows = Data.MaxRetainedBatches + 1
    assert(Data.retainedBatchCount(Data.MaxRetainedBatches, 1) == Data.MaxRetainedBatches)
    assert(Data.retainedBatchCount(rows, 1) == rows)

    val error = intercept[IllegalArgumentException] {
      Data.admit(
        plan,
        Data.Context(rows, seed = 0L),
        Some(Long.MaxValue),
        Some(1))
    }
    assert(error.getMessage.contains("4096 batch limit"))
  }

  test("selects cases by ID, function and function wildcard") {
    val cases = Seq("a/x", "a/y", "b/x").map {
      id => CaseDef(id, Seq.empty, "1", "d", SourceLocation("f.md", 1, 1))
    }
    assert(select(cases, Seq("a")).map(_.id) == Seq("a/x", "a/y"))
    assert(select(cases, Seq("b/x", "a/*")).map(_.id) == Seq("a/x", "a/y", "b/x"))
    assert(intercept[IllegalArgumentException](select(cases, Seq("c"))).getMessage.contains("c"))
  }

  test("rejects empty case selections and runs without measured cases") {
    val cases = Seq(CaseDef("abs/long", Seq.empty, "abs(n)", "d", SourceLocation("f.md", 1, 1)))
    Seq(Seq.empty[String], Seq(" "), Seq("abs", "")).foreach {
      patterns => intercept[IllegalArgumentException](select(cases, patterns))
    }
    Seq(" ", "abs,", "abs,,add").foreach {
      selectors =>
        intercept[IllegalArgumentException](ExpressionBenchmark.parse(Seq("--cases", selectors)))
    }
    val invalidSeed = intercept[IllegalArgumentException] {
      ExpressionBenchmark.parse(Seq("--cases", "abs", "--seed", "abc"))
    }
    assert(invalidSeed.getMessage.contains("--seed"))
    assert(invalidSeed.getMessage.contains("Options:"))
    assert(
      intercept[IllegalArgumentException] {
        ExpressionBenchmark.requireMeasurements(0)
      }.getMessage.contains("No selected cases were measured"))
    val selected =
      Seq(CaseDef("abs/long", Seq.empty, "abs(n)", "d", SourceLocation("f.md", 1, 1)))
    ExpressionBenchmark.requireSingleCase(selected)
    assert(
      intercept[IllegalArgumentException] {
        ExpressionBenchmark.requireSingleCase(selected :+ selected.head.copy(id = "add/long"))
      }.getMessage.contains("exactly one case"))
    ExpressionBenchmark.requireMeasurements(1)
  }

  test("registered cases load") {
    val cases = load()
    assert(cases.nonEmpty)
    assert(cases.map(_.id).distinct.size == cases.size)
    val resource = getClass.getClassLoader.getResource(DefaultRoot)
    assert(resource != null, s"Missing case directory: $DefaultRoot")
    val directory = Paths.get(resource.toURI)
    val stream = Files.list(directory)
    val files =
      try {
        import scala.collection.JavaConverters._
        stream.iterator().asScala.map(_.getFileName.toString).filter(_.endsWith(".md")).toSet
      } finally {
        stream.close()
      }
    val indexed =
      parseIndex(
        new String(Files.readAllBytes(directory.resolve("index.txt")), StandardCharsets.UTF_8),
        s"$DefaultRoot/index.txt").toSet
    assert(files == indexed, s"Unindexed or missing case files: files=$files, index=$indexed")
  }

  test("timed runs require HotSpot 17 or later even when blackhole flags are present") {
    val vmName = "OpenJDK 64-Bit Server VM"
    val flags = java.util.Arrays.asList(BenchmarkBlackhole.UNLOCK, BenchmarkBlackhole.COMMAND)
    Seq("1.8", "11", "16").foreach {
      version =>
        val error = intercept[IllegalStateException] {
          BenchmarkBlackhole.requireEnabled(vmName, version, flags)
        }
        assert(error.getMessage.contains("require JDK 17 or later"))
    }
    Seq("17", "21").foreach {
      version => BenchmarkBlackhole.requireEnabled(vmName, version, flags)
    }
  }
}
