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

import org.apache.gluten.test.MockVeloxBackend
import org.apache.gluten.utils.Arm

import org.apache.spark.benchmark.{Benchmark, BenchmarkBase}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.task.TaskResources

import java.nio.charset.StandardCharsets
import java.util.UUID

import scala.concurrent.duration._

/**
 * Compares Spark JVM and Gluten Velox evaluation of registered scalar expression cases.
 *
 * Inputs are generated, converted and prepared before timing. Each measured iteration evaluates
 * every input row once: the JVM side runs generated code over UnsafeRows and consumes each result
 * in a compiler blackhole; the native side evaluates each prepared Velox batch through JNI and
 * releases the result batch. Native results therefore include JNI and result-ownership costs.
 *
 * Timing does not check results; run ScalarExpressionCorrectnessSuite for that. See
 * docs/developers/ExpressionBenchmark.md for usage.
 */
object ExpressionBenchmark extends BenchmarkBase {
  private val OffHeapBudgetBytes = 4L * 1024 * 1024 * 1024

  override def suffix: String = s"-${UUID.randomUUID()}"

  final case class Options(
      list: Boolean = false,
      cases: Seq[String] = Seq.empty,
      rows: Int = 1000000,
      batchSize: Int = 4096,
      seed: Long = 0L,
      warmup: FiniteDuration = 2.seconds,
      measurement: FiniteDuration = 5.seconds,
      iterations: Int = 3,
      memoization: Boolean = false) {
    require(rows > 0, "--rows must be positive")
    require(batchSize > 0, "--batch-size must be positive")
    require(iterations > 0, "--iterations must be positive")
  }

  private val usage =
    """Options: --list | --cases id
      |  [--rows N] [--batch-size N] [--seed N] [--iterations N]
      |  [--warmup-seconds N] [--measurement-seconds N] [--memoization]""".stripMargin

  def parse(args: Seq[String]): Options = {
    def positive(name: String, value: String): Int = {
      val parsed =
        try value.toInt
        catch { case _: NumberFormatException => -1 }
      require(parsed > 0, s"$name must be a positive integer: $value\n$usage")
      parsed
    }
    def loop(rest: List[String], options: Options): Options = rest match {
      case Nil => options
      case "--list" :: tail => loop(tail, options.copy(list = true))
      case "--memoization" :: tail => loop(tail, options.copy(memoization = true))
      case "--cases" :: value :: tail =>
        val selected = value.split(",", -1).toSeq
        require(
          selected.forall(_.trim.nonEmpty),
          s"--cases must contain nonempty case selectors\n$usage")
        loop(tail, options.copy(cases = options.cases ++ selected))
      case "--rows" :: value :: tail => loop(tail, options.copy(rows = positive("--rows", value)))
      case "--batch-size" :: value :: tail =>
        loop(tail, options.copy(batchSize = positive("--batch-size", value)))
      case "--iterations" :: value :: tail =>
        loop(tail, options.copy(iterations = positive("--iterations", value)))
      case "--seed" :: value :: tail =>
        val seed =
          try value.toLong
          catch {
            case _: NumberFormatException =>
              throw new IllegalArgumentException(s"--seed must be a long integer: $value\n$usage")
          }
        loop(tail, options.copy(seed = seed))
      case "--warmup-seconds" :: value :: tail =>
        loop(tail, options.copy(warmup = positive("--warmup-seconds", value).seconds))
      case "--measurement-seconds" :: value :: tail =>
        loop(tail, options.copy(measurement = positive("--measurement-seconds", value).seconds))
      case other :: _ => throw new IllegalArgumentException(s"Unknown option: $other\n$usage")
    }
    val options = loop(args.toList, Options())
    require(options.list || options.cases.nonEmpty, s"Select cases with --cases\n$usage")
    options
  }

  /** SQL settings shared by timing and correctness runs. */
  val sqlConf: Seq[(String, String)] = Seq(
    SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString)

  private[expression] def requireMeasurements(measuredCases: Int): Unit =
    require(
      measuredCases > 0,
      "No selected cases were measured; all selected cases may be unsupported")

  private[expression] def requireSingleCase(selectedCases: Seq[Catalog.CaseDef]): Unit =
    require(
      selectedCases.size == 1,
      "Select exactly one case per JVM invocation to keep the JVM call-site profile isolated")

  // scalastyle:off println
  private def report(message: String): Unit = {
    println(message)
    output.foreach(_.write((message + System.lineSeparator()).getBytes(StandardCharsets.UTF_8)))
  }

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    val options = parse(mainArgs.toSeq)
    val catalog = Catalog.load()
    if (options.list) {
      catalog.foreach(c => println(s"${c.id}\t${c.sql}\t${c.description}"))
      return
    }
    val selected = Catalog.select(catalog, options.cases)
    requireSingleCase(selected)
    BenchmarkBlackhole.requireEnabled()
    val conf = MockVeloxBackend
      .mockPluginContext()
      .conf()
      .setMaster("local[1]")
      .setAppName("ExpressionBenchmark")
      .set("spark.plugins", "org.apache.gluten.GlutenPlugin")
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "4g")
      .set("spark.ui.enabled", "false")
    sqlConf.foreach { case (key, value) => conf.set(key, value) }
    val spark = SparkSession.builder().config(conf).getOrCreate()
    try {
      report(
        s"rows=${options.rows} batchSize=${options.batchSize} seed=${options.seed} " +
          s"iterations=${options.iterations} warmup=${options.warmup} " +
          s"measurement=${options.measurement} memoization=${options.memoization} " +
          s"correctness=not-checked cases=${selected.map(_.id).mkString(",")}")
      val measuredCases = selected.count(runCase(spark, _, options))
      requireMeasurements(measuredCases)
    } finally {
      spark.stop()
    }
  }

  private def runCase(
      spark: SparkSession,
      scenario: Catalog.CaseDef,
      options: Options): Boolean =
    TaskResources.runUnsafe {
      val context = Data.Context(options.rows, options.seed)
      val plan = Data.compile(scenario.inputs)
      val prepared = ScalarExpression.prepare(spark, scenario.sql, plan.schema)
      val native =
        try {
          Some(NativeExpression.create(prepared.fresh(), prepared.attributes, options.memoization))
        } catch {
          case e: UnsupportedNativeExpression =>
            report(s"UNSUPPORTED ${scenario.id}: ${e.getMessage}")
            None
        }
      native match {
        case None => false
        case Some(native) =>
          val jvm = prepared.jvmEvaluator()
          val inputs =
            Data.materialize(plan, context, options.batchSize, OffHeapBudgetBytes)
          val nativeInputs = inputs.batches.map {
            batch =>
              val input = native.prepare(batch)
              TaskResources.addRecycler("ExpressionBenchmark prepared input", 100)(input.close())
              input
          }
          val benchmark = new Benchmark(
            scenario.id,
            options.rows,
            options.iterations,
            options.warmup,
            options.measurement,
            output = output)
          benchmark.addCase("Spark JVM") {
            _ =>
              val rows = inputs.rows
              var i = 0
              while (i < rows.length) {
                jvm.eval(rows(i))
                i += 1
              }
          }
          benchmark.addTimerCase("Gluten Velox") {
            timer =>
              var i = 0
              if (scenario.inputs.exists(_.generator == "string")) {
                while (i < nativeInputs.length) {
                  native.invalidateStringEncodingForBenchmark(nativeInputs(i))
                  i += 1
                }
              }
              timer.startTiming()
              try {
                i = 0
                while (i < nativeInputs.length) {
                  Arm.withResource(native.evaluate(nativeInputs(i)))(_ => ())
                  i += 1
                }
              } finally {
                timer.stopTiming()
              }
          }
          runBenchmark(s"${scenario.id}: ${scenario.sql}")(benchmark.run())
          true
      }
    }
  // scalastyle:on println
}
