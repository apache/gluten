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

import org.apache.gluten.expression.ExpressionUtils

import org.apache.spark.SparkConf
import org.apache.spark.serializer.JavaSerializer
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodeGenerator, ExprCode, FalseLiteral, TrueLiteral}
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.optimizer.{ComputeCurrentTime, ConstantFolding, ReplaceCurrentLike, ReplaceExpressions}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import java.util.function.Consumer

/**
 * Prepares one scalar SQL expression over generated inputs.
 *
 * Both engines start from the same analyzed and minimally optimized expression: replacements,
 * current-time/current-catalog values and constant folding are resolved once so neither engine
 * measures them. The JVM then evaluates generated code; the native side converts the same
 * expression with Gluten's production expression converter.
 */
final private[expression] class ScalarExpression private (
    val expression: Expression,
    val attributes: Seq[Attribute]) {

  /** Expressions can hold evaluation state, so each evaluator receives its own copy. */
  def fresh(): Expression = {
    val serializer = new JavaSerializer(new SparkConf()).newInstance()
    serializer.deserialize[Expression](serializer.serialize(expression))
  }

  /**
   * Compiles a JVM evaluator whose terminal consumes the result without boxing or output rows.
   *
   * With a collector, each result is passed to it instead; this is used for correctness checks.
   */
  def jvmEvaluator(collector: Option[Consumer[Any]] = None): BasePredicate = {
    require(
      SQLConf.get.getConfString(SQLConf.CODEGEN_FACTORY_MODE.key, "") ==
        CodegenObjectFactoryMode.CODEGEN_ONLY.toString,
      s"JVM expression evaluation requires ${SQLConf.CODEGEN_FACTORY_MODE.key}=CODEGEN_ONLY"
    )
    val predicate = Predicate.create(ConsumeResult(fresh(), collector), attributes)
    predicate.initialize(0)
    predicate
  }
}

private[expression] object ScalarExpression {
  def prepare(spark: SparkSession, sql: String, schema: StructType): ScalarExpression = {
    val preparationConf = spark.sessionState.conf.clone()
    // The string key is harmless on Spark 3.x, where this setting does not exist.
    preparationConf.setConfString("spark.sql.alwaysInlineCommonExpr", "true")
    SQLConf.withExistingConf(preparationConf) {
      prepareWithConfig(spark, sql, schema)
    }
  }

  private def prepareWithConfig(
      spark: SparkSession,
      sql: String,
      schema: StructType): ScalarExpression = {
    val relation = LocalRelation(ExpressionUtils.attributesFromStruct(schema))
    val parsed = spark.sessionState.sqlParser.parseExpression(sql)
    val analyzed =
      spark.sessionState.executePlan(Project(Seq(Alias(parsed, "result")()), relation)).analyzed
    analyzed.expressions.foreach(_.foreach {
      case e @ (_: AggregateExpression | _: WindowExpression | _: Generator |
          _: SubqueryExpression) =>
        throw new IllegalArgumentException(s"Not a scalar expression: $e")
      case _ =>
    })
    val optimized =
      singleProject(optimizer(spark).execute(singleProject(analyzed, relation)), relation)
    val expression = optimized.projectList.head.asInstanceOf[Alias].child
    expression.foreach {
      case e: RuntimeReplaceable => throw new IllegalArgumentException(s"Unreplaced: $e")
      case e if e.nodeName == "With" || e.nodeName == "CommonExpressionRef" =>
        throw new IllegalArgumentException(s"Unrewritten common expression: $e")
      case e if !e.deterministic =>
        throw new IllegalArgumentException(s"Nondeterministic expressions are not supported: $e")
      case _ =>
    }
    new ScalarExpression(expression, relation.output)
  }

  private def singleProject(plan: LogicalPlan, relation: LocalRelation): Project = {
    require(plan.resolved, s"Unresolved expression: $plan")
    plan match {
      case project @ Project(Seq(alias: Alias), child: LocalRelation)
          if child.output == relation.output && alias.references.subsetOf(child.outputSet) =>
        project
      case other => throw new IllegalArgumentException(s"Expected one scalar projection: $other")
    }
  }

  private def optimizer(spark: SparkSession): RuleExecutor[LogicalPlan] = {
    // Spark 4 rewrites shared subexpressions (With) with this rule; earlier versions lack it.
    val rewriteWith = spark.sessionState.optimizer.defaultBatches.iterator
      .flatMap(_.rules)
      .find(_.ruleName == "org.apache.spark.sql.catalyst.optimizer.RewriteWithExpression")
      .toSeq
    new RuleExecutor[LogicalPlan] {
      override protected def batches: Seq[Batch] = Seq(
        Batch(
          "Replace expressions",
          Once,
          ReplaceExpressions,
          ComputeCurrentTime,
          ReplaceCurrentLike(spark.sessionState.catalogManager)),
        Batch(
          "Rewrite common expressions",
          FixedPoint(spark.sessionState.conf.optimizerMaxIterations),
          rewriteWith: _*),
        Batch("Fold constants", Once, ConstantFolding)
      )
    }
  }
}

/** Consumes the child's result in generated code. It is never evaluated interpretively. */
final private[expression] case class ConsumeResult(
    child: Expression,
    collector: Option[Consumer[Any]])
  extends UnaryExpression
  with NonSQLExpression {
  override def dataType: DataType = BooleanType
  override def nullable: Boolean = false
  override def foldable: Boolean = false

  override def eval(input: InternalRow): Any =
    throw new UnsupportedOperationException("ConsumeResult requires code generation")

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val result = child.genCode(ctx)
    val blackhole = classOf[BenchmarkBlackhole].getName
    val consume = collector match {
      case Some(sink) =>
        val target = ctx.addReferenceObj("result", sink, classOf[Consumer[_]].getName)
        code"""
          if (${result.isNull}) {
            $target.accept(null);
          } else {
            $target.accept(${result.value});
          }
        """
      case None if CodeGenerator.javaType(child.dataType) == "UTF8String" =>
        code"""
          $blackhole.consume(
            ${result.isNull},
            ${result.isNull} ? null : ${result.value}.getBaseObject(),
            ${result.isNull} ? 0L : ${result.value}.getBaseOffset(),
            ${result.isNull} ? 0 : ${result.value}.numBytes());
        """
      case None =>
        // Overload resolution selects the primitive variant when the value is primitive.
        code"$blackhole.consume(${result.isNull}, ${result.value});"
    }
    ev.copy(
      code = code"""
        ${result.code}
        $consume
      """,
      isNull = FalseLiteral,
      value = TrueLiteral)
  }
}
