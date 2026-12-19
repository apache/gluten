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
package org.apache.gluten.extension

import org.apache.gluten.backendsapi.velox.VeloxBackendSettings
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution._
import org.apache.gluten.sql.shims.SparkShimLoader

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.window.GlutenFinal
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

/** Replace a grouped ranking window and its upper bound with a final TopNRowNumber. */
object ReplaceRankWindowWithTopN extends Rule[SparkPlan] with PredicateHelper {
  private val rankingFrame = SpecifiedWindowFrame(RowFrame, UnboundedPreceding, CurrentRow)

  override def apply(plan: SparkPlan): SparkPlan = {
    val conf = GlutenConfig.get
    if (!conf.enableColumnarWindowGroupLimit || !conf.enableColumnarSort) return plan

    plan.transformDown {
      case project @ ProjectExecTransformer(_, filter: FilterExecTransformer) =>
        project.withNewChildren(Seq(fuse(filter, project.references)))
      case filter: FilterExecTransformer => fuse(filter, filter.outputSet)
    }
  }

  private def fuse(filter: FilterExecTransformer, required: AttributeSet): SparkPlan = {
    filter.child match {
      case window @ WindowExecTransformer(
            Seq(alias @ Alias(WindowExpression(function, spec), _)),
            partition,
            order,
            _)
          if filter.condition.deterministic && partition.nonEmpty && order.nonEmpty &&
            VeloxBackendSettings.supportWindowGroupLimitExec(function) &&
            spec.semanticEquals(WindowSpecDefinition(partition, order, rankingFrame)) &&
            (partition ++ order.map(_.child)).forall(supportedKey) =>
        val rank = alias.toAttribute
        val predicates =
          splitConjunctivePredicates(filter.condition).map(p => p -> extractLimit(p, rank))
        val limits = predicates.flatMap(_._2)
        if (limits.isEmpty) return filter

        // Equality above one still filters out earlier ranks after Top-N.
        val residual = predicates.collect {
          case (p: EqualTo, Some(n)) if n > 1 => p
          case (p, None) if !redundantLowerBound(p, rank) => p
        }
        val outputRank = Option(rank).filter(
          r => required.contains(r) || residual.exists(_.references.contains(r)))
        finalLimit(window, spec, function, limits.min).flatMap {
          topN => replaceWindow(window, topN, outputRank, residual)
        }.getOrElse(filter)
      case _ => filter
    }
  }

  // Match InferWindowGroupLimit's integer comparisons, including the literal on the left.
  private def extractLimit(predicate: Expression, rank: Attribute): Option[Int] = predicate match {
    case EqualTo(e, IntegerLiteral(n)) if e.semanticEquals(rank) && n > 0 => Some(n)
    case EqualTo(IntegerLiteral(n), e) if e.semanticEquals(rank) && n > 0 => Some(n)
    case LessThan(e, IntegerLiteral(n)) if e.semanticEquals(rank) && n > 1 => Some(n - 1)
    case GreaterThan(IntegerLiteral(n), e) if e.semanticEquals(rank) && n > 1 => Some(n - 1)
    case LessThanOrEqual(e, IntegerLiteral(n)) if e.semanticEquals(rank) && n > 0 => Some(n)
    case GreaterThanOrEqual(IntegerLiteral(n), e) if e.semanticEquals(rank) && n > 0 => Some(n)
    case _ => None
  }

  // BETWEEN 1 AND n includes a lower bound that holds for every ranking function.
  private def redundantLowerBound(predicate: Expression, rank: Attribute): Boolean =
    predicate match {
      case GreaterThanOrEqual(e, IntegerLiteral(n)) => e.semanticEquals(rank) && n <= 1
      case LessThanOrEqual(IntegerLiteral(n), e) => e.semanticEquals(rank) && n <= 1
      case GreaterThan(e, IntegerLiteral(n)) => e.semanticEquals(rank) && n < 1
      case LessThan(IntegerLiteral(n), e) => e.semanticEquals(rank) && n < 1
      case _ => false
    }

  private def finalLimit(
      window: WindowExecTransformer,
      spec: WindowSpecDefinition,
      function: Expression,
      limit: Int): Option[WindowGroupLimitExecTransformer] = {
    val input = window.child match {
      case SortExecTransformer(_, false, child, _) => child
      case child => child
    }
    input match {
      case topN: WindowGroupLimitExecTransformer =>
        val matches = topN.mode == GlutenFinal && topN.rankOutput.isEmpty &&
          topN.rankLikeFunction.semanticEquals(function) &&
          spec.semanticEquals(WindowSpecDefinition(
            topN.partitionSpec,
            topN.orderSpec,
            rankingFrame))
        if (matches) Some(topN.copy(limit = math.min(topN.limit, limit))) else None
      case _ =>
        val threshold =
          SQLConf.get.getConfString("spark.sql.optimizer.windowGroupLimitThreshold", "1000").toInt
        if (
          limit <= threshold && input.outputPartitioning.satisfies(
            window.requiredChildDistribution.head)
        ) {
          Some(WindowGroupLimitExecTransformer(
            window.partitionSpec,
            window.orderSpec,
            function,
            limit,
            GlutenFinal,
            input))
        } else None
    }
  }

  private def replaceWindow(
      window: WindowExecTransformer,
      topN: WindowGroupLimitExecTransformer,
      outputRank: Option[Attribute],
      residual: Seq[Expression]): Option[SparkPlan] = {
    if (outputRank.isDefined && !GlutenConfig.get.enableColumnarProject) return None

    // At limit one the rank is constant, even when several rows tie for first place.
    val nativeRank = outputRank.filter(_ => topN.limit > 1)
      .map(rank => AttributeReference(rank.name, LongType, nullable = false)())
    val ranked = topN.copy(rankOutput = nativeRank)
    val project = outputRank.map {
      rank =>
        val value = nativeRank.map(Cast(_, IntegerType)).getOrElse(Literal(1))
        val alias = Alias(value, rank.name)(rank.exprId, rank.qualifier, Some(rank.metadata))
        ProjectExecTransformer(topN.child.output :+ alias, ranked)
    }
    val result = project.getOrElse(ranked)
    val filter = residual.reduceLeftOption(And).map(FilterExecTransformer(_, result))

    // Downstream operators may rely on ordering that Spark inferred from the original window.
    val required = window.requiredChildOrdering.head
    val ordering = if (SortOrder.orderingSatisfies(window.outputOrdering, required)) {
      window.outputOrdering
    } else required
    val sort = SortExecTransformer(ordering, global = false, child = filter.getOrElse(result))
    val nodes = Seq(ranked) ++ project ++ filter :+ sort
    if (nodes.forall(_.doValidate().ok())) Some(sort) else None
  }

  private def supportedKey(expr: Expression): Boolean = expr match {
    case a: Attribute => a.dataType match {
        case s: StringType => SparkShimLoader.getSparkShims.isBinaryCollationString(s)
        case _: ArrayType | _: StructType | _: MapType => false
        case _ => true
      }
    case _ => false
  }
}
