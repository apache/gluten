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
import org.apache.gluten.expression.ExpressionConverter
import org.apache.gluten.metrics.MetricsUpdater
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression.{ExpressionBuilder, ExpressionNode}
import org.apache.gluten.substrait.rel.{RelBuilder, RelNode}

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, AttributeReference, Expression, GreaterThanOrEqual, LessThan, Literal, Rand}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.types.DoubleType

import scala.collection.JavaConverters._

/**
 * SampleExec supports two sampling methods: with replacement and without replacement. This
 * transformer currently supports only sampling without replacement. For sampling without
 * replacement, sampleExec uses `seed + partitionId` as the seed for each partition and the
 * XORShiftRandom number generator. Each row undergoes a Bernoulli trial, and the row is included if
 * the generated random number falls within the range [lowerBound, upperBound), otherwise it is
 * skipped.
 *
 * This transformer converts sampleExec to Substrait relations that keep the same rows:
 *
 *   - A sample that starts at 0 (`df.sample`, `TABLESAMPLE`, the first piece of `randomSplit`) is a
 *     Filter relation `rand(seed) < upperBound`, which is `rand(seed) < upperBound - lowerBound`.
 *   - A sample that starts above 0 (the second and later pieces of `Dataset.randomSplit`) needs the
 *     same random number to be compared with both bounds. `rand(seed)` can not be written twice in
 *     one predicate because every occurrence draws its own value, so the number is first appended
 *     to the rows by a Project relation, then a Filter relation keeps
 *     `lowerBound <= r < upperBound` and a last Project relation drops the appended column.
 */
case class SampleExecTransformer(
    lowerBound: Double,
    upperBound: Double,
    withReplacement: Boolean,
    seed: Long,
    child: SparkPlan)
  extends UnaryTransformSupport
  with Logging {
  def fraction: Double = upperBound - lowerBound

  // The sample starts above 0, so a single comparison with the random number is not enough.
  private def needsRandomColumn: Boolean = lowerBound != 0.0d

  // TODO: Once Spark 3.5 is no longer supported, this can become
  //   Between(Rand(seed), Literal(lowerBound), Literal(Math.nextDown(upperBound)))
  // when Gluten and Velox support `Between` and evaluate `rand(seed)` once per row.
  // `Between` does not exist in Spark 3.5.
  def condition: Expression = {
    val randExpr: Expression = Rand(seed)
    val sampleRateExpr: Expression = Literal(fraction, DoubleType)
    LessThan(randExpr, sampleRateExpr)
  }

  override def output: Seq[Attribute] = child.output

  // Note: "metrics" is made transient to avoid sending driver-side metrics to tasks.
  @transient override lazy val metrics =
    BackendsApiManager.getMetricsApiInstance.genSampleTransformerMetrics(sparkContext)

  override def metricsUpdater(): MetricsUpdater =
    BackendsApiManager.getMetricsApiInstance.genSampleTransformerMetricsUpdater(metrics)

  def getRelNode(
      context: SubstraitContext,
      condExpr: Expression,
      originalInputAttributes: Seq[Attribute],
      operatorId: Long,
      input: RelNode,
      validation: Boolean): RelNode = {
    assert(condExpr != null)
    val condExprNode = ExpressionConverter
      .replaceWithExpressionTransformer(condExpr, originalInputAttributes)
      .doTransform(context)
    RelBuilder.makeFilterRel(
      context,
      condExprNode,
      originalInputAttributes.asJava,
      operatorId,
      input,
      validation
    )
  }

  /**
   * Builds `Project(input columns, rand(seed)) -> Filter(lowerBound <= r < upperBound) ->
   * Project(input columns)`. All relations are registered under the same operator id so that the
   * native metrics of the three relations are merged into the metrics of this node.
   */
  private def getRangeRelNode(
      context: SubstraitContext,
      originalInputAttributes: Seq[Attribute],
      operatorId: Long,
      input: RelNode,
      validation: Boolean): RelNode = {
    val randAttr = AttributeReference("sample_rand", DoubleType, nullable = false)()
    val attributesWithRand = originalInputAttributes :+ randAttr

    // 1. Append the random number to the input columns.
    val selectInputs: Seq[ExpressionNode] =
      originalInputAttributes.indices.map(i => ExpressionBuilder.makeSelection(i))
    val randNode = ExpressionConverter
      .replaceWithExpressionTransformer(Rand(seed), originalInputAttributes)
      .doTransform(context)
    val withRand = RelBuilder.makeProjectRel(
      originalInputAttributes.asJava,
      input,
      (selectInputs :+ randNode).asJava,
      context,
      operatorId,
      validation)

    // 2. Keep the rows whose random number is in [lowerBound, upperBound).
    val rangeCond: Expression = And(
      GreaterThanOrEqual(randAttr, Literal(lowerBound, DoubleType)),
      LessThan(randAttr, Literal(upperBound, DoubleType)))
    val filtered =
      getRelNode(context, rangeCond, attributesWithRand, operatorId, withRand, validation)

    // 3. Drop the random column. The rows keep the original columns, in the original order.
    RelBuilder.makeProjectRel(
      attributesWithRand.asJava,
      filtered,
      selectInputs.asJava,
      context,
      operatorId,
      validation)
  }

  private def relNode(
      context: SubstraitContext,
      operatorId: Long,
      input: RelNode,
      validation: Boolean): RelNode = {
    if (needsRandomColumn) {
      getRangeRelNode(context, child.output, operatorId, input, validation)
    } else {
      getRelNode(context, condition, child.output, operatorId, input, validation)
    }
  }

  override protected def doValidateInternal(): ValidationResult = {
    if (withReplacement) {
      return ValidationResult.failed(
        "Unsupported sample exec in native with " +
          s"withReplacement parameter is $withReplacement")
    }
    val substraitContext = new SubstraitContext
    val operatorId = substraitContext.nextOperatorId((this.nodeName))
    // Firstly, need to check if the Substrait plan for this operator can be successfully generated.
    val rel = relNode(substraitContext, operatorId, null, validation = true)
    // Then, validate the generated plan in native engine.
    doNativeValidation(substraitContext, rel)
  }

  override protected def doTransform(context: SubstraitContext): TransformContext = {
    val childCtx = child.asInstanceOf[TransformSupport].transform(context)
    val operatorId = context.nextOperatorId(this.nodeName)
    val currRel = relNode(context, operatorId, childCtx.root, validation = false)
    assert(currRel != null, "Sample rel should be valid.")
    TransformContext(output, currRel)
  }

  override protected def withNewChildInternal(newChild: SparkPlan): SampleExecTransformer =
    copy(child = newChild)
}
