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

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.sql.catalyst.rules.{Rule, RuleExecutor}
import org.apache.spark.sql.execution.{FilterExec, GenerateExec, ProjectExec, SparkPlan}
import org.apache.spark.sql.internal.SQLConf

case class PartialFallbackRules() extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    new PartialFallbackRuleExecutor().execute(plan)
  }

  private class PartialFallbackRuleExecutor extends RuleExecutor[SparkPlan] {
    private def fixedPoint =
      FixedPoint(
        SQLConf.get.optimizerMaxIterations,
        maxIterationsSetting = SQLConf.OPTIMIZER_MAX_ITERATIONS.key)

    override protected def batches: Seq[Batch] = Seq(
      Batch(
        "PartialFallback",
        fixedPoint,
        PartialFilterRule(),
        PartialProjectRule(),
        PartialGenerateRule()))
  }
}

object PartialFallback {
  def supportPartialFallback(plan: SparkPlan): Boolean = plan match {
    case _: ProjectExec => GlutenConfig.get.enableColumnarPartialProject
    case g: GenerateExec =>
      GlutenConfig.get.enableColumnarPartialGenerate ||
      (GlutenConfig.get.enableColumnarPartialProjectGenerate &&
        PartialGenerateRule.isProjectCandidate(g))
    case f: FilterExec =>
      GlutenConfig.get.enableColumnarPartialFilter && PartialFilterRule.isCandidate(f)
    case _ => false
  }
}
