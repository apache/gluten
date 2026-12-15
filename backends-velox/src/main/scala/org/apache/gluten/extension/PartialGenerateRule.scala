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

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ColumnarPartialGenerateExec, ColumnarPartialProjectExec, GenerateExecTransformer, ProjectExecTransformer, PullOutGenerateProjectHelper, ValidationResult, WholeStageTransformer}
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.utils.{PlanUtil, PullOutProjectHelper}

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, ExplodeBase, Generator, Inline, UnaryExpression, UserDefinedExpression}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{GenerateExec, ProjectExec, SparkPlan}

/**
 * Handles two kinds of generators that can't be offloaded as a whole:
 *   - A Hive UDTF is evaluated by [[ColumnarPartialGenerateExec]].
 *   - An `explode` or `inline` whose input contains UDFs or blacklisted expressions is offloaded,
 *     and only the non-offload-able part of its input is evaluated by a partial project:
 *     {{{
 *   [ProjectExecTransformer(post-project)]
 *   +- GenerateExecTransformer(explode(_SparkPartialProject0))
 *      +- [ProjectExecTransformer(..., array(_SparkPartialProject0, upper(y)) AS _pre_0)]
 *         +- ColumnarPartialProjectExec(udf(x))
 *            +- child
 *     }}}
 *     The pre-project is only added when the rewritten generator input still has native parts.
 */
case class PartialGenerateRule() extends Rule[SparkPlan] with PullOutProjectHelper {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (
      !GlutenConfig.get.enableColumnarPartialGenerate &&
      !GlutenConfig.get.enableColumnarPartialProjectGenerate
    ) {
      return plan
    }
    // Wrap a WholeStageTransformer to check if the top node supports partial fallback.
    // It will be removed afterward.
    val wrapped = WholeStageTransformer(plan)(-1)
    wrapped
      .transformUp {
        case parent: SparkPlan
            if parent.children.exists(_.isInstanceOf[GenerateExec]) &&
              (PlanUtil.isGlutenColumnarOp(parent) || PartialFallback.supportPartialFallback(
                parent)) =>
          parent.mapChildren {
            case plan: GenerateExec if PlanUtil.isGlutenColumnarOp(plan.child) =>
              tryPartialGenerate(plan)
            case other => other
          }
      }
      .children
      .head
  }

  private def tryPartialGenerate(plan: GenerateExec): SparkPlan = {
    if (GenerateExecTransformer.supportsGenerate(plan.generator)) {
      if (
        GlutenConfig.get.enableColumnarPartialProjectGenerate &&
        PartialGenerateRule.isProjectCandidate(plan)
      ) {
        return tryAddColumnarPartialProjectExec(plan)
      }
      return plan
    }
    if (!GlutenConfig.get.enableColumnarPartialGenerate) {
      return plan
    }
    if (!plan.generator.isInstanceOf[UserDefinedExpression]) {
      return plan
    }
    val transformer = ColumnarPartialGenerateExec.create(plan)
    if (transformer.doValidate().ok()) {
      transformer
    } else plan
  }

  private def tryAddColumnarPartialProjectExec(generate: GenerateExec): SparkPlan = {
    def reject(step: String, result: ValidationResult): SparkPlan = {
      val reason = result.reason().trim.stripPrefix("- ")
      FallbackTags.add(generate, s"Partial generate rejected ($step): $reason")
      generate
    }

    val generatorInput = generate.generator.asInstanceOf[UnaryExpression].child
    val (rewrittenInput, partialProject) =
      ColumnarPartialProjectExec.createForExpressions(Seq(generatorInput), generate.child) match {
        case Right((rewritten, partialProject)) => (rewritten.head, partialProject)
        case Left(result) => return reject("partial project", result)
      }

    // The generator reads its input through a field reference, so no native ProjectNode is
    // needed below it unless parts of the rewritten input still have to be evaluated natively.
    val (newInput, preProject) = rewrittenInput match {
      case attr: Attribute => (attr, None)
      case other =>
        val alias = Alias(other, generatePreAliasName)()
        val project = ProjectExecTransformer(generate.requiredChildOutput :+ alias, partialProject)
        val result = project.doValidate()
        if (!result.ok()) {
          return reject("pre project", result)
        }
        (alias.toAttribute, Some(project))
    }

    val withNewInput = generate.copy(generator =
      generate.generator.withNewChildren(Seq(newInput)).asInstanceOf[Generator])
    val (postProject, newGenerate) =
      PullOutGenerateProjectHelper.pullOutPostProject(withNewInput) match {
        case p: ProjectExec => (Some(p), p.child.asInstanceOf[GenerateExec])
        case g: GenerateExec => (None, g)
        case _ => return generate
      }
    val generateTransformer = BackendsApiManager.getSparkPlanExecApiInstance
      .genGenerateTransformer(
        newGenerate.generator,
        newGenerate.requiredChildOutput,
        newGenerate.outer,
        newGenerate.generatorOutput,
        preProject.getOrElse(partialProject))
    val generateResult = generateTransformer.doValidate()
    if (!generateResult.ok()) {
      return reject("generate", generateResult)
    }

    val postProjectTransformer = postProject match {
      case Some(p) =>
        val transformer = ProjectExecTransformer(p.projectList, generateTransformer)
        val postProjectResult = transformer.doValidate()
        if (!postProjectResult.ok()) {
          return reject("post project", postProjectResult)
        }
        Some(transformer)
      case None => None
    }
    val newNodes =
      Seq(partialProject) ++ preProject ++ Seq(generateTransformer) ++ postProjectTransformer
    for (node <- newNodes if node.logicalLink.isEmpty) {
      generate.logicalLink.foreach(node.setLogicalLink)
    }
    postProjectTransformer.getOrElse(generateTransformer)
  }
}

object PartialGenerateRule {
  // Stack and JsonTuple are excluded: Stack's pre-project must stay a native ProjectNode
  // (injectedProject=1) and GenerateRel still converts its raw arguments; JsonTuple is left for a
  // follow-up. Determinism is checked here, not only in ColumnarPartialProjectExec, because
  // PartialFallback.supportPartialFallback also uses this check, so a Project or Filter below a
  // generator that would fall back anyway (non-deterministic input) isn't split.
  def isProjectCandidate(generate: GenerateExec): Boolean = generate.generator match {
    case u: UnaryExpression if u.isInstanceOf[Inline] || u.isInstanceOf[ExplodeBase] =>
      ColumnarPartialProjectExec.containsUDFOrBlacklistExpression(u.child) &&
      u.child.deterministic
    case _ => false
  }
}
