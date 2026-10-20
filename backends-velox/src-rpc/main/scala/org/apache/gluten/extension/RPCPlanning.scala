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
import org.apache.gluten.exception.GlutenException
import org.apache.gluten.execution.{GlutenPlan, RPCEvalExec, RPCEvalExecTransformer}
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.extension.columnar.offload.OffloadSingleNode

import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy}
import org.apache.spark.sql.expression.RPCFunctionCall

/** Plans an `RPCEval` as an `RPCEvalExec`, which Gluten offloads. */
object RPCEvalStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case RPCEval(call, resultAttr, child) => RPCEvalExec(call, resultAttr, planLater(child)) :: Nil
    case _ => Nil
  }
}

case class OffloadRPCEval() extends OffloadSingleNode {
  override def offload(plan: SparkPlan): SparkPlan = plan match {
    case RPCEvalExec(call, resultAttr, child) => RPCEvalExecTransformer(call, resultAttr, child)
    case other => other
  }
}

/**
 * Fails the query if an RPC call was not offloaded: it has no JVM implementation. This covers an
 * `RPCEvalExec` that failed native validation, and a call left for the scalar path in an operator
 * that stayed in vanilla Spark (for example because the scalar path is not allowed).
 */
object RPCEvalOffloadGuard extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    plan.foreach {
      case e: RPCEvalExec =>
        throw new GlutenException(
          s"RPC function ${e.call.name} could not be offloaded to the Velox backend${reason(e)}")
      case _: GlutenPlan =>
      case p =>
        p.expressions.flatMap(_.collect { case c: RPCFunctionCall => c }).headOption.foreach {
          call =>
            throw new GlutenException(
              s"RPC function ${call.name} in ${p.nodeName} could not be offloaded to the Velox " +
                s"backend${reason(p)}")
        }
    }
    plan
  }

  private def reason(p: SparkPlan): String =
    FallbackTags.getOption(p).map(t => s": ${t.reason()}").getOrElse("") + ansiHint

  /**
   * With ANSI mode on and `spark.gluten.sql.ansiFallback.enabled` true, `FallbackOnANSIMode` tags
   * every node of the plan for fallback, so no RPC call can be offloaded. The hint is chosen from
   * those two settings, the rule's own condition, rather than from the tag's text: a tag's reason
   * is free text, and a node can carry the reasons of several rules.
   */
  private def ansiHint: String = {
    val conf = GlutenConfig.get
    val ansiEnabledKey = org.apache.spark.sql.internal.SQLConf.ANSI_ENABLED.key
    if (conf.enableAnsiMode && conf.enableAnsiFallback) {
      ". Gluten runs a query in vanilla Spark under ANSI mode, where an RPC call cannot run: " +
        s"set ${GlutenConfig.GLUTEN_ANSI_FALLBACK_ENABLED.key}=false to run it natively under " +
        s"ANSI mode, or $ansiEnabledKey=false"
    } else {
      ""
    }
  }
}
