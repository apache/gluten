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

import org.apache.gluten.exception.GlutenException

import org.apache.spark.SparkConf
import org.apache.spark.sql.Column
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{Cast, Expression}
import org.apache.spark.sql.classic.ClassicColumn
import org.apache.spark.sql.expression.RPCFunctionCall
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StringType

/**
 * RPC function calls with no RPC function library loaded: planning gives each call its own
 * RPCEvalExec, native validation rejects the unknown function, and the query fails with the
 * function's name instead of running a node that has no JVM implementation.
 */
class GlutenRPCPlanningSuite extends WholeStageTransformerSuite {

  protected val resourcePath: String = null
  protected val fileFormat: String = null

  // Under ANSI mode Gluten runs the whole plan in vanilla Spark, so validation is never reached.
  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.ANSI_ENABLED.key, "false")

  private def rpc(arg: Expression): Column =
    ClassicColumn(RPCFunctionCall("no_such_rpc_function", Seq(arg), StringType)())

  private val idAsString = Cast(UnresolvedAttribute("id"), StringType)

  test("an RPC call in a projection is extracted into its own plan node") {
    val df = spark.range(4).select(rpc(idAsString).as("r"))
    val optimized = df.queryExecution.optimizedPlan
    assert(optimized.collect { case e: org.apache.gluten.extension.RPCEval => e }.size == 1)
  }

  test("a call whose function is not registered fails with the function's name") {
    val df = spark.range(4).where(rpc(idAsString) === "x")
    val e = intercept[GlutenException](df.collect())
    assert(e.getMessage.contains("RPC function no_such_rpc_function"))
    assert(e.getMessage.contains("could not be offloaded"))
    assert(!e.getMessage.contains("ansi"), e.getMessage)
  }
}
