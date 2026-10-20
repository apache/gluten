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
package org.apache.gluten.component

import org.apache.gluten.backendsapi.velox.VeloxBackend
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.extension.{ExtractRPCCalls, KeepLimitInRPCStage, NormalizeRPCPositions, OffloadRPCEval, PushDownPastRPC, PushLimitBelowRPC, RPCEvalOffloadGuard, RPCEvalStrategy, ShuffleRPCResultsBeforeRangeExchange}
import org.apache.gluten.extension.columnar.heuristic.HeuristicTransform
import org.apache.gluten.extension.columnar.validator.Validators
import org.apache.gluten.extension.injector.Injector

import org.apache.spark.sql.expression.{RPCFunctionCall, RPCFunctionResolver}

/**
 * Velox RPC functions in Spark SQL: each function of the libraries loaded through `rpcLibraryPaths`
 * is callable by name, and each call runs as a native RPC operator.
 *
 * The function names come from the driver's native RPC function registry, which the Velox backend
 * exports when the driver starts, before any session is built.
 */
class VeloxRpcComponent extends Component {
  override def name(): String = "velox-rpc"

  override def dependencies(): Seq[Class[_ <: Component]] = classOf[VeloxBackend] :: Nil

  override def injectRules(injector: Injector): Unit = {
    RPCFunctionResolver.setCallBuilder(
      (name, children, dataType) => RPCFunctionCall(name, children, dataType)())
    RPCFunctionResolver.getFunctionDescriptions.foreach(injector.spark.injectFunction)

    injector.spark.injectPostHocResolutionRule(_ => NormalizeRPCPositions)
    injector.spark.injectOptimizerRule(_ => PushDownPastRPC)
    injector.spark.injectPreCBORule(_ => ExtractRPCCalls)
    injector.spark.injectPreCBORule(_ => PushLimitBelowRPC)
    injector.spark.injectPlannerStrategy(_ => RPCEvalStrategy)
    // Before AQE creates query stages; and, without AQE, before the Gluten offload.
    injector.spark.injectQueryStagePrepRule(_ => ShuffleRPCResultsBeforeRangeExchange)

    val legacy = injector.gluten.legacy
    legacy.injectTransform {
      c =>
        val offload = Seq(OffloadRPCEval()).map(_.toStrcitRule())
        HeuristicTransform.Simple(
          Validators.newValidator(new GlutenConfig(c.sqlConf), offload),
          offload)
    }
    legacy.injectPostTransform(_ => RPCEvalOffloadGuard)
    legacy.injectPreTransform(_ => ShuffleRPCResultsBeforeRangeExchange)
    legacy.injectPostTransform(_ => KeepLimitInRPCStage)
  }
}
