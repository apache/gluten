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
package org.apache.gluten.metrics

import org.apache.spark.SparkContext
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}

/**
 * Maps the stats of the native RPC operator to SQL metrics: the usual operator metrics, and the
 * operator's `rpc*` runtime counters (`velox/exec/rpc/RPCOperatorStatNames.h`). A counter is the
 * task's sum; a gauge (peak, window, limiter setting) is the task's maximum. A `SQLMetric` is
 * merged over tasks by addition, and Spark has no metric that merges by maximum, so with several
 * tasks a gauge shows the sum of their maxima: an upper bound for the requests in flight and the
 * congestion window, and the task's own value only for a stage of one task.
 */
class RPCMetricsUpdater(val metrics: Map[String, SQLMetric]) extends MetricsUpdater {

  override def updateNativeMetrics(opMetrics: IOperatorMetrics): Unit = {
    if (opMetrics != null) {
      val operatorMetrics = opMetrics.asInstanceOf[OperatorMetrics]
      metrics("numOutputRows") += operatorMetrics.outputRows
      metrics("outputVectors") += operatorMetrics.outputVectors
      metrics("outputBytes") += operatorMetrics.outputBytes
      metrics("wallNanos") += operatorMetrics.wallNanos
      metrics("cpuCount") += operatorMetrics.cpuCount
      metrics("peakMemoryBytes") += operatorMetrics.peakMemoryBytes
      RPCMetricsUpdater.runtimeStats.foreach {
        case (key, statName, aggregate, _) =>
          Option(operatorMetrics.customStats.get(statName)).foreach {
            stat =>
              metrics(key) += (aggregate match {
                case RPCMetricsUpdater.Sum => stat(0)
                case RPCMetricsUpdater.Max => stat(3)
              })
          }
      }
    }
  }
}

object RPCMetricsUpdater {
  sealed trait Aggregate
  case object Sum extends Aggregate
  case object Max extends Aggregate

  /** SQL metric key, native runtime stat name, how tasks combine, description. */
  val runtimeStats: Seq[(String, String, Aggregate, String)] = Seq(
    ("rpcRequestsDispatched", "rpcRequestsDispatched", Sum, "number of RPC requests dispatched"),
    ("rpcResponsesReceived", "rpcResponsesReceived", Sum, "number of RPC responses received"),
    ("rpcErrorCount", "rpcErrorCount", Sum, "number of RPC errors"),
    ("rpcRetriesAttempted", "rpcRetriesAttempted", Sum, "number of RPC retries"),
    ("rpcPeakInFlight", "rpcPeakInFlight", Max, "peak RPC requests in flight"),
    ("rpcCongestionWindowFinal", "rpcCongestionWindowFinal", Max, "final RPC congestion window"),
    ("rpcRttMaxWallNanos", "rpcRttMaxWallNanos", Max, "max RPC round-trip time (ns)"),
    ("rpcWaitWallNanos", "rpcWaitWallNanos", Sum, "time waiting for RPC responses (ns)"),
    ("rpcRateLimiterCap", "rpcRateLimiterCap", Max, "RPC rate limiter capacity"),
    ("rpcRateLimiterHardLimit", "rpcRateLimiterHardLimit", Max, "RPC rate limiter hard limit"),
    ("rpcRateLimiterPeakPending", "rpcRateLimiterPeakPending", Max, "RPC rate limiter peak pending")
  )

  def createMetrics(sparkContext: SparkContext): Map[String, SQLMetric] =
    Map(
      "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
      "outputVectors" -> SQLMetrics.createMetric(sparkContext, "number of output vectors"),
      "outputBytes" -> SQLMetrics.createSizeMetric(sparkContext, "number of output bytes"),
      "wallNanos" -> SQLMetrics.createNanoTimingMetric(sparkContext, "time of RPC operator"),
      "cpuCount" -> SQLMetrics.createMetric(sparkContext, "cpu wall time count"),
      "peakMemoryBytes" -> SQLMetrics.createSizeMetric(sparkContext, "peak memory bytes")
    ) ++ runtimeStats.map {
      case (key, _, _, description) => key -> SQLMetrics.createMetric(sparkContext, description)
    }
}
