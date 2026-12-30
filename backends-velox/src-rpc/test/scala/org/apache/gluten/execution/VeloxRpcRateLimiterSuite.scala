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

import org.apache.spark.SparkConf
import org.apache.spark.sql.Row

/**
 * `rpc.*` session confs reach the RPC operator. The first query to reach an admission key fixes
 * that rate limiter's settings for the life of the process, so this suite needs a JVM of its own,
 * with the setting in place before the first RPC query.
 */
class VeloxRpcRateLimiterSuite extends VeloxRpcSuiteBase {
  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.gluten.sql.columnar.backend.velox.rpc.ratelimiter.hard_limit", "3")

  test("hard_limit=3 shows in the rate-limiter runtime stats") {
    val df = checkRpc(
      "SELECT k, demo_rpc(a) FROM t",
      (0 until 8).map(i => Row(i, demo(s"a$i"))),
      numCalls = 1)
    val node = rpcNodes(df).head
    val tasks = df.rdd.getNumPartitions
    // Each task reports its limiter's hard limit; the SQL metric adds them up.
    val hardLimit = node.metrics("rpcRateLimiterHardLimit").value
    assert(hardLimit > 0 && hardLimit % 3 == 0 && hardLimit <= 3L * tasks, hardLimit)
    assert(node.metrics("rpcRateLimiterCap").value <= 3L * tasks)
  }
}
