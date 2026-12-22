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

/**
 * A barrier stage, as XGBoost and LightGBM use, runs each task under a `BarrierTaskContext`. Its
 * task resources have to be released at completion like those of any other task.
 */
class GlutenBarrierTaskSuite extends WholeStageTransformerSuite {

  override protected val resourcePath: String = "N/A"
  override protected val fileFormat: String = "N/A"

  test("barrier tasks over a Gluten scan complete") {
    withTempPath {
      dir =>
        spark.range(100).repartition(2).write.parquet(dir.getCanonicalPath)
        val df = spark.read.parquet(dir.getCanonicalPath)
        assert(
          collect(df.queryExecution.executedPlan) {
            case s: FileSourceScanExecTransformerBase => s
          }.nonEmpty,
          "test setup: the scan runs in Gluten, so the barrier tasks register task resources"
        )
        val counts = df.rdd.barrier().mapPartitions(rows => Iterator(rows.size)).collect()
        assert(counts.sum == 100)
    }
  }
}
