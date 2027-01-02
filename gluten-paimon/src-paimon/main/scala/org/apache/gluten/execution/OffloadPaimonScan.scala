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

import org.apache.gluten.extension.columnar.PushDownInputFileExpression
import org.apache.gluten.extension.columnar.offload.OffloadSingleNode

import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

case class OffloadPaimonScan(planner: Option[PaimonReadPlanner] = None)
  extends OffloadSingleNode {
  override def offload(plan: SparkPlan): SparkPlan = plan match {
    // A Paimon split can merge several files. Leave Spark's input-file functions
    // with its reader, including on scans mixing raw and SDK splits.
    case scan: BatchScanExec
        if PaimonScanTransformer.supportsBatchScan(scan.scan) &&
          !scan.getTagValue(PushDownInputFileExpression.REQUIRES_INPUT_FILE).contains(true) =>
      PaimonScanTransformer(scan, planner)
    case other => other
  }
}
