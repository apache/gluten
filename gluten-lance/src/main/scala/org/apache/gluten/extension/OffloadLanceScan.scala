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

import org.apache.gluten.config.{GlutenConfig, GlutenLanceConfig}
import org.apache.gluten.execution.LanceScanTransformer
import org.apache.gluten.extension.columnar.heuristic.HeuristicTransform
import org.apache.gluten.extension.columnar.offload.OffloadSingleNode
import org.apache.gluten.extension.columnar.validator.Validators
import org.apache.gluten.extension.injector.Injector

import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

/**
 * Replaces a vanilla Lance [[BatchScanExec]] with a [[LanceScanTransformer]] offloaded to Velox.
 */
case class OffloadLanceScan() extends OffloadSingleNode {
  override def offload(plan: SparkPlan): SparkPlan = {
    if (!GlutenLanceConfig.get.enableNativeRead) {
      return plan
    }
    plan match {
      case scan: BatchScanExec
          if LanceScanTransformer.supportsBatchScan(scan.scan)
            && LanceScanTransformer.isExportable(scan) =>
        LanceScanTransformer(scan)
      case other => other
    }
  }
}

object OffloadLanceScan {
  def inject(injector: Injector): Unit = {
    // Inject as a legacy heuristic transform, mirroring OffloadIcebergScan.
    injector.gluten.legacy.injectTransform {
      c =>
        val offload = Seq(OffloadLanceScan())
        HeuristicTransform.Simple(
          Validators.newValidator(new GlutenConfig(c.sqlConf), offload),
          offload
        )
    }
  }
}
