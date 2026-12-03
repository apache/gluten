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
import org.apache.gluten.config.VeloxConfig
import org.apache.gluten.execution.{OffloadPaimonScan, PaimonReadJniWrapper}
import org.apache.gluten.extension.columnar.heuristic.HeuristicTransform
import org.apache.gluten.extension.columnar.validator.Validators
import org.apache.gluten.extension.injector.Injector

import org.apache.spark.util.SparkReflectionUtil

class VeloxPaimonComponent extends Component {
  override def name(): String = "velox-paimon"

  override def dependencies(): Seq[Class[_ <: Component]] = classOf[VeloxBackend] :: Nil

  override def isRuntimeCompatible: Boolean = {
    SparkReflectionUtil.isClassPresent(
      "org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions")
  }

  override def injectRules(injector: Injector): Unit = {
    injector.gluten.legacy.injectTransform {
      c =>
        val conf = new VeloxConfig(c.sqlConf)
        val offload = Seq(OffloadPaimonScan(Some(() => VeloxPaimonComponent.sdkFormats(conf))))
        HeuristicTransform.Simple(Validators.newValidator(conf, offload), offload)
    }
  }
}

private object VeloxPaimonComponent {
  // Linked format plugins register when the backend loads. Query them once, on the first SDK scan.
  private lazy val registeredFormats = PaimonReadJniWrapper.registeredFormats().toSet

  def sdkFormats(conf: VeloxConfig): Set[String] = {
    if (!conf.getConf(VeloxConfig.PAIMON_NATIVE_CPP_SOURCE_ENABLED)) Set.empty
    else if (conf.veloxOrcScanEnabled) registeredFormats
    else registeredFormats - "orc"
  }
}
