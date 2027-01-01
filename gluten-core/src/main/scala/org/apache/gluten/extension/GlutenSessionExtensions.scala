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

import org.apache.gluten.component.Component
import org.apache.gluten.config.GlutenCoreConfig
import org.apache.gluten.extension.injector.Injector

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSessionExtensions

private[gluten] class GlutenSessionExtensions
  extends (SparkSessionExtensions => Unit)
  with Logging {
  import GlutenSessionExtensions._

  /**
   * Injects the rules of all registered Gluten components.
   *
   * A class loading error raised during injection fails session creation with an
   * [[IllegalStateException]]. Rules registered before the error are not removed from `exts`, which
   * Spark keeps on the session builder. After such a failure, discard the builder and, once the
   * classpath is fixed, create the session from a new JVM rather than retrying the same builder.
   */
  override def apply(exts: SparkSessionExtensions): Unit = {
    try {
      injectRules(exts)
    } catch {
      // SparkSession only logs a warning for these errors and creates the session without the
      // extension, so every query would silently run on vanilla Spark. Rethrow as an error type
      // Spark does not swallow, so session creation fails instead.
      case e @ (_: LinkageError | _: ClassNotFoundException | _: ClassCastException) =>
        throw new IllegalStateException(
          s"Failed to inject Gluten rules through $GLUTEN_SESSION_EXTENSION_NAME. This usually " +
            "means the Gluten jar does not match the Spark version or a dependency is missing " +
            "from the classpath.",
          e
        )
    }
  }

  private def injectRules(exts: SparkSessionExtensions): Unit = {
    val injector = new Injector(exts)
    injector.control.disableOn {
      session =>
        val glutenEnabledGlobally = session.conf
          .get(
            GlutenCoreConfig.GLUTEN_ENABLED.key,
            GlutenCoreConfig.GLUTEN_ENABLED.defaultValueString)
          .toBoolean
        val disabled = !glutenEnabledGlobally
        logDebug(s"Gluten is disabled by variable: glutenEnabledGlobally: $glutenEnabledGlobally")
        disabled
    }
    injector.control.disableOn {
      session =>
        val glutenEnabledForThread =
          Option(session.sparkContext.getLocalProperty(GLUTEN_ENABLE_FOR_THREAD_KEY))
            .forall {
              value =>
                try value.toBoolean
                catch {
                  case _: IllegalArgumentException =>
                    throw new IllegalArgumentException(
                      s"$GLUTEN_ENABLE_FOR_THREAD_KEY should be boolean, but was $value")
                }
            }
        val disabled = !glutenEnabledForThread
        logDebug(s"Gluten is disabled by variable: glutenEnabledForThread: $glutenEnabledForThread")
        disabled
    }
    // Components should override Backend's rules. Hence, reversed injection order is applied.
    Component.sorted().reverse.foreach(_.injectRules(injector))
    injector.inject()
  }
}

object GlutenSessionExtensions {
  val GLUTEN_SESSION_EXTENSION_NAME: String = classOf[GlutenSessionExtensions].getCanonicalName
  val GLUTEN_ENABLE_FOR_THREAD_KEY: String = "gluten.enabledForCurrentThread"
}
