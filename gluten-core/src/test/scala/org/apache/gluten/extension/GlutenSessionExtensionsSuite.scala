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

import org.apache.gluten.component.{clearAllForTesting, Component}
import org.apache.gluten.extension.injector.Injector

import org.apache.spark.sql.SparkSessionExtensions

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class GlutenSessionExtensionsSuite extends AnyFunSuite with BeforeAndAfterAll {
  import GlutenSessionExtensionsSuite._

  override protected def afterAll(): Unit = {
    clearAllForTesting()
    super.afterAll()
  }

  test("class loading errors during rule injection fail instead of being swallowed by Spark") {
    Seq[Throwable](
      new NoClassDefFoundError("org/apache/spark/sql/execution/MissingClass"),
      new ClassNotFoundException("org.apache.spark.sql.execution.MissingClass"),
      new ClassCastException("bad cast")
    ).foreach {
      error =>
        clearAllForTesting()
        new FailingComponent(error).ensureRegistered()
        val e = intercept[IllegalStateException] {
          new GlutenSessionExtensions().apply(new SparkSessionExtensions)
        }
        assert(e.getCause eq error)
        assert(e.getMessage.contains(GlutenSessionExtensions.GLUTEN_SESSION_EXTENSION_NAME))
    }
  }
}

object GlutenSessionExtensionsSuite {
  private class FailingComponent(error: Throwable) extends Component {
    override def name(): String = "failing-component"
    override def dependencies(): Seq[Class[_ <: Component]] = Nil
    override def injectRules(injector: Injector): Unit = throw error
  }
}
