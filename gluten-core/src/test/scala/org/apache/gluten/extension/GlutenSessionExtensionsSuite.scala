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

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}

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

  test("session creation through spark.sql.extensions fails on a class loading error") {
    val error = new NoClassDefFoundError("org/apache/spark/sql/execution/MissingClass")
    clearAllForTesting()
    new FailingComponent(error).ensureRegistered()
    withSparkContext {
      val e = intercept[IllegalStateException] {
        newSessionBuilder().getOrCreate()
      }
      assert(e.getCause eq error)
      assert(SparkSession.getActiveSession.isEmpty)
      assert(SparkSession.getDefaultSession.isEmpty)
    }
  }

  test("session creation through spark.sql.extensions succeeds with a healthy component") {
    clearAllForTesting()
    val component = new HealthyComponent()
    component.ensureRegistered()
    withSparkContext {
      val spark = newSessionBuilder().getOrCreate()
      assert(component.injected)
      assert(spark.sql("SELECT 1").collect().head.getInt(0) == 1)
    }
  }

  private def sparkConf: SparkConf =
    new SparkConf()
      .setMaster("local[1]")
      .setAppName(getClass.getSimpleName)
      .set("spark.ui.enabled", "false")
      .set("spark.sql.extensions", GlutenSessionExtensions.GLUTEN_SESSION_EXTENSION_NAME)

  private def newSessionBuilder(): SparkSession.Builder =
    SparkSession.builder().config(sparkConf)

  // The builder reuses the active SparkContext, which is created before the extensions are applied
  // and so remains after a failed getOrCreate(). Each test creates its own context and stops only
  // that one; if another context is already running, Spark fails here instead of reusing it.
  private def withSparkContext(body: => Unit): Unit = {
    val sc = new SparkContext(sparkConf)
    try body
    finally {
      SparkSession.getActiveSession.foreach(_ => SparkSession.clearActiveSession())
      SparkSession.getDefaultSession.foreach(_ => SparkSession.clearDefaultSession())
      sc.stop()
    }
  }
}

object GlutenSessionExtensionsSuite {
  private class FailingComponent(error: Throwable) extends Component {
    override def name(): String = "failing-component"
    override def dependencies(): Seq[Class[_ <: Component]] = Nil
    override def injectRules(injector: Injector): Unit = throw error
  }

  private class HealthyComponent extends Component {
    @volatile var injected: Boolean = false
    override def name(): String = "healthy-component"
    override def dependencies(): Seq[Class[_ <: Component]] = Nil
    override def injectRules(injector: Injector): Unit = injected = true
  }
}
