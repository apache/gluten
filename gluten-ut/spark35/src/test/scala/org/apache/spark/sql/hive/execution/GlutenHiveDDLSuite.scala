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
package org.apache.spark.sql.hive.execution

import org.apache.spark.sql.{AnalysisException, GlutenTestSetWithSystemPropertyTrait}
import org.apache.spark.sql.hive.test.TestHive
import org.apache.spark.tags.SlowHiveTest

@SlowHiveTest
class GlutenHiveDDLSuite extends HiveDDLSuite with GlutenTestSetWithSystemPropertyTrait {
  override def testNameBlackList: Seq[String] = Seq(
    // Spark 3.5 calls addedJars("default"), which throws NoSuchElementException when the
    // group is absent. Backport the guarded cleanup from Spark 4.0.1.
    "SPARK-34261: Avoid side effect if create exists temporary function")

  testGluten("SPARK-34261: Avoid side effect if create exists temporary function") {
    val jarName = "TestUDTF.jar"
    assume(Thread.currentThread().getContextClassLoader.getResource(jarName) != null)
    withUserDefinedFunction("f1" -> true) {
      sql("CREATE TEMPORARY FUNCTION f1 AS 'org.apache.hadoop.hive.ql.udf.UDFUUID'")

      val jar = TestHive.getHiveFile(jarName).toURI.toString
      spark.sparkContext.allAddedJars.keys
        .find(_.contains(jarName))
        .foreach(k => spark.sparkContext.addedJars.get("default").foreach(_.remove(k)))
      assert(!spark.sparkContext.listJars().exists(_.contains(jarName)))
      val e = intercept[AnalysisException] {
        sql(
          "CREATE TEMPORARY FUNCTION f1 AS " +
            s"'org.apache.hadoop.hive.ql.udf.UDFUUID' USING JAR '$jar'")
      }
      checkError(
        e,
        errorClass = "ROUTINE_ALREADY_EXISTS",
        parameters = Map("routineName" -> "`f1`"))
      assert(!spark.sparkContext.listJars().exists(_.contains(jarName)))

      sql(
        "CREATE OR REPLACE TEMPORARY FUNCTION f1 AS " +
          s"'org.apache.hadoop.hive.ql.udf.UDFUUID' USING JAR '$jar'")
      assert(spark.sparkContext.listJars().exists(_.contains(jarName)))
    }
  }
}
