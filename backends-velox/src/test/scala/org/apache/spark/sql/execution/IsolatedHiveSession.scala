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
package org.apache.spark.sql.execution

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.classic.ClassicTypes._
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.test.SQLTestUtils

import org.apache.commons.io.FileUtils

import java.io.File
import java.nio.file.Files

private[execution] trait IsolatedHiveSession extends SQLTestUtils {
  private var baseDir: File = _
  private var session: SparkSession = _

  protected def sparkConf: SparkConf

  override protected def spark: ClassicSparkSession = session.asInstanceOf[ClassicSparkSession]

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    if (session == null) {
      baseDir = Files.createTempDirectory(getClass.getSimpleName).toFile
      // Derby persists the default database location, so isolating only the warehouse is not enough.
      val warehouseDir = new File(baseDir, "spark-warehouse").getAbsolutePath
      val metastorePath = new File(baseDir, "metastore_db").getAbsolutePath
      val conf = sparkConf
        .set(StaticSQLConf.WAREHOUSE_PATH, warehouseDir)
        .set(
          "javax.jdo.option.ConnectionURL",
          s"jdbc:derby:;databaseName=$metastorePath;create=true")
      session = SparkSession.builder().config(conf).enableHiveSupport().getOrCreate()
      session.sparkContext.setLogLevel("warn")
    }
  }

  override def afterAll(): Unit = {
    try {
      if (session != null) {
        session.stop()
        session = null
      }
      if (baseDir != null) {
        FileUtils.deleteDirectory(baseDir)
        baseDir = null
      }
    } finally {
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      super.afterAll()
    }
  }
}
