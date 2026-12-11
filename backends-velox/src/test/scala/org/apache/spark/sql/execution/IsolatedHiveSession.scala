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

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.classic.ClassicTypes._
import org.apache.spark.sql.internal.StaticSQLConf
import org.apache.spark.sql.test.SQLTestUtils

import org.apache.commons.io.FileUtils

import java.io.File
import java.nio.file.Files
import java.sql.{DriverManager, SQLException}

private[execution] trait IsolatedHiveSession extends SQLTestUtils {
  private var baseDir: File = _
  private var session: SparkSession = _

  private def metastoreDir: File = new File(baseDir, "metastore_db")
  private def metastoreUrl: String = s"jdbc:derby:;databaseName=${metastoreDir.getAbsolutePath}"

  protected def sparkConf: SparkConf

  override protected def spark: ClassicSparkSession = session.asInstanceOf[ClassicSparkSession]

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    if (session == null) {
      require(SparkContext.getActive.isEmpty, s"$suiteName cannot reuse an active SparkContext")
      baseDir = Files.createTempDirectory(getClass.getSimpleName).toFile
      // Derby retains the default database location after Spark stops.
      val warehouseDir = new File(baseDir, "spark-warehouse").getAbsolutePath
      val urlKey = "javax.jdo.option.ConnectionURL"
      val createUrl = s"$metastoreUrl;create=true"
      val conf = sparkConf
        .set(StaticSQLConf.WAREHOUSE_PATH, warehouseDir)
        .set(urlKey, createUrl)
      val candidate = SparkSession.builder().config(conf).enableHiveSupport().getOrCreate()
      // Another context could have started since the check above. Never claim it for teardown.
      require(
        candidate.sparkContext.getConf.getOption(urlKey).contains(createUrl),
        s"$suiteName did not create its own SparkContext")
      session = candidate
      session.sparkContext.setLogLevel("warn")
    }
  }

  private def shutdownMetastore(): Unit = {
    if (new File(metastoreDir, "service.properties").isFile) {
      try {
        DriverManager.getConnection(s"$metastoreUrl;shutdown=true").close()
        throw new IllegalStateException(s"Derby did not shut down $metastoreDir")
      } catch {
        case e: SQLException if e.getSQLState == "08006" => // Successful single-database shutdown.
      }
    }
  }

  override def afterAll(): Unit = {
    try {
      if (session != null) {
        if (SparkSession.getActiveSession.contains(session)) {
          SparkSession.clearActiveSession()
        }
        if (SparkSession.getDefaultSession.contains(session)) {
          SparkSession.clearDefaultSession()
        }
        session.stop()
        session = null
      }
      if (baseDir != null) {
        shutdownMetastore()
        FileUtils.deleteDirectory(baseDir)
        baseDir = null
      }
    } finally {
      super.afterAll()
    }
  }
}
