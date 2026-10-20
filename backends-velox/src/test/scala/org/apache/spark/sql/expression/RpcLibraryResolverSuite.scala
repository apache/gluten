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
package org.apache.spark.sql.expression

import org.apache.gluten.backendsapi.velox.VeloxBackendSettings
import org.apache.gluten.jni.JniWorkspace

import org.apache.spark.{SparkConf, SparkContext, SparkFiles}
import org.apache.spark.util.Utils

import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.io.{File, FileOutputStream}
import java.nio.file.Files
import java.util.zip.{ZipEntry, ZipOutputStream}

import scala.collection.JavaConverters.asScalaIteratorConverter

class RpcLibraryResolverSuite extends AnyFunSuite with BeforeAndAfterAll {
  private var sc: SparkContext = _
  private var dir: File = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    dir = Utils.createTempDir()
    JniWorkspace.initializeDefault(() => Utils.createTempDir().getAbsolutePath)
    sc = new SparkContext(new SparkConf().setMaster("local[1]").setAppName(getClass.getSimpleName))
  }

  override def afterAll(): Unit = {
    try {
      if (sc != null) {
        sc.stop()
      }
      Utils.deleteRecursively(dir)
    } finally {
      super.afterAll()
    }
  }

  private def library(parent: File, name: String): File = {
    parent.mkdirs()
    val file = new File(parent, name)
    Files.write(file.toPath, Array[Byte](0x7f, 'E', 'L', 'F'))
    file
  }

  private def zipDirectory(source: File, zip: File): Unit = {
    val out = new ZipOutputStream(new FileOutputStream(zip))
    try {
      Files.walk(source.toPath).iterator().asScala.filter(Files.isRegularFile(_)).foreach {
        path =>
          out.putNextEntry(new ZipEntry(source.toPath.relativize(path).toString))
          Files.copy(path, out)
          out.closeEntry()
      }
    } finally {
      out.close()
    }
  }

  private def resolve(paths: String, isDriver: Boolean, extra: (String, String)*): Seq[String] = {
    val conf = sc.getConf.clone()
    conf.set(VeloxBackendSettings.GLUTEN_VELOX_RPC_LIB_PATHS, paths)
    extra.foreach { case (k, v) => conf.set(k, v) }
    RpcLibraryResolver.resolveRpcConf(conf, isDriver)
    conf.get(VeloxBackendSettings.GLUTEN_VELOX_INTERNAL_RPC_LIB_PATHS).split(",").toSeq
  }

  test("an absolute file URI is copied into the JNI workspace") {
    val lib = library(new File(dir, "abs"), "librpc_abs.so")
    val resolved = resolve(lib.toURI.toString, isDriver = false)
    assert(resolved == Seq(new File(JniWorkspace.getDefault.getWorkDir, "librpc_abs.so").toString))
    assert(new File(resolved.head).isFile)
  }

  test("a plain absolute path, with no scheme, is taken as a shipped file name") {
    // As for UDF libraries: only a path with a scheme is fetched. This pins that behavior.
    val lib = library(new File(dir, "plain"), "librpc_plain.so")
    val resolved = resolve(lib.getAbsolutePath, isDriver = true)
    assert(resolved == Seq(new File(SparkFiles.getRootDirectory(), lib.getAbsolutePath).toString))
  }

  test("a name shipped with --files resolves under SparkFiles, in the given order") {
    val first = library(new File(dir, "files"), "librpc_first.so")
    val second = library(new File(dir, "files"), "librpc_second.so")
    sc.addFile(first.getAbsolutePath)
    sc.addFile(second.getAbsolutePath)
    val resolved = resolve("librpc_second.so,librpc_first.so", isDriver = false)
    assert(resolved.map(new File(_).getName) == Seq("librpc_second.so", "librpc_first.so"))
    resolved.foreach(p => assert(new File(p).isFile, p))
    assert(resolved.forall(_.startsWith(new File(SparkFiles.getRootDirectory()).toString)))
  }

  test("an archive shipped with --archives resolves to every library inside it") {
    val content = new File(dir, "archive-content")
    library(content, "librpc_a.so")
    library(new File(content, "sub"), "librpc_b.so")
    library(content, "README.txt")
    val zip = new File(dir, "rpc_libs.zip")
    zipDirectory(content, zip)
    sc.addArchive(zip.getAbsolutePath)
    val resolved = resolve("rpc_libs.zip", isDriver = false)
    assert(resolved.map(new File(_).getName).sorted == Seq("librpc_a.so", "librpc_b.so"))
    resolved.foreach(p => assert(new File(p).isFile, p))
  }

  test("an absolute archive URI is unpacked into the JNI workspace") {
    val content = new File(dir, "abs-archive-content")
    library(content, "librpc_c.so")
    val zip = new File(dir, "rpc_abs_libs.zip")
    zipDirectory(content, zip)
    val resolved = resolve(zip.toURI.toString, isDriver = false)
    assert(resolved.map(new File(_).getName) == Seq("librpc_c.so"))
    assert(resolved.head.startsWith(JniWorkspace.getDefault.getWorkDir))
  }

  test("the driver key overrides the common key on the driver only") {
    val common = library(new File(dir, "common"), "librpc_common.so")
    val driver = library(new File(dir, "driver"), "librpc_driver.so")
    val driverKey = VeloxBackendSettings.GLUTEN_VELOX_DRIVER_RPC_LIB_PATHS -> driver.toURI.toString
    assert(
      resolve(common.toURI.toString, isDriver = true, driverKey).map(new File(_).getName) ==
        Seq("librpc_driver.so"))
    assert(
      resolve(common.toURI.toString, isDriver = false, driverKey).map(new File(_).getName) ==
        Seq("librpc_common.so"))
  }

  test("nothing is set when no paths are configured") {
    val conf = sc.getConf.clone()
    RpcLibraryResolver.resolveRpcConf(conf, isDriver = true)
    assert(!conf.contains(VeloxBackendSettings.GLUTEN_VELOX_INTERNAL_RPC_LIB_PATHS))
  }
}
