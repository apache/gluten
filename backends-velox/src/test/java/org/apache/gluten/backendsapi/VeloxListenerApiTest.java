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
package org.apache.gluten.backendsapi;

import org.apache.gluten.backendsapi.velox.VeloxListenerApi;
import org.apache.gluten.config.GlutenConfig;
import org.apache.gluten.config.GlutenCoreConfig;
import org.apache.gluten.exception.GlutenException;

import org.apache.spark.SparkConf;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;

import scala.collection.JavaConverters;
import scala.collection.immutable.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class VeloxListenerApiTest {

  @Test
  public void testParseByteConfig() {
    SparkConf conf = new SparkConf();
    // Use conf string to prevent VeloxConfig object initialization.
    conf.set("spark.gluten.sql.columnar.backend.velox.filePreloadThreshold", "50MB");

    Map<String, String> parsed = VeloxListenerApi.parseConf(conf, false);
    assertEquals(
        "52428800",
        parsed.get("spark.gluten.sql.columnar.backend.velox.filePreloadThreshold").get());
  }

  @Test
  public void testParseDriverMemoryOverhead() {
    final String overheadKey = GlutenCoreConfig.COLUMNAR_OVERHEAD_SIZE_IN_BYTES().key();
    final String ratioKey = GlutenConfig.MEMORY_MANAGER_CAPACITY_RATIO().key();
    final long mib = 1024L * 1024;
    final SparkConf conf =
        new SparkConf(false)
            .setMaster("yarn")
            .set("spark.submit.deployMode", "cluster")
            .set("spark.driver.memoryOverhead", "512")
            .set(overheadKey, Long.toString(4096 * mib))
            .set(ratioKey, "0.5");
    final SparkConf original = conf.clone();

    final Map<String, String> driverConf = VeloxListenerApi.parseConf(conf, true);
    assertEquals(Long.toString(512 * mib), driverConf.apply(overheadKey));
    assertEquals("0.5", driverConf.apply(ratioKey));
    assertEquals(
        original.get(overheadKey), VeloxListenerApi.parseConf(conf, false).apply(overheadKey));
    final SparkConf clientConf = conf.clone().set("spark.submit.deployMode", "client");
    assertEquals(
        driverConf.apply(overheadKey),
        VeloxListenerApi.parseConf(clientConf, true).apply(overheadKey));
    final SparkConf localConf = clientConf.clone().setMaster("local[2]");
    assertEquals(
        driverConf.apply(overheadKey),
        VeloxListenerApi.parseConf(localConf, true).apply(overheadKey));
    assertEquals(
        new HashSet<>(Arrays.asList(original.getAll())),
        new HashSet<>(Arrays.asList(conf.getAll())));

    final SparkConf yarnConf =
        conf.clone().remove("spark.driver.memoryOverhead").set("spark.driver.memory", "1g");
    assertEquals(
        Long.toString(384 * mib), VeloxListenerApi.parseConf(yarnConf, true).apply(overheadKey));
    yarnConf.set("spark.driver.memoryOverheadFactor", "0.5");
    assertEquals(
        Long.toString(512 * mib), VeloxListenerApi.parseConf(yarnConf, true).apply(overheadKey));
    yarnConf.set("spark.driver.minMemoryOverhead", "640m");
    assertEquals(
        Long.toString(640 * mib), VeloxListenerApi.parseConf(yarnConf, true).apply(overheadKey));

    final SparkConf zeroOverhead = conf.clone().set("spark.driver.memoryOverhead", "0");
    final Map<String, String> zeroDriverConf = VeloxListenerApi.parseConf(zeroOverhead, true);
    assertEquals("0", zeroDriverConf.apply(overheadKey));
    assertEquals(original.get(ratioKey), zeroDriverConf.apply(ratioKey));
  }

  // Library file names are platform specific (.so on Linux, .dylib on macOS).
  private static final String CORE = System.mapLibraryName("gluten");
  private static final String BACKEND = System.mapLibraryName("velox");

  private static String inDir(String name) {
    return new File("/opt/gluten", name).getPath();
  }

  @Test
  public void testLibPathLoadsCoreLibraryFirst() {
    assertEquals(
        Arrays.asList(inDir(CORE), inDir(BACKEND)),
        JavaConverters.seqAsJavaList(VeloxListenerApi.libPathsToLoad(inDir(BACKEND), "gluten")));
  }

  @Test
  public void testLibPathPointingAtCoreLibraryLoadsItOnce() {
    assertEquals(
        Arrays.asList(inDir(CORE)),
        JavaConverters.seqAsJavaList(VeloxListenerApi.libPathsToLoad(inDir(CORE), "gluten")));
  }

  @Test
  public void testRelativeLibPathLoadsCoreLibraryFromSameDirectory() {
    assertEquals(
        Arrays.asList(CORE, BACKEND),
        JavaConverters.seqAsJavaList(VeloxListenerApi.libPathsToLoad(BACKEND, "gluten")));
  }

  @Test
  public void testMissingCoreLibraryNamesLibnameConf() throws Exception {
    Path dir = Files.createTempDirectory("gluten-libpath");
    File backend = Files.createFile(dir.resolve(BACKEND)).toFile();
    GlutenException e =
        assertThrows(
            GlutenException.class,
            () -> VeloxListenerApi.checkedLibPathsToLoad(backend.getPath(), "gluten"));
    assertTrue(e.getMessage(), e.getMessage().contains("spark.gluten.sql.columnar.libname"));
  }
}
