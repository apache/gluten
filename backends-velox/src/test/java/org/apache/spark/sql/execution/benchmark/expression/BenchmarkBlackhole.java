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
package org.apache.spark.sql.execution.benchmark.expression;

import java.lang.management.ManagementFactory;
import java.util.List;

/**
 * Consumes JVM expression results without boxing, escaping or materializing output rows.
 *
 * <p>The empty methods only act as a blackhole when HotSpot is started with the compile command
 * below (JDK 17 or later). Timed runs fail fast without it, because the JIT could otherwise remove
 * the measured expression as dead code.
 */
public final class BenchmarkBlackhole {
  public static final String UNLOCK = "-XX:+UnlockExperimentalVMOptions";
  public static final String COMMAND =
      "-XX:CompileCommand=blackhole,"
          + "org.apache.spark.sql.execution.benchmark.expression.BenchmarkBlackhole::consume";

  private BenchmarkBlackhole() {}

  public static void requireEnabled() {
    requireEnabled(
        System.getProperty("java.vm.name", ""),
        System.getProperty("java.specification.version"),
        ManagementFactory.getRuntimeMXBean().getInputArguments());
  }

  static void requireEnabled(String vmName, String javaVersion, List<String> arguments) {
    if (!vmName.contains("OpenJDK") && !vmName.contains("HotSpot")) {
      throw new IllegalStateException("Timed expression benchmarks require a HotSpot JVM");
    }
    final int majorVersion;
    try {
      majorVersion =
          Integer.parseInt(
              javaVersion != null && javaVersion.startsWith("1.")
                  ? javaVersion.substring(2)
                  : javaVersion);
    } catch (NumberFormatException e) {
      throw new IllegalStateException("Unrecognized Java specification version: " + javaVersion, e);
    }
    if (majorVersion < 17) {
      throw new IllegalStateException(
          "Timed expression benchmarks require JDK 17 or later; found " + javaVersion);
    }
    if (!arguments.contains(UNLOCK) || !arguments.contains(COMMAND)) {
      throw new IllegalStateException(
          "Timed expression benchmarks require JVM arguments: " + UNLOCK + " " + COMMAND);
    }
  }

  public static void consume(boolean isNull, boolean value) {}

  public static void consume(boolean isNull, byte value) {}

  public static void consume(boolean isNull, short value) {}

  public static void consume(boolean isNull, int value) {}

  public static void consume(boolean isNull, long value) {}

  public static void consume(boolean isNull, float value) {}

  public static void consume(boolean isNull, double value) {}

  // Binary, decimal and complex values.
  public static void consume(boolean isNull, Object value) {}

  // Strings are consumed by representation so the JVM does not need to copy them.
  public static void consume(boolean isNull, Object base, long offset, int size) {}
}
