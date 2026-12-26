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
package org.apache.gluten.table.runtime.stream.custom;

import org.apache.gluten.streaming.api.operators.GlutenOneInputOperatorFactory;
import org.apache.gluten.streaming.api.operators.GlutenOperator;
import org.apache.gluten.streaming.api.operators.GlutenStreamSource;
import org.apache.gluten.table.runtime.operators.GlutenStreamingFileWriterOperator;
import org.apache.gluten.table.runtime.stream.common.Velox4jEnvironment;
import org.apache.gluten.util.ReflectUtils;

import io.github.zhztheplayer.velox4j.connector.PulsarTableHandle;
import io.github.zhztheplayer.velox4j.plan.FilterNode;
import io.github.zhztheplayer.velox4j.plan.PlanNode;
import io.github.zhztheplayer.velox4j.plan.ProjectNode;
import io.github.zhztheplayer.velox4j.plan.TableScanNode;

import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.dag.Transformation;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.SimpleOperatorFactory;
import org.apache.flink.streaming.api.transformations.LegacySourceTransformation;
import org.apache.flink.streaming.api.transformations.OneInputTransformation;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.SqlDialect;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.api.internal.TableEnvironmentImpl;
import org.apache.flink.table.catalog.hive.HiveCatalog;
import org.apache.flink.table.catalog.hive.HiveTestUtils;
import org.apache.flink.table.operations.ModifyOperation;
import org.apache.flink.table.operations.Operation;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PulsarToHiveE2ETest {

  private static final String EXTERNAL_SERVICE_URL = System.getenv("PULSAR_E2E_SERVICE_URL");
  private static final String EXTERNAL_ADMIN_URL = System.getenv("PULSAR_E2E_ADMIN_URL");
  private static final String PULSAR_HOME =
      System.getProperty("pulsar.home", System.getenv("PULSAR_HOME"));
  private static final String VELOX_SOURCE_SINK_FACTORY_SERVICE =
      "META-INF/services/org.apache.gluten.velox.VeloxSourceSinkFactory";
  @TempDir static Path pulsarDataDir;
  private static Process pulsar;
  private static Path pulsarLog;
  private static int brokerPort;
  private static int adminPort;

  @BeforeAll
  static void startPulsar() throws Exception {
    Velox4jEnvironment.initializeOnce();
    if ((EXTERNAL_SERVICE_URL != null && EXTERNAL_SERVICE_URL.isBlank())
        || (EXTERNAL_ADMIN_URL != null && EXTERNAL_ADMIN_URL.isBlank())) {
      throw new IllegalArgumentException("Pulsar E2E URLs must not be blank");
    }
    if ((EXTERNAL_SERVICE_URL == null) != (EXTERNAL_ADMIN_URL == null)) {
      throw new IllegalArgumentException(
          "Set both PULSAR_E2E_SERVICE_URL and PULSAR_E2E_ADMIN_URL");
    }
    if (EXTERNAL_SERVICE_URL == null) {
      if (PULSAR_HOME == null || PULSAR_HOME.isBlank()) {
        throw new IllegalStateException("Set PULSAR_HOME to a Pulsar 3.2 distribution");
      }
      Path home = Path.of(PULSAR_HOME).toAbsolutePath();
      Path binary = home.resolve("bin/pulsar");
      Path sourceConfig = home.resolve("conf/standalone.conf");
      if (!Files.isExecutable(binary) || !Files.isRegularFile(sourceConfig)) {
        throw new IllegalStateException(
            "PULSAR_HOME must contain bin/pulsar and conf/standalone.conf: " + home);
      }
      brokerPort = freePort();
      adminPort = freePort();
      int zkPort = freePort();
      int bkPort = freePort();
      Path zkDir = Files.createDirectories(pulsarDataDir.resolve("zookeeper"));
      Path bkDir = Files.createDirectories(pulsarDataDir.resolve("bookkeeper"));
      Properties config = new Properties();
      try (java.io.InputStream input = Files.newInputStream(sourceConfig)) {
        config.load(input);
      }
      config.setProperty("brokerServicePort", String.valueOf(brokerPort));
      config.setProperty("webServicePort", String.valueOf(adminPort));
      config.setProperty("advertisedAddress", "127.0.0.1");
      Path configFile = pulsarDataDir.resolve("standalone.conf");
      try (java.io.OutputStream output = Files.newOutputStream(configFile)) {
        config.store(output, "PulsarToHiveE2ETest");
      }
      pulsarLog = pulsarDataDir.resolve("pulsar.log");
      ProcessBuilder builder =
          new ProcessBuilder(
                  binary.toString(),
                  "standalone",
                  "--config",
                  configFile.toString(),
                  "--zookeeper-port",
                  String.valueOf(zkPort),
                  "--bookkeeper-port",
                  String.valueOf(bkPort),
                  "--zookeeper-dir",
                  zkDir.toString(),
                  "--bookkeeper-dir",
                  bkDir.toString(),
                  "--advertised-address",
                  "127.0.0.1",
                  "--no-functions-worker",
                  "--no-stream-storage")
              .directory(home.toFile())
              .redirectErrorStream(true)
              .redirectOutput(pulsarLog.toFile());
      builder.environment().put("PULSAR_HOME", home.toString());
      pulsar = builder.start();
      waitForPulsar();
    }
  }

  @AfterAll
  static void stopPulsar() throws Exception {
    if (pulsar != null) {
      pulsar.destroy();
      if (!pulsar.waitFor(30, TimeUnit.SECONDS)) {
        pulsar.destroyForcibly();
        pulsar.waitFor(10, TimeUnit.SECONDS);
      }
    }
  }

  private static void waitForPulsar() throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (System.nanoTime() < deadline && pulsar.isAlive()) {
      try {
        HttpURLConnection connection =
            (HttpURLConnection)
                new URL(adminUrl() + "/admin/v2/namespaces/public").openConnection();
        connection.setConnectTimeout(500);
        connection.setReadTimeout(500);
        if (connection.getResponseCode() == 200
            && new String(connection.getInputStream().readAllBytes(), StandardCharsets.UTF_8)
                .contains("public/default")) {
          connection.disconnect();
          return;
        }
        connection.disconnect();
      } catch (IOException ignored) {
        // The broker has not finished starting.
      }
      Thread.sleep(200);
    }
    throw new IllegalStateException(
        "Pulsar standalone failed to start: " + Files.readString(pulsarLog));
  }

  private static int freePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  private static String serviceUrl() {
    return EXTERNAL_SERVICE_URL == null ? "pulsar://127.0.0.1:" + brokerPort : EXTERNAL_SERVICE_URL;
  }

  private static String fullTopic(String topic) {
    return "persistent://public/default/" + topic;
  }

  private static String adminUrl() {
    return EXTERNAL_ADMIN_URL == null ? "http://127.0.0.1:" + adminPort : EXTERNAL_ADMIN_URL;
  }

  private static void publish(String topic, String... values) throws Exception {
    try {
      try (PulsarClient client = PulsarClient.builder().serviceUrl(serviceUrl()).build();
          Producer<byte[]> producer = client.newProducer(Schema.BYTES).topic(topic).create()) {
        for (String value : values) {
          producer.send(value.getBytes(StandardCharsets.UTF_8));
        }
      }
    } catch (Exception e) {
      String brokerLog = pulsarLog == null ? "" : Files.readString(pulsarLog);
      throw new IllegalStateException("Pulsar publish failed. Broker log:\n" + brokerLog, e);
    }
  }

  @Test
  void testInsertFromPulsarToHive(@TempDir Path tempDir) throws Exception {
    String topic = "pulsar_to_hive_" + UUID.randomUUID().toString().replace("-", "");
    publish(
        topic,
        "{\"id\":1,\"name\":\"alice\"}",
        "{\"id\":2,\"name\":\"bob\"}",
        "{\"id\":3,\"name\":\"carol\"}");

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    env.enableCheckpointing(500);
    StreamTableEnvironment tEnv =
        StreamTableEnvironment.create(
            env, EnvironmentSettings.newInstance().inStreamingMode().build());

    createPulsarSource(tEnv, topic);
    Path sinkPath = tempDir.resolve("hive_sink");
    createHiveCatalogAndSink(tEnv, sinkPath);

    String insertSql =
        "INSERT INTO hive_catalog.`default`.hive_sink "
            + "SELECT id, name FROM default_catalog.default_database.pulsar_source";
    assertHiveSinkOffloadedToNative(tEnv, insertSql);
    TableResult insertResult = executeSqlWithoutVeloxSourceSinkFactories(tEnv, insertSql);
    JobClient jobClient = insertResult.getJobClient().orElseThrow();
    cancelAfterOutput(
        jobClient,
        () ->
            Files.isDirectory(sinkPath)
                && readHiveTextRows(sinkPath).containsAll(List.of("1,alice", "2,bob", "3,carol")));

    assertThat(readHiveTextRows(sinkPath)).containsExactlyInAnyOrder("1,alice", "2,bob", "3,carol");
  }

  @Test
  void testNativePulsarToHiveExecution(@TempDir Path tempDir) throws Exception {
    Velox4jEnvironment.initializeOnce();
    String topic = "native_pulsar_to_hive_" + UUID.randomUUID().toString().replace("-", "");
    publish(
        topic,
        "{\"id\":1,\"name\":\"alice\"}",
        "{\"id\":2,\"name\":\"bob\"}",
        "{\"id\":3,\"name\":\"carol\"}");

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    env.enableCheckpointing(500);
    env.setRestartStrategy(RestartStrategies.noRestart());
    StreamTableEnvironment tEnv =
        StreamTableEnvironment.create(
            env, EnvironmentSettings.newInstance().inStreamingMode().build());
    createPulsarSource(tEnv, topic);
    Path sinkPath = tempDir.resolve("native_hive_sink");
    createHiveParquetCatalogAndSink(tEnv, sinkPath);

    String insertSql =
        "INSERT INTO hive_catalog.`default`.hive_sink "
            + "SELECT id + 10 AS id, name "
            + "FROM default_catalog.default_database.pulsar_source WHERE id >= 2";
    List<Transformation<?>> plan = translateInsert(tEnv, insertSql);
    assertThat(plan.stream().anyMatch(PulsarToHiveE2ETest::containsNativePulsarSource)).isTrue();
    assertThat(plan.stream().anyMatch(PulsarToHiveE2ETest::containsNativeHiveSink)).isTrue();
    assertThat(plan.stream().anyMatch(PulsarToHiveE2ETest::containsNativeProjectAndFilter))
        .isTrue();

    JobClient jobClient = tEnv.executeSql(insertSql).getJobClient().orElseThrow();
    cancelAfterOutput(
        jobClient,
        () ->
            Files.isDirectory(sinkPath)
                && readHiveParquetIdAndNameRows(sinkPath)
                    .containsAll(List.of("12,bob", "13,carol")));
    assertThat(readHiveParquetIdAndNameRows(sinkPath))
        .containsExactlyInAnyOrder("12,bob", "13,carol");
  }

  @Test
  void testTypeCompatAndIgnoreParseErrors(@TempDir Path tempDir) throws Exception {
    String topic = "pulsar_type_compat_" + UUID.randomUUID().toString().replace("-", "");
    String validJson =
        "{\"c_boolean\":true,\"c_tinyint\":1,\"c_smallint\":2,\"c_int\":3,"
            + "\"c_bigint\":4,\"c_float\":1.5,\"c_double\":2.5,"
            + "\"c_decimal\":123456.789012,\"c_char\":\"abcdefgh\","
            + "\"c_varchar\":\"hello-varchar\",\"c_string\":\"hello-string\","
            + "\"c_varbinary\":\"AQIDBA==\",\"c_date\":\"2025-09-23\","
            + "\"c_time\":\"07:57:11.884\","
            + "\"c_timestamp\":\"2025-09-23 07:57:11.884\","
            + "\"c_timestamp_ltz\":\"2025-09-23 07:57:11.884\","
            + "\"c_array_int\":[1,null,3],\"c_array_string\":[\"a\",\"b\",\"c\"],"
            + "\"c_map_string_int\":{\"k1\":10,\"k2\":20},"
            + "\"c_row\":{\"id\":1000,\"name\":\"nexmark\",\"score\":99.9,"
            + "\"ts\":\"2025-09-23 07:57:11.884\"},"
            + "\"c_array_row\":[{\"a\":1,\"b\":\"x\"},null,{\"a\":2,\"b\":\"y\"}],"
            + "\"c_nested\":{\"groupA\":[{\"id\":1000,\"attrs\":{"
            + "\"7\":{\"score\":99.9,\"flags\":[1,2]},"
            + "\"8\":{\"score\":88.5,\"flags\":[]}}}]},"
            + "\"dt\":\"2025-09-23\"}";
    publish(topic, validJson, "{\"c_boolean\":true,\"c_tinyint\":\"bad\"}");

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    env.enableCheckpointing(500);
    StreamTableEnvironment tEnv =
        StreamTableEnvironment.create(
            env, EnvironmentSettings.newInstance().inStreamingMode().build());
    tEnv.getConfig().setLocalTimeZone(ZoneId.of("UTC"));
    createTypeCompatPulsarSource(tEnv, topic, "pulsar_type_compat_source", true);
    createTypeCompatPulsarSource(tEnv, topic, "pulsar_type_compat_native_source", true);
    Path sinkPath = tempDir.resolve("type_compat_hive_sink");
    createTypeCompatHiveSink(tEnv, sinkPath);

    String insertSql =
        "INSERT INTO hive_catalog.`default`.type_compat_hive_sink "
            + "SELECT * "
            + "FROM default_catalog.default_database.pulsar_type_compat_source";
    String nativePlanSql =
        insertSql.replace("pulsar_type_compat_source", "pulsar_type_compat_native_source");
    assertThat(
            translateInsert(tEnv, nativePlanSql).stream()
                .anyMatch(node -> containsNativePulsarParseErrorOption(node, "true")))
        .as("Native Pulsar source should receive json.ignore-parse-errors=true")
        .isTrue();
    TableResult result = executeSqlWithoutVeloxSourceSinkFactories(tEnv, insertSql);
    JobClient jobClient = result.getJobClient().orElseThrow();
    CompletableFuture<?> jobResult = jobClient.getJobExecutionResult();
    List<Group> rows;
    try {
      rows =
          waitForHiveParquetRowCount(
              jobResult, sinkPath, sinkPath.resolve("dt=2025-09-23/_SUCCESS"), 2);
    } finally {
      if (!jobResult.isDone()) {
        jobClient.cancel().get(30, TimeUnit.SECONDS);
      }
      jobResult.handle((ignored, failure) -> null).get(30, TimeUnit.SECONDS);
    }

    assertThat(sinkPath.resolve("dt=2025-09-23")).isDirectory();
    assertThat(rows).hasSize(2);
    List<Group> validRows =
        rows.stream()
            .filter(candidate -> candidate.getFieldRepetitionCount("c_tinyint") == 1)
            .collect(java.util.stream.Collectors.toList());
    assertThat(validRows).hasSize(1);
    Group row = validRows.get(0);
    assertThat(row.getBoolean("c_boolean", 0)).isTrue();
    assertThat(row.getInteger("c_tinyint", 0)).isEqualTo(1);
    assertThat(row.getInteger("c_smallint", 0)).isEqualTo(2);
    assertThat(row.getInteger("c_int", 0)).isEqualTo(3);
    assertThat(row.getLong("c_bigint", 0)).isEqualTo(4L);
    assertThat(row.getFloat("c_float", 0)).isEqualTo(1.5f);
    assertThat(row.getDouble("c_double", 0)).isEqualTo(2.5d);
    assertThat(new BigInteger(row.getBinary("c_decimal", 0).getBytes()))
        .isEqualTo(BigInteger.valueOf(123456789012L));
    assertThat(row.getBinary("c_char", 0).toStringUsingUTF8()).isEqualTo("abcdefgh");
    assertThat(row.getBinary("c_varchar", 0).toStringUsingUTF8()).isEqualTo("hello-varchar");
    assertThat(row.getBinary("c_string", 0).toStringUsingUTF8()).isEqualTo("hello-string");
    assertThat(row.getBinary("c_varbinary", 0).getBytes()).containsExactly(1, 2, 3, 4);
    assertThat(row.getInteger("c_date", 0))
        .isEqualTo((int) LocalDate.parse("2025-09-23").toEpochDay());
    assertThat(row.getBinary("c_time", 0).toStringUsingUTF8()).isEqualTo("07:57:11.884");
    LocalDateTime expectedTimestamp = LocalDateTime.parse("2025-09-23T07:57:11.884");
    assertThat(readInt96Timestamp(row, "c_timestamp")).isEqualTo(expectedTimestamp);
    assertThat(readInt96Timestamp(row, "c_timestamp_ltz")).isEqualTo(expectedTimestamp);
    assertThat(readIntArray(row.getGroup("c_array_int", 0))).containsExactly(1, null, 3);
    assertThat(readStringArray(row.getGroup("c_array_string", 0))).containsExactly("a", "b", "c");
    assertThat(readStringIntMap(row.getGroup("c_map_string_int", 0)))
        .containsExactlyInAnyOrderEntriesOf(Map.of("k1", 10, "k2", 20));
    Group nestedRow = row.getGroup("c_row", 0);
    assertThat(nestedRow.getLong("id", 0)).isEqualTo(1000L);
    assertThat(nestedRow.getBinary("name", 0).toStringUsingUTF8()).isEqualTo("nexmark");
    assertThat(nestedRow.getDouble("score", 0)).isEqualTo(99.9d);
    assertThat(readInt96Timestamp(nestedRow, "ts")).isEqualTo(expectedTimestamp);
    assertThat(readRowArray(row.getGroup("c_array_row", 0))).containsExactly("1,x", null, "2,y");
    assertNestedMap(row.getGroup("c_nested", 0));

    Group parseErrorRow =
        rows.stream().filter(candidate -> candidate != row).findFirst().orElseThrow();
    assertThat(parseErrorRow.getBoolean("c_boolean", 0)).isTrue();
    for (String field :
        List.of(
            "c_tinyint",
            "c_smallint",
            "c_int",
            "c_bigint",
            "c_float",
            "c_double",
            "c_decimal",
            "c_char",
            "c_varchar",
            "c_string",
            "c_varbinary",
            "c_date",
            "c_time",
            "c_timestamp",
            "c_timestamp_ltz",
            "c_array_int",
            "c_array_string",
            "c_map_string_int",
            "c_row",
            "c_array_row",
            "c_nested")) {
      assertThat(parseErrorRow.getFieldRepetitionCount(field)).as(field).isZero();
    }
  }

  @Test
  void testTypeCompatParseErrorsFailJob(@TempDir Path tempDir) throws Exception {
    String topic = "pulsar_type_compat_strict_" + UUID.randomUUID().toString().replace("-", "");
    publish(topic, "{\"c_boolean\":true,\"c_tinyint\":\"bad\"}");

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    StreamTableEnvironment tEnv =
        StreamTableEnvironment.create(
            env, EnvironmentSettings.newInstance().inStreamingMode().build());
    createTypeCompatPulsarSource(tEnv, topic, "pulsar_type_compat_source", false);
    createTypeCompatPulsarSource(tEnv, topic, "pulsar_type_compat_native_source", false);
    createTypeCompatHiveSink(tEnv, tempDir.resolve("type_compat_hive_sink"));

    String insertSql =
        "INSERT INTO hive_catalog.`default`.type_compat_hive_sink "
            + "SELECT * FROM default_catalog.default_database.pulsar_type_compat_source";
    String nativePlanSql =
        insertSql.replace("pulsar_type_compat_source", "pulsar_type_compat_native_source");
    assertThat(
            translateInsert(tEnv, nativePlanSql).stream()
                .anyMatch(node -> containsNativePulsarParseErrorOption(node, "false")))
        .as("Native Pulsar source should receive json.ignore-parse-errors=false")
        .isTrue();
    TableResult result = executeSqlWithoutVeloxSourceSinkFactories(tEnv, insertSql);
    assertThatThrownBy(
            () ->
                result
                    .getJobClient()
                    .orElseThrow()
                    .getJobExecutionResult()
                    .get(60000, TimeUnit.MILLISECONDS))
        .isInstanceOf(ExecutionException.class)
        .hasStackTraceContaining("bad");
  }

  @Test
  void testCommitHivePartitionWithProcessTime(@TempDir Path tempDir) throws Exception {
    testCommitHivePartition(tempDir, "process-time");
  }

  @Test
  void testCommitHivePartitionWithPartitionTime(@TempDir Path tempDir) throws Exception {
    testCommitHivePartition(tempDir, "partition-time");
  }

  private void testCommitHivePartition(Path tempDir, String partitionCommitTrigger)
      throws Exception {
    String topic =
        "pulsar_to_partitioned_hive_"
            + partitionCommitTrigger.replace("-", "_")
            + "_"
            + UUID.randomUUID().toString().replace("-", "");
    publish(
        topic,
        "{\"id\":1,\"name\":\"alice\",\"dt\":\"2026-06-29\",\"hm\":\"10:00\",\"event_time\":\"2026-06-29 10:00:00\"}",
        "{\"id\":2,\"name\":\"bob\",\"dt\":\"2026-06-29\",\"hm\":\"10:00\",\"event_time\":\"2026-06-29 10:00:00\"}",
        "{\"id\":3,\"name\":\"carol\",\"dt\":\"2026-06-29\",\"hm\":\"10:01\",\"event_time\":\"2026-06-29 10:01:00\"}");
    if ("partition-time".equals(partitionCommitTrigger)) {
      publish(
          topic,
          "{\"id\":4,\"name\":\"watermark\",\"dt\":\"2026-06-29\",\"hm\":\"10:02\",\"event_time\":\"2026-06-29 10:02:00\"}");
    }

    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    env.enableCheckpointing(500);
    StreamTableEnvironment tEnv =
        StreamTableEnvironment.create(
            env, EnvironmentSettings.newInstance().inStreamingMode().build());

    createPartitionedPulsarSource(tEnv, topic, "partition-time".equals(partitionCommitTrigger));
    Path sinkPath = tempDir.resolve("partitioned_hive_sink");
    createHiveCatalogAndPartitionedSink(tEnv, sinkPath, partitionCommitTrigger);

    TableResult insertResult =
        executeSqlWithoutVeloxSourceSinkFactories(
            tEnv,
            "INSERT INTO hive_catalog.`default`.partitioned_hive_sink "
                + "SELECT id, name, dt, hm FROM default_catalog.default_database.pulsar_source "
                + "WHERE id <= 3");
    JobClient jobClient = insertResult.getJobClient().orElseThrow();
    cancelAfterOutput(
        jobClient,
        () -> {
          assertCommittedPartitions(tEnv);
          assertCommittedPartition(sinkPath, "2026-06-29", "10:00");
          assertCommittedPartition(sinkPath, "2026-06-29", "10:01");
          return readHiveTextRows(sinkPath).containsAll(List.of("1,alice", "2,bob", "3,carol"));
        });

    assertThat(readHiveTextRows(sinkPath)).containsExactlyInAnyOrder("1,alice", "2,bob", "3,carol");
    assertCommittedPartitions(tEnv);
    assertCommittedPartition(sinkPath, "2026-06-29", "10:00");
    assertCommittedPartition(sinkPath, "2026-06-29", "10:01");
    assertThat(readHiveTextRows(partitionPath(sinkPath, "2026-06-29", "10:00")))
        .containsExactlyInAnyOrder("1,alice", "2,bob");
    assertThat(readHiveTextRows(partitionPath(sinkPath, "2026-06-29", "10:01")))
        .containsExactly("3,carol");
  }

  private void createTypeCompatPulsarSource(
      StreamTableEnvironment tEnv, String topic, String tableName, boolean ignoreParseErrors) {
    tEnv.executeSql(
        "CREATE TABLE "
            + tableName
            + " ("
            + "c_boolean BOOLEAN,c_tinyint TINYINT,c_smallint SMALLINT,c_int INT,c_bigint BIGINT,"
            + "c_float FLOAT,c_double DOUBLE,c_decimal DECIMAL(20,6),c_char CHAR(8),"
            + "c_varchar VARCHAR(64),c_string STRING,c_varbinary BYTES,c_date DATE,"
            + "c_time STRING,c_timestamp TIMESTAMP(9),c_timestamp_ltz TIMESTAMP(9),"
            + "c_array_int ARRAY<INT>,c_array_string ARRAY<STRING>,"
            + "c_map_string_int MAP<STRING,INT>,"
            + "c_row ROW<id BIGINT,name STRING,score DOUBLE,ts TIMESTAMP(9)>,"
            + "c_array_row ARRAY<ROW<a INT,b STRING>> ,"
            + "c_nested MAP<STRING,ARRAY<ROW<id BIGINT,"
            + "attrs MAP<STRING,ROW<score DOUBLE,flags ARRAY<INT>>>>>> ,"
            + "dt STRING) WITH ("
            + "'connector'='pulsar','topics'='"
            + fullTopic(topic)
            + "','service-url'='"
            + serviceUrl()
            + "','source.subscription-name'='pulsar-type-compat-e2e',"
            + "'source.start.message-id'='earliest',"
            + "'format'='json','json.ignore-parse-errors'='"
            + ignoreParseErrors
            + "')");
  }

  private void createTypeCompatHiveSink(StreamTableEnvironment tEnv, Path sinkPath) {
    HiveCatalog hiveCatalog = HiveTestUtils.createHiveCatalog("hive_catalog", "2.3.9");
    tEnv.registerCatalog("hive_catalog", hiveCatalog);
    tEnv.useCatalog("hive_catalog");
    tEnv.getConfig().setSqlDialect(SqlDialect.HIVE);
    tEnv.executeSql(
        "CREATE TABLE type_compat_hive_sink ("
            + "c_boolean BOOLEAN,c_tinyint TINYINT,c_smallint SMALLINT,c_int INT,c_bigint BIGINT,"
            + "c_float FLOAT,c_double DOUBLE,c_decimal DECIMAL(20,6),c_char CHAR(8),"
            + "c_varchar VARCHAR(64),c_string STRING,c_varbinary BINARY,c_date DATE,"
            + "c_time STRING,c_timestamp TIMESTAMP,c_timestamp_ltz TIMESTAMP,"
            + "c_array_int ARRAY<INT>,c_array_string ARRAY<STRING>,"
            + "c_map_string_int MAP<STRING,INT>,"
            + "c_row STRUCT<id:BIGINT,name:STRING,score:DOUBLE,ts:TIMESTAMP>,"
            + "c_array_row ARRAY<STRUCT<a:INT,b:STRING>> ,"
            + "c_nested MAP<STRING,ARRAY<STRUCT<id:BIGINT,"
            + "attrs:MAP<STRING,STRUCT<score:DOUBLE,flags:ARRAY<INT>>>>>>"
            + ") PARTITIONED BY (dt STRING) STORED AS PARQUET LOCATION '"
            + sinkPath.toUri()
            + "' TBLPROPERTIES ("
            + "'sink.partition-commit.trigger'='process-time',"
            + "'sink.partition-commit.delay'='0 s',"
            + "'sink.partition-commit.policy.kind'='metastore,success-file')");
    tEnv.getConfig().setSqlDialect(SqlDialect.DEFAULT);
    tEnv.useCatalog("default_catalog");
  }

  private void createPulsarSource(StreamTableEnvironment tEnv, String topic) {
    tEnv.executeSql(
        "CREATE TABLE pulsar_source ("
            + " id INT,"
            + " name STRING"
            + ") WITH ("
            + " 'connector' = 'pulsar',"
            + " 'topics' = '"
            + fullTopic(topic)
            + "',"
            + " 'service-url' = '"
            + serviceUrl()
            + "',"
            + " 'source.subscription-name' = 'pulsar-to-hive-e2e',"
            + " 'source.start.message-id' = 'earliest',"
            + " 'format' = 'json'"
            + ")");
  }

  private void createPartitionedPulsarSource(
      StreamTableEnvironment tEnv, String topic, boolean withWatermark) {
    tEnv.executeSql(
        "CREATE TABLE pulsar_source ("
            + " id INT,"
            + " name STRING,"
            + " dt STRING,"
            + " hm STRING"
            + (withWatermark
                ? ", event_time TIMESTAMP(3), WATERMARK FOR event_time AS event_time"
                : "")
            + ") WITH ("
            + " 'connector' = 'pulsar',"
            + " 'topics' = '"
            + fullTopic(topic)
            + "',"
            + " 'service-url' = '"
            + serviceUrl()
            + "',"
            + " 'source.subscription-name' = 'pulsar-to-partitioned-hive-e2e',"
            + " 'source.start.message-id' = 'earliest',"
            + " 'format' = 'json'"
            + ")");
  }

  private void createHiveCatalogAndSink(StreamTableEnvironment tEnv, Path sinkPath) {
    HiveCatalog hiveCatalog = HiveTestUtils.createHiveCatalog("hive_catalog", "2.3.9");
    tEnv.registerCatalog("hive_catalog", hiveCatalog);

    tEnv.useCatalog("hive_catalog");
    tEnv.getConfig().setSqlDialect(SqlDialect.HIVE);
    tEnv.executeSql(
        "CREATE TABLE hive_sink (id INT, name STRING) "
            + "ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' "
            + "STORED AS TEXTFILE LOCATION '"
            + sinkPath.toUri()
            + "'");
    tEnv.getConfig().setSqlDialect(SqlDialect.DEFAULT);
    tEnv.useCatalog("default_catalog");
  }

  private void createHiveParquetCatalogAndSink(StreamTableEnvironment tEnv, Path sinkPath) {
    HiveCatalog hiveCatalog = HiveTestUtils.createHiveCatalog("hive_catalog", "2.3.9");
    tEnv.registerCatalog("hive_catalog", hiveCatalog);
    tEnv.useCatalog("hive_catalog");
    tEnv.getConfig().setSqlDialect(SqlDialect.HIVE);
    tEnv.executeSql(
        "CREATE TABLE hive_sink (id INT, name STRING) "
            + "STORED AS PARQUET LOCATION '"
            + sinkPath.toUri()
            + "'");
    tEnv.getConfig().setSqlDialect(SqlDialect.DEFAULT);
    tEnv.useCatalog("default_catalog");
  }

  private void createHiveCatalogAndPartitionedSink(
      StreamTableEnvironment tEnv, Path sinkPath, String partitionCommitTrigger) {
    HiveCatalog hiveCatalog = HiveTestUtils.createHiveCatalog("hive_catalog", "2.3.9");
    tEnv.registerCatalog("hive_catalog", hiveCatalog);

    tEnv.useCatalog("hive_catalog");
    tEnv.getConfig().setSqlDialect(SqlDialect.HIVE);
    tEnv.executeSql(
        "CREATE TABLE partitioned_hive_sink (id INT, name STRING) "
            + "PARTITIONED BY (dt STRING, hm STRING) "
            + "ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' "
            + "STORED AS TEXTFILE LOCATION '"
            + sinkPath.toUri()
            + "' "
            + "TBLPROPERTIES ("
            + " 'sink.partition-commit.trigger' = '"
            + partitionCommitTrigger
            + "',"
            + " 'sink.partition-commit.delay' = '0 s',"
            + " 'sink.partition-commit.policy.kind' = 'metastore,success-file',"
            + " 'partition.time-extractor.timestamp-pattern' = '$dt $hm:00'"
            + ")");
    tEnv.getConfig().setSqlDialect(SqlDialect.DEFAULT);
    tEnv.useCatalog("default_catalog");
  }

  private static TableResult executeSqlWithoutVeloxSourceSinkFactories(
      StreamTableEnvironment tEnv, String sql) {
    ClassLoader originalClassLoader = Thread.currentThread().getContextClassLoader();
    Thread.currentThread()
        .setContextClassLoader(new VeloxSourceSinkFactoryFilteringClassLoader(originalClassLoader));
    try {
      return tEnv.executeSql(sql);
    } finally {
      Thread.currentThread().setContextClassLoader(originalClassLoader);
    }
  }

  private static class VeloxSourceSinkFactoryFilteringClassLoader extends ClassLoader {
    private VeloxSourceSinkFactoryFilteringClassLoader(ClassLoader parent) {
      super(parent);
    }

    @Override
    public URL getResource(String name) {
      if (VELOX_SOURCE_SINK_FACTORY_SERVICE.equals(name)) {
        return null;
      }
      return super.getResource(name);
    }

    @Override
    public Enumeration<URL> getResources(String name) throws IOException {
      if (VELOX_SOURCE_SINK_FACTORY_SERVICE.equals(name)) {
        return Collections.emptyEnumeration();
      }
      return super.getResources(name);
    }
  }

  private static void cancelAfterOutput(JobClient jobClient, Callable<Boolean> outputReady)
      throws Exception {
    CompletableFuture<?> jobResult = jobClient.getJobExecutionResult();
    Throwable lastFailure = null;
    try {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
      while (System.nanoTime() < deadline) {
        if (jobResult.isDone()) {
          jobResult.get(5, TimeUnit.SECONDS);
        }
        try {
          if (outputReady.call()) {
            return;
          }
        } catch (Exception | AssertionError e) {
          lastFailure = e;
        }
        Thread.sleep(200);
      }
      throw new AssertionError("Timed out waiting for Hive output", lastFailure);
    } finally {
      if (!jobResult.isDone()) {
        jobClient.cancel().get(30, TimeUnit.SECONDS);
      }
      jobResult.handle((ignored, failure) -> null).get(30, TimeUnit.SECONDS);
    }
  }

  private static List<String> readHiveTextRows(Path sinkPath) throws Exception {
    try (java.util.stream.Stream<Path> paths = Files.walk(sinkPath)) {
      return paths
          .filter(Files::isRegularFile)
          .filter(path -> !path.getFileName().toString().startsWith("."))
          .filter(path -> !path.getFileName().toString().startsWith("_"))
          .flatMap(
              path -> {
                try {
                  return Files.lines(path, StandardCharsets.UTF_8);
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
              })
          .collect(java.util.stream.Collectors.toList());
    }
  }

  private static List<String> readHiveParquetIdAndNameRows(Path sinkPath) throws IOException {
    return readHiveParquetRows(sinkPath).stream()
        .map(row -> row.getInteger("id", 0) + "," + row.getBinary("name", 0).toStringUsingUTF8())
        .collect(java.util.stream.Collectors.toList());
  }

  private static List<Group> waitForHiveParquetRowCount(
      CompletableFuture<?> jobResult, Path sinkPath, Path commitMarker, int expectedCount)
      throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
    while (System.nanoTime() < deadline) {
      if (jobResult.isDone()) {
        jobResult.get(5, TimeUnit.SECONDS);
        throw new AssertionError("Pulsar job stopped before producing expected Hive rows");
      }
      if (Files.isDirectory(sinkPath)) {
        try {
          List<Group> rows = readHiveParquetRows(sinkPath);
          // The file can be readable while PartitionCommitter is still using Hive's
          // embedded Derby database. Wait for the final commit policy before canceling.
          if (rows.size() == expectedCount && Files.exists(commitMarker)) {
            return rows;
          }
        } catch (IOException ignored) {
          // The writer may still be finalizing a file during a checkpoint.
        }
      }
      Thread.sleep(200);
    }
    throw new AssertionError("Timed out waiting for Hive rows in " + sinkPath);
  }

  private static LocalDateTime readInt96Timestamp(Group group, String field) {
    byte[] bytes = group.getInt96(field, 0).getBytes();
    assertThat(bytes).hasSize(12);
    ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    long nanosOfDay = buffer.getLong();
    long epochDay = buffer.getInt() - 2_440_588L;
    return LocalDate.ofEpochDay(epochDay).atStartOfDay().plusNanos(nanosOfDay);
  }

  private static List<Integer> readIntArray(Group array) {
    List<Integer> values = new ArrayList<>();
    for (int i = 0; i < array.getFieldRepetitionCount("bag"); i++) {
      Group bag = array.getGroup("bag", i);
      values.add(
          bag.getFieldRepetitionCount("array_element") == 0
              ? null
              : bag.getInteger("array_element", 0));
    }
    return values;
  }

  private static List<String> readStringArray(Group array) {
    List<String> values = new ArrayList<>();
    for (int i = 0; i < array.getFieldRepetitionCount("bag"); i++) {
      Group bag = array.getGroup("bag", i);
      values.add(
          bag.getFieldRepetitionCount("array_element") == 0
              ? null
              : bag.getBinary("array_element", 0).toStringUsingUTF8());
    }
    return values;
  }

  private static Map<String, Integer> readStringIntMap(Group map) {
    Map<String, Integer> values = new HashMap<>();
    for (int i = 0; i < map.getFieldRepetitionCount("map"); i++) {
      Group entry = map.getGroup("map", i);
      String key = entry.getBinary("key", 0).toStringUsingUTF8();
      Integer value =
          entry.getFieldRepetitionCount("value") == 0 ? null : entry.getInteger("value", 0);
      values.put(key, value);
    }
    return values;
  }

  private static List<String> readRowArray(Group array) {
    List<String> values = new ArrayList<>();
    for (int i = 0; i < array.getFieldRepetitionCount("bag"); i++) {
      Group bag = array.getGroup("bag", i);
      if (bag.getFieldRepetitionCount("array_element") == 0) {
        values.add(null);
      } else {
        Group element = bag.getGroup("array_element", 0);
        values.add(
            element.getInteger("a", 0) + "," + element.getBinary("b", 0).toStringUsingUTF8());
      }
    }
    return values;
  }

  private static void assertNestedMap(Group nestedMap) {
    assertThat(nestedMap.getFieldRepetitionCount("map")).isEqualTo(1);
    Group outerEntry = nestedMap.getGroup("map", 0);
    assertThat(outerEntry.getBinary("key", 0).toStringUsingUTF8()).isEqualTo("groupA");
    Group list = outerEntry.getGroup("value", 0);
    assertThat(list.getFieldRepetitionCount("bag")).isEqualTo(1);
    Group element = list.getGroup("bag", 0).getGroup("array_element", 0);
    assertThat(element.getLong("id", 0)).isEqualTo(1000L);

    Group attrs = element.getGroup("attrs", 0);
    assertThat(attrs.getFieldRepetitionCount("map")).isEqualTo(2);
    Map<String, Group> attrValues = new HashMap<>();
    for (int i = 0; i < attrs.getFieldRepetitionCount("map"); i++) {
      Group entry = attrs.getGroup("map", i);
      attrValues.put(entry.getBinary("key", 0).toStringUsingUTF8(), entry.getGroup("value", 0));
    }
    assertThat(attrValues).containsOnlyKeys("7", "8");
    assertThat(attrValues.get("7").getDouble("score", 0)).isEqualTo(99.9d);
    assertThat(readIntArray(attrValues.get("7").getGroup("flags", 0))).containsExactly(1, 2);
    assertThat(attrValues.get("8").getDouble("score", 0)).isEqualTo(88.5d);
    assertThat(readIntArray(attrValues.get("8").getGroup("flags", 0))).isEmpty();
  }

  private static List<Group> readHiveParquetRows(Path partitionPath) throws IOException {
    assertThat(partitionPath).isDirectory();
    List<Group> rows = new ArrayList<>();
    try (java.util.stream.Stream<Path> paths = Files.walk(partitionPath)) {
      for (Path path :
          paths
              .filter(Files::isRegularFile)
              .filter(file -> !file.getFileName().toString().startsWith("."))
              .filter(file -> !file.getFileName().toString().startsWith("_"))
              .collect(java.util.stream.Collectors.toList())) {
        try (ParquetReader<Group> reader =
            new ParquetReader<>(
                new org.apache.hadoop.fs.Path(path.toUri()), new GroupReadSupport())) {
          Group row;
          while ((row = reader.read()) != null) {
            rows.add(row);
          }
        }
      }
    }
    return rows;
  }

  private static void assertCommittedPartitions(StreamTableEnvironment tEnv) throws Exception {
    tEnv.useCatalog("hive_catalog");
    List<String> partitions = new ArrayList<>();
    try (CloseableIterator<Row> rows =
        tEnv.executeSql("SHOW PARTITIONS partitioned_hive_sink").collect()) {
      while (rows.hasNext()) {
        partitions.add(String.valueOf(rows.next().getField(0)));
      }
    } finally {
      tEnv.useCatalog("default_catalog");
    }
    assertThat(partitions)
        .containsExactlyInAnyOrder("dt=2026-06-29/hm=10:00", "dt=2026-06-29/hm=10:01");
  }

  private static void assertCommittedPartition(Path sinkPath, String dt, String hm) {
    Path path = partitionPath(sinkPath, dt, hm);
    assertThat(path).isDirectory();
    assertThat(path.resolve("_SUCCESS")).exists();
  }

  private static Path partitionPath(Path sinkPath, String dt, String hm) {
    return sinkPath.resolve("dt=" + dt).resolve("hm=" + hm.replace(":", "%3A"));
  }

  private static void assertHiveSinkOffloadedToNative(StreamTableEnvironment tEnv, String insertSql)
      throws Exception {
    assertThat(
            translateInsert(tEnv, insertSql).stream()
                .anyMatch(PulsarToHiveE2ETest::containsNativeHiveSink))
        .as("Hive HDFS sink should use GlutenStreamingFileWriterOperator")
        .isTrue();
  }

  @SuppressWarnings("unchecked")
  private static List<Transformation<?>> translateInsert(
      StreamTableEnvironment tEnv, String insertSql) throws Exception {
    TableEnvironmentImpl tableEnvironment = (TableEnvironmentImpl) tEnv;
    List<Operation> operations = tableEnvironment.getParser().parse(insertSql);
    assertThat(operations).hasSize(1);
    assertThat(operations.get(0)).isInstanceOf(ModifyOperation.class);

    Method translate = TableEnvironmentImpl.class.getDeclaredMethod("translate", List.class);
    translate.setAccessible(true);
    return (List<Transformation<?>>)
        translate.invoke(tableEnvironment, List.of((ModifyOperation) operations.get(0)));
  }

  private static boolean containsNativeHiveSink(Transformation<?> transformation) {
    if (transformation instanceof OneInputTransformation) {
      OneInputTransformation<?, ?> oneInputTransformation =
          (OneInputTransformation<?, ?>) transformation;
      if (oneInputTransformation.getOperatorFactory() instanceof GlutenOneInputOperatorFactory) {
        GlutenOneInputOperatorFactory<?, ?> operatorFactory =
            (GlutenOneInputOperatorFactory<?, ?>) oneInputTransformation.getOperatorFactory();
        if (operatorFactory.getOperator() instanceof GlutenStreamingFileWriterOperator) {
          return true;
        }
      }
    }
    return transformation.getInputs().stream()
        .anyMatch(PulsarToHiveE2ETest::containsNativeHiveSink);
  }

  private static boolean containsNativePulsarParseErrorOption(
      Transformation<?> transformation, String expected) {
    if (transformation instanceof LegacySourceTransformation) {
      Object operator = ((LegacySourceTransformation<?>) transformation).getOperator();
      if (operator instanceof GlutenStreamSource) {
        PlanNode node = ((GlutenStreamSource) operator).getPlanNode().getNode();
        if (node instanceof TableScanNode
            && ((TableScanNode) node).getTableHandle() instanceof PulsarTableHandle) {
          PulsarTableHandle handle = (PulsarTableHandle) ((TableScanNode) node).getTableHandle();
          return expected.equals(handle.getTableParameters().get("json.ignore-parse-errors"));
        }
      }
    }
    return transformation.getInputs().stream()
        .anyMatch(input -> containsNativePulsarParseErrorOption(input, expected));
  }

  private static boolean containsNativePulsarSource(Transformation<?> transformation) {
    if (transformation instanceof LegacySourceTransformation) {
      Object operator = ((LegacySourceTransformation<?>) transformation).getOperator();
      if (operator instanceof GlutenStreamSource) {
        PlanNode node = ((GlutenStreamSource) operator).getPlanNode().getNode();
        if (node instanceof TableScanNode
            && ((TableScanNode) node).getTableHandle() instanceof PulsarTableHandle) {
          return true;
        }
      }
    }
    return transformation.getInputs().stream()
        .anyMatch(PulsarToHiveE2ETest::containsNativePulsarSource);
  }

  private static boolean containsNativeProjectAndFilter(Transformation<?> transformation) {
    if (transformation instanceof OneInputTransformation) {
      OneInputTransformation<?, ?> oneInputTransformation =
          (OneInputTransformation<?, ?>) transformation;
      if (oneInputTransformation.getOperatorFactory() instanceof SimpleOperatorFactory
          && oneInputTransformation.getOperator() instanceof GlutenOperator) {
        GlutenOperator operator = (GlutenOperator) oneInputTransformation.getOperator();
        PlanNode node = operator.getPlanNode().getNode();
        if (node instanceof ProjectNode) {
          List<?> sources =
              (List<?>) ReflectUtils.getObjectField(ProjectNode.class, node, "sources");
          if (sources.size() == 1 && sources.get(0) instanceof FilterNode) {
            return true;
          }
        }
      }
    }
    return transformation.getInputs().stream()
        .anyMatch(PulsarToHiveE2ETest::containsNativeProjectAndFilter);
  }
}
