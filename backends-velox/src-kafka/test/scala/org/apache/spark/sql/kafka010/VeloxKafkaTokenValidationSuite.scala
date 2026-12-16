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
package org.apache.spark.sql.kafka010

import org.apache.gluten.backendsapi.velox.VeloxBackendSettings
import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{MicroBatchScanExecTransformer, OffloadKafkaScan}
import org.apache.gluten.extension.columnar.FallbackTags
import org.apache.gluten.extension.columnar.heuristic.HeuristicTransform
import org.apache.gluten.extension.columnar.validator.Validators
import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat.KafkaReadFormat

import org.apache.spark.SparkConf
import org.apache.spark.kafka010.KafkaTokenUtil
import org.apache.spark.kafka010.KafkaTokenUtil.KafkaDelegationTokenIdentifier
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.connector.catalog.SupportsRead
import org.apache.spark.sql.connector.read.InputPartition
import org.apache.spark.sql.connector.read.streaming.MicroBatchStream
import org.apache.spark.sql.execution.datasources.v2.MicroBatchScanExec
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import org.apache.hadoop.io.Text
import org.apache.hadoop.security.UserGroupInformation
import org.apache.hadoop.security.token.Token
import org.apache.kafka.common.TopicPartition
import org.mockito.Mockito.{mock, when}

import java.nio.charset.StandardCharsets.UTF_8
import java.security.PrivilegedExceptionAction
import java.util.HashMap

import scala.collection.JavaConverters._

/** Exercises token enrichment and the fallback rule without a broker or native library. */
class VeloxKafkaTokenValidationSuite extends SharedSparkSession {
  private val bootstrapServers = "localhost:9092"
  private val cluster = "gluten-token-test"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(s"spark.kafka.clusters.$cluster.auth.bootstrap.servers", bootstrapServers)
      .set(s"spark.kafka.clusters.$cluster.target.bootstrap.servers.regex", "localhost:9092")
  }

  test("delegation tokens force Kafka scan fallback without leaking or mutating parameters") {
    val executorParams = new HashMap[String, Object]()
    executorParams.put("bootstrap.servers", bootstrapServers)
    executorParams.put("group.id", "gluten-token-test-executor")
    val originalParams = executorParams.asScala.toMap
    val topicPartition = new TopicPartition("gluten-token-test", 0)
    val partition = KafkaBatchInputPartition(
      KafkaOffsetRange(topicPartition, 0L, 1L),
      executorParams,
      pollTimeoutMs = 1000L,
      failOnDataLoss = true,
      includeHeaders = false)
    val start = KafkaSourceOffset(Map(topicPartition -> 0L))
    val end = KafkaSourceOffset(Map(topicPartition -> 1L))
    val stream = mock(classOf[MicroBatchStream])
    when(stream.planInputPartitions(start, end)).thenReturn(Array[InputPartition](partition))
    val options = new CaseInsensitiveStringMap(Map(
      "kafka.bootstrap.servers" -> bootstrapServers,
      "subscribe" -> topicPartition.topic()).asJava)
    val table = new KafkaSourceProvider().getTable(null, Array.empty, options.asCaseSensitiveMap())
    val scan = table.asInstanceOf[SupportsRead].newScanBuilder(options).build()
    val output = scan.readSchema().fields.toSeq.map {
      field => AttributeReference(field.name, field.dataType, field.nullable)()
    }
    val sparkScan = MicroBatchScanExec(output, scan, stream, start, end)
    val transformer = MicroBatchScanExecTransformer(sparkScan)
    val user = UserGroupInformation.createRemoteUser("gluten-token-test-user")

    user.doAs(new PrivilegedExceptionAction[Unit] {
      override def run(): Unit = {
        // The original settings are offloadable; only the token adds unsupported authentication.
        val properties = transformer.getProperties
        assert(properties == originalParams.map { case (key, value) => key -> value.toString })
        assert(VeloxBackendSettings.validateScanExec(
          KafkaReadFormat,
          scan.readSchema().fields,
          scan.readSchema(),
          Seq.empty,
          properties,
          spark.sparkContext.hadoopConfiguration,
          Set(KafkaReadFormat)).ok())

        val tokenId = "gluten-test-token-id"
        val tokenSecret = "gluten-test-token-secret"
        user.addToken(new Token[KafkaDelegationTokenIdentifier](
          tokenId.getBytes(UTF_8),
          tokenSecret.getBytes(UTF_8),
          KafkaTokenUtil.TOKEN_KIND,
          new Text(s"kafka.server.delegation.token.$cluster")))
        val enriched = transformer.getProperties
        assert(enriched("security.protocol") == "SASL_SSL")
        assert(enriched("sasl.jaas.config").contains(tokenId))
        assert(enriched("sasl.jaas.config").contains(tokenSecret))

        val validation = transformer.doValidate()
        assert(!validation.ok())
        val expectedReason =
          "Unsupported Kafka consumer property sasl.jaas.config for native Kafka scan."
        assert(validation.reason().contains(expectedReason))
        val offloads = Seq(OffloadKafkaScan(enabled = true))
        val result = HeuristicTransform.Simple(
          Validators.newValidator(GlutenConfig.get, offloads),
          offloads).apply(sparkScan)
        assert(result eq sparkScan)
        assert(FallbackTags.get(result).reason().contains(expectedReason))
        Seq(validation.reason(), FallbackTags.get(result).reason()).foreach {
          reason =>
            assert(!reason.contains(tokenId))
            assert(!reason.contains(tokenSecret))
        }
        assert(partition.executorKafkaParams.asScala.toMap == originalParams)
      }
    })
  }
}
