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
package org.apache.gluten.backendsapi.velox

import org.apache.gluten.backendsapi.{BackendsApiManager, TransformerApi}
import org.apache.gluten.exception.GlutenException
import org.apache.gluten.execution.{SubfieldElement, SubfieldPath, WriteFilesExecTransformer}
import org.apache.gluten.execution.datasource.GlutenFormatFactory
import org.apache.gluten.expression.ConverterUtils
import org.apache.gluten.proto.{ConfigMap, IcebergReadExtension, RequiredSubfieldsExtension}
import org.apache.gluten.runtime.Runtimes
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression.{ExpressionBuilder, ExpressionNode}
import org.apache.gluten.utils.PartitionsUtil
import org.apache.gluten.vectorized.PlanEvaluatorJniWrapper

import org.apache.spark.Partition
import org.apache.spark.internal.Logging
import org.apache.spark.rpc.GlutenDriverEndpoint
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.util.CaseInsensitiveMap
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, PartitionDirectory}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.execution.datasources.velox.VeloxParquetWriterInjects
import org.apache.spark.sql.hive.execution.HiveFileFormat
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.task.TaskResources
import org.apache.spark.util.collection.BitSet

import com.google.protobuf.{Any, Message}
import org.apache.commons.lang3.math.NumberUtils

import java.util.{Map => JMap}

import scala.collection.JavaConverters._

class VeloxTransformerApi extends TransformerApi with Logging {

  def genPartitionSeq(
      relation: HadoopFsRelation,
      requiredSchema: StructType,
      selectedPartitions: Array[PartitionDirectory],
      output: Seq[Attribute],
      bucketedScan: Boolean,
      optionalBucketSet: Option[BitSet],
      optionalNumCoalescedBuckets: Option[Int],
      disableBucketedScan: Boolean,
      filterExprs: Seq[Expression] = Seq.empty): Seq[Partition] = {
    PartitionsUtil(
      relation,
      requiredSchema,
      selectedPartitions,
      output,
      bucketedScan,
      optionalBucketSet,
      optionalNumCoalescedBuckets,
      disableBucketedScan)
      .genPartitionSeq()
  }

  override def postProcessNativeConfig(
      nativeConfMap: JMap[String, String],
      backendPrefix: String): Unit = {
    // S3A configurations that require time units for Velox.
    // Hadoop-aws versions before 3.4 do not include time units by default.
    // scalastyle:off line.size.limit
    // Reference: https://hadoop.apache.org/docs/r3.3.6/hadoop-aws/tools/hadoop-aws/#General_S3A_Client_configuration
    // scalastyle:on line.size.limit
    val s3aTimeConfigs = Map(
      "spark.hadoop.fs.s3a.connection.timeout" -> "ms",
      "spark.hadoop.fs.s3a.connection.establish.timeout" -> "ms",
      "spark.hadoop.fs.s3a.threads.keepalivetime" -> "s",
      "spark.hadoop.fs.s3a.multipart.purge.age" -> "s"
    )

    s3aTimeConfigs.foreach {
      case (configKey, defaultUnit) =>
        val configValue = nativeConfMap.get(configKey)
        if (NumberUtils.isCreatable(configValue)) {
          // Config is numeric (no unit), append the default unit for backward compatibility
          nativeConfMap.put(configKey, s"$configValue$defaultUnit")
        }
    }
  }

  override def createCheckOverflowExprNode(
      context: SubstraitContext,
      substraitExprName: String,
      childNode: ExpressionNode,
      childResultType: DataType,
      dataType: DecimalType,
      nullable: Boolean,
      nullOnOverflow: Boolean): ExpressionNode = {
    if (childResultType.equals(dataType)) {
      childNode
    } else {
      val typeNode = ConverterUtils.getTypeNode(dataType, nullable)
      ExpressionBuilder.makeCast(typeNode, childNode, nullOnOverflow)
    }
  }

  override def getNativePlanString(substraitPlan: Array[Byte], details: Boolean): String = {
    TaskResources.runUnsafe {
      val jniWrapper = PlanEvaluatorJniWrapper.create(
        Runtimes.contextInstance(
          BackendsApiManager.getBackendName,
          "VeloxTransformerApi#getNativePlanString"))
      jniWrapper.nativePlanString(substraitPlan, details)
    }
  }

  override def packPBMessage(message: Message): Any = Any.pack(message, "")

  override def packIcebergReadExtension(
      fieldIds: JMap[String, Integer],
      initialDefaults: JMap[String, String]): Any = {
    val extensionBuilder = IcebergReadExtension.newBuilder()
    fieldIds.asScala.toSeq.sortBy(_._1).foreach {
      case (name, fieldId) =>
        extensionBuilder.addColumnFieldIds(
          IcebergReadExtension.ColumnFieldId
            .newBuilder()
            .setName(name)
            .setFieldId(fieldId))
    }
    initialDefaults.asScala.toSeq.sortBy(_._1).foreach {
      case (name, initialDefault) =>
        val fieldId = fieldIds.get(name)
        if (fieldId == null) {
          throw new IllegalArgumentException(s"Missing Iceberg field ID for column $name")
        }
        extensionBuilder.addColumnDefaults(
          IcebergReadExtension.ColumnDefault
            .newBuilder()
            .setName(name)
            .setFieldId(fieldId)
            .setInitialDefault(initialDefault))
    }
    packPBMessage(extensionBuilder.build())
  }

  override def packRequiredSubfields(subfields: Map[String, Seq[SubfieldPath]]): Any = {
    val extension = RequiredSubfieldsExtension.newBuilder()
    subfields.toSeq.sortBy(_._1).foreach {
      case (column, paths) =>
        val columnBuilder =
          RequiredSubfieldsExtension.ColumnSubfields.newBuilder().setColumn(column)
        paths.foreach {
          path =>
            require(
              path.column == column,
              s"Subfield path $path declared under column $column")
            val subfield = RequiredSubfieldsExtension.Subfield.newBuilder()
            path.elements.foreach {
              element =>
                val pe = RequiredSubfieldsExtension.PathElement.newBuilder()
                element match {
                  case SubfieldElement.Field(name) => pe.setField(name)
                  case SubfieldElement.StringKey(key) => pe.setStringKey(key)
                  case SubfieldElement.LongKey(key) => pe.setLongKey(key)
                }
                subfield.addElements(pe)
            }
            columnBuilder.addSubfields(subfield)
        }
        extension.addColumns(columnBuilder)
    }
    packPBMessage(extension.build())
  }

  override def invalidateSQLExecutionResource(executionId: String): Unit = {
    GlutenDriverEndpoint.invalidateResourceRelation(executionId)
  }

  override def genWriteParameters(write: WriteFilesExecTransformer): Any = {
    write.fileFormat match {
      case _ @(_: ParquetFileFormat | _: HiveFileFormat) =>
        // Only Parquet is supported. It's safe to set a fixed "parquet" here
        // because others already fell back by WriteFilesExecTransformer's validation.
        val shortName = "parquet"
        val writeOptions = Option(write.session).map {
          session =>
            val hadoopConf = session.sessionState.newHadoopConfWithOptions(write.options)
            CaseInsensitiveMap(hadoopConf.iterator().asScala.map(
              entry => entry.getKey -> entry.getValue).toMap)
        }.getOrElse(write.caseInsensitiveOptions)
        val nativeConf = new java.util.HashMap[String, String](
          GlutenFormatFactory(shortName)
            .nativeConf(
              writeOptions,
              // Match Spark's Parquet write precedence. Hadoop configuration is still passed
              // through for filesystem and writer settings, but inherited Hadoop properties must
              // not be treated as explicit data source options.
              WriteFilesExecTransformer.getCompressionCodec(write.caseInsensitiveOptions)
            ))
        if (write.fileFormat.isInstanceOf[HiveFileFormat]) {
          // Hive SerDe writes ignore spark.sql.parquet.outputTimestampType and write INT96.
          nativeConf.put(
            SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key,
            VeloxParquetWriterInjects.hiveSerDeOutputTimestampType)
        }
        packPBMessage(
          ConfigMap
            .newBuilder()
            .putAllConfigs(nativeConf)
            .putConfigs("format", shortName)
            .build())
      case _ =>
        throw new GlutenException("Unsupported file write format: " + write.fileFormat)
    }
  }
}
