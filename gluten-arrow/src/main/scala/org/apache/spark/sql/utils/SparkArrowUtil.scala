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
package org.apache.spark.sql.utils

import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import org.apache.arrow.vector.complex.MapVector
import org.apache.arrow.vector.types.{DateUnit, FloatingPointPrecision, IntervalUnit, TimeUnit}
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType, Schema}

import java.util.{Collections, Locale}

import scala.collection.JavaConverters._

/** Originated from org.apache.spark.sql.util.ArrowUtils. */
object SparkArrowUtil {

  /**
   * Field metadata key and value that make Velox import an Arrow timestamp as TIMESTAMP_UTC instead
   * of TIMESTAMP. The Substrait plan maps Spark TimestampNTZType to TIMESTAMP_UTC, and the Arrow
   * type alone can't tell the two apart, so NTZ fields carry this tag to match the plan.
   */
  val VeloxTimestampTypeMetadataKey: String = "velox.logical_timestamp"
  val VeloxTimestampUtcMetadataValue: String = "utc"

  private val timestampUtcMetadata: java.util.Map[String, String] =
    Collections.singletonMap(VeloxTimestampTypeMetadataKey, VeloxTimestampUtcMetadataValue)

  // TimestampNTZType is package-private before Spark 3.4, so match it by name.
  private def isTimestampNTZ(dt: DataType): Boolean = dt.typeName == "timestamp_ntz"

  /** Maps data type from Spark to Arrow. NOTE: timeZoneId required for TimestampTypes */
  private[utils] def toArrowType(
      dt: DataType,
      timeZoneId: String,
      largeVarTypes: Boolean = false): ArrowType = dt match {
    case BooleanType => ArrowType.Bool.INSTANCE
    case ByteType => new ArrowType.Int(8, true)
    case ShortType => new ArrowType.Int(8 * 2, true)
    case IntegerType => new ArrowType.Int(8 * 4, true)
    case LongType => new ArrowType.Int(8 * 8, true)
    case FloatType => new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)
    case DoubleType => new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)
    case StringType if !largeVarTypes => ArrowType.Utf8.INSTANCE
    case BinaryType if !largeVarTypes => ArrowType.Binary.INSTANCE
    case StringType if largeVarTypes => ArrowType.LargeUtf8.INSTANCE
    case BinaryType if largeVarTypes => ArrowType.LargeBinary.INSTANCE
    case DecimalType.Fixed(precision, scale) => new ArrowType.Decimal(precision, scale, 128)
    case DateType => new ArrowType.Date(DateUnit.DAY)
    case TimestampType =>
      if (timeZoneId == null) {
        throw new UnsupportedOperationException(
          s"${TimestampType.catalogString} must supply timeZoneId parameter")
      } else {
        new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC")
      }
    case dt if isTimestampNTZ(dt) =>
      new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)
    case YearMonthIntervalType.DEFAULT =>
      new ArrowType.Interval(IntervalUnit.YEAR_MONTH)
    case _: ArrayType => ArrowType.List.INSTANCE
    case NullType => ArrowType.Null.INSTANCE
    case _ =>
      throw new UnsupportedOperationException(s"Unsupported data type: ${dt.catalogString}")
  }

  def fromArrowType(dt: ArrowType): DataType = dt match {
    case ArrowType.Bool.INSTANCE => BooleanType
    case int: ArrowType.Int if int.getIsSigned && int.getBitWidth == 8 => ByteType
    case int: ArrowType.Int if int.getIsSigned && int.getBitWidth == 8 * 2 => ShortType
    case int: ArrowType.Int if int.getIsSigned && int.getBitWidth == 8 * 4 => IntegerType
    case int: ArrowType.Int if int.getIsSigned && int.getBitWidth == 8 * 8 => LongType
    case float: ArrowType.FloatingPoint if float.getPrecision() == FloatingPointPrecision.SINGLE =>
      FloatType
    case float: ArrowType.FloatingPoint if float.getPrecision() == FloatingPointPrecision.DOUBLE =>
      DoubleType
    case ArrowType.Utf8.INSTANCE => StringType
    case ArrowType.Binary.INSTANCE => BinaryType
    case ArrowType.LargeUtf8.INSTANCE => StringType
    case ArrowType.LargeBinary.INSTANCE => BinaryType
    case d: ArrowType.Decimal => DecimalType(d.getPrecision, d.getScale)
    case date: ArrowType.Date if date.getUnit == DateUnit.DAY => DateType
    case ts: ArrowType.Timestamp if ts.getUnit == TimeUnit.MICROSECOND && ts.getTimezone == null =>
      // TimestampNTZType is only available in Spark 3.4+
      try {
        Class
          .forName("org.apache.spark.sql.types.TimestampNTZType$")
          .getField("MODULE$")
          .get(null)
          .asInstanceOf[DataType]
      } catch {
        case _: ClassNotFoundException => TimestampType
      }
    case _: ArrowType.Timestamp => TimestampType
    case interval: ArrowType.Interval if interval.getUnit == IntervalUnit.YEAR_MONTH =>
      YearMonthIntervalType.DEFAULT
    case ArrowType.Null.INSTANCE => NullType
    case _ => throw new UnsupportedOperationException(s"Unsupported data type: $dt")
  }

  /**
   * Maps field from Spark to Arrow. NOTE: timeZoneId required for TimestampType
   *
   * When `normalizeFieldNames` is true, the names of nested struct fields are normalized the way
   * the Substrait plan normalizes them: lower case unless the analysis is case sensitive. A writer
   * passes false, because the names it gets become the field names of the file it writes.
   */
  private[utils] def toArrowField(
      name: String,
      dt: DataType,
      nullable: Boolean,
      timeZoneId: String,
      largeVarTypes: Boolean = false,
      normalizeFieldNames: Boolean = true): Field = {
    dt match {
      case ArrayType(elementType, containsNull) =>
        val fieldType = new FieldType(nullable, ArrowType.List.INSTANCE, null)
        new Field(
          name,
          fieldType,
          Seq(
            toArrowField(
              "element",
              elementType,
              containsNull,
              timeZoneId,
              largeVarTypes,
              normalizeFieldNames)).asJava)
      case StructType(fields) =>
        val fieldType = new FieldType(nullable, ArrowType.Struct.INSTANCE, null)
        new Field(
          name,
          fieldType,
          fields
            .map(
              field =>
                toArrowField(
                  if (normalizeFieldNames) normalizeColName(field.name) else field.name,
                  field.dataType,
                  field.nullable,
                  timeZoneId,
                  largeVarTypes,
                  normalizeFieldNames))
            .toSeq
            .asJava
        )
      case MapType(keyType, valueType, valueContainsNull) =>
        val mapType = new FieldType(nullable, new ArrowType.Map(false), null)
        // Note: Map Type struct can not be null, Struct Type key field can not be null
        new Field(
          name,
          mapType,
          Seq(
            toArrowField(
              MapVector.DATA_VECTOR_NAME,
              new StructType()
                .add(MapVector.KEY_NAME, keyType, nullable = false)
                .add(MapVector.VALUE_NAME, valueType, nullable = valueContainsNull),
              nullable = false,
              timeZoneId,
              largeVarTypes,
              normalizeFieldNames
            )).asJava
        )
      case udt: UserDefinedType[_] =>
        toArrowField(name, udt.sqlType, nullable, timeZoneId, largeVarTypes, normalizeFieldNames)
      case dataType =>
        val metadata = if (isTimestampNTZ(dataType)) timestampUtcMetadata else null
        val fieldType =
          new FieldType(nullable, toArrowType(dataType, timeZoneId, largeVarTypes), null, metadata)
        new Field(name, fieldType, Seq.empty[Field].asJava)
    }
  }

  def fromArrowField(field: Field): DataType = {
    field.getType match {
      case _: ArrowType.Map =>
        val elementField = field.getChildren.get(0)
        val keyType = fromArrowField(elementField.getChildren.get(0))
        val valueType = fromArrowField(elementField.getChildren.get(1))
        MapType(keyType, valueType, elementField.getChildren.get(1).isNullable)
      case ArrowType.List.INSTANCE =>
        val elementField = field.getChildren().get(0)
        val elementType = fromArrowField(elementField)
        ArrayType(elementType, containsNull = elementField.isNullable)
      case ArrowType.Struct.INSTANCE =>
        val fields = field.getChildren().asScala.map {
          child =>
            val dt = fromArrowField(child)
            StructField(child.getName, dt, child.isNullable)
        }
        StructType(fields.toSeq)
      case arrowType => fromArrowType(arrowType)
    }
  }

  /**
   * Maps schema from Spark to Arrow. NOTE: timeZoneId required for TimestampType in StructType
   *
   * Top-level field names are kept as they are. See [[toArrowField]] for `normalizeFieldNames`,
   * which applies to the names of nested struct fields.
   */
  def toArrowSchema(
      schema: StructType,
      timeZoneId: String,
      largeVarTypes: Boolean = false,
      normalizeFieldNames: Boolean = true): Schema = {
    new Schema(schema.map {
      field =>
        toArrowField(
          field.name,
          field.dataType,
          field.nullable,
          timeZoneId,
          largeVarTypes,
          normalizeFieldNames)
    }.asJava)
  }

  def checkSchema(schema: StructType): Boolean = {
    try {
      SparkSchemaUtil.toArrowSchema(schema)
      true
    } catch {
      case _: Exception =>
        false
    }
  }

  def fromArrowSchema(schema: Schema): StructType = {
    StructType(schema.getFields.asScala.toSeq.map {
      field =>
        val dt = fromArrowField(field)
        StructField(field.getName, dt, field.isNullable)
    })
  }

  private def normalizeColName(name: String): String = {
    val caseSensitive = SQLConf.get.caseSensitiveAnalysis
    if (caseSensitive) name else name.toLowerCase(Locale.ROOT)
  }
}
