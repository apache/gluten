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

import org.apache.gluten.backendsapi.{BackendsApiManager, ValidatorApi}
import org.apache.gluten.config.{GlutenConfig, VeloxConfig}
import org.apache.gluten.execution.ValidationResult
import org.apache.gluten.sql.shims.{SparkShimDescriptor, SparkShimLoader}
import org.apache.gluten.substrait.`type`.TypeNode
import org.apache.gluten.substrait.SubstraitContext
import org.apache.gluten.substrait.expression.ExpressionNode
import org.apache.gluten.substrait.extensions.ExtensionBuilder
import org.apache.gluten.substrait.plan.PlanNode
import org.apache.gluten.validate.NativePlanValidationInfo
import org.apache.gluten.vectorized.NativePlanEvaluator

import org.apache.spark.sql.catalyst.expressions.{ArrayDistinct, ArrayExcept, ArrayIntersect, ArrayUnion, Attribute, AttributeReference, Expression, FormatString, Literal, RegExpReplace}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.types._
import org.apache.spark.task.TaskResources
import org.apache.spark.unsafe.types.UTF8String

import io.substrait.proto.SimpleExtensionDeclaration

import java.util.regex.{Pattern, PatternSyntaxException}

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

class VeloxValidatorApi extends ValidatorApi {
  import VeloxValidatorApi._

  /** For velox backend, key validation is on native side. */
  override def doExprValidate(substraitExprName: String, expr: Expression): Boolean = {
    expr match {
      // Both format_string and printf resolve to Spark's FormatString expression.
      case formatString: FormatString =>
        supportsFormatString(formatString)
      case setOp @ (_: ArrayDistinct | _: ArrayUnion | _: ArrayIntersect | _: ArrayExcept)
          if needsArraySetOpSignedZeroFallback =>
        !hasFloatingPoint(setOp.dataType)
      case replace: RegExpReplace =>
        supportsRegexpReplacePosition(replace)
      case _ => true
    }
  }

  override def doNativeValidateWithFailureReason(plan: PlanNode): ValidationResult = {
    TaskResources.runUnsafe {
      val validator = NativePlanEvaluator.create(BackendsApiManager.getBackendName)
      asValidationResult(validator.doNativeValidateWithFailureReason(plan.toProtobuf.toByteArray))
    }
  }

  override def doNativeValidateExpression(
      substraitContext: SubstraitContext,
      expression: ExpressionNode,
      inputTypeNode: TypeNode): Boolean = {
    TaskResources.runUnsafe {
      val validator = NativePlanEvaluator.create(BackendsApiManager.getBackendName)
      val extensionNodes =
        new ArrayBuffer[SimpleExtensionDeclaration](substraitContext.registeredFunction.size)
      substraitContext.registeredFunction.forEach {
        (key, value) =>
          extensionNodes.append(ExtensionBuilder.makeFunctionMapping(key, value).toProtobuf)
      }
      validator.doNativeValidateExpression(
        expression.toProtobuf.toByteArray,
        inputTypeNode.toProtobuf.toByteArray,
        extensionNodes.map(_.toByteArray).toArray)
    }
  }

  private def asValidationResult(info: NativePlanValidationInfo): ValidationResult = {
    if (info.isSupported == 1) {
      return ValidationResult.succeeded
    }
    ValidationResult.failed(
      String.format(
        "Native validation failed: %n   |- %s",
        info.fallbackInfo.asScala.reduce[String] { case (l, r) => l + "\n   |- " + r }))
  }

  override def doSchemaValidate(schema: DataType): Option[String] = {
    validateSchema(schema)
  }

  override def doColumnarShuffleExchangeExecValidate(
      outputAttributes: Seq[Attribute],
      outputPartitioning: Partitioning,
      child: SparkPlan): Option[String] = {
    if (!BackendsApiManager.getSettings.supportEmptySchemaColumnarShuffle()) {
      if (outputAttributes.isEmpty) {
        // See: https://github.com/apache/gluten/issues/7600.
        return Some("Shuffle with empty output schema is not supported")
      }
      if (child.output.isEmpty) {
        // See: https://github.com/apache/gluten/issues/7600.
        return Some("Shuffle with empty input schema is not supported")
      }
    }
    doSchemaValidate(child.schema)
  }
}

object VeloxValidatorApi {
  // Velox treats -0.0 and 0.0 as equal and keeps the first one, at any depth. Spark keeps both at
  // the top level, or returns 0.0 at any depth since SPARK-59602 (4.0.5, 4.1.4, 4.2.1). Spark 4.2.0
  // normalizes the elements in the optimizer instead (SPARK-54918), which Gluten tracks in
  // GLUTEN-13439.
  private val needsArraySetOpSignedZeroFallback: Boolean =
    SparkShimDescriptor(SparkShimLoader.getSparkVersion) != SparkShimDescriptor(4, 2, 0)

  // The types that Spark's NormalizeFloatingNumbers normalizes.
  private def hasFloatingPoint(dataType: DataType): Boolean = dataType match {
    case FloatType | DoubleType => true
    case ArrayType(elementType, _) => hasFloatingPoint(elementType)
    case StructType(fields) => fields.exists(field => hasFloatingPoint(field.dataType))
    case _ => false
  }

  private val nativeFormatFlags = Set('-', '+', ' ', '0')
  // Match Velox's per-specifier output limit to prevent excessive allocations.
  private val maxNativeFormatWidth = 1 << 20
  private val inlineMultilineFlag = Pattern.compile("""\(\?[imsU]*m""")
  // RE2 reads \1-\7 followed by an octal digit as an octal escape, Java as a backreference.
  private val octalOrBackreference = Pattern.compile("""\\[1-7][0-7]""")
  // Java strips \Q\E quoting before it parses a repetition, so {\Q\E9} also repeats 9 times.
  private val countedRepetition = Pattern.compile("""\{(?:\d|\\Q)""")

  private def supportsRegexpReplacePosition(replace: RegExpReplace): Boolean = {
    replace.pos match {
      case Literal(1, IntegerType) | Literal(null, _) => true
      // At a non-default position, Velox can replace an empty suffix Spark would skip.
      case _ =>
        replace.regexp match {
          case Literal(value: UTF8String, _) =>
            val regex = value.toString
            // Unlike Java, RE2 matches ^ on empty input in multiline mode. A scoped flag
            // such as (?im:^) is not reflected in Pattern.flags().
            val mayDifferFromJava =
              (regex.contains('^') && inlineMultilineFlag.matcher(regex).find()) ||
                octalOrBackreference.matcher(regex).find()
            // On an empty string each |, ?, * or + at most doubles the ways find() tries to
            // match, each way can visit the whole regex, and a counted repetition such as {9}
            // can run its atom that many times.
            val mayBeSlowToCheck = regex.length > 1000 || regex.count("|?*+".contains(_)) > 12 ||
              countedRepetition.matcher(regex).find()
            try {
              // On an empty string find() agrees with matches(), but returns at once when the
              // regex needs a character instead of backtracking through empty alternatives.
              !mayDifferFromJava && !mayBeSlowToCheck && !Pattern.compile(regex).matcher("").find()
            } catch {
              case _: PatternSyntaxException => false
            }
          case Literal(null, _) => true
          // Partial projection probes an expression with attributes as its children, and also
          // replaces a position it computes in Spark with an attribute. Native validation
          // rejects a pattern that is not a literal, so accept this only when it runs.
          case _: AttributeReference if replace.pos.isInstanceOf[AttributeReference] =>
            GlutenConfig.get.enableNativeValidation
          case _ => false
        }
    }
  }

  private def supportsFormatString(formatString: FormatString): Boolean = {
    val format = formatString.children.headOption match {
      case Some(Literal(value: UTF8String, dataType))
          if dataType.isInstanceOf[StringType] =>
        value.toString
      case _ =>
        return false
    }
    val conversions = parseNativeFormatString(format).getOrElse {
      return false
    }
    conversions.length <= formatString.children.length - 1 &&
    conversions
      .zip(formatString.children.tail)
      .forall {
        case (conversion, argument) =>
          supportsNativeFormatType(conversion, argument.dataType)
      }
  }

  private def parseNativeFormatString(format: String): Option[Seq[Char]] = {
    val conversions = scala.collection.mutable.ArrayBuffer.empty[Char]
    var index = 0
    while (index < format.length) {
      if (format.charAt(index) != '%') {
        index += 1
      } else if (index + 1 < format.length && format.charAt(index + 1) == '%') {
        index += 2
      } else {
        index += 1
        val flags = scala.collection.mutable.Set.empty[Char]
        while (index < format.length && nativeFormatFlags.contains(format.charAt(index))) {
          if (!flags.add(format.charAt(index))) {
            return None
          }
          index += 1
        }
        val widthStart = index
        while (
          index < format.length && format.charAt(index) >= '0' &&
          format.charAt(index) <= '9'
        ) {
          index += 1
        }
        val width =
          if (widthStart == index) None
          else parseBoundedFormatNumber(format, widthStart, index)
        if (widthStart != index && width.isEmpty) {
          return None
        }
        var precision: Option[Int] = None
        if (index < format.length && format.charAt(index) == '.') {
          index += 1
          val precisionStart = index
          while (
            index < format.length && format.charAt(index) >= '0' &&
            format.charAt(index) <= '9'
          ) {
            index += 1
          }
          if (precisionStart == index) {
            return None
          }
          precision = parseBoundedFormatNumber(format, precisionStart, index)
          if (precision.isEmpty) {
            return None
          }
        }
        if (index >= format.length) {
          return None
        }
        val conversion = format.charAt(index)
        index += 1
        if (!isNativeFormatSpecifierSupported(conversion, flags.toSet, width, precision)) {
          return None
        }
        conversions += conversion
      }
    }
    Some(conversions.toSeq)
  }

  private def parseBoundedFormatNumber(format: String, start: Int, end: Int): Option[Int] = {
    var value = 0
    var index = start
    while (index < end) {
      val digit = format.charAt(index) - '0'
      if (value > (maxNativeFormatWidth - digit) / 10) {
        return None
      }
      value = value * 10 + digit
      index += 1
    }
    Some(value)
  }

  private def isNativeFormatSpecifierSupported(
      conversion: Char,
      flags: Set[Char],
      width: Option[Int],
      precision: Option[Int]): Boolean = {
    if ((flags.contains('-') || flags.contains('0')) && width.isEmpty) {
      return false
    }
    if (
      (flags.contains('-') && flags.contains('0')) ||
      (flags.contains('+') && flags.contains(' '))
    ) {
      return false
    }
    conversion match {
      case 's' => flags.isEmpty && width.isEmpty && precision.isEmpty
      case 'd' => precision.isEmpty
      case 'o' | 'x' | 'X' =>
        precision.isEmpty && !flags.contains('+') && !flags.contains(' ')
      case _ => false
    }
  }

  private def supportsNativeFormatType(conversion: Char, dataType: DataType): Boolean = {
    if (dataType == NullType) {
      true
    } else {
      conversion match {
        case 's' =>
          dataType.isInstanceOf[StringType] ||
          dataType == BooleanType ||
          dataType == ByteType ||
          dataType == ShortType ||
          dataType == IntegerType ||
          dataType == LongType
        case 'd' | 'o' | 'x' | 'X' =>
          dataType == ByteType ||
          dataType == ShortType ||
          dataType == IntegerType ||
          dataType == LongType
        case _ => false
      }
    }
  }

  private def isPrimitiveType(dataType: DataType): Boolean = {
    val enableTimestampNtzValidation = VeloxConfig.get.enableTimestampNtzValidation
    dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
          StringType | BinaryType | _: DecimalType | DateType | TimestampType |
          YearMonthIntervalType.DEFAULT | NullType =>
        true
      case dt if !enableTimestampNtzValidation && dt.catalogString == "timestamp_ntz" =>
        // Allow TimestampNTZ when validation is disabled (for development/testing)
        true
      case _ => false
    }
  }

  def validateSchema(schema: DataType): Option[String] = {
    if (isPrimitiveType(schema)) {
      return None
    }
    schema match {
      case map: MapType =>
        validateNested(map.keyType).orElse(validateNested(map.valueType))
      case struct: StructType =>
        // Detect variant shredded struct produced by Spark's PushVariantIntoScan.
        // These structs have all fields annotated with __VARIANT_METADATA_KEY metadata.
        // Velox cannot read the variant shredding encoding in Parquet files.
        if (
          struct.fields.nonEmpty &&
          struct.fields.forall(_.metadata.contains("__VARIANT_METADATA_KEY"))
        ) {
          return Some(s"Variant shredded struct is not supported: $struct")
        }
        struct.foreach {
          field =>
            val reason = validateNested(field.dataType)
            if (reason.isDefined) {
              return reason
            }
        }
        None
      case array: ArrayType =>
        validateNested(array.elementType)
      case _ =>
        Some(s"Schema / data type not supported: $schema")
    }
  }

  /**
   * A struct value (column, field, element, key or value) with no fields, or whose fields are all
   * VOID, has no real children, as Velox has no VOID type. Velox reads such a struct as NULL, and a
   * constant of this type divides by zero (e.g. the struct() Delta writes when it drops VOID
   * fields). A plan's row schema may still have no columns, or VOID columns only.
   */
  private def validateNested(dataType: DataType): Option[String] = dataType match {
    case struct: StructType if struct.forall(_.dataType == NullType) =>
      Some(s"Struct with no fields, or whose fields are all VOID, is not supported: $struct")
    case _ => validateSchema(dataType)
  }
}
