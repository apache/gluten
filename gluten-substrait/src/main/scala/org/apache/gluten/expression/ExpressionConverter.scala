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
package org.apache.gluten.expression

import org.apache.gluten.backendsapi.BackendsApiManager
import org.apache.gluten.exception.GlutenNotSupportException
import org.apache.gluten.sql.shims.SparkShimLoader
import org.apache.gluten.test.TestStats
import org.apache.gluten.utils.DecimalArithmeticUtil

import org.apache.spark.{SPARK_REVISION, SPARK_VERSION_SHORT}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{StringTrimBoth, _}
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke, StructsToJsonInvoke}
import org.apache.spark.sql.catalyst.optimizer.NormalizeNaNAndZero
import org.apache.spark.sql.execution.ScalarSubquery
import org.apache.spark.sql.hive.HiveUDFTransformer
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import java.util.Locale

import scala.util.control.NonFatal

trait Transformable {
  def getTransformer(childrenTransformers: Seq[ExpressionTransformer]): ExpressionTransformer
}

object ExpressionConverter extends SQLConfHelper with Logging with PredicateHelper {

  /**
   * Rewrites non-foldable IN list entries as equalities for native conversion, preserving the
   * original Catalyst expression for Spark fallback.
   */
  private[gluten] def rewriteIn(condition: Expression): Expression = {
    condition.transform {
      // Expansion can evaluate the value more than once and regroup list expressions.
      // Struct equality is unsupported by the native converter.
      case in: In
          if in.deterministic && !in.value.dataType.isInstanceOf[StructType] &&
            in.list.exists(!_.foldable) =>
        val (foldableExprs, nonFoldableExprs) = in.list.partition(_.foldable)
        val newIn = if (foldableExprs.isEmpty) {
          None
        } else {
          Some(in.copy(list = foldableExprs))
        }
        // Keep conversion depth logarithmic for large lists, as for scan conjuncts.
        buildBalancedPredicate(newIn.toSeq ++ nonFoldableExprs.map(EqualTo(in.value, _)), Or)
    }
  }

  /**
   * Rebinds extraction paths handled by Spark's ProjectionOverSchema, including maps and arrays.
   * HiveTableScanNestedColumnPruning applies the same rewrite during plan construction.
   */
  private def bindToInputSchema(
      expression: Expression,
      inputAttributes: Seq[Attribute]): Expression = {
    val input = AttributeSeq(Option(inputAttributes).getOrElse(Seq.empty))
    try {
      // Expression.references also includes synthetic attributes for lambda variables, which
      // are bound by their LambdaFunction rather than the operator's input schema.
      val attributes = AttributeSet(expression.collect { case a: AttributeReference => a })
      attributes.foldLeft(expression) {
        case (bound, attribute) =>
          val index = input.indexOf(attribute.exprId)
          if (index < 0) {
            throw new IllegalStateException(s"no input attribute with the exprId of $attribute")
          }
          if (attribute.dataType != input.attrs(index).dataType) {
            // Project one root at a time, using exprId to select its input type. Inputs such as
            // joins can contain same-named attributes with different nested layouts.
            // ProjectionOverSchema reads only the root field's name and dataType; the wrapper's
            // nullability and metadata do not affect the rewrite.
            val schema = StructType(Seq(StructField(attribute.name, input.attrs(index).dataType)))
            val projectionOverSchema = ProjectionOverSchema(schema, AttributeSet(Seq(attribute)))
            bound.transformDown {
              case projectionOverSchema(projected) =>
                val field = projected match {
                  case f: GetStructField => Some((f.childSchema, f.ordinal))
                  case f: GetArrayStructFields =>
                    val struct = f.child.dataType.asInstanceOf[ArrayType].elementType
                      .asInstanceOf[StructType]
                    Some((struct, f.ordinal))
                  case _ => None
                }
                field.foreach {
                  case (struct, ordinal) =>
                    if (ordinal < 0 || ordinal >= struct.length) {
                      throw new IllegalStateException(s"invalid field ordinal $ordinal in $struct")
                    }
                    val name = struct(ordinal).name
                    if (struct.fields.count(_.name == name) > 1) {
                      throw new IllegalStateException(s"ambiguous field $name")
                    }
                }
                projected
            }
          } else {
            // Preserve resolved ordinals for unchanged layouts, including duplicate field names.
            bound
          }
      }
    } catch {
      case NonFatal(e) =>
        val message = s"Failed to bind reference for $expression in " +
          s"${input.attrs.mkString("[", ",", "]")}: ${e.getMessage}"
        logWarning(message, e)
        throw new UnsupportedOperationException(message, e)
    }
  }

  def replaceWithExpressionTransformer(
      exprs: Seq[Expression],
      attributeSeq: Seq[Attribute]): Seq[ExpressionTransformer] = {
    val expressionsMap = ExpressionMappings.expressionsMap
    exprs.map(expr => replaceWithExpressionTransformer0(expr, attributeSeq, expressionsMap))
  }

  def replaceWithExpressionTransformer(
      expr: Expression,
      attributeSeq: Seq[Attribute]): ExpressionTransformer = {
    val expressionsMap = ExpressionMappings.expressionsMap
    replaceWithExpressionTransformer0(expr, attributeSeq, expressionsMap)
  }

  def canReplaceWithExpressionTransformer(
      expr: Expression,
      attributeSeq: Seq[Attribute]): Boolean = {
    try {
      replaceWithExpressionTransformer(expr, attributeSeq)
      true
    } catch {
      case e: Exception =>
        logInfo(e.getMessage)
        false
    }
  }

  def replaceAttributeReference(expr: Expression): Expression = expr match {
    case ar: AttributeReference if ar.dataType == BooleanType =>
      EqualNullSafe(ar, Literal.TrueLiteral)
    case e => e
  }

  private def replacePythonUDFWithExpressionTransformer(
      udf: PythonUDF,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String]): ExpressionTransformer = {
    val substraitExprName = UDFMappings.pythonUDFMap.get(udf.name)
    substraitExprName match {
      case Some(name) =>
        GenericExpressionTransformer(
          name,
          udf.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          udf)
      case _ =>
        throw new GlutenNotSupportException(s"Not supported python udf: $udf.")
    }
  }

  private def replaceScalaUDFWithExpressionTransformer(
      udf: ScalaUDF,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String]): ExpressionTransformer = {
    if (udf.udfName.isEmpty) {
      throw new GlutenNotSupportException("UDF name is not found!")
    }
    val substraitExprName = UDFMappings.scalaUDFMap.get(udf.udfName.get)
    substraitExprName match {
      case Some(name) =>
        GenericExpressionTransformer(
          name,
          udf.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          udf)
      case _ =>
        throw new GlutenNotSupportException(s"Not supported scala udf: $udf.")
    }
  }

  private def replaceFlattenedExpressionWithExpressionTransformer(
      substraitName: String,
      expr: Expression,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String]): ExpressionTransformer = {
    val children =
      expr.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap))
    BackendsApiManager.getSparkPlanExecApiInstance.genFlattenedExpressionTransformer(
      substraitName,
      children,
      expr)
  }

  private def genDecimalArithmeticTransformer(
      substraitName: String,
      b: BinaryArithmetic,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String]): DecimalArithmeticExpressionTransformer = {
    val resultType = DecimalArithmeticUtil.getResultType(
      b,
      b.left.dataType.asInstanceOf[DecimalType],
      b.right.dataType.asInstanceOf[DecimalType]
    )

    val leftChild =
      replaceWithExpressionTransformer0(b.left, attributeSeq, expressionsMap)
    val rightChild =
      replaceWithExpressionTransformer0(b.right, attributeSeq, expressionsMap)
    DecimalArithmeticExpressionTransformer(substraitName, leftChild, rightChild, resultType, b)
  }

  // Mapping for Iceberg static invoke functions
  private val icebergStaticInvokeMap = Map(
    "BucketFunction" -> ExpressionNames.BUCKET,
    "TruncateFunction" -> ExpressionNames.TRUNCATE,
    "YearsFunction" -> ExpressionNames.YEARS,
    "MonthsFunction" -> ExpressionNames.MONTHS,
    "DaysFunction" -> ExpressionNames.DAYS,
    "HoursFunction" -> ExpressionNames.HOURS
  )

  // Mapping for other static invoke functions
  private val staticInvokeMap = Map(
    "varcharTypeWriteSideCheck" -> ExpressionNames.VARCHAR_TYPE_WRITE_SIDE_CHECK,
    "charTypeWriteSideCheck" -> ExpressionNames.CHAR_TYPE_WRITE_SIDE_CHECK,
    "readSidePadding" -> ExpressionNames.READ_SIDE_PADDING,
    "lengthOfJsonArray" -> ExpressionNames.JSON_ARRAY_LENGTH,
    "jsonObjectKeys" -> ExpressionNames.JSON_OBJECT_KEYS
  )

  private def replaceStaticInvokeWithExpressionTransformer(
      i: StaticInvoke,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String]): ExpressionTransformer = {

    val objName = i.objectName
    val funcName = i.functionName

    def doTransform(child: Expression): ExpressionTransformer =
      replaceWithExpressionTransformer0(child, attributeSeq, expressionsMap)

    def validateAndTransform(
        exprName: String,
        childTransformers: => Seq[ExpressionTransformer]): ExpressionTransformer = {
      if (!BackendsApiManager.getValidatorApiInstance.doExprValidate(exprName, i)) {
        throw new GlutenNotSupportException(
          s"Not supported to map current ${i.getClass} call on function: $funcName.")
      }
      GenericExpressionTransformer(exprName, childTransformers, i)
    }

    // Try to match Iceberg static invoke first
    val icebergTransformer: Option[ExpressionTransformer] =
      if (funcName == "invoke") {
        icebergStaticInvokeMap.collectFirst {
          case (func, name) if objName.startsWith("org.apache.iceberg.spark.functions." + func) =>
            GenericExpressionTransformer(name, i.arguments.map(doTransform), i)
        }
      } else {
        None
      }

    icebergTransformer.getOrElse {
      funcName match {
        case "isLuhnNumber" =>
          validateAndTransform(ExpressionNames.LUHN_CHECK, Seq(doTransform(i.arguments.head)))

        case fn @ ("encode" | "decode") if objName.endsWith("UrlCodec") =>
          validateAndTransform("url_" + fn, Seq(doTransform(i.arguments.head)))

        case fn @ ("encode" | "decode")
            if objName.endsWith("Base64") && BackendsApiManager.getValidatorApiInstance
              .doExprValidate(ExpressionNames.BASE64, i) =>
          BackendsApiManager.getSparkPlanExecApiInstance.genBase64StaticInvokeTransformer(
            ExpressionNames.BASE64,
            doTransform(i.arguments.head),
            i
          )

        case fn if staticInvokeMap.contains(fn) =>
          validateAndTransform(staticInvokeMap(fn), i.arguments.map(doTransform))

        case _ =>
          throw new GlutenNotSupportException(
            s"Not supported to transform StaticInvoke with object: $objName, function: $funcName")
      }
    }
  }

  private def replaceInvokeWithExpressionTransformer(
      invoke: Invoke,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String]): ExpressionTransformer = {

    // Pattern matching for different Invoke types
    invoke match {
      // StructsToJson evaluator
      case StructsToJsonInvoke(options, child, timeZoneId) =>
        val toJsonExpr = StructsToJson(options, child, timeZoneId)
        checkTimeZone(toJsonExpr)
        val substraitExprName = getAndCheckSubstraitName(toJsonExpr, expressionsMap)
        BackendsApiManager.getSparkPlanExecApiInstance.genToJsonTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(child, attributeSeq, expressionsMap),
          toJsonExpr
        )

      // Unsupported invoke
      case _ =>
        throw new GlutenNotSupportException(
          s"Not supported to transform Invoke with function: $invoke")
    }
  }

  private def replaceWithExpressionTransformer0(
      expr: Expression,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String]): ExpressionTransformer = {
    logDebug(
      s"replaceWithExpressionTransformer expr: $expr class: ${expr.getClass} " +
        s"name: ${expr.prettyName}")

    checkTimeZone(expr)
    tryTransformWithoutExpressionMapping(expr, attributeSeq, expressionsMap).getOrElse {
      val substraitExprName: String = getAndCheckSubstraitName(expr, expressionsMap)
      val backendConverted = BackendsApiManager.getSparkPlanExecApiInstance
        .extraExpressionConverter(substraitExprName, expr, attributeSeq)

      backendConverted.getOrElse(
        transformExpression(expr, attributeSeq, expressionsMap, substraitExprName))
    }
  }

  /**
   * Transform expressions that don't have direct expression class mapping in expressionsMap. This
   * handles special cases like UDFs (Python, Scala, Hive), StaticInvoke, and Invoke expressions,
   * where the transformation logic is based on runtime information rather than expression class
   * type.
   *
   * @param expr
   *   The expression to transform
   * @param attributeSeq
   *   The sequence of attributes for binding
   * @param expressionsMap
   *   The expression class to substrait name mapping (not used for these cases)
   * @return
   *   Some(ExpressionTransformer) if the expression matches one of these special cases, None
   *   otherwise
   */
  private def tryTransformWithoutExpressionMapping(
      expr: Expression,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String]): Option[ExpressionTransformer] = {
    expr match {
      case pythonUDF: PythonUDF =>
        Option(replacePythonUDFWithExpressionTransformer(pythonUDF, attributeSeq, expressionsMap))
      case scalaUDF: ScalaUDF =>
        Option(replaceScalaUDFWithExpressionTransformer(scalaUDF, attributeSeq, expressionsMap))
      case _ if HiveUDFTransformer.isHiveUDF(expr) =>
        Option(
          BackendsApiManager.getSparkPlanExecApiInstance.genHiveUDFTransformer(expr, attributeSeq))
      case staticInvoke: StaticInvoke =>
        Option(
          replaceStaticInvokeWithExpressionTransformer(staticInvoke, attributeSeq, expressionsMap))
      case invoke: Invoke =>
        Option(replaceInvokeWithExpressionTransformer(invoke, attributeSeq, expressionsMap))
      case _ =>
        None
    }
  }

  private def transformExpression(
      expr: Expression,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String],
      substraitExprName: String): ExpressionTransformer = {
    expr match {
      case c: CreateArray =>
        val children =
          c.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap))
        CreateArrayTransformer(substraitExprName, children, c)
      case g: GetArrayItem =>
        BackendsApiManager.getSparkPlanExecApiInstance.genGetArrayItemTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(g.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(g.right, attributeSeq, expressionsMap),
          g
        )
      case c: CreateMap =>
        val children =
          c.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap))
        CreateMapTransformer(substraitExprName, children, c)
      case ea: ElementAt =>
        BackendsApiManager.getSparkPlanExecApiInstance.genElementAtTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(ea.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(ea.right, attributeSeq, expressionsMap),
          ea
        )
      case g: GetMapValue =>
        BackendsApiManager.getSparkPlanExecApiInstance.genGetMapValueTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(g.child, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(g.key, attributeSeq, expressionsMap),
          g
        )
      case m: MapEntries =>
        BackendsApiManager.getSparkPlanExecApiInstance.genMapEntriesTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(m.child, attributeSeq, expressionsMap),
          m)
      case m: MapFromEntries =>
        BackendsApiManager.getSparkPlanExecApiInstance.genMapFromEntriesTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(m.child, attributeSeq, expressionsMap),
          m
        )
      case e: Explode =>
        ExplodeTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(e.child, attributeSeq, expressionsMap),
          e)
      case p: PosExplode =>
        BackendsApiManager.getSparkPlanExecApiInstance.genPosExplodeTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(p.child, attributeSeq, expressionsMap),
          p,
          attributeSeq)
      case i: Inline =>
        BackendsApiManager.getSparkPlanExecApiInstance.genInlineTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(i.child, attributeSeq, expressionsMap),
          i)
      case a: Alias =>
        BackendsApiManager.getSparkPlanExecApiInstance.genAliasTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.child, attributeSeq, expressionsMap),
          a)
      case a: AttributeReference =>
        if (attributeSeq == null) {
          throw new UnsupportedOperationException("attributeSeq should not be null.")
        }
        val input = AttributeSeq(attributeSeq)
        if (input.indexOf(a.exprId) == -1) {
          // This situation may need developers to fix, although we just throw the below
          // exception to let the corresponding operator fall back.
          throw new UnsupportedOperationException(
            "Failed to bind reference: " +
              s"couldn't find $a in ${input.attrs.mkString("[", ",", "]")}")
        }
        val b = BindReferences
          .bindReference(expr, input, allowFailures = false)
          .asInstanceOf[BoundReference]
        AttributeReferenceTransformer(substraitExprName, a, b)
      case b: BoundReference =>
        BoundReferenceTransformer(substraitExprName, b)
      case l: Literal =>
        LiteralTransformer(l)
      case d: DateDiff =>
        BackendsApiManager.getSparkPlanExecApiInstance.genDateDiffTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(d.endDate, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(d.startDate, attributeSeq, expressionsMap),
          d
        )
      case r: Round if r.child.dataType.isInstanceOf[DecimalType] =>
        DecimalRoundTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(r.child, attributeSeq, expressionsMap),
          r)
      case t: ToUnixTimestamp =>
        BackendsApiManager.getSparkPlanExecApiInstance.genToUnixTimestampTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(t.timeExp, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(t.format, attributeSeq, expressionsMap),
          t
        )
      case u: UnixTimestamp =>
        BackendsApiManager.getSparkPlanExecApiInstance.genToUnixTimestampTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(u.timeExp, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(u.format, attributeSeq, expressionsMap),
          u
        )
      case t: TruncTimestamp =>
        BackendsApiManager.getSparkPlanExecApiInstance.genTruncTimestampTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(t.format, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(t.timestamp, attributeSeq, expressionsMap),
          t.timeZoneId,
          t
        )
      case m: MonthsBetween =>
        BackendsApiManager.getSparkPlanExecApiInstance.genMonthsBetweenTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(m.date1, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(m.date2, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(m.roundOff, attributeSeq, expressionsMap),
          m
        )
      case i: If =>
        IfTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(i.predicate, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(i.trueValue, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(i.falseValue, attributeSeq, expressionsMap),
          i
        )
      case cw: CaseWhen =>
        CaseWhenTransformer(
          substraitExprName,
          cw.branches.map {
            expr =>
              {
                (
                  replaceWithExpressionTransformer0(expr._1, attributeSeq, expressionsMap),
                  replaceWithExpressionTransformer0(expr._2, attributeSeq, expressionsMap))
              }
          },
          cw.elseValue.map {
            expr =>
              {
                replaceWithExpressionTransformer0(expr, attributeSeq, expressionsMap)
              }
          },
          cw
        )
      case i: In if i.list.exists(!_.foldable) =>
        val rewritten = rewriteIn(i)
        if (rewritten == i) {
          throw new GlutenNotSupportException(
            s"Cannot rewrite IN with non-foldable list entries when the expression is " +
              s"nondeterministic or the value is struct-typed: ${i.sql}")
        }
        // Use the same conversion for validation and translation, preserving the Spark expression.
        replaceWithExpressionTransformer0(rewritten, attributeSeq, expressionsMap)
      case i: In =>
        InTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(i.value, attributeSeq, expressionsMap),
          i)
      case i: InSet =>
        InSetTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(i.child, attributeSeq, expressionsMap),
          i)
      case s: ScalarSubquery =>
        ScalarSubqueryTransformer(substraitExprName, s)
      case c: Cast =>
        // Gluten uses session-level timezone for cast. If the per-expression timezone
        // differs from session timezone and the cast involves timestamp type, we must
        // fall back to Spark native execution to ensure correctness.
        // Note: Spark Cast applies zoneId recursively to array/map/struct elements,
        // so we must check nested types as well.
        c.timeZoneId.foreach {
          tz =>
            val sessionTz = SQLConf.get.sessionLocalTimeZone
            if (tz != sessionTz) {
              if (involvesTimestampType(c.child.dataType) || involvesTimestampType(c.dataType)) {
                throw new GlutenNotSupportException(
                  s"Cast with per-expression timezone '$tz' different from session timezone " +
                    s"'$sessionTz' is not supported when timestamp type is involved")
              }
            }
        }
        // Add trim node, as necessary.
        val newCast =
          BackendsApiManager.getSparkPlanExecApiInstance.genCastWithNewChild(c)
        CastTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(newCast.child, attributeSeq, expressionsMap),
          newCast)
      case s: String2TrimExpression =>
        val (srcStr, trimStr) = s match {
          case StringTrim(srcStr, trimStr) => (srcStr, trimStr)
          case StringTrimLeft(srcStr, trimStr) => (srcStr, trimStr)
          case StringTrimRight(srcStr, trimStr) => (srcStr, trimStr)
        }
        val children = trimStr
          .map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap))
          .toSeq ++
          Seq(replaceWithExpressionTransformer0(srcStr, attributeSeq, expressionsMap))
        GenericExpressionTransformer(
          substraitExprName,
          children,
          s
        )
      case s: StringTrimBoth =>
        val children = s.trimStr
          .map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap))
          .toSeq ++
          Seq(replaceWithExpressionTransformer0(s.srcStr, attributeSeq, expressionsMap))
        GenericExpressionTransformer(
          substraitExprName,
          children,
          s
        )
      case m: HashExpression[_] =>
        BackendsApiManager.getSparkPlanExecApiInstance.genHashExpressionTransformer(
          substraitExprName,
          m.children.map(
            expr => replaceWithExpressionTransformer0(expr, attributeSeq, expressionsMap)),
          m)
      case getStructField: GetStructField =>
        val boundStructField =
          bindToInputSchema(getStructField, attributeSeq).asInstanceOf[GetStructField]
        BackendsApiManager.getSparkPlanExecApiInstance.genGetStructFieldTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(boundStructField.child, attributeSeq, expressionsMap),
          boundStructField.ordinal,
          boundStructField)

      case getArrayStructFields: GetArrayStructFields =>
        val boundArrayStructFields =
          bindToInputSchema(getArrayStructFields, attributeSeq).asInstanceOf[GetArrayStructFields]
        GenericExpressionTransformer(
          substraitExprName,
          Seq(
            replaceWithExpressionTransformer0(
              boundArrayStructFields.child,
              attributeSeq,
              expressionsMap),
            LiteralTransformer(boundArrayStructFields.ordinal)),
          boundArrayStructFields
        )
      case t: StringTranslate =>
        BackendsApiManager.getSparkPlanExecApiInstance.genStringTranslateTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(t.srcExpr, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(t.matchingExpr, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(t.replaceExpr, attributeSeq, expressionsMap),
          t
        )
      case r: RegExpReplace =>
        BackendsApiManager.getSparkPlanExecApiInstance.genRegexpReplaceTransformer(
          substraitExprName,
          Seq(
            replaceWithExpressionTransformer0(r.subject, attributeSeq, expressionsMap),
            withRewrittenRegexPattern(r.regexp, attributeSeq, expressionsMap),
            replaceWithExpressionTransformer0(r.rep, attributeSeq, expressionsMap),
            replaceWithExpressionTransformer0(r.pos, attributeSeq, expressionsMap)
          ),
          r
        )
      case r: RLike =>
        GenericExpressionTransformer(
          substraitExprName,
          Seq(
            replaceWithExpressionTransformer0(r.left, attributeSeq, expressionsMap),
            withRewrittenRegexPattern(r.right, attributeSeq, expressionsMap)
          ),
          r
        )
      case r: RegExpExtract =>
        GenericExpressionTransformer(
          substraitExprName,
          Seq(
            replaceWithExpressionTransformer0(r.subject, attributeSeq, expressionsMap),
            withRewrittenRegexPattern(r.regexp, attributeSeq, expressionsMap),
            replaceWithExpressionTransformer0(r.idx, attributeSeq, expressionsMap)
          ),
          r
        )
      case r: RegExpExtractAll =>
        GenericExpressionTransformer(
          substraitExprName,
          Seq(
            replaceWithExpressionTransformer0(r.subject, attributeSeq, expressionsMap),
            withRewrittenRegexPattern(r.regexp, attributeSeq, expressionsMap),
            replaceWithExpressionTransformer0(r.idx, attributeSeq, expressionsMap)
          ),
          r
        )
      case instr: RegExpInStr =>
        // Spark's RegExpInStr carries a third `idx` child but ignores it during
        // evaluation (it always returns the start position of the whole match).
        // Velox's regexp_instr only takes (subject, regexp), so drop the idx child.
        GenericExpressionTransformer(
          substraitExprName,
          Seq(
            replaceWithExpressionTransformer0(instr.subject, attributeSeq, expressionsMap),
            withRewrittenRegexPattern(instr.regexp, attributeSeq, expressionsMap)
          ),
          instr
        )
      case size: Size =>
        // Covers Spark ArraySize which is replaced by Size(child, false).
        val child =
          replaceWithExpressionTransformer0(size.child, attributeSeq, expressionsMap)
        GenericExpressionTransformer(
          substraitExprName,
          Seq(child, LiteralTransformer(size.legacySizeOfNull)),
          size)
      case namedStruct: CreateNamedStruct =>
        BackendsApiManager.getSparkPlanExecApiInstance.genNamedStructTransformer(
          substraitExprName,
          namedStruct.children.map(
            replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          namedStruct,
          attributeSeq)
      case namedLambdaVariable: NamedLambdaVariable =>
        // namedlambdavariable('acc')-> <Integer, notnull>
        GenericExpressionTransformer(
          substraitExprName,
          LiteralTransformer(namedLambdaVariable.name),
          namedLambdaVariable
        )
      case lambdaFunction: LambdaFunction =>
        LambdaFunctionTransformer(
          substraitExprName,
          function = replaceWithExpressionTransformer0(
            lambdaFunction.function,
            attributeSeq,
            expressionsMap),
          arguments = lambdaFunction.arguments.map(
            replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          original = lambdaFunction
        )
      case j: JsonTuple =>
        val children =
          j.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap))
        JsonTupleExpressionTransformer(substraitExprName, children, j)
      case l: Like =>
        BackendsApiManager.getSparkPlanExecApiInstance.genLikeTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(l.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(l.right, attributeSeq, expressionsMap),
          l
        )
      case m: MakeDecimal =>
        GenericExpressionTransformer(
          substraitExprName,
          Seq(
            replaceWithExpressionTransformer0(m.child, attributeSeq, expressionsMap),
            LiteralTransformer(m.nullOnOverflow)),
          m
        )
      case _: NormalizeNaNAndZero | _: TaggingExpression | _: DynamicPruningExpression =>
        ChildTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(expr.children.head, attributeSeq, expressionsMap),
          expr
        )
      case e @ (_: GetDateField | _: GetTimeField)
          if DateTimeExpressionsTransformer.EXTRACT_DATE_FIELD_MAPPING.contains(e.getClass) =>
        ExtractDateTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(expr.children.head, attributeSeq, expressionsMap),
          expr)
      case _: StringToMap =>
        BackendsApiManager.getSparkPlanExecApiInstance.genStringToMapTransformer(
          substraitExprName,
          expr.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          expr)
      case _: FormatNumber =>
        BackendsApiManager.getSparkPlanExecApiInstance.genFormatNumberTransformer(
          substraitExprName,
          expr.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          expr)
      case c: CheckOverflow =>
        CheckOverflowTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(c.child, attributeSeq, expressionsMap),
          c)
      case c if c.getClass.getSimpleName.equals("CheckOverflowInTableInsert") =>
        throw new GlutenNotSupportException(
          "CheckOverflowInTableInsert is used in ANSI mode, but Gluten does not support ANSI mode."
        )
      case b: BinaryArithmetic if DecimalArithmeticUtil.isDecimalArithmetic(b) =>
        val exprName = BackendsApiManager.getSparkPlanExecApiInstance.getDecimalArithmeticExprName(
          substraitExprName,
          b,
          SparkShimLoader.getSparkShims.decimalAllowPrecisionLoss(b))
        if (!BackendsApiManager.getSettings.transformCheckOverflow) {
          GenericExpressionTransformer(
            exprName,
            expr.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
            expr
          )
        } else {
          genDecimalArithmeticTransformer(exprName, b, attributeSeq, expressionsMap)
        }
      case n: NaNvl =>
        BackendsApiManager.getSparkPlanExecApiInstance.genNaNvlTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(n.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(n.right, attributeSeq, expressionsMap),
          n
        )
      case a: AtLeastNNonNulls =>
        BackendsApiManager.getSparkPlanExecApiInstance.genAtLeastNNonNullsTransformer(
          substraitExprName,
          a.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          a
        )
      case m: MakeTimestamp =>
        // The 4 make_timestamp* builtins share this class; resolve the name from
        // dataType/failOnError since the static expressionsMap can't.
        val isNtz = m.dataType.typeName == "timestamp_ntz"
        val makeTimestampExprName = (isNtz, m.failOnError) match {
          case (true, true) => ExpressionNames.MAKE_TIMESTAMP_NTZ
          case (true, false) => ExpressionNames.TRY_MAKE_TIMESTAMP_NTZ
          case (false, true) => ExpressionNames.MAKE_TIMESTAMP
          case (false, false) => ExpressionNames.TRY_MAKE_TIMESTAMP
        }
        BackendsApiManager.getSparkPlanExecApiInstance.genMakeTimestampTransformer(
          makeTimestampExprName,
          m.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          m)
      case tsAdd: BinaryExpression if tsAdd.getClass.getSimpleName.equals("TimestampAdd") =>
        BackendsApiManager.getSparkPlanExecApiInstance.genTimestampAddTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(tsAdd.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(tsAdd.right, attributeSeq, expressionsMap),
          tsAdd
        )
      case tsDiff: BinaryExpression if tsDiff.getClass.getSimpleName.equals("TimestampDiff") =>
        BackendsApiManager.getSparkPlanExecApiInstance.genTimestampDiffTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(tsDiff.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(tsDiff.right, attributeSeq, expressionsMap),
          tsDiff
        )
      case e: Transformable =>
        val childrenTransformers =
          e.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap))
        e.getTransformer(childrenTransformers)
      case u: Uuid =>
        BackendsApiManager.getSparkPlanExecApiInstance.genUuidTransformer(substraitExprName, u)
      case f: ArrayFilter =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArrayFilterTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(f.argument, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(f.function, attributeSeq, expressionsMap),
          f
        )
      case arrayTransform: ArrayTransform =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArrayTransformTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(arrayTransform.argument, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(arrayTransform.function, attributeSeq, expressionsMap),
          arrayTransform
        )
      case arraySort: ArraySort =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArraySortTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(arraySort.argument, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(arraySort.function, attributeSeq, expressionsMap),
          arraySort
        )
      case tryEval @ TryEval(a: Add) =>
        BackendsApiManager.getSparkPlanExecApiInstance.genTryArithmeticTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.right, attributeSeq, expressionsMap),
          tryEval,
          ExpressionNames.CHECKED_ADD
        )
      case tryEval @ TryEval(a: Subtract) =>
        BackendsApiManager.getSparkPlanExecApiInstance.genTryArithmeticTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.right, attributeSeq, expressionsMap),
          tryEval,
          ExpressionNames.CHECKED_SUBTRACT
        )
      case tryEval @ TryEval(a: Divide) =>
        BackendsApiManager.getSparkPlanExecApiInstance.genTryArithmeticTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.right, attributeSeq, expressionsMap),
          tryEval,
          ExpressionNames.CHECKED_DIVIDE
        )
      case tryEval @ TryEval(a: Multiply) =>
        BackendsApiManager.getSparkPlanExecApiInstance.genTryArithmeticTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.right, attributeSeq, expressionsMap),
          tryEval,
          ExpressionNames.CHECKED_MULTIPLY
        )
      case a: Add =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArithmeticTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.right, attributeSeq, expressionsMap),
          a,
          ExpressionNames.CHECKED_ADD
        )
      case a: Subtract =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArithmeticTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.right, attributeSeq, expressionsMap),
          a,
          ExpressionNames.CHECKED_SUBTRACT
        )
      case a: Multiply =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArithmeticTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.right, attributeSeq, expressionsMap),
          a,
          ExpressionNames.CHECKED_MULTIPLY
        )
      case a: Divide =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArithmeticTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.right, attributeSeq, expressionsMap),
          a,
          ExpressionNames.CHECKED_DIVIDE
        )
      case i: IntegralDivide =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArithmeticTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(i.left, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(i.right, attributeSeq, expressionsMap),
          i,
          ExpressionNames.CHECKED_DIV
        )
      case tryEval: TryEval =>
        // This is a placeholder to handle try_eval(other expressions).
        BackendsApiManager.getSparkPlanExecApiInstance.genTryEvalTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(tryEval.child, attributeSeq, expressionsMap),
          tryEval
        )
      case a: ArrayForAll =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArrayForAllTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.argument, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.function, attributeSeq, expressionsMap),
          a
        )
      case a: ArrayExists =>
        BackendsApiManager.getSparkPlanExecApiInstance.genArrayExistsTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(a.argument, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(a.function, attributeSeq, expressionsMap),
          a
        )
      case arrayInsert: ArrayInsert =>
        val children = Seq(
          arrayInsert.srcArrayExpr,
          arrayInsert.posExpr,
          arrayInsert.itemExpr,
          Literal(arrayInsert.legacyNegativeIndex))
        BackendsApiManager.getSparkPlanExecApiInstance.genArrayInsertTransformer(
          substraitExprName,
          children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          arrayInsert
        )
      case s: Shuffle =>
        GenericExpressionTransformer(
          substraitExprName,
          Seq(
            replaceWithExpressionTransformer0(s.child, attributeSeq, expressionsMap),
            LiteralTransformer(Literal(s.randomSeed.get))),
          s)
      case c: PreciseTimestampConversion =>
        BackendsApiManager.getSparkPlanExecApiInstance.genPreciseTimestampConversionTransformer(
          substraitExprName,
          Seq(replaceWithExpressionTransformer0(c.child, attributeSeq, expressionsMap)),
          c
        )
      case t: TransformKeys =>
        BackendsApiManager.getSparkPlanExecApiInstance.genTransformKeysTransformer(
          substraitExprName,
          t.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          t
        )
      case e: EulerNumber =>
        LiteralTransformer(Literal(Math.E))
      case p: Pi =>
        LiteralTransformer(Literal(Math.PI))
      case v: SparkVersion =>
        LiteralTransformer(SPARK_VERSION_SHORT + " " + SPARK_REVISION)
      case dateAdd: DateAdd =>
        BackendsApiManager.getSparkPlanExecApiInstance.genDateAddTransformer(
          attributeSeq,
          substraitExprName,
          dateAdd.children,
          dateAdd
        )
      case ss: StringSplit =>
        BackendsApiManager.getSparkPlanExecApiInstance.genStringSplitTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(ss.str, attributeSeq, expressionsMap),
          withRewrittenRegexPattern(ss.regex, attributeSeq, expressionsMap),
          replaceWithExpressionTransformer0(ss.limit, attributeSeq, expressionsMap),
          ss
        )
      case j: JsonToStructs =>
        BackendsApiManager.getSparkPlanExecApiInstance.genFromJsonTransformer(
          substraitExprName,
          expr.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          j)
      case s: StructsToJson =>
        BackendsApiManager.getSparkPlanExecApiInstance.genToJsonTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(s.child, attributeSeq, expressionsMap),
          s
        )
      case u: UnBase64 =>
        BackendsApiManager.getSparkPlanExecApiInstance.genUnbase64Transformer(
          substraitExprName,
          replaceWithExpressionTransformer0(u.child, attributeSeq, expressionsMap),
          u
        )
      case ce if BackendsApiManager.getSparkPlanExecApiInstance.expressionFlattenSupported(ce) =>
        replaceFlattenedExpressionWithExpressionTransformer(
          substraitExprName,
          ce,
          attributeSeq,
          expressionsMap)
      case re: RaiseError =>
        val errorMessage =
          BackendsApiManager.getSparkPlanExecApiInstance.getErrorMessage(re)
        GenericExpressionTransformer(
          substraitExprName,
          replaceWithExpressionTransformer0(errorMessage, attributeSeq, expressionsMap),
          re)
      case expr =>
        GenericExpressionTransformer(
          substraitExprName,
          expr.children.map(replaceWithExpressionTransformer0(_, attributeSeq, expressionsMap)),
          expr
        )
    }
  }

  /**
   * Lets the backend rewrite the pattern argument of a regex expression (e.g. translate it to RE2
   * syntax) before it is written into the Substrait literal. Backends reject patterns they cannot
   * express by throwing [[GlutenNotSupportException]], which triggers fallback.
   */
  private def withRewrittenRegexPattern(
      patternChild: Expression,
      attributeSeq: Seq[Attribute],
      expressionsMap: Map[Class[_], String]): ExpressionTransformer = {
    replaceWithExpressionTransformer0(
      BackendsApiManager.getSparkPlanExecApiInstance.rewriteRegexPattern(patternChild),
      attributeSeq,
      expressionsMap)
  }

  /**
   * The backend evaluates time-zone-aware expressions in the session time zone, while an expression
   * keeps the time zone the analyzer set on it. The two differ when the session time zone changes
   * after a DataFrame is analyzed, so such an expression falls back. The check also runs when a
   * validated plan is converted for execution, so a plan validated in another session time zone
   * fails rather than return results in the current one. From Spark 4.0 a plan keeps the RDD it was
   * converted to, so a later action on the same plan is not checked again. Cast has its own check.
   */
  private def checkTimeZone(expr: Expression): Unit = expr match {
    case _: Cast =>
    case e: TimeZoneAwareExpression if !dependsOnTimeZone(e) =>
    case e: TimeZoneAwareExpression =>
      e.timeZoneId.foreach {
        tz =>
          val sessionTz = SQLConf.get.sessionLocalTimeZone
          if (tz != sessionTz) {
            throw new GlutenNotSupportException(
              s"${e.prettyName} with time zone '$tz' different from session time zone " +
                s"'$sessionTz' is not supported")
          }
      }
    case _ =>
  }

  /** Whether the result of the expression can depend on its time zone in the backend. */
  private def dependsOnTimeZone(expr: TimeZoneAwareExpression): Boolean = expr match {
    // A timestamp input is converted to seconds without the time zone.
    case e: ToTimestamp
        if e.left.dataType == TimestampType || e.left.dataType == TimestampNTZType =>
      false
    // These evaluate a timestamp_ntz input in UTC rather than in their time zone.
    case e: GetTimeField if e.child.dataType == TimestampNTZType => false
    case e: TimestampAdd if e.timestamp.dataType == TimestampNTZType => false
    case e: TimestampDiff if e.endTimestamp.dataType == TimestampNTZType => false
    case e: SubtractTimestamps if e.left.dataType == TimestampNTZType => false
    case e: TimestampAddYMInterval if e.left.dataType == TimestampNTZType => false
    // Units up to an hour add elapsed time.
    case e: TimestampAdd
        if Set("MICROSECOND", "MILLISECOND", "SECOND", "MINUTE", "HOUR")
          .contains(e.unit.toUpperCase(Locale.ROOT)) =>
      false
    // Truncation up to a second applies to the UTC value.
    case e: TruncTimestamp if e.format.foldable && truncatesToSecondOrFiner(e.format) => false
    // The time zone argument, if given, is used instead, and a timestamp_ntz result has none.
    case e: MakeTimestamp if e.timezone.isDefined || e.dataType == TimestampNTZType => false
    // A sequence of integers has no time zone.
    case e: Sequence
        if Seq(ByteType, ShortType, IntegerType, LongType).contains(e.start.dataType) =>
      false
    // The time zone is only used to parse timestamps.
    case e: JsonToStructs if !involvesAnyTimestampType(e.dataType) => false
    case e => !BackendsApiManager.getSparkPlanExecApiInstance.usesExpressionTimeZone(e)
  }

  private def truncatesToSecondOrFiner(format: Expression): Boolean = format.eval() match {
    case f: UTF8String =>
      Set("MICROSECOND", "MILLISECOND", "SECOND").contains(f.toString.toUpperCase(Locale.ROOT))
    case _ => false
  }

  private def involvesAnyTimestampType(dataType: DataType): Boolean = dataType match {
    case a: ArrayType => involvesAnyTimestampType(a.elementType)
    case m: MapType => involvesAnyTimestampType(m.keyType) || involvesAnyTimestampType(m.valueType)
    case s: StructType => s.exists(f => involvesAnyTimestampType(f.dataType))
    case udt: UserDefinedType[_] => involvesAnyTimestampType(udt.sqlType)
    case t => t.typeName.startsWith("timestamp")
  }

  /**
   * Recursively checks whether the given data type is, or contains, a TimestampType, including
   * nested array/map/struct/UDT element types.
   */
  private def involvesTimestampType(dataType: DataType): Boolean = dataType match {
    case TimestampType => true
    case a: ArrayType => involvesTimestampType(a.elementType)
    case m: MapType => involvesTimestampType(m.keyType) || involvesTimestampType(m.valueType)
    case s: StructType => s.exists(f => involvesTimestampType(f.dataType))
    case udt: UserDefinedType[_] => involvesTimestampType(udt.sqlType)
    case _ => false
  }

  private def getAndCheckSubstraitName(
      expr: Expression,
      expressionsMap: Map[Class[_], String]): String = {
    TestStats.addExpressionClassName(expr.getClass.getName)
    // Check whether Gluten supports this expression
    expressionsMap
      .get(expr.getClass)
      .filter(BackendsApiManager.getValidatorApiInstance.doExprValidate(_, expr))
      .getOrElse {
        throw new GlutenNotSupportException(
          s"Not supported to map spark function name" +
            s" to substrait function name: $expr, class name: ${expr.getClass.getSimpleName}.")
      }
  }

}
