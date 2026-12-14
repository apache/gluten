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
package org.apache.gluten.extension

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.expression.aggregate.{HLLAdapter, VeloxHLLAdapter}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{CaseWhen, EqualTo, Expression, IsNaN, Literal, UnixMicros}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, HyperLogLogPlusPlus}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LogicalPlan}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, AGGREGATE_EXPRESSION}
import org.apache.spark.sql.types._

case class HLLRewriteRule(spark: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (
      !GlutenConfig.get.enableNativeHyperLogLogAggregateFunction ||
      !GlutenConfig.get.enableColumnarHashAgg
    ) {
      return plan
    }
    plan.transformUpWithPruning(_.containsPattern(AGGREGATE)) {
      case a: Aggregate =>
        a.transformExpressionsWithPruning(_.containsPattern(AGGREGATE_EXPRESSION)) {
          case aggExpr @ AggregateExpression(hll: HyperLogLogPlusPlus, _, _, _, _)
              if isSupportedDataType(hll.child.dataType) =>
            val relativeSD = Literal(hll.relativeSD)
            if (a.isStreaming) {
              // Keep the existing buffer layout for streaming checkpoints.
              aggExpr.copy(aggregateFunction = HLLAdapter(
                hll.child,
                relativeSD,
                hll.mutableAggBufferOffset,
                hll.inputAggBufferOffset))
            } else if (
              hll.child.dataType != BooleanType &&
              VeloxHLLAdapter.supportsRelativeSD(hll.relativeSD)
            ) {
              aggExpr.copy(aggregateFunction = VeloxHLLAdapter(
                normalizeForVelox(hll.child),
                relativeSD,
                hll.mutableAggBufferOffset,
                hll.inputAggBufferOffset))
            } else {
              aggExpr
            }
        }
    }
  }

  private def normalizeForVelox(child: Expression): Expression = child.dataType match {
    // Velox hashes timestamps at millisecond precision. Preserve Spark's full input precision.
    case TimestampType => UnixMicros(child)
    // Match Spark HLL++'s equality for signed zero and all NaN bit patterns before hashing.
    case FloatType => normalizeFloatingPoint(child, Literal(0.0f), Literal(Float.NaN))
    case DoubleType => normalizeFloatingPoint(child, Literal(0.0d), Literal(Double.NaN))
    case _ => child
  }

  private def normalizeFloatingPoint(child: Expression, zero: Literal, nan: Literal): Expression =
    CaseWhen(Seq(IsNaN(child) -> nan, EqualTo(child, zero) -> zero), Some(child))

  private def isSupportedDataType(dataType: DataType): Boolean = {
    dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
          StringType | _: CharType | _: DecimalType | DateType | TimestampType | BinaryType =>
        true
      case _ => false
    }
  }
}
