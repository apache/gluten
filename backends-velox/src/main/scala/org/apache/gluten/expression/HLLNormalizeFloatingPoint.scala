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

import org.apache.spark.sql.catalyst.expressions.{CaseWhen, EqualTo, Expression, IsNaN, Literal, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.types.{DataType, FloatType}

/**
 * Maps -0.0 to 0.0 and every NaN to the canonical NaN, so that the HLL hash matches Spark HLL++'s
 * equality. Evaluates the child once. The child must be a float or double. The native plan uses the
 * equivalent [[CaseWhen]].
 */
case class HLLNormalizeFloatingPoint(child: Expression)
  extends UnaryExpression
  with CodegenFallback {

  override def dataType: DataType = child.dataType

  override protected def nullSafeEval(input: Any): Any = input match {
    case f: Float => if (f.isNaN) Float.NaN else if (f == 0.0f) 0.0f else f
    case d: Double => if (d.isNaN) Double.NaN else if (d == 0.0d) 0.0d else d
  }

  /** The equivalent expression built from functions that Velox supports. */
  def asCaseWhen: CaseWhen = {
    val (zero, nan) = dataType match {
      case FloatType => (Literal(0.0f), Literal(Float.NaN))
      case _ => (Literal(0.0d), Literal(Double.NaN))
    }
    CaseWhen(Seq(IsNaN(child) -> nan, EqualTo(child, zero) -> zero), Some(child))
  }

  override protected def withNewChildInternal(newChild: Expression): HLLNormalizeFloatingPoint =
    copy(child = newChild)
}
