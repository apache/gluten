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
package org.apache.gluten.extension.columnar.validator

import org.apache.spark.SparkFunSuite
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, IsNull}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.execution.{LeafExecNode, ProjectExec}
import org.apache.spark.sql.types._
import org.apache.spark.util.SparkVersionUtil

class GlutenCollationValidatorSuite extends SparkFunSuite {
  private case class InputPlan(override val output: Seq[Attribute]) extends LeafExecNode {
    override protected def doExecute(): RDD[InternalRow] = {
      throw new UnsupportedOperationException("Planning-only test")
    }
  }

  private def nestedTypes(stringType: DataType): Seq[DataType] = Seq(
    stringType,
    ArrayType(stringType),
    MapType(stringType, IntegerType),
    MapType(IntegerType, stringType),
    new StructType().add("nested", ArrayType(MapType(IntegerType, stringType)))
  )

  test("non-binary collation in a row input is rejected even with primitive output") {
    assume(SparkVersionUtil.gteSpark40)
    Seq("UTF8_LCASE", "UNICODE").foreach {
      collation =>
        val stringType = CatalystSqlParser.parseDataType(s"STRING COLLATE $collation")
        nestedTypes(stringType).foreach {
          dataType =>
            val value = AttributeReference("value", dataType)()
            val plan = ProjectExec(Seq(Alias(IsNull(value), "missing")()), InputPlan(Seq(value)))
            assert(plan.output.map(_.dataType) == Seq(BooleanType))
            assert(
              Validators.FallbackByCollation.validate(plan) ==
                Validator.Failed("Project has non-binary collation in input/output schema"))
        }
    }
  }

  test("non-binary collation in output is rejected") {
    assume(SparkVersionUtil.gteSpark40)
    val stringType = CatalystSqlParser.parseDataType("STRING COLLATE UTF8_LCASE")
    nestedTypes(stringType).foreach {
      dataType =>
        val plan = InputPlan(Seq(AttributeReference("value", dataType)()))
        assert(Validators.FallbackByCollation.validate(plan).isInstanceOf[Validator.Failed])
    }
  }

  test("binary strings and nested binary strings remain supported") {
    nestedTypes(StringType).foreach {
      dataType =>
        val value = AttributeReference("value", dataType)()
        val input = InputPlan(Seq(value))
        val plan = ProjectExec(Seq(Alias(IsNull(value), "missing")()), input)
        assert(Validators.FallbackByCollation.validate(input) == Validator.Passed)
        assert(Validators.FallbackByCollation.validate(plan) == Validator.Passed)
    }
  }
}
