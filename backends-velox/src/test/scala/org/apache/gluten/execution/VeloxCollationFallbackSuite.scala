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
package org.apache.gluten.execution

import org.apache.gluten.extension.columnar.FallbackTags

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.execution.ProjectExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, StructType}

class VeloxCollationFallbackSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  Seq("UTF8_LCASE", "UNICODE", "UTF8_BINARY").foreach {
    collation =>
      testWithMinSparkVersion(s"$collation row input with a primitive projection", "4.0") {
        withSQLConf(
          SQLConf.ANSI_ENABLED.key -> "false",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          withTempView("collated_row_input") {
            val stringType = CatalystSqlParser.parseDataType(s"STRING COLLATE $collation")
            val schema = new StructType().add("value", stringType, nullable = true)
            val rows = spark.sparkContext.parallelize(Seq(Row("one"), Row(null), Row("TWO")), 1)
            spark.createDataFrame(rows, schema).createOrReplaceTempView("collated_row_input")

            runQueryAndCompare(
              "SELECT max(missing) FROM " +
                "(SELECT value IS NULL AS missing FROM collated_row_input)",
              noFallBack = false) {
              df =>
                val plan = df.queryExecution.executedPlan
                val rowProjects = collect(plan) { case p: ProjectExec => p }
                val nativeProjects = collect(plan) { case p: ProjectExecTransformer => p }
                val conversions = collect(plan) { case r: RowToVeloxColumnarExec => r }

                assert(
                  collect(plan) { case a: HashAggregateExecTransformer => a }.nonEmpty,
                  plan)
                assert(conversions.nonEmpty, plan)

                if (collation == "UTF8_BINARY") {
                  assert(rowProjects.isEmpty, plan)
                  assert(nativeProjects.nonEmpty, plan)
                  assert(
                    nativeProjects.exists(_.child.output.map(_.dataType) == Seq(stringType)),
                    plan)
                } else {
                  assert(nativeProjects.isEmpty, plan)
                  assert(rowProjects.size == 1, plan)
                  val project = rowProjects.head
                  assert(project.child.output.map(_.dataType) == Seq(stringType), plan)
                  assert(project.output.map(_.dataType) == Seq(BooleanType), plan)
                  assert(project.child.find(_.isInstanceOf[TransformSupport]).isEmpty, plan)
                  // A later native validation failure must not mask a missing registration.
                  val fallbackReason = FallbackTags
                    .getOption(project)
                    .orElse(project.logicalLink.flatMap(FallbackTags.getOption))
                    .map(_.reason())
                  assert(
                    fallbackReason.exists(
                      _.contains("Project has non-binary collation in input/output schema")),
                    fallbackReason)
                  assert(
                    conversions.forall(_.child.output.map(_.dataType) == Seq(BooleanType)),
                    plan)
                }
            }
          }
        }
      }
  }
}
