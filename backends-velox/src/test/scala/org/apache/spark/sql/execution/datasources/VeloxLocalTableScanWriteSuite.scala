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
package org.apache.spark.sql.execution.datasources

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{VeloxColumnarToRowExec, VeloxLocalTableScanTransformer, VeloxWholeStageTransformerSuite}
import org.apache.gluten.extension.RemoveRedundantLocalTableScan

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.CodegenObjectFactoryMode.{CODEGEN_ONLY, NO_CODEGEN}
import org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation
import org.apache.spark.sql.execution.{CollapseCodegenStages, CommandResultExec, InputAdapter, LocalTableScanExec, LocalTableScanTransformer, ProjectExec, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.internal.SQLConf

class VeloxLocalTableScanWriteSuite extends VeloxWholeStageTransformerSuite {

  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  private def hasFusedProjectAndScan(plan: SparkPlan): Boolean = {
    def inStage(node: SparkPlan): Boolean = node match {
      case _: InputAdapter | _: WholeStageCodegenExec => false
      case ProjectExec(_, _: LocalTableScanExec) => true
      case other => other.children.exists(inStage)
    }
    plan.exists {
      case stage: WholeStageCodegenExec => inStage(stage.child)
      case _ => false
    }
  }

  for {
    adaptive <- Seq(true, false)
    plannedWrite <- Seq(true, false)
    codegenMode <- Seq(CODEGEN_ONLY, NO_CODEGEN)
  } {
    test(s"local scan INSERT VALUES (AQE=$adaptive, planned write=$plannedWrite, $codegenMode)") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
        SQLConf.ADAPTIVE_EXECUTION_FORCE_APPLY.key -> adaptive.toString,
        SQLConf.PLANNED_WRITE_ENABLED.key -> plannedWrite.toString,
        SQLConf.CODEGEN_FACTORY_MODE.key -> codegenMode.toString,
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> (codegenMode == CODEGEN_ONLY).toString,
        SQLConf.ANSI_ENABLED.key -> "false",
        SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConvertToLocalRelation.ruleName,
        GlutenConfig.COLUMNAR_LOCAL_TABLE_SCAN_ENABLED.key -> "true",
        GlutenConfig.COLUMNAR_PROJECT_ENABLED.key -> "false",
        GlutenConfig.NATIVE_WRITER_ENABLED.key -> "false"
      ) {
        withTable("local_scan_write") {
          spark.sql("CREATE TABLE local_scan_write (id BIGINT) USING PARQUET")
          FileFormatWriter.executedPlan = None
          val insert = spark.sql("INSERT INTO local_scan_write VALUES (1), (2)")
          insert.collect()

          val writePlan = FileFormatWriter.executedPlan.getOrElse {
            fail("Expected the executed file-writer plan")
          }
          // AQE wraps the command for planned writes, or its input for unplanned writes.
          val adaptiveCandidate = if (plannedWrite) {
            insert.queryExecution.executedPlan match {
              case result: CommandResultExec => result.commandPhysicalPlan
              case other => fail(s"Expected the executed insert command, got:\n$other")
            }
          } else {
            writePlan
          }
          adaptiveCandidate match {
            case aqe: AdaptiveSparkPlanExec => assert(adaptive && aqe.isFinalPlan, aqe)
            case other => assert(!adaptive, s"Expected an executed adaptive writer, got:\n$other")
          }
          val plan = writePlan match {
            case aqe: AdaptiveSparkPlanExec => aqe.executedPlan
            case other => other
          }
          assert(V1WritesUtils.getWriteFilesOpt(plan).isDefined == plannedWrite, plan)
          assert(
            plan.exists {
              case ProjectExec(_, _: LocalTableScanExec) => true
              case _ => false
            },
            plan)
          if (codegenMode == CODEGEN_ONLY) {
            assert(hasFusedProjectAndScan(plan), plan)
          }
          assert(!plan.exists(_.isInstanceOf[LocalTableScanTransformer]), plan)
          checkAnswer(spark.sql("SELECT * FROM local_scan_write"), Seq(Row(1L), Row(2L)))
        }
      }
    }
  }

  test("the writer cast and native local scan cannot fuse without cleanup") {
    withSQLConf(
      SQLConf.CODEGEN_FACTORY_MODE.key -> CODEGEN_ONLY.toString,
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConvertToLocalRelation.ruleName
    ) {
      val castPlan = spark.sql("SELECT CAST(id AS BIGINT) FROM VALUES (1), (2) AS t(id)")
        .queryExecution.sparkPlan
      val preCleanup = castPlan match {
        case project @ ProjectExec(_, scan: LocalTableScanExec) =>
          project.copy(child = VeloxColumnarToRowExec(VeloxLocalTableScanTransformer.replace(scan)))
        case other => fail(s"Expected a writer cast over a local scan, got:\n$other")
      }
      val collapse = CollapseCodegenStages()
      val withoutCleanup = collapse(preCleanup)
      assert(withoutCleanup.isInstanceOf[WholeStageCodegenExec], withoutCleanup)
      assert(!hasFusedProjectAndScan(withoutCleanup), withoutCleanup)
      val withCleanup = collapse(RemoveRedundantLocalTableScan(preCleanup))
      assert(hasFusedProjectAndScan(withCleanup), withCleanup)
    }
  }
}
