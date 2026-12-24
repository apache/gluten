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
package org.apache.gluten.extension.columnar

import org.apache.gluten.config.GlutenConfig
import org.apache.gluten.execution.{ColumnarCollectLimitBaseExec, ColumnarCollectTailBaseExec}
import org.apache.gluten.extension.columnar.validator.{Validator, Validators}
import org.apache.gluten.extension.columnar.validator.Validators._
import org.apache.gluten.utils.BackendTestUtils

import org.apache.spark.SparkFunSuite
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.execution.{CollectLimitExec, CollectTailExec, LeafExecNode}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.vectorized.ColumnarBatch

class GlutenCollectLimitAndTailRuleSuite extends SparkFunSuite {
  import GlutenCollectLimitAndTailRuleSuite.ColumnarInputPlan

  private val child = ColumnarInputPlan(Seq(AttributeReference("id", LongType, nullable = false)()))
  private val collectTail = CollectTailExec(5, child)
  private val collectLimit = CollectLimitExec(5, child)

  private def withConf(entries: (String, String)*)(f: => Unit): Unit = {
    val conf = new SQLConf
    entries.foreach { case (k, v) => conf.setConfString(k, v) }
    SQLConf.withExistingConf(conf)(f)
  }

  test("default and SortShuffleManager follow backend columnar shuffle support") {
    val configs: Seq[Seq[(String, String)]] = Seq(
      Seq.empty,
      Seq("spark.shuffle.manager" -> "sort"),
      Seq("spark.shuffle.manager" -> "tungsten-sort"),
      Seq("spark.shuffle.manager" -> "org.apache.spark.shuffle.sort.SortShuffleManager")
    )
    configs.foreach {
      entries =>
        withConf(entries: _*) {
          val validator = Validators.newValidator(GlutenConfig.get)
          val tailOut = CollectTailTransformerRule().apply(collectTail)
          val limitOut = CollectLimitTransformerRule().apply(collectLimit)
          if (BackendTestUtils.isCHBackendLoaded()) {
            assert(tailOut.isInstanceOf[ColumnarCollectTailBaseExec], entries)
            assert(limitOut.isInstanceOf[ColumnarCollectLimitBaseExec], entries)
            assert(validator.validate(collectTail) == Validator.Passed, entries)
            assert(validator.validate(collectLimit) == Validator.Passed, entries)
          } else {
            assert(tailOut eq collectTail, entries)
            assert(limitOut eq collectLimit, entries)
            assert(
              validator.validate(collectTail) ==
                Validator.Failed(
                  "[FallbackByBackendSettings] Validation failed on node CollectTail"),
              entries)
            assert(
              validator.validate(collectLimit) ==
                Validator.Failed(
                  "[FallbackByBackendSettings] Validation failed on node CollectLimit"),
              entries)
          }
        }
    }
  }

  test("columnar shuffle managers allow CollectTail and CollectLimit offloading") {
    val managers = Seq(
      "org.apache.spark.shuffle.sort.ColumnarShuffleManager",
      "org.apache.spark.shuffle.GlutenShuffleManager"
    )
    managers.foreach {
      manager =>
        withConf("spark.shuffle.manager" -> manager) {
          val validator = Validators.newValidator(GlutenConfig.get)
          assert(
            CollectTailTransformerRule()
              .apply(collectTail)
              .isInstanceOf[ColumnarCollectTailBaseExec],
            manager)
          assert(
            CollectLimitTransformerRule()
              .apply(collectLimit)
              .isInstanceOf[ColumnarCollectLimitBaseExec],
            manager)
          assert(validator.validate(collectTail) == Validator.Passed, manager)
          assert(validator.validate(collectLimit) == Validator.Passed, manager)
        }
    }
  }

  test("disabling columnar shuffle prevents CollectTail and CollectLimit offloading") {
    withConf(
      "spark.shuffle.manager" -> "org.apache.spark.shuffle.sort.ColumnarShuffleManager",
      GlutenConfig.COLUMNAR_SHUFFLE_ENABLED.key -> "false") {
      val validator = Validators.newValidator(GlutenConfig.get)
      val userOptionValidator = Validator.builder().fallbackByUserOptions().build()
      assert(CollectTailTransformerRule().apply(collectTail) eq collectTail)
      assert(CollectLimitTransformerRule().apply(collectLimit) eq collectLimit)
      assert(
        validator.validate(collectTail) ==
          Validator.Failed("[FallbackByBackendSettings] Validation failed on node CollectTail"))
      assert(
        validator.validate(collectLimit) ==
          Validator.Failed("[FallbackByBackendSettings] Validation failed on node CollectLimit"))
      assert(
        userOptionValidator.validate(collectTail) ==
          Validator.Failed("[FallbackByUserOptions] Validation failed on node CollectTail"))
      assert(
        userOptionValidator.validate(collectLimit) ==
          Validator.Failed("[FallbackByUserOptions] Validation failed on node CollectLimit"))
    }
  }

  test("operator configs disable CollectTail and CollectLimit independently") {
    withConf(
      "spark.shuffle.manager" -> "org.apache.spark.shuffle.sort.ColumnarShuffleManager",
      GlutenConfig.COLUMNAR_COLLECT_TAIL_ENABLED.key -> "false") {
      val validator = Validators.newValidator(GlutenConfig.get)
      assert(CollectTailTransformerRule().apply(collectTail) eq collectTail)
      assert(
        CollectLimitTransformerRule()
          .apply(collectLimit)
          .isInstanceOf[ColumnarCollectLimitBaseExec])
      assert(
        validator.validate(collectTail) ==
          Validator.Failed("[FallbackByUserOptions] Validation failed on node CollectTail"))
      assert(validator.validate(collectLimit) == Validator.Passed)
    }

    withConf(
      "spark.shuffle.manager" -> "org.apache.spark.shuffle.sort.ColumnarShuffleManager",
      GlutenConfig.COLUMNAR_COLLECT_LIMIT_ENABLED.key -> "false") {
      val validator = Validators.newValidator(GlutenConfig.get)
      assert(
        CollectTailTransformerRule()
          .apply(collectTail)
          .isInstanceOf[ColumnarCollectTailBaseExec])
      assert(CollectLimitTransformerRule().apply(collectLimit) eq collectLimit)
      assert(validator.validate(collectTail) == Validator.Passed)
      assert(
        validator.validate(collectLimit) ==
          Validator.Failed("[FallbackByUserOptions] Validation failed on node CollectLimit"))
    }
  }
}

object GlutenCollectLimitAndTailRuleSuite {
  private case class ColumnarInputPlan(override val output: Seq[Attribute]) extends LeafExecNode {
    override def supportsColumnar: Boolean = true

    override protected def doExecute(): RDD[InternalRow] = {
      throw new UnsupportedOperationException("Planning-only test")
    }

    override protected def doExecuteColumnar(): RDD[ColumnarBatch] = {
      throw new UnsupportedOperationException("Planning-only test")
    }
  }
}
