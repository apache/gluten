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
package org.apache.spark.sql.execution

import org.apache.gluten.extension.columnar.FallbackTags

import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.columnar.CachedBatchSerializer
import org.apache.spark.sql.execution.columnar.{CachedRDDBuilder, DefaultCachedBatchSerializer, InMemoryRelation, InMemoryTableScanExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{LongType, StructType}

import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.{mock, when}
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.mutable.ArrayBuffer

class VeloxCacheFallbackReasonSuite extends AnyFunSuite {
  private def withCacheConf(f: SQLConf => Unit): Unit = {
    val conf = new SQLConf
    conf.setConfString("spark.gluten.enabled", "true")
    conf.setConfString("spark.sql.codegen.maxFields", "100")
    conf.setConfString("spark.sql.inMemoryColumnarStorage.enableVectorizedReader", "true")
    SQLConf.withExistingConf(conf)(f(conf))
  }

  private def glutenSerializer(): CachedBatchSerializer = {
    val serializer = mock(classOf[ColumnarCachedBatchSerializer])
    when(serializer.supportsColumnarOutput(any(classOf[StructType]))).thenReturn(true)
    serializer
  }

  private def cacheScan(
      columns: Int,
      serializer: CachedBatchSerializer = glutenSerializer()): InMemoryTableScanExec = {
    val output = (0 until columns).map(i => AttributeReference(s"c$i", LongType)())
    val builder = mock(classOf[CachedRDDBuilder])
    when(builder.serializer).thenReturn(serializer)
    val relation = InMemoryRelation(output, builder, Nil)
    InMemoryTableScanExec(output.take(1), Nil, relation)
  }

  private def classifications(scan: InMemoryTableScanExec): (Seq[String], Int) = {
    val reasons = ArrayBuffer.empty[String]
    var nativeNodes = 0
    GlutenExplainUtils.visitFallbackNodes(
      scan,
      (_, reason) => {
        reasons += reason
        ()
      },
      _ => nativeNodes += 1)
    (reasons.toSeq, nativeNodes)
  }

  test("cache at the field limit remains classified as Gluten") {
    withCacheConf {
      _ =>
        val scan = cacheScan(100)
        assert(scan.supportsColumnar)
        assert(classifications(scan) == ((Seq.empty, 1)))
    }
  }

  test("wide cache reports the field limit even for a narrow projection") {
    withCacheConf {
      _ =>
        val scan = cacheScan(101)
        assert(scan.output.size == 1)
        assert(!scan.supportsColumnar)
        assert(classifications(scan) ==
          ((
            Seq("InMemoryTableScan does not support columnar output; " +
              "the cached schema exceeds the current spark.sql.codegen.maxFields=100"),
            0)))
    }
  }

  test("raising the field limit after planning does not implicate the serializer") {
    withCacheConf {
      conf =>
        val scan = cacheScan(101)
        conf.setConfString("spark.sql.codegen.maxFields", "101")
        assert(!scan.supportsColumnar)
        assert(classifications(scan) ==
          ((Seq("InMemoryTableScan does not support columnar output"), 0)))
    }
  }

  test("raising the field limit restores Gluten cache classification") {
    withCacheConf {
      conf =>
        conf.setConfString("spark.sql.codegen.maxFields", "101")
        val scan = cacheScan(101)
        assert(scan.supportsColumnar)
        assert(classifications(scan) == ((Seq.empty, 1)))
    }
  }

  test("disabled vectorized cache reads report the disabled setting") {
    withCacheConf {
      conf =>
        conf.setConfString("spark.sql.inMemoryColumnarStorage.enableVectorizedReader", "false")
        val scan = cacheScan(1)
        assert(!scan.supportsColumnar)
        assert(classifications(scan) ==
          ((
            Seq("InMemoryTableScan does not support columnar output; " +
              "current spark.sql.inMemoryColumnarStorage.enableVectorizedReader is false"),
            0)))
    }
  }

  test("a serializer rejecting the cached schema reports its name") {
    withCacheConf {
      _ =>
        val serializer = mock(classOf[CachedBatchSerializer])
        val scan = cacheScan(1, serializer)
        assert(!scan.supportsColumnar)
        val expected = "InMemoryTableScan does not support columnar output; " +
          s"cache serializer ${serializer.getClass.getName} currently rejects the cached schema"
        assert(classifications(scan) == ((Seq(expected), 0)))
    }
  }

  test("vanilla columnar cache reports its serializer instead of a disabled cache") {
    withCacheConf {
      _ =>
        val serializer = new DefaultCachedBatchSerializer
        val scan = cacheScan(1, serializer)
        assert(scan.supportsColumnar)
        val expected = s"Cache serializer ${serializer.getClass.getName} " +
          "does not provide Gluten columnar batches"
        assert(classifications(scan) == ((Seq(expected), 0)))
    }
  }

  test("cache fallback preserves a specific physical fallback tag") {
    withCacheConf {
      _ =>
        val scan = cacheScan(101)
        val logical = LocalRelation(scan.relation.output)
        FallbackTags.add(logical, "logical cache fallback")
        scan.setLogicalLink(logical)
        FallbackTags.add(scan, "specific cache fallback")
        assert(classifications(scan) == ((Seq("specific cache fallback"), 0)))
    }
  }

  test("cache fallback preserves a specific logical fallback tag") {
    withCacheConf {
      _ =>
        val scan = cacheScan(101)
        val logical = LocalRelation(scan.relation.output)
        FallbackTags.add(logical, "logical cache fallback")
        scan.setLogicalLink(logical)
        assert(classifications(scan) == ((Seq("logical cache fallback"), 0)))
    }
  }
}
