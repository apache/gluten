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
package org.apache.spark.sql.execution.datasources.v2

import org.apache.spark.sql.catalyst.expressions.{DynamicPruningExpression, Expression}
import org.apache.spark.sql.connector.read.InputPartition

import org.apache.paimon.predicate.PredicateBuilder
import org.apache.paimon.spark.{PaimonBucketedInputPartition, PaimonInputPartition, PaimonScan, SparkV2FilterConverter}
import org.apache.paimon.table.source.DataSplit

import scala.collection.JavaConverters._

/** Prune splits within their original Spark partition groups, preserving Paimon's bucket keys. */
object PaimonRuntimeFiltering {
  def prune(
      scan: PaimonScan,
      filters: Seq[Expression],
      partitions: Seq[Seq[InputPartition]]): Seq[Seq[InputPartition]] = {
    val converter = SparkV2FilterConverter(scan.table.rowType().project(scan.table.partitionKeys()))
    val predicates = filters.flatMap {
      case DynamicPruningExpression(e) =>
        DataSourceV2Strategy.translateRuntimeFilterV2(e).flatMap(converter.convert(_))
      case _ => None
    }
    if (predicates.isEmpty) return partitions

    val predicate = PredicateBuilder.and(predicates.asJava)
    def prunePartition(input: InputPartition): Option[InputPartition] = {
      val part = input.asInstanceOf[PaimonInputPartition]
      val kept = part.splits.filter(s => predicate.test(s.asInstanceOf[DataSplit].partition()))
      if (kept.isEmpty) None
      else if (kept.size == part.splits.size) Some(part)
      else part match {
        case b: PaimonBucketedInputPartition => Some(b.copy(splits = kept))
        case _ => Some(PaimonInputPartition(kept))
      }
    }
    partitions.map(_.flatMap(prunePartition)).filter(_.nonEmpty)
  }
}
