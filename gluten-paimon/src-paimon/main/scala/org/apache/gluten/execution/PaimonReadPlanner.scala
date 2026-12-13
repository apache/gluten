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

import org.apache.gluten.substrait.rel.LocalFilesNode.ReadFileFormat

import org.apache.spark.sql.catalyst.expressions.Expression

import io.substrait.proto.ReadRel.LocalFiles.PaimonScanSpec
import org.apache.paimon.spark.PaimonScan
import org.apache.paimon.table.source.DataSplit

import java.util.{IdentityHashMap, Map => JMap}

/**
 * A backend plans the snapshot before any tasks start. A single unsupported split rejects the scan.
 */
trait PaimonReadPlanner extends Serializable {
  def sdkEnabled: Boolean

  def plan(
      scan: PaimonScan,
      splits: Seq[DataSplit],
      rawFormat: ReadFileFormat,
      filters: Seq[Expression]): Either[String, PaimonReadPlan]
}

object PaimonReadPlan {
  sealed trait Reader
  final case class Raw(partitionValues: JMap[String, String]) extends Reader
  final case class Sdk(spec: PaimonScanSpec) extends Reader

  def build(splits: Seq[DataSplit])(
      choose: DataSplit => Either[String, Reader]): Either[String, PaimonReadPlan] = {
    val readers = new IdentityHashMap[DataSplit, Reader](splits.size)
    val it = splits.iterator
    while (it.hasNext) {
      val split = it.next()
      choose(split) match {
        case Left(reason) => return Left(reason)
        case Right(reader) => readers.put(split, reader)
      }
    }
    Right(new PaimonReadPlan(readers))
  }
}

// Runtime pruning preserves the original DataSplit objects, including inside bucketed groups.
// Identity also avoids hashing file metadata when looking up a split.
final class PaimonReadPlan private (readers: IdentityHashMap[DataSplit, PaimonReadPlan.Reader]) {
  def reader(split: DataSplit): PaimonReadPlan.Reader = {
    val result = readers.get(split)
    require(result != null, "Paimon split was not part of the validated snapshot")
    result
  }
}
