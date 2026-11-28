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

import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions.{NativeDataFile, NativeDeletionFile, NativeReadSpec}
import org.scalatest.funsuite.AnyFunSuite

class PaimonNativeProtocolSuite extends AnyFunSuite {
  test("unknown delete counts survive serialization without becoming zero") {
    val unknown = NativeDataFile.newBuilder().setPath("file:///old.parquet").build()
    val zero = unknown.toBuilder.setDeleteRowCount(0).build()
    assert(!NativeDataFile.parseFrom(unknown.toByteArray).hasDeleteRowCount)
    assert(NativeDataFile.parseFrom(zero.toByteArray).hasDeleteRowCount)
    assert(NativeDataFile.parseFrom(zero.toByteArray).getDeleteRowCount == 0)
  }

  test("one logical split retains multiple files and aligned deletion metadata") {
    val dv = NativeDeletionFile.newBuilder().setPath("file:///index").setOffset(7).setLength(25)
    val split = NativeReadSpec.newBuilder().setSnapshotId(9).setRawConvertible(false)
      .addDataFiles(NativeDataFile.newBuilder().setPath("file:///old.orc").setDeletionFile(dv))
      .addDataFiles(NativeDataFile.newBuilder().setPath("file:///new.parquet"))
      .putPartitionValues("region", "CN").addNullPartitionKeys("dt").build()
    val restored = NativeReadSpec.parseFrom(split.toByteArray)
    assert(restored.getDataFilesCount == 2)
    assert(restored.getDataFiles(0).hasDeletionFile)
    assert(!restored.getDataFiles(0).getDeletionFile.hasCardinality)
    assert(!restored.getDataFiles(1).hasDeletionFile)
    assert(restored.getNullPartitionKeys(0) == "dt")
    assert(restored.getSnapshotId == 9 && !restored.getRawConvertible)
  }
}
