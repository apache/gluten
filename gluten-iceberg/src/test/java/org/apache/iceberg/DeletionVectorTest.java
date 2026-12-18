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
package org.apache.iceberg;

import org.apache.gluten.ContentFileUtil;

import org.junit.Assert;
import org.junit.Test;

public class DeletionVectorTest {
  @Test
  public void validatesBlobAgainstDataFileAndPuffinLength() {
    FileMetadata.Builder builder =
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withPath("dv.puffin")
            .withFormat(FileFormat.PUFFIN)
            .withFileSizeInBytes(128)
            .withRecordCount(1)
            .withReferencedDataFile("data.parquet")
            .withContentOffset(64);
    DeleteFile dv = builder.withContentSizeInBytes(64).build();
    ((BaseFile<?>) dv).setDataSequenceNumber(1L);
    Assert.assertTrue(ContentFileUtil.isValidDeletionVector(dv, "data.parquet"));
    Assert.assertFalse(ContentFileUtil.isValidDeletionVector(dv, "other.parquet"));

    DeleteFile truncated = builder.withContentSizeInBytes(Long.MAX_VALUE).build();
    ((BaseFile<?>) truncated).setDataSequenceNumber(1L);
    Assert.assertFalse(ContentFileUtil.isValidDeletionVector(truncated, "data.parquet"));
  }
}
