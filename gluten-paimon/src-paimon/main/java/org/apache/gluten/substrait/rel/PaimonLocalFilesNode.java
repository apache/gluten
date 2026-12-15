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
package org.apache.gluten.substrait.rel;

import com.google.protobuf.ByteString;
import io.substrait.proto.ReadRel;
import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions;
import io.substrait.proto.ReadRel.LocalFiles.FileOrFiles.PaimonReadOptions.PaimonSplitReadSpec;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class PaimonLocalFilesNode extends LocalFilesNode {
  private ReadRel.LocalFiles.PaimonScanSpec scanSpec;
  private final Map<Integer, PaimonReadOptions> paimonFiles = new HashMap<>();
  private final List<byte[]> serializedSplits;

  private final String branch;
  private final Map<String, String> readOptions;

  public PaimonLocalFilesNode(
      Integer index,
      List<String> paths,
      List<Long> starts,
      List<Long> lengths,
      List<Map<String, String>> partitionColumns,
      ReadFileFormat fileFormat,
      List<String> preferredLocations,
      Map<String, String> properties) {
    super(
        index,
        paths,
        starts,
        lengths,
        new ArrayList<>(),
        new ArrayList<>(),
        partitionColumns,
        new ArrayList<>(),
        fileFormat,
        preferredLocations,
        properties,
        new ArrayList<>());
    this.serializedSplits = null;
    this.branch = null;
    this.readOptions = Collections.emptyMap();
  }

  public PaimonLocalFilesNode(
      Integer index,
      String tablePath,
      String branch,
      Map<String, String> readOptions,
      List<byte[]> splits,
      List<String> preferredLocations) {
    super(
        index,
        Collections.nCopies(splits.size(), tablePath),
        Collections.nCopies(splits.size(), 0L),
        Collections.nCopies(splits.size(), 1L),
        new ArrayList<>(),
        new ArrayList<>(),
        Collections.nCopies(splits.size(), Collections.emptyMap()),
        new ArrayList<>(),
        ReadFileFormat.UnknownFormat,
        preferredLocations,
        Collections.emptyMap(),
        new ArrayList<>());
    this.serializedSplits = splits;
    this.branch = branch;
    this.readOptions = readOptions;
  }

  public void setPaimonScan(ReadRel.LocalFiles.PaimonScanSpec scanSpec) {
    this.scanSpec = scanSpec;
  }

  @Override
  public ReadRel.LocalFiles toProtobuf() {
    ReadRel.LocalFiles files = super.toProtobuf();
    return scanSpec == null ? files : files.toBuilder().setPaimonScan(scanSpec).build();
  }

  public void setPaimonRead(int index, PaimonReadOptions options) {
    paimonFiles.put(index, options);
  }

  @Override
  protected void processFileBuilder(ReadRel.LocalFiles.FileOrFiles.Builder fileBuilder, int index) {
    PaimonReadOptions options = paimonFiles.get(index);
    if (options != null) {
      PaimonReadOptions.Builder read = options.toBuilder();
      if (options.hasDeletionFile()) {
        if (fileBuilder.hasParquet()) {
          read.setParquet(fileBuilder.getParquet());
        } else if (fileBuilder.hasOrc()) {
          read.setOrc(fileBuilder.getOrc());
        } else {
          throw new IllegalArgumentException("Paimon deletion vectors require Parquet or ORC");
        }
      }
      if (options.hasSplitReadSpec()) {
        // The SDK uses the scan schema and the binary partition in the split.
        fileBuilder.clearUriFile().clearSchema().clearOtherConstMetadataColumns();
      }
      fileBuilder.setPaimon(read);
    } else if (serializedSplits != null) {
      PaimonSplitReadSpec.Builder splitReadSpec =
          PaimonSplitReadSpec.newBuilder()
              .setTablePath(getPaths().get(index))
              .setSerializedDataSplit(ByteString.copyFrom(serializedSplits.get(index)))
              .setBranch(branch)
              .putAllReadOptions(readOptions);
      fileBuilder.setPaimon(PaimonReadOptions.newBuilder().setSplitReadSpec(splitReadSpec));
    }
  }
}
