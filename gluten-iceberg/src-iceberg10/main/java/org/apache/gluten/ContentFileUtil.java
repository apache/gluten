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
package org.apache.gluten;

import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;

public class ContentFileUtil {
  public static String getFilePath(ContentFile<?> file) {
    return file.location();
  }

  public static boolean isValidDeletionVector(DeleteFile delete, String dataPath) {
    Long offset = delete.contentOffset();
    Long size = delete.contentSizeInBytes();
    Long sequence = delete.dataSequenceNumber();
    return delete.format() == FileFormat.PUFFIN
        && delete.content() == FileContent.POSITION_DELETES
        && dataPath.equals(delete.referencedDataFile())
        && offset != null
        && offset >= 0
        && size != null
        && size > 0
        && size <= delete.fileSizeInBytes() - offset
        && sequence != null
        && sequence >= 0;
  }
}
