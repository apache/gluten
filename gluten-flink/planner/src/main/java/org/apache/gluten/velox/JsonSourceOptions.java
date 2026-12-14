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
package org.apache.gluten.velox;

import java.util.Map;

public final class JsonSourceOptions {

  public static final String TABLE_OPTIONS_KEY = "table.options";

  private static final String IGNORE_PARSE_ERRORS = "json.ignore-parse-errors";

  private JsonSourceOptions() {}

  static void forwardIgnoreParseErrors(
      Map<String, Object> sourceParameters, Map<String, String> nativeTableParameters) {
    Object tableOptions = sourceParameters.get(TABLE_OPTIONS_KEY);
    if (!"json".equals(nativeTableParameters.get("format")) || !(tableOptions instanceof Map)) {
      return;
    }

    Map<?, ?> options = (Map<?, ?>) tableOptions;
    String key =
        "json".equals(options.get("value.format"))
            ? "value." + IGNORE_PARSE_ERRORS
            : IGNORE_PARSE_ERRORS;
    Object value = options.get(key);
    if (value instanceof String) {
      nativeTableParameters.put(IGNORE_PARSE_ERRORS, (String) value);
    }
  }
}
