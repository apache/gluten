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
package org.apache.gluten.exception;

import java.nio.charset.StandardCharsets;

/**
 * A native error that its backend described at the JNI boundary. The message is the native
 * diagnostic. Java code can use the function name, reason, error condition and expression tag to
 * raise a more specific exception, keeping this one as the cause.
 *
 * <p>Native code accesses this class and calls its private byte-array constructor over JNI. The JNI
 * boundary in {@code cpp/core/jni/JniError.cc} looks them up when the library loads, so renaming or
 * moving the class, or changing that constructor, needs the same change there.
 */
public final class GlutenNativeException extends GlutenException {
  private final String functionName;
  private final String reason;
  private final String errorCondition;
  private final String expressionTag;

  public GlutenNativeException(String functionName, String reason, String diagnostic) {
    this(functionName, reason, diagnostic, "");
  }

  public GlutenNativeException(
      String functionName, String reason, String diagnostic, String errorCondition) {
    this(functionName, reason, diagnostic, errorCondition, "");
  }

  public GlutenNativeException(
      String functionName,
      String reason,
      String diagnostic,
      String errorCondition,
      String expressionTag) {
    super(diagnostic);
    this.functionName = functionName;
    this.reason = reason;
    this.errorCondition = errorCondition;
    this.expressionTag = expressionTag;
  }

  // Called by the JNI boundary with UTF-8 bytes; NewStringUTF would need modified UTF-8.
  private GlutenNativeException(
      byte[] functionName,
      byte[] reason,
      byte[] diagnostic,
      byte[] errorCondition,
      byte[] expressionTag) {
    this(
        utf8(functionName),
        utf8(reason),
        utf8(diagnostic),
        utf8(errorCondition),
        utf8(expressionTag));
  }

  private static String utf8(byte[] bytes) {
    return new String(bytes, StandardCharsets.UTF_8);
  }

  /**
   * The backend's name for the function that failed, such as {@code cast}, or an empty string if
   * unknown. It can differ from the name of the Spark expression.
   */
  public String getFunctionName() {
    return functionName;
  }

  /** The native error message without its native context. */
  public String getReason() {
    return reason;
  }

  /**
   * The Spark error condition of the error, such as {@code DIVIDE_BY_ZERO}, or an empty string if
   * it has none.
   */
  public String getErrorCondition() {
    return errorCondition;
  }

  /**
   * The tag that the plan attached to the failing expression, or an empty string if it has none.
   * Gluten sets it to the ID of the Spark query context of the expression.
   */
  public String getExpressionTag() {
    return expressionTag;
  }
}
