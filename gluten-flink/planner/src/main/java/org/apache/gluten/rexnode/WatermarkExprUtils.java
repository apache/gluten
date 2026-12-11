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
package org.apache.gluten.rexnode;

import io.github.zhztheplayer.velox4j.expression.CallTypedExpr;
import io.github.zhztheplayer.velox4j.expression.TypedExpr;
import io.github.zhztheplayer.velox4j.type.BigIntType;
import io.github.zhztheplayer.velox4j.type.TimestampType;

import java.util.List;

/**
 * Helpers for Gluten watermark plan translation.
 *
 * <p>Flink watermark signals are always epoch millis ({@code long}). Native watermark operators
 * therefore expect a flat BIGINT millis vector. SQL watermark expressions may still return
 * TIMESTAMP (e.g. {@code ts - INTERVAL '1' SECOND}); normalize those to millis at plan time.
 */
public final class WatermarkExprUtils {

  private WatermarkExprUtils() {}

  /**
   * Ensure a watermark projection expression yields BIGINT epoch millis.
   *
   * <p>Wraps TIMESTAMP-typed results with {@code unix_millis}. Expressions that already return
   * BIGINT (legacy {@code unix_millis(ts) - delay} paths) are left unchanged.
   */
  public static TypedExpr normalizeToMillis(TypedExpr watermarkExpr) {
    if (watermarkExpr.getReturnType() instanceof TimestampType) {
      return new CallTypedExpr(new BigIntType(), List.of(watermarkExpr), "unix_millis");
    }
    return watermarkExpr;
  }
}
