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
package org.apache.gluten.util;

import io.github.zhztheplayer.velox4j.type.TimestampType;
import io.github.zhztheplayer.velox4j.type.Type;

import org.apache.flink.table.data.TimestampData;

/** Flink TIMESTAMP(p) / TIMESTAMP_LTZ(p) helpers (physical Velox type is always TIMESTAMP). */
public final class FlinkTimestampUtils {

  private FlinkTimestampUtils() {}

  public static int precisionOf(Type type) {
    if (type instanceof TimestampType) {
      return ((TimestampType) type).getPrecision();
    }
    return 3;
  }

  public static boolean isLocalZoned(Type type) {
    return type instanceof TimestampType && ((TimestampType) type).isLocalZoned();
  }

  /**
   * Arrow timezone metadata for a column: row-time uses UTC (naive wall-clock face); LTZ uses
   * session zone when provided.
   */
  public static String arrowTimezoneId(Type type, String sessionTimeZoneId) {
    if (isLocalZoned(type)) {
      return sessionTimeZoneId == null || sessionTimeZoneId.isEmpty() ? "UTC" : sessionTimeZoneId;
    }
    return "UTC";
  }

  /** Truncate epoch milliseconds to Flink fractional precision {@code p} (0-3). */
  public static long truncateEpochMillis(long epochMillis, int precision) {
    if (precision >= 3) {
      return epochMillis;
    }
    if (precision <= 0) {
      return (epochMillis / 1000L) * 1000L;
    }
    long factor = (long) Math.pow(10, 3 - precision);
    return (epochMillis / factor) * factor;
  }

  public static TimestampData truncate(TimestampData timestamp, int precision) {
    if (timestamp == null) {
      return null;
    }
    long ms = truncateEpochMillis(timestamp.getMillisecond(), precision);
    if (ms == timestamp.getMillisecond()) {
      return timestamp;
    }
    return TimestampData.fromEpochMillis(ms);
  }

  /**
   * Convert Velox/Arrow micros since epoch to Flink {@link TimestampData} at precision {@code p}.
   */
  public static TimestampData fromEpochMicros(long micros, int precision) {
    long ms = micros / 1000L;
    return TimestampData.fromEpochMillis(truncateEpochMillis(ms, precision));
  }
}
