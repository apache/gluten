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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class FlinkTimestampUtilsTest {

  @Test
  void truncateEpochMillisToFlinkPrecision() {
    long ms = 1_234_567_890L;
    assertThat(FlinkTimestampUtils.truncateEpochMillis(ms, 3)).isEqualTo(ms);
    assertThat(FlinkTimestampUtils.truncateEpochMillis(ms, 2)).isEqualTo(1_234_567_890L);
    assertThat(FlinkTimestampUtils.truncateEpochMillis(ms, 1)).isEqualTo(1_234_567_800L);
    assertThat(FlinkTimestampUtils.truncateEpochMillis(ms, 0)).isEqualTo(1_234_567_000L);
  }

  @Test
  void arrowTimezoneIdRowTimeVsLtz() {
    TimestampType row = new TimestampType(3, false);
    TimestampType ltz = new TimestampType(3, true);
    assertThat(FlinkTimestampUtils.arrowTimezoneId(row, "Asia/Shanghai")).isEqualTo("UTC");
    assertThat(FlinkTimestampUtils.arrowTimezoneId(ltz, "Asia/Shanghai"))
        .isEqualTo("Asia/Shanghai");
    assertThat(FlinkTimestampUtils.arrowTimezoneId(ltz, null)).isEqualTo("UTC");
  }
}
