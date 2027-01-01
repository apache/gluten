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
#include "operators/functions/overlay/RegisterFunctionOverlay.h"

#include <algorithm>
#include <bit>
#include <cstdint>

#include "operators/functions/overlay/GetMapValue.h"
#include "operators/functions/overlay/Round.h"
#include "velox/functions/lib/RegistrationHelpers.h"
#include "velox/functions/sparksql/String.h"

using namespace facebook;

namespace gluten {
namespace {

struct LegacyOverlayFunctionBase : velox::functions::sparksql::OverlayFunctionBase {
  template <bool isAscii, bool isVarchar>
  void callLegacy(
      velox::exec::StringWriter& result,
      velox::StringView input,
      velox::StringView replacement,
      int32_t pos,
      int32_t len) {
    int32_t length = len;
    if (length < 0) {
      if constexpr (isVarchar && !isAscii) {
        length = sparkCharCount(replacement);
      } else {
        length = replacement.size();
      }
    }

    // Before Spark 4.3, both offset expressions use wrapping JVM Int arithmetic.
    if constexpr (isVarchar && !isAscii) {
      appendSparkSubstring(result, input, 1, wrappingAdd(pos, -1));
    } else {
      append<isAscii, isVarchar>(result, input, substring<isAscii, isVarchar>(input, 1, wrappingAdd(pos, -1)));
    }
    result.append(replacement);
    const int32_t tailStart = wrappingAdd(pos, length);
    if constexpr (isVarchar && !isAscii) {
      appendSparkSubstring(result, input, tailStart, INT32_MAX);
    } else {
      if constexpr (!isVarchar) {
        // ByteArray.subStringSQL takes the entire suffix at this offset.
        if (tailStart == INT32_MIN) {
          result.append(input);
          return;
        }
      }
      append<isAscii, isVarchar>(result, input, substring<isAscii, isVarchar>(input, tailStart, INT32_MAX));
    }
  }

 private:
  static size_t sparkCharWidth(uint8_t byte) {
    if (byte >= 0xC2 && byte <= 0xDF) {
      return 2;
    }
    if (byte >= 0xE0 && byte <= 0xEF) {
      return 3;
    }
    return byte >= 0xF0 && byte <= 0xF4 ? 4 : 1;
  }

  static int32_t sparkCharCount(velox::StringView value) {
    size_t cursor = 0;
    int32_t count = 0;
    while (cursor < value.size()) {
      const auto byte = static_cast<uint8_t>(value.data()[cursor]);
      cursor += std::min(sparkCharWidth(byte), value.size() - cursor);
      ++count;
    }
    return count;
  }

  static void
  appendSparkSubstring(velox::exec::StringWriter& result, velox::StringView input, int32_t pos, int32_t length) {
    const int64_t start = pos > 0 ? static_cast<int64_t>(pos) - 1
        : pos < 0                 ? static_cast<int64_t>(sparkCharCount(input)) + pos
                                  : 0;
    const int64_t end = std::clamp<int64_t>(start + length, INT32_MIN, INT32_MAX);
    if (end <= start || start >= static_cast<int64_t>(input.size())) {
      return;
    }
    size_t cursor = 0;
    int64_t character = 0;
    while (cursor < input.size() && character < start) {
      const auto byte = static_cast<uint8_t>(input.data()[cursor]);
      cursor += std::min(sparkCharWidth(byte), input.size() - cursor);
      ++character;
    }
    const size_t begin = cursor;
    if (end == INT32_MAX) {
      cursor = input.size();
    } else {
      while (cursor < input.size() && character < end) {
        const auto byte = static_cast<uint8_t>(input.data()[cursor]);
        cursor += std::min(sparkCharWidth(byte), input.size() - cursor);
        ++character;
      }
    }
    if (cursor > begin) {
      result.append(velox::StringView(input.data() + begin, cursor - begin));
    }
  }

  static int32_t wrappingAdd(int32_t lhs, int32_t rhs) {
    const uint32_t sum = static_cast<uint32_t>(lhs) + static_cast<uint32_t>(rhs);
    return std::bit_cast<int32_t>(sum);
  }
};

template <typename T>
struct LegacyOverlayVarcharFunction : LegacyOverlayFunctionBase {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  static constexpr bool is_default_ascii_behavior = true;

  void call(
      out_type<velox::Varchar>& result,
      const arg_type<velox::Varchar>& input,
      const arg_type<velox::Varchar>& replacement,
      int32_t pos,
      int32_t len) {
    callLegacy<false, true>(result, input, replacement, pos, len);
  }

  void callAscii(
      out_type<velox::Varchar>& result,
      const arg_type<velox::Varchar>& input,
      const arg_type<velox::Varchar>& replacement,
      int32_t pos,
      int32_t len) {
    callLegacy<true, true>(result, input, replacement, pos, len);
  }
};

template <typename T>
struct LegacyOverlayVarbinaryFunction : LegacyOverlayFunctionBase {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  void call(
      out_type<velox::Varbinary>& result,
      const arg_type<velox::Varbinary>& input,
      const arg_type<velox::Varbinary>& replacement,
      int32_t pos,
      int32_t len) {
    callLegacy<false, false>(result, input, replacement, pos, len);
  }
};

void registerLegacyOverlayFunction() {
  velox::
      registerFunction<LegacyOverlayVarcharFunction, velox::Varchar, velox::Varchar, velox::Varchar, int32_t, int32_t>(
          {"overlay_legacy"});
  velox::registerFunction<
      LegacyOverlayVarbinaryFunction,
      velox::Varbinary,
      velox::Varbinary,
      velox::Varbinary,
      int32_t,
      int32_t>({"overlay_legacy"});
}

// Leave upstream integral registrations intact; SQL eligibility is controlled by validation.
// Retain only the floating-point overlay here.
void registerRoundFunction() {
  velox::registerFunction<RoundFunction, double, double>({"round"});
  velox::registerFunction<RoundFunction, float, float>({"round"});
  velox::registerFunction<RoundFunction, double, double, int32_t>({"round"});
  velox::registerFunction<RoundFunction, float, float, int32_t>({"round"});
}

} // namespace

void registerFunctionOverlay() {
  registerLegacyOverlayFunction();
  registerRoundFunction();
  // Spark GetMapValue (m[key]) is emitted as get_map_value rather than being
  // rewritten to Velox's element_at: a map-only subscript can report
  // canPushdown(), so remaining filters like m['k'].x = v extract m["k"] and
  // do not defeat map-key pruning.
  registerSparkGetMapValueFunction("get_map_value");
}

} // namespace gluten
