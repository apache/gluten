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
#pragma once

#include <cstdint>
#include <memory>
#include <string_view>
#include <utility>
#include <vector>

#include "velox/common/base/CountBits.h"
#include "velox/external/date/date.h"
#include "velox/functions/Macros.h"
#include "velox/functions/lib/DateTimeFormatter.h"
#include "velox/functions/lib/TimeUtils.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"

namespace gluten {

namespace velox = facebook::velox;

// Velox's Joda formatter omits the positive year sign used by Spark's non-legacy formatter.
template <typename T>
struct DateFormatFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  void initialize(
      const std::vector<velox::TypePtr>&,
      const velox::core::QueryConfig& config,
      const velox::Timestamp*,
      const VarcharVal* pattern) {
    timeZone_ = velox::functions::getTimeZoneFromConfig(config);
    legacy_ = velox::functions::sparksql::SparkQueryConfig{config}.legacyDateFormatter();
    constantPattern_ = pattern != nullptr;
    if (constantPattern_) {
      setPattern(*pattern);
    }
  }

  bool call(VarcharWriter& result, const velox::Timestamp& timestamp, const VarcharVal& pattern) {
    if (!constantPattern_) {
      setPattern(pattern);
    }
    if (!formatter_) {
      return false;
    }

    // Allow a day for the session offset without converting ordinary timestamps to local time twice.
    constexpr auto kCheckYearFrom =
        velox::date::sys_days{velox::date::year{9999} / 12 / 31}.time_since_epoch().count() *
        velox::Timestamp::kSecondsInDay;
    if (FOLLY_UNLIKELY(timestamp.getSeconds() >= kCheckYearFrom && !legacy_)) {
      const auto year = velox::functions::getYear(velox::functions::getDateTime(timestamp, timeZone_));
      if (year > 9999) {
        const auto extended = withYearSigns(velox::countDigits(year));
        format(result, timestamp, extended, extended.maxResultSize(timeZone_));
        return true;
      }
    }
    format(result, timestamp, *formatter_, maxResultSize_);
    return true;
  }

 private:
  using Formatter = velox::functions::DateTimeFormatter;

  void setPattern(const VarcharVal& pattern) {
    const std::string_view format(pattern);
    auto parsed = legacy_ ? velox::functions::buildSimpleDateTimeFormatter(format, /*lenient=*/false)
                          : velox::functions::buildJodaDateTimeFormatter(format);
    if (parsed.hasError()) {
      if (!legacy_) {
        VELOX_USER_FAIL(parsed.error().message());
      }
      formatter_.reset();
      return;
    }
    formatter_ = std::move(parsed).value();
    maxResultSize_ = formatter_->maxResultSize(timeZone_);
  }

  Formatter withYearSigns(size_t digits) const {
    using velox::functions::DateTimeFormatSpecifier;
    using velox::functions::DateTimeToken;
    std::vector<DateTimeToken> tokens;
    tokens.reserve(formatter_->tokens().size() + 1);
    for (const auto& token : formatter_->tokens()) {
      // Java's EXCEEDS_PAD applies to each unquoted year field of width four or more.
      if (token.type == DateTimeToken::Type::kPattern && token.pattern.specifier == DateTimeFormatSpecifier::YEAR &&
          token.pattern.minRepresentDigits >= 4 && token.pattern.minRepresentDigits < digits) {
        tokens.emplace_back("+");
      }
      tokens.push_back(token);
    }
    // The original formatter owns the literal text referenced by the copied tokens.
    return Formatter(nullptr, 0, std::move(tokens), velox::functions::DateTimeFormatterType::JODA);
  }

  void format(VarcharWriter& result, const velox::Timestamp& ts, const Formatter& formatter, uint32_t size) const {
    result.reserve(size);
    result.resize(formatter.format(ts, timeZone_, size, result.data()));
  }

  const velox::tz::TimeZone* timeZone_{nullptr};
  bool legacy_{false};
  bool constantPattern_{false};
  std::shared_ptr<Formatter> formatter_;
  uint32_t maxResultSize_{0};
};

} // namespace gluten
