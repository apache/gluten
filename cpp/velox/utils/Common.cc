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

#include "Common.h"

#include <cstdio>
#include <string>

namespace gluten {

// Note: This method is mostly copied from velox/functions/sparksql/RegexFunctions.cpp
//
// Blocks patterns that contain character class union, intersection, or
// difference because these are not understood by RE2 and will be parsed as a
// different pattern than in java.util.regex.
bool ensureRegexIsCompatible(const std::string& pattern, std::string& error) {
  // If in a character class, points to the [ at the beginning of that class.
  auto charClassStart = pattern.cend();
  // This minimal regex parser looks just for the class begin/end markers.
  for (auto c = pattern.cbegin(); c < pattern.cend(); ++c) {
    if (*c == '\\') {
      ++c;
    } else if (*c == '[') {
      if (charClassStart != pattern.cend()) {
        error =
            "Not support character class union, intersection, "
            "or difference ([a[b]], [a&&b], [a&&[b]], [a&&[^b]])";
        return false;
      }
      charClassStart = c;
      // A ] immediately after a [ or [^ does not end the character class, and
      // instead adds the character ].
    } else if (
        *c == ']' && charClassStart != pattern.cend() && charClassStart + 1 != c &&
        !(charClassStart + 2 == c && *(charClassStart + 1) == '^')) {
      charClassStart = pattern.cend();
    } else if (*c == '&' && c + 1 < pattern.cend() && *(c + 1) == '&' && charClassStart != pattern.cend()) {
      // Java reads "&&" inside a class as set intersection while RE2 reads it as
      // two literal ampersands, so results diverge; fall back instead.
      error =
          "Not support character class union, intersection, "
          "or difference ([a[b]], [a&&b], [a&&[b]], [a&&[^b]])";
      return false;
    }
  }
  return true;
}

std::unique_ptr<re2::RE2> compilePattern(const std::string& pattern) {
  return std::make_unique<re2::RE2>(re2::StringPiece(pattern), RE2::Quiet);
}

namespace {

// Renders a pattern for error messages: quoted, control characters escaped, and truncated so that
// very long patterns do not bloat fallback reasons and logs.
std::string describePattern(const std::string& pattern) {
  constexpr size_t kMaxLen = 100;
  std::string out = "'";
  size_t i = 0;
  for (; i < pattern.size() && out.size() < kMaxLen; ++i) {
    const unsigned char ch = static_cast<unsigned char>(pattern[i]);
    switch (ch) {
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      default:
        if (ch < 0x20 || ch == 0x7F) {
          char buf[8];
          std::snprintf(buf, sizeof(buf), "\\x%02X", ch);
          out += buf;
        } else {
          out += static_cast<char>(ch);
        }
    }
  }
  if (i < pattern.size()) {
    out += "...(truncated, " + std::to_string(pattern.size()) + " chars total)";
  }
  out += "'";
  return out;
}

} // namespace

bool validatePattern(const std::string& pattern, std::string& error) {
  // Validate the pattern exactly as Velox will compile it at execution time. The plan keeps the
  // original literal, so translating a private copy here would approve patterns (e.g. a raw
  // \uXXXX) that Velox then fails to compile at runtime instead of falling back to Spark. Java
  // \uXXXX escapes are rewritten on the Scala side before the plan is built.
  auto re2 = compilePattern(pattern);
  if (!re2->ok()) {
    // RE2's own message usually repeats the whole pattern, so cap it as well.
    std::string reason = re2->error();
    constexpr size_t kMaxReasonLen = 100;
    if (reason.size() > kMaxReasonLen) {
      reason = reason.substr(0, kMaxReasonLen) + "...(truncated)";
    }
    error = "Pattern " + describePattern(pattern) + " compilation failed in RE2. Reason: " + reason;
    return false;
  }
  return ensureRegexIsCompatible(pattern, error);
}

} // namespace gluten
