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

#include "velox/functions/sparksql/String.h"

namespace gluten {

using facebook::velox::Varchar;

template <typename T>
struct LegacyTranslateFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  static constexpr bool is_default_ascii_behavior = true;

  FOLLY_ALWAYS_INLINE void initialize(
      const std::vector<facebook::velox::TypePtr>& /*inputTypes*/,
      const facebook::velox::core::QueryConfig& /*config*/,
      const arg_type<Varchar>* /*input*/,
      const arg_type<Varchar>* matching,
      const arg_type<Varchar>* replacement) {
    isConstantDictionary_ = matching != nullptr && replacement != nullptr;
  }

  FOLLY_ALWAYS_INLINE void call(
      out_type<Varchar>& result,
      const arg_type<Varchar>& input,
      const arg_type<Varchar>& matching,
      const arg_type<Varchar>& replacement) {
    if (!isConstantDictionary_ || !unicodeDictionary_.has_value()) {
      unicodeDictionary_ = buildUnicodeDictionary(matching, replacement);
    }
    if (unicodeDictionary_->empty()) {
      result.append(input);
      return;
    }

    int32_t inputOffset = 0;
    while (inputOffset < input.size()) {
      const int32_t inputCharLength = getUtf8CharLength(input, inputOffset);
      const std::string inputChar(input.data() + inputOffset, inputCharLength);
      const auto it = unicodeDictionary_->find(inputChar);
      result.append(it == unicodeDictionary_->end() ? inputChar : it->second);
      inputOffset += inputCharLength;
    }
  }

  FOLLY_ALWAYS_INLINE void callAscii(
      out_type<Varchar>& result,
      const arg_type<Varchar>& input,
      const arg_type<Varchar>& matching,
      const arg_type<Varchar>& replacement) {
    if (!isConstantDictionary_ || !asciiDictionary_.has_value()) {
      asciiDictionary_ = buildAsciiDictionary(matching, replacement);
    }
    if (asciiDictionary_->empty()) {
      result.append(input);
      return;
    }

    result.reserve(input.size());
    int32_t outputOffset = 0;
    for (int32_t inputOffset = 0; inputOffset < input.size(); ++inputOffset) {
      const char inputChar = input.data()[inputOffset];
      const auto it = asciiDictionary_->find(inputChar);
      if (it == asciiDictionary_->end()) {
        result.data()[outputOffset++] = inputChar;
      } else if (it->second != '\0') {
        result.data()[outputOffset++] = it->second;
      }
    }
    result.resize(outputOffset);
  }

 private:
  FOLLY_ALWAYS_INLINE int32_t getUtf8CharLength(const arg_type<Varchar>& input, int32_t offset) {
    return std::min<int32_t>(std::abs(utf8proc_char_length(input.data() + offset)), input.size() - offset);
  }

  folly::F14FastMap<std::string, std::string> buildUnicodeDictionary(
      const arg_type<Varchar>& matching,
      const arg_type<Varchar>& replacement) {
    folly::F14FastMap<std::string, std::string> dictionary;
    int32_t matchOffset = 0;
    int32_t replacementOffset = 0;
    while (matchOffset < matching.size()) {
      std::string replacementChar;
      if (replacementOffset < replacement.size()) {
        const int32_t replacementCharLength = getUtf8CharLength(replacement, replacementOffset);
        replacementChar = std::string(replacement.data() + replacementOffset, replacementCharLength);
        if (replacementCharLength == 1 && replacementChar[0] == '\0') {
          replacementChar.clear();
        }
        replacementOffset += replacementCharLength;
      }
      const int32_t matchCharLength = getUtf8CharLength(matching, matchOffset);
      const std::string matchChar(matching.data() + matchOffset, matchCharLength);
      dictionary.emplace(matchChar, replacementChar);
      matchOffset += matchCharLength;
    }
    return dictionary;
  }

  folly::F14FastMap<char, char> buildAsciiDictionary(
      const arg_type<Varchar>& matching,
      const arg_type<Varchar>& replacement) {
    folly::F14FastMap<char, char> dictionary;
    int32_t offset = 0;
    for (; offset < std::min(matching.size(), replacement.size()); ++offset) {
      dictionary.emplace(matching.data()[offset], replacement.data()[offset]);
    }
    for (; offset < matching.size(); ++offset) {
      dictionary.emplace(matching.data()[offset], '\0');
    }
    return dictionary;
  }

  std::optional<folly::F14FastMap<std::string, std::string>> unicodeDictionary_;
  std::optional<folly::F14FastMap<char, char>> asciiDictionary_;
  bool isConstantDictionary_{false};
};

} // namespace gluten
