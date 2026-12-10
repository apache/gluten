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

#include "jni/VeloxErrorMetadata.h"

#include <string_view>

#include "velox/common/base/VeloxException.h"
#include "velox/expression/ExpressionExceptionProperties.h"

namespace gluten {

namespace {

// Velox records the failing function when an error is thrown while evaluating an expression.
std::string functionNameOf(const facebook::velox::VeloxException& error) {
  const auto properties =
      std::dynamic_pointer_cast<const facebook::velox::ExpressionExceptionProperties>(error.properties());
  return properties == nullptr ? "" : properties->functionName;
}

} // namespace

std::optional<JniExceptionMetadata> describeVeloxError(const std::exception& error) {
  constexpr std::string_view kSparkErrorCodePrefix = "SPARK:";
  const auto* veloxError = dynamic_cast<const facebook::velox::VeloxException*>(&error);
  if (veloxError == nullptr) {
    return std::nullopt;
  }
  std::string_view condition = veloxError->errorCode();
  if (!condition.starts_with(kSparkErrorCodePrefix)) {
    return std::nullopt;
  }
  condition.remove_prefix(kSparkErrorCodePrefix.size());
  if (condition.empty()) {
    return std::nullopt;
  }
  return JniExceptionMetadata{
      functionNameOf(*veloxError), veloxError->message(), veloxError->what(), std::string(condition)};
}

} // namespace gluten
