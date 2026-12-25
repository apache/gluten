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
#include "velox/expression/ExprConstants.h"
#include "velox/expression/ExpressionExceptionProperties.h"

namespace gluten {

namespace {

std::string castDiagnostic(const facebook::velox::VeloxException& error) {
  const auto hasNul = [](const std::string& text) { return text.find('\0') != std::string::npos; };
  if (!hasNul(error.message()) && !hasNul(error.failingExpression()) && !hasNul(error.context()) &&
      !hasNul(error.additionalContext()) && !hasNul(error.exceptionName())) {
    return error.what();
  }

  // what() is NUL-terminated. Use the length-aware fields so an embedded NUL doesn't hide the rest of the diagnostic.
  std::string diagnostic;
  const auto field = [&](std::string_view name, std::string_view value) {
    if (!value.empty()) {
      diagnostic.append(name).append(": ").append(value).append("\n");
    }
  };
  field("Exception", error.exceptionName());
  field("Error Source", error.errorSource());
  field("Error Code", error.errorCode());
  field("Reason", error.message());
  field("Retriable", error.isRetriable() ? "True" : "False");
  field("Expression", error.failingExpression());
  field("Context", error.context());
  field("Additional Context", error.additionalContext());
  if (error.function()) {
    field("Function", error.function());
  }
  if (error.file()) {
    field("File", error.file());
  }
  if (error.line()) {
    field("Line", std::to_string(error.line()));
  }
  diagnostic.append("Stack trace:\n");
  if (const auto* stack = error.stackTrace()) {
    diagnostic.append(stack->toString());
  } else {
    diagnostic.append("No native stack trace was captured.");
  }
  return diagnostic;
}

} // namespace

std::optional<JniExceptionMetadata> describeVeloxError(const std::exception& error) {
  using namespace facebook::velox;
  constexpr std::string_view kSparkErrorCodePrefix = "SPARK:";
  const auto* veloxError = dynamic_cast<const VeloxException*>(&error);
  if (veloxError == nullptr) {
    return std::nullopt;
  }
  const auto* properties = dynamic_cast<const ExpressionExceptionProperties*>(veloxError->properties().get());
  const auto& code = veloxError->errorCode();
  const bool hasCastReason = std::string_view(veloxError->message()).starts_with("Cannot cast ");
  if (code.starts_with(kSparkErrorCodePrefix) && code.size() > kSparkErrorCodePrefix.size()) {
    return JniExceptionMetadata{
        properties == nullptr ? "" : properties->functionName,
        veloxError->message(),
        hasCastReason ? castDiagnostic(*veloxError) : veloxError->what(),
        code.substr(kSparkErrorCodePrefix.size())};
  }
  // Untagged cast failures have a value and target in the reason. A lazy input error can inherit
  // the cast's expression context without being a cast failure.
  if (hasCastReason && code == error_code::kInvalidArgument &&
      veloxError->errorSource() == error_source::kErrorSourceUser && properties && properties->owner.empty() &&
      properties->functionName == expression::kCast) {
    return JniExceptionMetadata{properties->functionName, veloxError->message(), castDiagnostic(*veloxError), ""};
  }
  return std::nullopt;
}

} // namespace gluten
