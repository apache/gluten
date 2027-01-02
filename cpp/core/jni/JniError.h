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

#include <optional>
#include <stdexcept>
#include <string>

#include "JniCommon.h"
#include "utils/Exception.h"

#ifndef JNI_METHOD_START
#define JNI_METHOD_START                     \
  const gluten::JniEntryGuard jniEntryGuard; \
  try {
// macro ended
#endif

#ifndef JNI_METHOD_END
#define JNI_METHOD_END(fallback_expr)   \
  }                                     \
  catch (const std::exception& e) {     \
    gluten::handleJniException(env, e); \
    return fallback_expr;               \
  }
#endif

namespace gluten {

// Register for the lifetime of the backend library. Called under the registry lock, the
// callback must only inspect its own wrapper and return its immediate cause (otherwise nullptr).
class JniExceptionUnwrapperRegistration final {
 public:
  explicit JniExceptionUnwrapperRegistration(ExceptionUnwrapper unwrap);
  ~JniExceptionUnwrapperRegistration();
  JniExceptionUnwrapperRegistration(const JniExceptionUnwrapperRegistration&) = delete;
  JniExceptionUnwrapperRegistration& operator=(const JniExceptionUnwrapperRegistration&) = delete;

 private:
  ExceptionUnwrapper unwrap_;
};

// A backend's description of one of its native errors. When a JNI method throws, JNI_METHOD_END calls
// handleJniException. If a registered provider (see JniExceptionMetadataRegistration) describes the exception,
// handleJniException throws an org.apache.gluten.exception.GlutenNativeException whose getFunctionName(),
// getReason(), getMessage() and getErrorCondition() return these fields. Java code, such as an iterator's
// translateException, uses them to choose the exception users see. The strings should be UTF-8; they reach Java
// unchanged, including NULs.
struct JniExceptionMetadata {
  // The backend's name for the function that failed, such as "cast", or empty if unknown. It can differ
  // from the name of the Spark expression.
  std::string functionName;
  // The error message without its native context.
  std::string reason;
  // The full native diagnostic.
  std::string diagnostic;
  // The Spark error condition of the error, such as "DIVIDE_BY_ZERO", or empty if it has none.
  std::string errorCondition;
  // The tag that the plan attached to the failing expression, or empty if it has none.
  std::string expressionTag;
};

using ExceptionMetadataProvider = std::optional<JniExceptionMetadata> (*)(const std::exception&);

// Register a provider for the lifetime of the backend library, for example:
//
//   std::optional<JniExceptionMetadata> describeMyError(const std::exception& error) {
//     if (const auto* myError = dynamic_cast<const MyError*>(&error)) {
//       return JniExceptionMetadata{myError->functionName(), myError->reason(), myError->what()};
//     }
//     return std::nullopt; // Not this backend's error.
//   }
//   static const JniExceptionMetadataRegistration registration(describeMyError);
//
// The provider runs under the registry lock, only when no Java exception is pending or carried, and must not
// call JNI. If no provider describes the exception, or one throws, a plain GlutenException is thrown.
class JniExceptionMetadataRegistration final {
 public:
  explicit JniExceptionMetadataRegistration(ExceptionMetadataProvider describe);
  ~JniExceptionMetadataRegistration();
  JniExceptionMetadataRegistration(const JniExceptionMetadataRegistration&) = delete;
  JniExceptionMetadataRegistration& operator=(const JniExceptionMetadataRegistration&) = delete;

 private:
  ExceptionMetadataProvider describe_;
};

void handleJniException(JNIEnv* env, const std::exception& error);

class JniErrorState {
 public:
  virtual ~JniErrorState() = default;

  void ensureInitialized(JNIEnv* env);

  void assertInitialized();

  void close();

  jclass runtimeExceptionClass();

  jclass illegalAccessExceptionClass();

  jclass glutenExceptionClass();

  jclass glutenNativeExceptionClass();

  jmethodID glutenNativeExceptionConstructor();

 private:
  void initialize(JNIEnv* env);

  jclass ioExceptionClass_ = nullptr;
  jclass runtimeExceptionClass_ = nullptr;
  jclass unsupportedOperationExceptionClass_ = nullptr;
  jclass illegalAccessExceptionClass_ = nullptr;
  jclass illegalArgumentExceptionClass_ = nullptr;
  jclass glutenExceptionClass_ = nullptr;
  jclass glutenNativeExceptionClass_ = nullptr;
  jmethodID glutenNativeExceptionConstructor_ = nullptr;
  JavaVM* vm_;
  bool initialized_{false};
  bool closed_{false};
  std::mutex mtx_;
};

inline JniErrorState* getJniErrorState() {
  static JniErrorState jniErrorState;
  return &jniErrorState;
}

} // namespace gluten
