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

// What a backend knows about one of its native errors. JNI_METHOD_END raises it as an
// org.apache.gluten.exception.GlutenNativeException, and Java code uses these fields to choose the
// exception users see, for example a Spark exception for a failed cast. Backends don't name Java classes.
// The strings should be UTF-8; their bytes, including NULs, reach Java unchanged. They are owned, so the
// JNI boundary uses no backend memory.
struct JniExceptionMetadata {
  // The backend's name for the function that failed, such as "cast", or empty if unknown. It can differ
  // from the name of the Spark expression.
  std::string functionName;
  // The error message without its native context.
  std::string reason;
  // The full native diagnostic, which becomes the Java exception's message.
  std::string diagnostic;
};

using ExceptionMetadataProvider = std::optional<JniExceptionMetadata> (*)(const std::exception&);

// Register for the lifetime of the backend library. Called under the registry lock only when no Java
// throwable is pending or carried, the callback must not call JNI and returns metadata for its own
// errors (otherwise std::nullopt). If the callback throws, the boundary inspects and releases its
// reference to that exception before unlocking, so unregistering waits for that. Other references, such
// as a retained std::exception_ptr that the callback rethrew, remain their owners' responsibility.
// Raising the GlutenNativeException is best effort: a Java exception raised while creating it stays
// pending. Any other failure, including a callback exception, keeps the GlutenException fallback.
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
