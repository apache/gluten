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

#include <gtest/gtest.h>

#include "jni/VeloxErrorMetadata.h"
#include "velox/common/base/VeloxException.h"
#include "velox/expression/ExpressionExceptionProperties.h"

namespace gluten {
namespace {

using namespace facebook::velox;

VeloxUserError userError(std::string_view errorCode, std::string_view reason = "division by zero") {
  return VeloxUserError(
      __FILE__, __LINE__, __FUNCTION__, "", reason, error_source::kErrorSourceUser.c_str(), errorCode, false);
}

TEST(VeloxErrorMetadataTest, sparkErrorCondition) {
  const auto error = userError("SPARK:DIVIDE_BY_ZERO");
  const auto metadata = describeVeloxError(error);
  ASSERT_TRUE(metadata.has_value());
  EXPECT_EQ(metadata->errorCondition, "DIVIDE_BY_ZERO");
  EXPECT_EQ(metadata->reason, "division by zero");
  EXPECT_EQ(metadata->diagnostic, error.what());
  EXPECT_EQ(metadata->functionName, "");
}

TEST(VeloxErrorMetadataTest, taggedCastPreservesEmbeddedNulWithoutExpressionContext) {
  const std::string value("bad\0tail", 8);
  const auto reason = "Cannot cast VARCHAR '" + value + "' to INTEGER. Invalid leading character: \"\"";
  const auto metadata = describeVeloxError(userError("SPARK:CAST_INVALID_INPUT", reason));
  ASSERT_TRUE(metadata.has_value());
  EXPECT_EQ(metadata->functionName, "");
  EXPECT_EQ(metadata->errorCondition, "CAST_INVALID_INPUT");
  EXPECT_EQ(metadata->reason, reason);
  EXPECT_NE(metadata->diagnostic.find("Reason: " + reason + "\n"), std::string::npos);
  EXPECT_NE(metadata->diagnostic.find("Stack trace:\n"), std::string::npos);
}

TEST(VeloxErrorMetadataTest, functionNameFromExpressionContext) {
  const auto properties = [](VeloxException::Type /*exceptionType*/,
                             void* /*arg*/) -> std::shared_ptr<const ExceptionContextProperties> {
    auto expressionProperties = std::make_shared<ExpressionExceptionProperties>();
    expressionProperties->functionName = "checked_divide";
    return expressionProperties;
  };
  ExceptionContextSetter context({.arg = nullptr, .propertiesFunc = properties});
  const auto metadata = describeVeloxError(userError("SPARK:DIVIDE_BY_ZERO"));
  ASSERT_TRUE(metadata.has_value());
  EXPECT_EQ(metadata->functionName, "checked_divide");
}

TEST(VeloxErrorMetadataTest, otherErrorsAreNotDescribed) {
  for (const auto errorCode : {"", "SPARK:", "INVALID_ARGUMENT", "PRESTO:DIVIDE_BY_ZERO", "spark:DIVIDE_BY_ZERO"}) {
    EXPECT_FALSE(describeVeloxError(userError(errorCode)).has_value()) << errorCode;
  }
  EXPECT_FALSE(describeVeloxError(std::runtime_error("SPARK:DIVIDE_BY_ZERO")).has_value());
}

} // namespace
} // namespace gluten
