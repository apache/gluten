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

#include "operators/functions/overlay/GetMapValue.h"
#include "operators/functions/overlay/LegacyTranslate.h"
#include "operators/functions/overlay/Round.h"
#include "velox/functions/lib/RegistrationHelpers.h"

using namespace facebook;

namespace gluten {
namespace {

// Leave upstream integral registrations intact; SQL eligibility is controlled by validation.
// Retain only the floating-point overlay here.
void registerLegacyTranslateFunction() {
  velox::registerFunction<LegacyTranslateFunction, velox::Varchar, velox::Varchar, velox::Varchar, velox::Varchar>(
      {"translate_legacy"});
}

void registerRoundFunction() {
  velox::registerFunction<RoundFunction, double, double>({"round"});
  velox::registerFunction<RoundFunction, float, float>({"round"});
  velox::registerFunction<RoundFunction, double, double, int32_t>({"round"});
  velox::registerFunction<RoundFunction, float, float, int32_t>({"round"});
}

} // namespace

void registerFunctionOverlay() {
  registerLegacyTranslateFunction();
  registerRoundFunction();
  // Spark GetMapValue (m[key]) is emitted as get_map_value rather than being
  // rewritten to Velox's element_at: a map-only subscript can report
  // canPushdown(), so remaining filters like m['k'].x = v extract m["k"] and
  // do not defeat map-key pruning.
  registerSparkGetMapValueFunction("get_map_value");
}

} // namespace gluten
