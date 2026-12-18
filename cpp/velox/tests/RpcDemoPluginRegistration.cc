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

// Entry point of rpc_demo_plugin. demo_rpc registers itself from a static
// initializer (DemoRPCFunctionRegistration.cpp); the others are registered
// here, so the plugin covers both registration styles a loader must support.
// demo_failing_batch_rpc fails its query from plugin code, so a test can check
// that the error crosses into libvelox.so.

#include "velox/exec/rpc/tests/DemoBatchRPCFunction.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"

extern "C" {

void registerExtensions() {
  using facebook::velox::exec::rpc::AsyncRPCFunctionRegistry;
  using facebook::velox::exec::rpc::DemoBatchRPCFunction;
  AsyncRPCFunctionRegistry::registerFunction(
      "demo_batch_rpc", []() { return std::make_shared<DemoBatchRPCFunction>(); }, DemoBatchRPCFunction::signatures());
  AsyncRPCFunctionRegistry::registerFunction(
      "demo_failing_batch_rpc",
      []() {
        return std::make_shared<DemoBatchRPCFunction>(
            DemoBatchRPCFunction::ResponseOrder::kInOrder,
            std::unordered_set<int32_t>{0},
            /*failWholeBatch=*/false,
            /*failOnError=*/true);
      },
      DemoBatchRPCFunction::signatures());
}
}
