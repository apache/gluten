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
// that the error crosses into libvelox.so. demo_rpc is also a scalar function
// with the same result, for positions the RPC operator cannot serve.

#include <stdexcept>

#include "velox/exec/rpc/tests/DemoBatchRPCFunction.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"
#include "velox/functions/Macros.h"
#include "velox/functions/Registerer.h"

namespace {

template <typename T>
struct DemoRpcScalarFunction {
  VELOX_DEFINE_FUNCTION_TYPES(T);

  void call(out_type<facebook::velox::Varchar>& result, const arg_type<facebook::velox::Varchar>& prompt) {
    result.append("demo: ");
    result.append(prompt);
  }
};

} // namespace

extern "C" {

void registerExtensions() {
  // This library links its own copy of the unwinder (-static-libgcc). An exception that unwinds
  // through its frames before it has thrown once aborts the process in _Unwind_SetGR, for example
  // the default AsyncRPCFunction::accumulateBatch() rejecting BATCH mode for demo_rpc. One throw and
  // catch here initializes it.
  try {
    throw std::runtime_error("init unwinder");
  } catch (const std::exception&) {
  }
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
  facebook::velox::registerFunction<DemoRpcScalarFunction, facebook::velox::Varchar, facebook::velox::Varchar>(
      {"demo_rpc"});
}
}
