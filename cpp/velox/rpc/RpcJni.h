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
#include <string>
#include <vector>

#include <jni.h>

#include "velox/expression/FunctionSignature.h"

namespace gluten {

// One RPC function signature as the JVM sees it. A signature can use type
// variables: the arity is always known, and an argument type is known only when
// it is concrete. The JVM binds by name and arity and takes the return type;
// native validation checks the argument types.
struct RpcSignatureExport {
  std::string name;
  // Substrait-serialized return type.
  std::string returnType;
  // Substrait-serialized struct of the concrete argument types, in order.
  std::string concreteArgTypes;
  // One entry per argument: true if its type is in concreteArgTypes.
  std::vector<bool> argIsConcrete;
  bool variableArity;
  bool deterministic;
};

// Converts one signature, or returns nullopt if its return type is not concrete
// (it depends on a type variable).
std::optional<RpcSignatureExport> toRpcSignatureExport(
    const std::string& name,
    const facebook::velox::exec::FunctionSignature& signature,
    bool deterministic);

// Every exportable signature in the RPC function registry. Signatures whose
// return type is not concrete are skipped with a warning.
std::vector<RpcSignatureExport> rpcSignatureExports();

// Sends rpcSignatureExports() to org.apache.spark.sql.expression.RPCFunctionResolver.
void jniRegisterRpcFunctionSignatures(JNIEnv* env);

} // namespace gluten
