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

#include "rpc/RpcJni.h"

#include <glog/logging.h>
#include <google/protobuf/arena.h>

#include "jni/JniCommon.h"
#include "jni/JniError.h"
#include "substrait/VeloxToSubstraitType.h"
#include "velox/expression/SignatureBinder.h"
#include "velox/expression/rpc/AsyncRPCFunctionRegistry.h"

namespace gluten {

namespace {

const std::string kRpcResolverClassPath = "Lorg/apache/spark/sql/expression/RPCFunctionResolver$;";

std::string serialize(const facebook::velox::TypePtr& type) {
  google::protobuf::Arena arena;
  VeloxToSubstraitTypeConvertor convertor;
  std::string output;
  convertor.toSubstraitType(arena, type).SerializeToString(&output);
  return output;
}

jbyteArray toByteArray(JNIEnv* env, const std::string& bytes) {
  jbyteArray array = env->NewByteArray(bytes.size());
  env->SetByteArrayRegion(array, 0, bytes.size(), reinterpret_cast<const jbyte*>(bytes.data()));
  return array;
}

} // namespace

std::optional<RpcSignatureExport> toRpcSignatureExport(
    const std::string& name,
    const facebook::velox::exec::FunctionSignature& signature,
    bool deterministic) {
  using facebook::velox::exec::SignatureBinder;
  // With no bindings, only a type that uses no variable resolves.
  const auto returnType = SignatureBinder::tryResolveType(signature.returnType(), signature.variables(), {});
  if (returnType == nullptr) {
    return std::nullopt;
  }

  std::vector<facebook::velox::TypePtr> concreteArgTypes;
  std::vector<bool> argIsConcrete;
  argIsConcrete.reserve(signature.argumentTypes().size());
  for (const auto& argType : signature.argumentTypes()) {
    auto type = SignatureBinder::tryResolveType(argType, signature.variables(), {});
    argIsConcrete.push_back(type != nullptr);
    if (type != nullptr) {
      concreteArgTypes.push_back(std::move(type));
    }
  }

  return RpcSignatureExport{
      name,
      serialize(returnType),
      serialize(facebook::velox::ROW(std::move(concreteArgTypes))),
      std::move(argIsConcrete),
      signature.variableArity(),
      deterministic};
}

std::vector<RpcSignatureExport> rpcSignatureExports() {
  std::vector<RpcSignatureExport> exports;
  for (const auto& entry : facebook::velox::exec::rpc::AsyncRPCFunctionRegistry::functions()) {
    for (const auto& signature : entry.signatures) {
      auto exported = toRpcSignatureExport(entry.name, *signature, entry.metadata.deterministic);
      if (!exported.has_value()) {
        LOG(WARNING) << "Not exporting signature " << signature->toString() << " of RPC function " << entry.name
                     << ": its return type depends on a type variable.";
        continue;
      }
      exports.push_back(std::move(*exported));
    }
  }
  return exports;
}

void jniRegisterRpcFunctionSignatures(JNIEnv* env) {
  jclass resolverClass = createGlobalClassReferenceOrError(env, kRpcResolverClassPath.c_str());
  jmethodID registerMethod =
      getMethodIdOrError(env, resolverClass, "registerRPCFunction", "(Ljava/lang/String;[B[B[ZZZ)V");
  jobject instance = env->GetStaticObjectField(
      resolverClass, env->GetStaticFieldID(resolverClass, "MODULE$", kRpcResolverClassPath.c_str()));

  for (const auto& signature : rpcSignatureExports()) {
    jstring name = env->NewStringUTF(signature.name.c_str());
    jbyteArray returnType = toByteArray(env, signature.returnType);
    jbyteArray argTypes = toByteArray(env, signature.concreteArgTypes);
    jbooleanArray argIsConcrete = env->NewBooleanArray(signature.argIsConcrete.size());
    std::vector<jboolean> flags(signature.argIsConcrete.begin(), signature.argIsConcrete.end());
    env->SetBooleanArrayRegion(argIsConcrete, 0, flags.size(), flags.data());
    env->CallVoidMethod(
        instance,
        registerMethod,
        name,
        returnType,
        argTypes,
        argIsConcrete,
        signature.variableArity,
        signature.deterministic);
    env->DeleteLocalRef(name);
    env->DeleteLocalRef(returnType);
    env->DeleteLocalRef(argTypes);
    env->DeleteLocalRef(argIsConcrete);
    checkException(env);
  }
  env->DeleteGlobalRef(resolverClass);
}

} // namespace gluten

extern "C" {

JNIEXPORT void JNICALL Java_org_apache_gluten_rpc_RpcJniWrapper_registerFunctionSignatures( // NOLINT
    JNIEnv* env,
    jclass) {
  JNI_METHOD_START
  gluten::jniRegisterRpcFunctionSignatures(env);
  JNI_METHOD_END()
}

} // extern "C"
