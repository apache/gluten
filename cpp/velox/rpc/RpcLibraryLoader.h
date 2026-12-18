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

#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace gluten {

// Loads RPC function libraries into the process. A library is opened with
// RTLD_NOW | RTLD_GLOBAL, so that a library loaded later can use its symbols,
// and its extern "C" registerExtensions() is called if it has one (once per
// process, also when a library that depends on it is loaded, which then shares
// that call's outcome). Handles are kept
// for the life of the process. Loading a library a second time, under any path,
// does nothing; a library that failed to register fails again with the same
// error.
class RpcLibraryLoader {
 public:
  static RpcLibraryLoader& instance();

  // Loads the comma-separated paths in order (a library that depends on
  // another comes after it). Throws GlutenException with the dlerror() text or
  // the registerExtensions() error. Returns the names that appeared in the RPC
  // function registry.
  std::vector<std::string> load(const std::string& commaSeparatedPaths);

 private:
  RpcLibraryLoader() = default;

  void loadLibrary(const std::string& path);

  std::mutex mutex_;
  // Path -> handle of every library opened.
  std::unordered_map<std::string, void*> handles_;
  // Path -> error of libraries whose registerExtensions() failed.
  std::unordered_map<std::string, std::string> failures_;
  // The registerExtensions() functions called so far -> the error each threw,
  // if any.
  std::unordered_map<void (*)(), std::optional<std::string>> calledHooks_;
};

} // namespace gluten
