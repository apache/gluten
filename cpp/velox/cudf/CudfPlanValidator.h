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

#include "memory/VeloxMemoryManager.h"
#include "substrait/plan.pb.h"

namespace facebook::velox::exec {
class Task;
} // namespace facebook::velox::exec

namespace gluten {
class CudfPlanValidator {
 public:
  // Validate if the plan contains cudf unsupported operator except TableScan.
  static bool validate(const ::substrait::Plan& substraitPlan);

  // Returns true if every operator of every pipeline in the task, except TableScan and a LocalExchange fed by
  // CudfLocalPartition, is a cudf operator.
  // Used by validate(); public so tests can check a Velox task without the substrait conversion.
  static bool allOperatorsSupported(facebook::velox::exec::Task& task);
};
} // namespace gluten
