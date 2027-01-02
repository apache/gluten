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

#include <string>

namespace gluten {

inline constexpr char kPaimonConnectorId[] = "paimon-cpp";

struct VeloxConnectorIds {
  std::string hive;
  std::string iceberg;
  std::string delta;
  std::string paimon;
  std::string iterator;
  std::string kafka;
  std::string cudfHive;
  bool hiveRegistered{false};
  bool icebergRegistered{false};
  bool deltaRegistered{false};
  bool paimonRegistered{false};
  bool iteratorRegistered{false};
  bool kafkaRegistered{false};
  bool cudfHiveRegistered{false};
};

} // namespace gluten
