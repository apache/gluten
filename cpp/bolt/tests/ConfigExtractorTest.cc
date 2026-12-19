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

#include "bolt/common/config/Config.h"
#include "bolt/common/memory/sparksql/ConfigurationResolver.h"
#include "bolt/connectors/hive/HiveConfig.h"
#include "compute/BoltBackend.h"
#include "config/BoltConfig.h"
#include "utils/ConfigExtractor.h"

namespace gluten {

TEST(ConfigExtractorTest, hiveIoAndPrefetchConfigPassthrough) {
  using bytedance::bolt::config::ConfigBase;
  using bytedance::bolt::connector::hive::HiveConfig;

  const ConfigBase emptySession({});

  auto defaultRawConf = std::make_shared<ConfigBase>(std::unordered_map<std::string, std::string>{});
  HiveConfig defaultHiveConfig(getHiveConfig(defaultRawConf, FileSystemType::kHdfs));
  EXPECT_EQ(defaultHiveConfig.maxCoalescedBytes(&emptySession), 64LL << 20);
  EXPECT_EQ(defaultHiveConfig.maxCoalescedDistanceBytes(&emptySession), 512 << 10);
  EXPECT_EQ(defaultHiveConfig.prefetchRowGroups(), kPrefetchRowGroupsDefault);
  EXPECT_EQ(defaultHiveConfig.prefetchMemoryPercent(), kPrefetchMemoryPercentDefault);
  EXPECT_EQ(defaultHiveConfig.loadQuantum(), 256 << 20);

  auto customRawConf = std::make_shared<ConfigBase>(std::unordered_map<std::string, std::string>{
      {kMaxCoalescedBytes, std::to_string(128LL << 20)},
      {kMaxCoalescedDistance, "2MB"},
      {kPrefetchRowGroups, "3"},
      {kPrefetchMemoryPercent, "45"},
      {kLoadQuantum, std::to_string(128 << 20)},
  });
  HiveConfig customHiveConfig(getHiveConfig(customRawConf, FileSystemType::kHdfs));
  EXPECT_EQ(customHiveConfig.maxCoalescedBytes(&emptySession), 128LL << 20);
  EXPECT_EQ(customHiveConfig.maxCoalescedDistanceBytes(&emptySession), 2 << 20);
  EXPECT_EQ(customHiveConfig.prefetchRowGroups(), 3);
  EXPECT_EQ(customHiveConfig.prefetchMemoryPercent(), 45);
  EXPECT_EQ(customHiveConfig.loadQuantum(), 128 << 20);
}

TEST(ConfigExtractorTest, scanPreloadAdaptiveParamHonorsBoltConfigs) {
  using bytedance::bolt::config::ConfigBase;
  using bytedance::bolt::memory::sparksql::ConfigurationResolver;

  const auto makeConf = [](std::unordered_map<std::string, std::string> entries) {
    entries.emplace(ConfigurationResolver::kMemoryOffHeapBytes, std::to_string(8LL << 30));
    entries.emplace(ConfigurationResolver::kSparkExecutorCores, "2");
    return std::make_shared<ConfigBase>(std::move(entries));
  };

  {
    auto [ioThreads, prefetchRowGroups, preloadSplitPerDriver, avgTaskMemory, preloadEnabled] =
        BoltBackend::getScanPreloadAdaptiveParam(makeConf({}), false);
    EXPECT_EQ(ioThreads, static_cast<int32_t>(kBoltIOThreadsDefault));
    EXPECT_EQ(prefetchRowGroups, kPrefetchRowGroupsDefault);
    EXPECT_EQ(preloadSplitPerDriver, kBoltSplitPreloadPerDriverDefault);
    EXPECT_EQ(avgTaskMemory, 4LL << 30);
    EXPECT_EQ(preloadEnabled, kPreloadEnabledDefault);
  }

  {
    auto [ioThreads, prefetchRowGroups, preloadSplitPerDriver, _, __] = BoltBackend::getScanPreloadAdaptiveParam(
        makeConf({
            {kBoltIOThreads, "8"},
            {kPrefetchRowGroups, "3"},
            {kBoltSplitPreloadPerDriver, "1"},
        }),
        false);
    EXPECT_EQ(ioThreads, 8);
    EXPECT_EQ(prefetchRowGroups, 3);
    EXPECT_EQ(preloadSplitPerDriver, 1);
  }

  {
    auto [ioThreads, prefetchRowGroups, preloadSplitPerDriver, avgTaskMemory, preloadEnabled] =
        BoltBackend::getScanPreloadAdaptiveParam(
            std::make_shared<ConfigBase>(std::unordered_map<std::string, std::string>{
                {ConfigurationResolver::kMemoryOffHeapBytes, std::to_string(1LL << 30)},
                {ConfigurationResolver::kSparkExecutorCores, "2"},
            }),
            false);
    EXPECT_EQ(avgTaskMemory, 512LL << 20);
    EXPECT_EQ(preloadEnabled, 1);
    EXPECT_EQ(ioThreads, 2);
    EXPECT_EQ(prefetchRowGroups, 2);
    EXPECT_EQ(preloadSplitPerDriver, 1);
  }
}

} // namespace gluten
