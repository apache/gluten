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

#include "utils/ConfigExtractor.h"

#include <gtest/gtest.h>
#include "compute/VeloxBackend.h"
#include "compute/WholeStageResultIterator.h"
#include "config/VeloxConfig.h"
#include "utils/Exception.h"
#include "velox/core/QueryConfig.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/exec/tests/utils/TempDirectoryPath.h"
#include "velox/functions/sparksql/SparkQueryConfig.h"
#include "velox/parse/TypeResolver.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

using namespace facebook::velox;
using facebook::velox::functions::sparksql::SparkQueryConfig;

namespace gluten {

TEST(QueryConfigTest, sessionSemantics) {
  const config::ConfigBase conf({
      {kSessionTimezone, "GMT+08:00"},
      {kAnsiEnabled, "true"},
      {kSparkBatchSize, "2048"},
      {kSparkLegacyTimeParserPolicy, "LEGACY"},
      {kSparkMapKeyDedupPolicy, "EXCEPTION"},
      {kSparkLegacyDisableMapKeyNormalization, "true"},
  });
  const auto configs = getQueryContextConf(&conf, 7);
  EXPECT_EQ(configs.at(core::QueryConfig::kSessionTimezone), "UTC+08:00");
  EXPECT_EQ(configs.at(SparkQueryConfig::qualify(SparkQueryConfig::kAnsiEnabled)), "true");
  EXPECT_EQ(configs.at(SparkQueryConfig::qualify(SparkQueryConfig::kLegacyDateFormatter)), "true");
  EXPECT_EQ(configs.at(core::QueryConfig::kThrowExceptionOnDuplicateMapKeys), "true");
  EXPECT_EQ(configs.at(SparkQueryConfig::qualify(SparkQueryConfig::kLegacyDisableMapKeyNormalization)), "true");
  EXPECT_EQ(configs.at(core::QueryConfig::kPreferredOutputBatchRows), "2048");
  EXPECT_EQ(configs.at(core::QueryConfig::kMaxOutputBatchRows), "2048");
  EXPECT_EQ(configs.at(SparkQueryConfig::qualify(SparkQueryConfig::kPartitionId)), "7");
  EXPECT_EQ(configs.at(core::QueryConfig::kExprDedupNonDeterministic), "false");
}

TEST(QueryConfigTest, codingErrorAction) {
  const auto key = SparkQueryConfig::qualify(SparkQueryConfig::kLegacyCodingErrorAction);
  const config::ConfigBase defaults(std::unordered_map<std::string, std::string>{{kSessionTimezone, "UTC"}});
  EXPECT_EQ(getQueryContextConf(&defaults, 0).at(key), "0");

  for (const bool replacement : {false, true}) {
    SCOPED_TRACE(replacement);
    const config::ConfigBase conf({
        {kSessionTimezone, "UTC"},
        {kSparkLegacyCodingErrorAction, replacement ? "true" : "false"},
    });
    EXPECT_EQ(getQueryContextConf(&conf, 0).at(key), replacement ? "1" : "0");
  }
}

TEST(QueryConfigTest, perPartitionConfigurationAndUserOverrides) {
  const config::ConfigBase conf({
      {kSessionTimezone, "UTC"},
      {kSparkBatchSize, "2048"},
      {kDynamicBackendConfPrefix + core::QueryConfig::kPreferredOutputBatchRows, "512"},
      {kDynamicBackendConfPrefix + core::QueryConfig::kSessionTimezone, "Asia/Tokyo"},
      {kDynamicBackendConfPrefix + core::QueryConfig::kExprDedupNonDeterministic, "true"},
      {kDynamicBackendConfPrefix + core::QueryConfig::kExprEvalSimplified, "true"},
      {kDynamicBackendConfPrefix + core::QueryConfig::kOperatorTrackExpressionStats, "false"},
  });
  const auto original = conf.rawConfigs();
  const auto first = getQueryContextConf(&conf, 1);
  const auto second = getQueryContextConf(&conf, 9);
  EXPECT_EQ(first.at(core::QueryConfig::kPreferredOutputBatchRows), "512");
  EXPECT_EQ(first.at(core::QueryConfig::kMaxOutputBatchRows), "2048");
  EXPECT_EQ(first.at(core::QueryConfig::kSessionTimezone), "Asia/Tokyo");
  EXPECT_EQ(first.at(core::QueryConfig::kExprDedupNonDeterministic), "true");
  EXPECT_EQ(first.at(core::QueryConfig::kExprEvalSimplified), "true");
  EXPECT_EQ(first.at(core::QueryConfig::kOperatorTrackExpressionStats), "false");
  EXPECT_EQ(first.at(SparkQueryConfig::qualify(SparkQueryConfig::kPartitionId)), "1");
  EXPECT_EQ(second.at(SparkQueryConfig::qualify(SparkQueryConfig::kPartitionId)), "9");
  EXPECT_EQ(conf.rawConfigs(), original);
}

TEST(QueryConfigTest, aggregationMemoryAndSpillSettings) {
  for (const bool explicitLimits : {false, true}) {
    SCOPED_TRACE(explicitLimits);
    std::unordered_map<std::string, std::string> values{
        {kSessionTimezone, "UTC"},
        {kSparkTaskOffHeapMemory, "1073741824"},
        {kMaxPartialAggregationMemoryRatio, "0.25"},
        {kMaxExtendedPartialAggregationMemoryRatio, "0.5"},
        {kSpillStrategy, explicitLimits ? "auto" : "none"},
        {kSparkShuffleSpillCompress, "false"},
    };
    if (explicitLimits) {
      values[kMaxPartialAggregationMemory] = "1024";
      values[kMaxExtendedPartialAggregationMemory] = "2048";
    }
    const config::ConfigBase conf(std::move(values));
    const auto configs = getQueryContextConf(&conf, 0);
    EXPECT_EQ(
        configs.at(core::QueryConfig::kMaxPartialAggregationMemory),
        std::to_string(explicitLimits ? 1 << 24 : 1 << 28));
    EXPECT_EQ(
        configs.at(core::QueryConfig::kMaxExtendedPartialAggregationMemory),
        std::to_string(explicitLimits ? 1 << 26 : 1 << 29));
    EXPECT_EQ(configs.at(core::QueryConfig::kSpillEnabled), explicitLimits ? "true" : "false");
    EXPECT_EQ(configs.at(core::QueryConfig::kSpillCompressionKind), "none");
  }
}

TEST(QueryConfigTest, rejectsNullConfiguration) {
  EXPECT_THROW(getQueryContextConf(nullptr, 0), GlutenException);
}

class QueryConfigIteratorTest : public ::testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestSuite() {
    VeloxBackend::create(AllocationListener::noop(), {{kSessionTimezone, "UTC"}});
    parse::registerTypeResolver();
  }

  static void TearDownTestSuite() {
    VeloxBackend::get()->tearDown();
  }
};

TEST_F(QueryConfigIteratorTest, onlyCounterPlansOverrideExpressionSettings) {
  auto* backend = VeloxBackend::get();
  for (const bool withCounter : {false, true}) {
    SCOPED_TRACE(withCounter);
    auto spillDir = exec::test::TempDirectoryPath::create();
    auto data = makeRowVector({makeFlatVector<int64_t>({1, 2})});
    auto plan = exec::test::PlanBuilder()
                    .values({data})
                    .project({withCounter ? "increment_metric_0(c0) AS c0" : "c0"})
                    .planNode();
    const auto conf = std::make_shared<config::ConfigBase>(std::unordered_map<std::string, std::string>{
        {kSessionTimezone, "UTC"},
        {kDynamicBackendConfPrefix + core::QueryConfig::kExprEvalSimplified, "true"},
        {kDynamicBackendConfPrefix + core::QueryConfig::kOperatorTrackExpressionStats, "false"},
    });
    WholeStageResultIterator iterator(
        backend->getGlobalMemoryManager(),
        plan,
        {},
        {},
        {},
        backend->executor(),
        backend->spillExecutor(),
        VeloxConnectorIds{},
        spillDir->getPath(),
        conf,
        SparkTaskInfo{/*stageId=*/1, /*partitionId=*/9, /*taskId=*/2, /*vId=*/3});
    const auto& queryConfig = iterator.task()->queryCtx()->queryConfig();
    EXPECT_EQ(SparkQueryConfig(queryConfig).configuredPartitionId(), 9);
    EXPECT_EQ(queryConfig.exprEvalSimplified(), !withCounter);
    EXPECT_EQ(queryConfig.operatorTrackExpressionStats(), withCounter);
    int64_t rows = 0;
    while (auto batch = iterator.next()) {
      rows += batch->numRows();
    }
    EXPECT_EQ(rows, 2);
  }
}

} // namespace gluten
