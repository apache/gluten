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

#include "compute/paimon/PaimonArrow.h"
#include "compute/paimon/PaimonFileSystem.h"
#include "compute/paimon/PaimonMemoryPool.h"
#include "compute/paimon/PaimonPredicate.h"

#include <gtest/gtest.h>
#include <cmath>
#include <thread>
#include "paimon/data/timestamp.h"
#include "paimon/predicate/leaf_predicate.h"
#include "paimon/predicate/predicate_builder.h"
#include "velox/common/file/File.h"
#include "velox/common/file/PlainUserNameTokenProvider.h"
#include "velox/common/memory/Memory.h"
#include "velox/vector/FlatVector.h"
#include "velox/vector/arrow/Abi.h"
#include "velox/vector/arrow/Bridge.h"

namespace gluten {
namespace {
using namespace facebook::velox;

TEST(PaimonReaderTest, restoresWorkerAllocationFailureOnReaderThread) {
  memory::MemoryManager manager;
  constexpr int64_t kCapacity = 8 << 20;
  auto root = manager.addRootPool("paimon-worker", kCapacity);
  auto leaf = root->addLeafChild("reader");
  PaimonMemoryPool pool(leaf);
  try {
    auto result = pool.call([&]() -> ::paimon::Result<::paimon::BatchReader::ReadBatchWithBitmap> {
      // Arrow catches only bad_alloc on its worker and returns an error to the reader.
      std::thread worker([&] { EXPECT_THROW(pool.Malloc(kCapacity + 1, 64), std::bad_alloc); });
      worker.join();
      return ::paimon::Status::OutOfMemory("Parquet read failed");
    });
    FAIL() << "Expected the original Velox memory limit error, got " << result.status().ToString();
  } catch (const VeloxRuntimeError& error) {
    EXPECT_EQ(error.errorCode(), error_code::kMemCapExceeded);
    EXPECT_TRUE(error.isRetriable());
    EXPECT_NE(error.message().find("Exceeded memory pool capacity"), std::string::npos);
  }
  EXPECT_EQ(leaf->usedBytes(), 0);
  EXPECT_EQ(leaf->reservedBytes(), 0);
}

TEST(PaimonReaderTest, failedReallocationRetainsOriginalBufferAndAccounting) {
  memory::MemoryManager manager;
  constexpr int64_t kCapacity = 8 << 20;
  auto root = manager.addRootPool("paimon-realloc", kCapacity);
  auto leaf = root->addLeafChild("reader");
  PaimonMemoryPool pool(leaf);
  auto* buffer = static_cast<char*>(pool.Malloc(64, 64));
  buffer[0] = 42;
  ASSERT_THROW(
      (void)pool.call([&]() -> ::paimon::Result<void*> { return pool.Realloc(buffer, 64, kCapacity + 1, 64); }),
      VeloxRuntimeError);
  EXPECT_EQ(buffer[0], 42);
  EXPECT_EQ(pool.CurrentUsage(), 64);
  EXPECT_EQ(leaf->usedBytes(), 64);
  pool.Free(buffer, 64);
  EXPECT_EQ(leaf->usedBytes(), 0);
  EXPECT_EQ(leaf->reservedBytes(), 0);
}

TEST(PaimonReaderTest, preservesSdkFailuresWithoutVeloxAllocationError) {
  memory::MemoryManager manager;
  PaimonMemoryPool pool(manager.addLeafPool("paimon-sdk-error"));
  auto result = pool.call([]() -> ::paimon::Result<int> { return ::paimon::Status::Invalid("unsupported predicate"); });
  EXPECT_TRUE(result.status().IsInvalid());
  EXPECT_THROW((void)pool.call([]() -> ::paimon::Result<int> { throw std::bad_alloc(); }), std::bad_alloc);
}

PaimonScanSpec::ReadField* addField(PaimonScanSpec& spec, const std::string& name, const std::string& type) {
  auto* field = spec.add_read_fields();
  field->set_name(name);
  field->set_type_root(type);
  return field;
}

TEST(PaimonReaderTest, partiallyRepresentableConjunctionAndDisjunction) {
  using Builder = ::paimon::PredicateBuilder;
  PaimonScanSpec spec;
  addField(spec, "v", "BIGINT");
  auto* group = spec.add_predicates();
  auto* equal = group->add_children();
  equal->set_function("EQUAL");
  equal->set_field_index(0);
  equal->add_literals()->set_integer(7);
  group->add_children()->set_function("UNSUPPORTED");

  common::ScanSpec scan("");
  group->set_function("OR");
  EXPECT_TRUE(PaimonScan(spec).predicatesFor(scan).empty());

  group->set_function("AND");
  // The inferred scan filter duplicates the static leaf on the same ordinary column.
  scan.getOrCreateChild("v")->setFilter(std::make_shared<common::BigintRange>(7, 7, false));
  auto predicates = PaimonScan(spec).predicatesFor(scan);
  ASSERT_EQ(predicates.size(), 1);
  const auto expected = Builder::Equal(0, "v", ::paimon::FieldType::BIGINT, ::paimon::Literal(int64_t{7}));
  EXPECT_TRUE(*predicates.front() == *expected);
}

TEST(PaimonReaderTest, isNanDoesNotPruneRowGroups) {
  PaimonScanSpec spec;
  addField(spec, "x", "DOUBLE");
  auto* group = spec.add_predicates();
  auto* isNan = group->add_children();
  isNan->set_function("IS_NAN");
  isNan->set_field_index(0);
  auto* equal = group->add_children();
  equal->set_function("EQUAL");
  equal->set_field_index(0);
  equal->add_literals()->set_fp64(1.0);
  common::ScanSpec scan("");
  group->set_function("OR");
  EXPECT_TRUE(PaimonScan(spec).predicatesFor(scan).empty());
  group->set_function("AND");
  const auto predicates = PaimonScan(spec).predicatesFor(scan);
  ASSERT_EQ(predicates.size(), 1);
  EXPECT_TRUE(
      *predicates[0] ==
      *::paimon::PredicateBuilder::Equal(0, "x", ::paimon::FieldType::DOUBLE, ::paimon::Literal(1.0)));
}

TEST(PaimonReaderTest, splitFiltersDoNotLeakOrPruneOnComplexNulls) {
  PaimonScanSpec spec;
  addField(spec, "v", "BIGINT");
  addField(spec, "s", "ROW");
  auto* present = spec.add_predicates();
  present->set_function("IS_NOT_NULL");
  present->set_field_index(1);
  auto* equal = spec.add_predicates();
  equal->set_function("EQUAL");
  equal->set_field_index(0);
  equal->add_literals()->set_integer(7);
  PaimonScan planned(std::move(spec));
  common::ScanSpec first("");
  first.getOrCreateChild("s")->setFilter(std::make_shared<common::IsNotNull>());
  first.getOrCreateChild("v")->setFilter(std::make_shared<common::BigintRange>(1, 8, false));
  auto predicates = planned.predicatesFor(first);
  // The interval contributes two conjuncts alongside the static equality.
  ASSERT_EQ(predicates.size(), 3);
  for (const auto& predicate : predicates) {
    const auto leaf = std::dynamic_pointer_cast<::paimon::LeafPredicate>(predicate);
    ASSERT_NE(leaf, nullptr);
    EXPECT_EQ(leaf->FieldName(), "v");
  }
  predicates.clear();
  auto next = planned.predicatesFor(common::ScanSpec(""));
  ASSERT_EQ(next.size(), 1);
  EXPECT_TRUE(
      *next[0] ==
      *::paimon::PredicateBuilder::Equal(0, "v", ::paimon::FieldType::BIGINT, ::paimon::Literal(int64_t{7})));
}

TEST(PaimonReaderTest, usesOriginalSdkNamesForNormalizedScanFilters) {
  PaimonScanSpec spec;
  addField(spec, "Ä", "BIGINT");
  (*spec.mutable_normalized_field_names())["Ä"] = "ä";
  common::ScanSpec scan("");
  scan.getOrCreateChild("ä")->setFilter(std::make_shared<common::BigintRange>(7, 7, false));
  auto predicates = PaimonScan(spec).predicatesFor(scan);
  ASSERT_EQ(predicates.size(), 1);
  auto expected = ::paimon::PredicateBuilder::Equal(0, "Ä", ::paimon::FieldType::BIGINT, ::paimon::Literal(int64_t{7}));
  EXPECT_TRUE(*predicates.front() == *expected);
}

TEST(PaimonReaderTest, preservesBothZeroSignsAndNullableRuntimeFilters) {
  using Builder = ::paimon::PredicateBuilder;
  using FT = ::paimon::FieldType;
  PaimonScanSpec spec;
  addField(spec, "v", "BIGINT");
  addField(spec, "x", "DOUBLE");
  auto* equal = spec.add_predicates();
  equal->set_function("EQUAL");
  equal->set_field_index(1);
  equal->add_literals()->set_fp64(-0.0);
  common::ScanSpec scan("");
  scan.getOrCreateChild("v")->setFilter(std::make_shared<common::BigintRange>(7, 7, true));
  const auto predicates = PaimonScan(spec).predicatesFor(scan);
  ASSERT_EQ(predicates.size(), 2);
  const auto membership = std::dynamic_pointer_cast<::paimon::LeafPredicate>(predicates[0]);
  ASSERT_NE(membership, nullptr);
  ASSERT_EQ(membership->Literals().size(), 2);
  EXPECT_TRUE(std::signbit(membership->Literals()[0].GetValue<double>()));
  EXPECT_FALSE(std::signbit(membership->Literals()[1].GetValue<double>()));
  const auto nullable = Builder::Or(
      {Builder::Equal(0, "v", FT::BIGINT, ::paimon::Literal(int64_t{7})), Builder::IsNull(0, "v", FT::BIGINT)});
  ASSERT_TRUE(nullable.ok());
  EXPECT_TRUE(*predicates[1] == *nullable.value());
}

TEST(PaimonReaderTest, coercesWideScanBoundsToThePhysicalIntegerDomain) {
  PaimonScanSpec spec;
  addField(spec, "v", "TINYINT");
  common::ScanSpec scan("");
  scan.getOrCreateChild("v")->setFilter(std::make_shared<common::BigintRange>(-1000, 7, false));
  const auto predicates = PaimonScan(spec).predicatesFor(scan);
  ASSERT_EQ(predicates.size(), 1);
  const auto expected =
      ::paimon::PredicateBuilder::LessOrEqual(0, "v", ::paimon::FieldType::TINYINT, ::paimon::Literal(int8_t{7}));
  EXPECT_TRUE(*predicates.front() == *expected);
}

TEST(PaimonReaderTest, comparesTheEntireSparkMicrosecondForNanosecondStorage) {
  using Builder = ::paimon::PredicateBuilder;
  using FT = ::paimon::FieldType;
  PaimonScanSpec spec;
  auto* field = addField(spec, "ts", "TIMESTAMP_WITH_LOCAL_TIME_ZONE");
  field->set_precision(9);
  auto* node = spec.add_predicates();
  node->set_function("EQUAL");
  auto* value = node->add_literals()->mutable_timestamp();
  value->set_epoch_millis(-1);
  value->set_nanos_of_millisecond(999000);
  const auto start = ::paimon::Literal(::paimon::Timestamp::FromEpochMillis(-1, 999000));
  const auto end = ::paimon::Literal(::paimon::Timestamp::FromEpochMillis(-1, 999999));
  auto convert = [&]() { return PaimonScan(spec).predicatesFor(common::ScanSpec("")); };
  auto terms = convert();
  ASSERT_EQ(terms.size(), 2);
  EXPECT_TRUE(*terms[0] == *Builder::GreaterOrEqual(0, "ts", FT::TIMESTAMP, start));
  EXPECT_TRUE(*terms[1] == *Builder::LessOrEqual(0, "ts", FT::TIMESTAMP, end));
  node->set_function("GREATER_THAN");
  terms = convert();
  ASSERT_EQ(terms.size(), 1);
  EXPECT_TRUE(*terms[0] == *Builder::GreaterThan(0, "ts", FT::TIMESTAMP, end));
}

TEST(PaimonReaderTest, importsTimeAndSlicedNanosecondColumnsInSparkUnits) {
  memory::MemoryManager::testingSetInstance({});
  auto pool = memory::memoryManager()->addLeafPool("paimon-temporal-test");
  const auto type = ROW({"_VALUE_KIND", "tod", "ts"}, {TINYINT(), TIME(), TIMESTAMP()});
  auto input = BaseVector::create<RowVector>(type, 4, pool.get());
  auto* tod = input->childAt(1)->asFlatVector<int64_t>();
  auto* ts = input->childAt(2)->asFlatVector<Timestamp>();
  for (int i = 0; i < 4; ++i) {
    input->childAt(0)->asFlatVector<int8_t>()->set(i, 0);
    tod->set(i, i);
    ts->set(i, i == 3 ? Timestamp(1, 1999) : Timestamp(-1, 999999999));
  }
  ts->setNull(2, true);
  auto array = std::make_unique<ArrowArray>();
  auto schema = std::make_unique<ArrowSchema>();
  exportToArrow(input, *array, pool.get());
  exportToArrow(input, *schema);
  // Arrow children may have independent non-byte-aligned offsets.
  array->length = 3;
  for (int i = 0; i < array->n_children; ++i) {
    array->children[i]->length = 3;
  }
  array->children[2]->offset = 1;
  auto result = importPaimonBatch({std::move(array), std::move(schema)}, pool.get());
  ASSERT_EQ(*result->childAt(1)->type(), *INTEGER());
  EXPECT_EQ(result->childAt(1)->asFlatVector<int32_t>()->valueAt(2), 2);
  auto* times = result->childAt(2)->asFlatVector<Timestamp>();
  EXPECT_EQ(times->valueAt(0), Timestamp(-1, 999999000));
  EXPECT_TRUE(times->isNullAt(1));
  EXPECT_EQ(times->valueAt(2), Timestamp(1, 1000));
}

TEST(PaimonReaderTest, retainedColumnKeepsRootBatchAlive) {
  memory::MemoryManager::testingSetInstance({});
  auto pool = memory::memoryManager()->addLeafPool("paimon-arrow-test");
  const auto type = ROW({"_VALUE_KIND", "id"}, {TINYINT(), BIGINT()});
  auto input = BaseVector::create<RowVector>(type, 1, pool.get());
  input->childAt(0)->asFlatVector<int8_t>()->set(0, 0);
  input->childAt(1)->asFlatVector<int64_t>()->set(0, 42);
  auto array = std::make_unique<ArrowArray>();
  auto schema = std::make_unique<ArrowSchema>();
  exportToArrow(input, *array, pool.get());
  exportToArrow(input, *schema);
  bool released = false;
  struct ReleaseState {
    void (*release)(ArrowArray*);
    void* privateData;
    bool& released;
  };
  ReleaseState state{array->release, array->private_data, released};
  array->private_data = &state;
  array->release = [](ArrowArray* value) {
    auto* state = static_cast<ReleaseState*>(value->private_data);
    value->private_data = state->privateData;
    value->release = state->release;
    state->released = true;
    value->release(value);
  };
  input.reset();

  auto row = importPaimonBatch({std::move(array), std::move(schema)}, pool.get());
  auto column = row->childAt(1);
  row.reset();
  EXPECT_FALSE(released);
  EXPECT_EQ(column->asFlatVector<int64_t>()->valueAt(0), 42);
  column.reset();
  EXPECT_TRUE(released);
}

TEST(PaimonReaderTest, appliesOnlyDeletedRowsAndReusesTheMask) {
  memory::MemoryManager::testingSetInstance({});
  auto pool = memory::memoryManager()->addLeafPool("paimon-bitmap-test");
  BufferPtr scratch;
  ::paimon::RoaringBitmap32 full;
  full.AddRange(0, 130);
  EXPECT_EQ(paimonDeletedRows(full, 130, pool.get(), scratch), nullptr);
  EXPECT_EQ(scratch, nullptr);
  for (int32_t i : {0, 63, 64, 129}) {
    full.Flip(i, i + 1);
  }
  const auto* deleted = paimonDeletedRows(std::move(full), 130, pool.get(), scratch);
  ASSERT_NE(deleted, nullptr);
  for (int i = 0; i < 130; ++i) {
    EXPECT_EQ(bits::isBitSet(deleted, i), i == 0 || i == 63 || i == 64 || i == 129);
  }
  auto* storage = scratch.get();
  deleted = paimonDeletedRows(::paimon::RoaringBitmap32::From({0, 2, 64}), 65, pool.get(), scratch);
  ASSERT_EQ(scratch.get(), storage);
  for (int i = 0; i < 65; ++i) {
    EXPECT_EQ(bits::isBitSet(deleted, i), i != 0 && i != 2 && i != 64);
  }
  deleted = paimonDeletedRows({}, 2, pool.get(), scratch);
  EXPECT_TRUE(bits::isBitSet(deleted, 0));
  EXPECT_TRUE(bits::isBitSet(deleted, 1));
  EXPECT_EQ(paimonDeletedRows({}, 0, pool.get(), scratch), nullptr);
}

class RecordingFileSystem final : public filesystems::FileSystem {
 public:
  RecordingFileSystem() : FileSystem(nullptr) {}

  std::string name() const override {
    return "paimon-read-options";
  }
  std::unique_ptr<ReadFile> openFileForRead(std::string_view, const filesystems::FileOptions& options) override {
    opens.push_back(options);
    return std::make_unique<InMemoryReadFile>(std::string("data"));
  }
  std::unique_ptr<WriteFile> openFileForWrite(std::string_view, const filesystems::FileOptions&) override {
    VELOX_UNREACHABLE();
  }
  void remove(std::string_view) override {
    VELOX_UNREACHABLE();
  }
  void rename(std::string_view, std::string_view, bool) override {
    VELOX_UNREACHABLE();
  }
  bool exists(std::string_view) override {
    VELOX_UNREACHABLE();
  }
  std::vector<std::string> list(std::string_view) override {
    VELOX_UNREACHABLE();
  }
  void mkdir(std::string_view, const filesystems::DirectoryOptions&) override {
    VELOX_UNREACHABLE();
  }
  void rmdir(std::string_view) override {
    VELOX_UNREACHABLE();
  }

  std::vector<filesystems::FileOptions> opens;
};

TEST(PaimonReaderTest, preservesQueryOptionsWhenOpeningFiles) {
  static const auto recording = [] {
    auto fs = std::make_shared<RecordingFileSystem>();
    filesystems::registerFileSystem(
        [](std::string_view path) { return path.starts_with("paimon-read-options://"); },
        [fs](auto, auto) { return fs; });
    return fs;
  }();
  recording->opens.clear();
  filesystems::FileOptions options;
  options.tokenProvider = std::make_shared<filesystems::PlainUserNameTokenProvider>("paimon-test");
  options.fileReadOps.emplace(std::string("scan"), "query-tag");
  auto fs = makePaimonFileSystem(nullptr, "", "", nullptr, options);
  const std::string path = "paimon-read-options://table/data";
  std::string contents;
  ASSERT_TRUE(fs->ReadFile(path, &contents).ok());
  EXPECT_EQ(contents, "data");
  ASSERT_TRUE(fs->GetFileStatus(path).ok());
  ASSERT_EQ(recording->opens.size(), 2);
  for (const auto& opened : recording->opens) {
    EXPECT_EQ(opened.tokenProvider, options.tokenProvider);
    EXPECT_EQ(opened.fileReadOps, options.fileReadOps);
  }
}

TEST(PaimonReaderTest, namedBranchExposesThePlannedSchema) {
  const std::string dir = "unregistered://warehouse/t/branch/branch-dev/schema";
  const auto path = dir + "/schema-3";
  auto fs = makePaimonFileSystem(nullptr, path, "planned schema", nullptr);
  std::vector<::paimon::BasicFileStatus> files;
  ASSERT_TRUE(fs->ListDir(dir, &files).ok());
  ASSERT_EQ(files.size(), 1);
  EXPECT_EQ(files.front().GetPath(), path);
  std::string contents;
  ASSERT_TRUE(fs->ReadFile(path, &contents).ok());
  EXPECT_EQ(contents, "planned schema");
}

} // namespace
} // namespace gluten
