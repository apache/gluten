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

#include "compute/paimon/PaimonConnector.h"

#include <arrow/c/bridge.h>
#include <arrow/c/helpers.h>
#include <arrow/type.h>
#include <folly/ScopeGuard.h>
#include <folly/json.h>
#include <limits>
#include <utility>

#include "compute/paimon/PaimonArrow.h"
#include "compute/paimon/PaimonFileSystem.h"
#include "compute/paimon/PaimonPredicate.h"
#include "compute/paimon/PaimonSplit.h"
#include "paimon/memory/memory_pool.h"
#include "paimon/predicate/predicate_builder.h"
#include "paimon/read_context.h"
#include "paimon/reader/batch_reader.h"
#include "paimon/table/source/split.h"
#include "paimon/table/source/table_read.h"
#include "velox/connectors/hive/HiveDataSource.h"
#include "velox/connectors/hive/HiveSplitReader.h"
#include "velox/connectors/paimon/PaimonDeletionVectorReader.h"
#include "velox/dwio/common/BufferUtil.h"
#include "velox/dwio/common/Reader.h"
#include "velox/vector/ComplexVector.h"
#include "velox/vector/arrow/Abi.h"

namespace gluten {
namespace {
using namespace facebook::velox;
using namespace facebook::velox::connector;

void checkStatus(const ::paimon::Status& status) {
  VELOX_USER_CHECK(status.ok(), "Paimon read failed: {}", status.ToString());
}

template <typename T>
T takeResult(::paimon::Result<T> result) {
  checkStatus(result.status());
  return std::move(result).value();
}

class SdkMemoryPool final : public ::paimon::MemoryPool {
 public:
  explicit SdkMemoryPool(std::shared_ptr<memory::MemoryPool> pool) : pool_(std::move(pool)) {}

  void* Malloc(uint64_t size, uint64_t alignment) override {
    return resize(0, size, [&] { return allocator_->Malloc(size, alignment); });
  }

  void* Realloc(void* ptr, size_t oldSize, size_t newSize, uint64_t alignment) override {
    return resize(oldSize, newSize, [&] { return allocator_->Realloc(ptr, oldSize, newSize, alignment); });
  }

  void Free(void* ptr, uint64_t size) override {
    if (!ptr) {
      return;
    }
    allocator_->Free(ptr, size);
    if (size != 0) {
      pool_->reportExternalFree(size);
    }
  }

  uint64_t CurrentUsage() const override {
    return allocator_->CurrentUsage();
  }
  uint64_t MaxMemoryUsage() const override {
    return allocator_->MaxMemoryUsage();
  }

 private:
  // Reserve growth before the SDK allocates; its allocator honors requests for
  // alignments greater than the fixed alignment of the operator's Velox pool.
  template <typename F>
  void* resize(uint64_t oldSize, uint64_t size, F&& allocate) {
    VELOX_CHECK_LE(size, std::numeric_limits<int64_t>::max());
    const auto growth = size > oldSize ? size - oldSize : 0;
    if (growth) {
      pool_->reportExternalAllocation(growth);
    }
    auto rollback = folly::makeGuard([&] {
      if (growth) {
        pool_->reportExternalFree(growth);
      }
    });
    void* ptr = allocate();
    if (size && !ptr) {
      throw std::bad_alloc();
    }
    rollback.dismiss();
    if (oldSize > size) {
      pool_->reportExternalFree(oldSize - size);
    }
    return ptr;
  }

  const std::unique_ptr<::paimon::MemoryPool> allocator_{::paimon::GetMemoryPool()};
  std::shared_ptr<memory::MemoryPool> pool_;
};

column_index_t findField(const RowType& type, const std::string& name, const PaimonSplitReadSpec& spec) {
  if (auto exact = type.getChildIdxIfExists(name)) {
    return *exact;
  }
  std::optional<column_index_t> found;
  for (column_index_t i = 0; i < type.size(); ++i) {
    if (paimonScanFieldName(spec, type.nameOf(i)) == name) {
      VELOX_USER_CHECK(!found.has_value(), "Ambiguous Paimon field {}", name);
      found = i;
    }
  }
  VELOX_USER_CHECK(found.has_value(), "Missing Paimon field {}", name);
  return *found;
}

// Spark may request only a subset of a struct, including structs inside an
// array or map. Reuse the SDK buffers while matching fields by name, not ordinal.
VectorPtr projectField(VectorPtr value, const TypePtr& requested, const PaimonSplitReadSpec& spec) {
  if (*value->type() == *requested) {
    return value;
  }
  VELOX_USER_CHECK_EQ(value->typeKind(), requested->kind(), "Incompatible Paimon field type");
  BaseVector::flattenVector(value);
  if (requested->equivalent(*TIMESTAMP_UTC()) && value->type()->equivalent(*TIMESTAMP())) {
    // Paimon's Arrow timestamp has no Velox-specific NTZ metadata. The projected Spark
    // schema identifies it as wall-clock time. Keep its epoch-relative value and nulls.
    auto wallClock = value->slice(0, value->size());
    wallClock->setType(requested);
    return wallClock;
  }
  if (requested->isRow()) {
    const auto* row = value->asChecked<RowVector>();
    std::vector<VectorPtr> children;
    for (const auto& name : requested->asRow().names()) {
      auto index = findField(row->type()->asRow(), name, spec);
      children.push_back(projectField(row->childAt(index), requested->childAt(children.size()), spec));
    }
    return std::make_shared<RowVector>(row->pool(), requested, row->nulls(), row->size(), std::move(children));
  }
  if (requested->isArray()) {
    const auto* array = value->asChecked<ArrayVector>();
    return std::make_shared<ArrayVector>(
        array->pool(),
        requested,
        array->nulls(),
        array->size(),
        array->offsets(),
        array->sizes(),
        projectField(array->elements(), requested->childAt(0), spec));
  }
  if (requested->isMap()) {
    const auto* map = value->asChecked<MapVector>();
    return std::make_shared<MapVector>(
        map->pool(),
        requested,
        map->nulls(),
        map->size(),
        map->offsets(),
        map->sizes(),
        projectField(map->mapKeys(), requested->childAt(0), spec),
        projectField(map->mapValues(), requested->childAt(1), spec));
  }
  VELOX_USER_CHECK(value->type()->equivalent(*requested), "Paimon returned {}, expected {}", value->type(), requested);
  return value;
}

// Arrow struct validity is independent of each child's validity. ScanSpec applies a nested
// filter directly to the child vector, so carry ancestor nulls down the filtered field paths.
void propagateStructFilterNulls(VectorPtr& column, const common::ScanSpec& spec) {
  if (!column->type()->isRow() || !spec.hasFilterIgnoringDisabled()) {
    return;
  }
  if (column->encoding() != VectorEncoding::Simple::ROW) {
    BaseVector::flattenVector(column);
  }
  auto* row = column->asUnchecked<RowVector>();
  for (column_index_t i = 0; i < row->childrenSize(); ++i) {
    auto* childSpec = spec.childByName(row->type()->asRow().nameOf(i));
    if (!childSpec || !childSpec->hasFilterIgnoringDisabled()) {
      continue;
    }
    auto& child = row->childAt(i);
    if (row->rawNulls()) {
      if (child->isConstantEncoding()) {
        BaseVector::flattenVector(child);
      }
      if (child->rawNulls()) {
        auto nulls = allocateNulls(row->size(), row->pool());
        bits::andBits(nulls->asMutable<uint64_t>(), row->rawNulls(), child->rawNulls(), 0, row->size());
        child->setNulls(nulls);
      } else {
        child->setNulls(row->nulls());
      }
    }
    propagateStructFilterNulls(child, *childSpec);
  }
}

bool mayRejectPredicate(const ::paimon::Status& status) {
  return status.IsInvalid() || status.IsNotImplemented() || status.IsTypeError();
}

// An unfiltered failure is a read error. Otherwise keep every accepted conjunct,
// testing an OR expression as a single term.
template <typename Probe>
::paimon::Status
retryRejectedConjuncts(const ::paimon::Status& status, PaimonPredicates& predicates, const Probe& probe) {
  if (status.ok() || predicates.empty() || !mayRejectPredicate(status)) {
    return status;
  }
  auto candidates = std::exchange(predicates, {});
  PAIMON_RETURN_NOT_OK(probe(predicates));
  if (candidates.size() == 1) {
    return ::paimon::Status::OK();
  }
  for (const auto& candidate : candidates) {
    predicates.push_back(candidate);
    auto result = probe(predicates);
    if (!result.ok()) {
      if (!mayRejectPredicate(result)) {
        return result;
      }
      predicates.pop_back();
    }
  }
  return ::paimon::Status::OK();
}

::paimon::Result<std::unique_ptr<::paimon::TableRead>> openTable(
    const PaimonSplitReadSpec& spec,
    const std::shared_ptr<::paimon::MemoryPool>& pool,
    const std::shared_ptr<const config::ConfigBase>& config,
    const std::shared_ptr<io::IoStatistics>& stats,
    filesystems::FileOptions fileOptions = {},
    std::shared_ptr<::paimon::Predicate> predicate = nullptr) {
  ::paimon::ReadContextBuilder builder(spec.table_path());
  builder.WithMemoryPool(pool)
      .WithBranch(spec.branch())
      .WithFileSystem(
          makePaimonFileSystem(config, spec.table_schema_path(), spec.table_schema(), stats, std::move(fileOptions)));
  builder.SetOptions({spec.read_options().begin(), spec.read_options().end()});
  builder.SetPredicate(predicate);
  if (!spec.table_schema().empty()) {
    builder.SetTableSchema(spec.table_schema());
  }
  if (!spec.read_fields().empty()) {
    builder.SetReadFieldNames({spec.read_fields().begin(), spec.read_fields().end()});
  } else {
    // In the SDK an absent field list means all columns. A count-only Spark scan
    // requests an empty projection, even when Paimon must merge keys to count.
    auto emptyProjection = std::make_unique<ArrowSchema>();
    const auto status = ::arrow::ExportSchema(*::arrow::schema({}), emptyProjection.get());
    if (!status.ok()) {
      return ::paimon::Status::Invalid(status.ToString());
    }
    builder.SetReadSchema(std::move(emptyProjection));
  }
  PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<::paimon::ReadContext> context, builder.Finish());
  return ::paimon::TableRead::Create(std::move(context));
}

void clearFileConstants(common::ScanSpec& spec) {
  spec.setConstantValue(nullptr);
  for (const auto& child : spec.children()) {
    clearFileConstants(*child);
  }
}

class PaimonSplitReader final : public FileSplitReader {
 public:
  template <typename... Args>
  explicit PaimonSplitReader(Args&&... args) : FileSplitReader(std::forward<Args>(args)...) {}

  ~PaimonSplitReader() override {
    if (reader_) {
      reader_->Close();
    }
  }

  void prepareSplit(
      std::shared_ptr<common::MetadataFilter> /*metadataFilter*/,
      dwio::common::RuntimeStats& /*stats*/,
      const folly::F14FastMap<std::string, std::string>& fileReadOps) override {
    const auto& spec = fileSplit_->asChecked<PaimonConnectorSplit>()->readSpec;
    // A previous Hive split may have installed constants for a missing field
    // or its partition. The SDK reconstructs these values from this split.
    clearFileConstants(*scanSpec_);
    scanSpec_->resetCachedValues(false);
    auto pool = std::make_shared<SdkMemoryPool>(pool_->shared_from_this());
    auto split = takeResult(
        ::paimon::Split::Deserialize(spec.serialized_data_split().data(), spec.serialized_data_split().size(), pool));
    pending_.emplace(PendingSplit{std::move(pool), std::move(split), {}, paimonPredicates(spec, *scanSpec_)});
    pending_->options.tokenProvider = connectorQueryCtx_->fsTokenProvider();
    pending_->options.fileReadOps = fileReadOps;
    auto& terms = pending_->predicates;

    // Let the SDK validate the read schema before a format reader opens any data file.
    std::unique_ptr<::paimon::TableRead> table;
    auto prepare = [&](const PaimonPredicates& filters) -> ::paimon::Status {
      PAIMON_ASSIGN_OR_RAISE(table, createTable(filters));
      return ::paimon::Status::OK();
    };
    checkStatus(retryRejectedConjuncts(prepare(terms), terms, prepare));
    auto status = installReader(std::move(table));
    checkStatus(retryRejectedConjuncts(status, terms, [this](const auto& filters) { return reopen(filters); }));
    if (terms.empty()) {
      pending_.reset();
    }
  }

  uint64_t next(uint64_t /*size*/, VectorPtr& output) override {
    RowVectorPtr row;
    dwio::common::Mutation mutation;
    do {
      auto batch = reader_->NextBatchWithBitmap();
      // Some format readers open lazily. Replay only before the first batch has
      // been delivered and only for capability/type rejection, never for I/O errors.
      if (!batch.ok() && pending_ && mayRejectPredicate(batch.status())) {
        checkStatus(retryFirstBatch(batch.status()));
        batch = reader_->NextBatchWithBitmap();
      }
      pending_.reset();
      auto data = takeResult(std::move(batch));
      if (::paimon::BatchReader::IsEofBatch(data)) {
        return 0;
      }
      row = importPaimonBatch(std::move(data.first), pool_);
      mutation.deletedRows = paimonDeletedRows(std::move(data.second), row->size(), pool_, deletedRows_);
    } while (row->size() == 0);
    const auto& spec = fileSplit_->asChecked<PaimonConnectorSplit>()->readSpec;
    const auto& sdkType = row->type()->asRow();
    std::vector<std::string> names;
    std::vector<TypePtr> types;
    std::vector<VectorPtr> columns;
    for (const auto& child : scanSpec_->children()) {
      const auto& name = child->fieldName();
      auto column = row->childAt(findField(sdkType, name, spec));
      if (auto outputIndex = readerOutputType_->getChildIdxIfExists(name)) {
        column = projectField(column, readerOutputType_->childAt(*outputIndex), spec);
      }
      propagateStructFilterNulls(column, *child);
      names.push_back(name);
      types.push_back(column->type());
      columns.push_back(std::move(column));
    }
    auto input = std::make_shared<RowVector>(
        pool_, ROW(std::move(names), std::move(types)), nullptr, row->size(), std::move(columns));
    mutation.randomSkip = baseReaderOpts_.randomSkip().get();
    output = dwio::common::RowReader::projectColumns(input, *scanSpec_, &mutation);
    return row->size();
  }

 private:
  // A format can reject a predicate lazily. Keep the split inputs only until its first batch.
  struct PendingSplit {
    std::shared_ptr<::paimon::MemoryPool> pool;
    std::shared_ptr<::paimon::Split> split;
    filesystems::FileOptions options;
    PaimonPredicates predicates;
  };

  ::paimon::Result<std::unique_ptr<::paimon::TableRead>> createTable(const PaimonPredicates& filters) const {
    auto predicate = filters.empty() ? nullptr : takeResult(::paimon::PredicateBuilder::And(filters));
    const auto& spec = fileSplit_->asChecked<PaimonConnectorSplit>()->readSpec;
    return openTable(
        spec, pending_->pool, fileConfig_->config(), dataIoStats_, pending_->options, std::move(predicate));
  }

  ::paimon::Status installReader(std::unique_ptr<::paimon::TableRead> table) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<::paimon::BatchReader> reader, table->CreateReader(pending_->split));
    if (reader_) {
      reader_->Close();
    }
    reader_ = std::move(reader);
    tableRead_ = std::move(table);
    return ::paimon::Status::OK();
  }

  ::paimon::Status reopen(const PaimonPredicates& filters) {
    PAIMON_ASSIGN_OR_RAISE(std::unique_ptr<::paimon::TableRead> table, createTable(filters));
    return installReader(std::move(table));
  }

  ::paimon::Status retryFirstBatch(const ::paimon::Status& failure) {
    auto& terms = pending_->predicates;
    if (terms.size() == 1) {
      return reopen({});
    }
    auto probe = [this](const PaimonPredicates& filters) -> ::paimon::Status {
      PAIMON_RETURN_NOT_OK(reopen(filters));
      PAIMON_ASSIGN_OR_RAISE(::paimon::BatchReader::ReadBatchWithBitmap batch, reader_->NextBatchWithBitmap());
      if (!::paimon::BatchReader::IsEofBatch(batch)) {
        ArrowArrayRelease(batch.first.first.get());
        ArrowSchemaRelease(batch.first.second.get());
      }
      return ::paimon::Status::OK();
    };
    PAIMON_RETURN_NOT_OK(retryRejectedConjuncts(failure, terms, probe));
    // Probing consumed a batch. Reopen the accepted combination at row zero.
    return reopen(terms);
  }

  BufferPtr deletedRows_;
  std::optional<PendingSplit> pending_;
  std::unique_ptr<::paimon::TableRead> tableRead_;
  std::unique_ptr<::paimon::BatchReader> reader_;
};

// Keep Hive's file, schema and predicate handling. Positional deletes are in
// physical file coordinates, before DWIO applies filters or skips row groups.
class PaimonRawSplitReader final : public hive::HiveSplitReader {
 public:
  template <typename... Args>
  PaimonRawSplitReader(const connector::paimon::PaimonDeletionFile& deletion, Args&&... args)
      : HiveSplitReader(std::forward<Args>(args)...),
        deletionReader_(deletion, pool_, fileConfig_->config(), connectorQueryCtx_->fsTokenProvider()) {}

  uint64_t next(uint64_t size, VectorPtr& output) override {
    if (deletionReader_.noMoreData()) {
      return HiveSplitReader::next(size, output);
    }
    const auto count = baseRowReader_->nextReadSize(size);
    if (count == dwio::common::RowReader::kAtEnd) {
      return 0;
    }
    const auto words = bits::nwords(count);
    dwio::common::ensureCapacity<uint64_t>(deletedRows_, words, pool_);
    auto* deleted = deletedRows_->asMutable<uint64_t>();
    std::fill_n(deleted, words, 0);
    deletionReader_.readDeletePositions(baseRowReader_->nextRowNumber(), count, deletedRows_);
    dwio::common::Mutation mutation;
    mutation.deletedRows = deleted;
    mutation.randomSkip = baseReaderOpts_.randomSkip().get();
    const auto scanned = baseRowReader_->next(count, output, &mutation);
    if (scanned > 0 && output->size() > 0 && !bucketChannels().empty()) {
      applyBucketConversion(output, bucketConversionRows(*output->asChecked<RowVector>()));
    }
    return scanned;
  }

 private:
  connector::paimon::PaimonDeletionVectorReader deletionReader_;
  BufferPtr deletedRows_;
};

class PaimonDataSource final : public hive::HiveDataSource {
 public:
  using HiveDataSource::HiveDataSource;

 protected:
  std::unique_ptr<FileSplitReader> createSplitReader() override {
    if (!split_->is<PaimonConnectorSplit>()) {
      const auto hiveSplit = checkedPointerCast<const hive::HiveConnectorSplit>(split_);
      const auto deletion = hiveSplit->customSplitInfo.find(kPaimonDeletionFile);
      if (deletion == hiveSplit->customSplitInfo.end()) {
        return HiveDataSource::createSplitReader();
      }
      auto bucketChannels = prepareSplit();
      return std::make_unique<PaimonRawSplitReader>(
          connector::paimon::PaimonDeletionFile::create(folly::parseJson(deletion->second)),
          hiveSplit,
          tableHandle_,
          &partitionKeys_,
          connectorQueryCtx_,
          fileConfig_,
          readerOutputType_,
          dataIoStats_,
          metadataIoStats_,
          ioStats_,
          fileHandleFactory_,
          ioExecutor_,
          fileScanState_->scanSpec,
          &infoColumns_,
          std::move(bucketChannels),
          &fileScanState_->filters);
    }
    return std::make_unique<PaimonSplitReader>(
        split_,
        tableHandle_,
        &partitionKeys_,
        connectorQueryCtx_,
        fileConfig_,
        readerOutputType_,
        dataIoStats_,
        metadataIoStats_,
        ioStats_,
        fileHandleFactory_,
        ioExecutor_,
        fileScanState_->scanSpec);
  }
};

} // namespace

std::optional<std::string> PaimonConnector::validateRead(const char* data, size_t size) {
  PaimonSplitReadSpec spec;
  VELOX_USER_CHECK(spec.ParseFromArray(data, size) && !spec.table_schema().empty(), "Missing planned Paimon schema");
  // Validate options, schema and merge engine with the same SDK installed on the driver.
  // No reader is created and no data files are opened.
  auto table = openTable(spec, ::paimon::GetDefaultPool(), nullptr, nullptr);
  return table.ok() ? std::nullopt : std::optional<std::string>(table.status().ToString());
}

std::unique_ptr<facebook::velox::connector::DataSource> PaimonConnector::createDataSource(
    const facebook::velox::RowTypePtr& outputType,
    const facebook::velox::connector::ConnectorTableHandlePtr& tableHandle,
    const facebook::velox::connector::ColumnHandleMap& columnHandles,
    facebook::velox::connector::ConnectorQueryCtx* connectorQueryCtx) {
  return std::make_unique<PaimonDataSource>(
      outputType, tableHandle, columnHandles, &fileHandleFactory_, ioExecutor_, connectorQueryCtx, hiveConfig_);
}
} // namespace gluten
