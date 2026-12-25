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

#include "compute/paimon/PaimonFileSystem.h"

#include <algorithm>
#include <limits>
#include "velox/common/file/File.h"

namespace gluten {
namespace {
using namespace facebook::velox;

template <typename Return, typename Operation>
Return readFileOperation(Operation&& operation) {
  try {
    return operation();
  } catch (const std::exception& e) {
    return ::paimon::Status::IOError(e.what());
  }
}

class PaimonInputStream final : public ::paimon::InputStream {
 public:
  PaimonInputStream(std::string path, std::unique_ptr<ReadFile> file, std::shared_ptr<io::IoStatistics> stats)
      : path_(std::move(path)), file_(std::move(file)), stats_(std::move(stats)) {}

  ::paimon::Status Seek(int64_t offset, ::paimon::SeekOrigin origin) override {
    int64_t start = 0;
    if (origin == ::paimon::FS_SEEK_CUR) {
      start = position_;
    } else if (origin == ::paimon::FS_SEEK_END) {
      PAIMON_ASSIGN_OR_RAISE(start, Length());
    } else if (origin != ::paimon::FS_SEEK_SET) {
      return ::paimon::Status::Invalid("Invalid seek origin");
    }
    if (offset < -start || offset > std::numeric_limits<int64_t>::max() - start) {
      return ::paimon::Status::Invalid("Invalid seek position");
    }
    position_ = start + offset;
    return ::paimon::Status::OK();
  }
  ::paimon::Result<int64_t> GetPos() const override {
    return position_;
  }
  ::paimon::Result<std::string> GetUri() const override {
    return path_;
  }

  ::paimon::Result<int64_t> Length() const override {
    return readFileOperation<::paimon::Result<int64_t>>([&] {
      VELOX_CHECK_NOT_NULL(file_);
      return static_cast<int64_t>(file_->size());
    });
  }

  ::paimon::Result<int64_t> Read(char* buffer, int64_t size, int64_t offset) override {
    return readFileOperation<::paimon::Result<int64_t>>([&] {
      VELOX_CHECK_NOT_NULL(file_);
      VELOX_CHECK_GE(offset, 0);
      VELOX_CHECK_GE(size, 0);
      const int64_t length = file_->size();
      if (offset >= length || size == 0) {
        return int64_t{0};
      }
      const int64_t bytes = file_->pread(offset, std::min(size, length - offset), buffer).size();
      if (stats_) {
        stats_->read().increment(bytes);
      }
      return bytes;
    });
  }

  ::paimon::Result<int64_t> Read(char* buffer, int64_t size) override {
    auto read = Read(buffer, size, position_);
    if (read.ok()) {
      position_ += read.value();
    }
    return read;
  }

  void ReadAsync(char* buffer, int64_t size, int64_t offset, std::function<void(::paimon::Status)>&& callback)
      override {
    auto read = Read(buffer, size, offset);
    if (!read.ok()) {
      callback(read.status());
    } else if (read.value() != size) {
      callback(::paimon::Status::IOError("Short positional read of ", path_));
    } else {
      callback(::paimon::Status::OK());
    }
  }

  ::paimon::Status Close() override {
    file_.reset();
    return ::paimon::Status::OK();
  }

 private:
  const std::string path_;
  std::unique_ptr<ReadFile> file_;
  const std::shared_ptr<io::IoStatistics> stats_;
  int64_t position_{0};
};

// Resolve each URI independently: a split may contain files outside the table directory.
class PaimonFileSystem final : public ::paimon::FileSystem {
 public:
  PaimonFileSystem(
      std::shared_ptr<const config::ConfigBase> config,
      const std::string& schemaPath,
      const std::string& tableSchema,
      std::shared_ptr<io::IoStatistics> stats,
      filesystems::FileOptions fileOptions)
      : config_(std::move(config)),
        schemaPath_(schemaPath),
        schemaDir_(schemaPath.substr(0, schemaPath.rfind('/'))),
        schema_(schemaPath.empty() ? "" : tableSchema),
        stats_(std::move(stats)),
        fileOptions_(std::move(fileOptions)) {}

  ::paimon::Result<std::unique_ptr<::paimon::InputStream>> Open(const std::string& path) const override {
    return readFileOperation<::paimon::Result<std::unique_ptr<::paimon::InputStream>>>([&] {
      if (!schemaPath_.empty() && path == schemaPath_) {
        return std::make_unique<PaimonInputStream>(
            path, std::make_unique<InMemoryReadFile>(std::string(schema_)), nullptr);
      }
      return std::make_unique<PaimonInputStream>(
          path, filesystems::getFileSystem(path, config_)->openFileForRead(path, fileOptions_), stats_);
    });
  }
  ::paimon::Result<bool> Exists(const std::string& path) const override {
    if (!schemaPath_.empty() && (path == schemaPath_ || path == schemaDir_)) {
      return true;
    }
    return readFileOperation<::paimon::Result<bool>>(
        [&] { return filesystems::getFileSystem(path, config_)->exists(path); });
  }
  ::paimon::Result<::paimon::FileStatus> GetFileStatus(const std::string& path) const override {
    if (!schemaPath_.empty() && path == schemaPath_) {
      return ::paimon::FileStatus(path, schema_.size());
    }
    if (!schemaPath_.empty() && path == schemaDir_) {
      return ::paimon::FileStatus(path, 0, true);
    }
    return readFileOperation<::paimon::Result<::paimon::FileStatus>>([&] {
      auto fs = filesystems::getFileSystem(path, config_);
      try {
        if (fs->isDirectory(path)) {
          return ::paimon::FileStatus(path, 0, true);
        }
      } catch (const VeloxException& error) {
        // Some remote filesystems expose file sizes through openFileForRead only.
        if (error.errorCode() != error_code::kUnsupported) {
          throw;
        }
      }
      return ::paimon::FileStatus(path, fs->openFileForRead(path, fileOptions_)->size());
    });
  }
  ::paimon::Status ListDir(const std::string& path, std::vector<::paimon::BasicFileStatus>* out) const override {
    // Only this schema is visible to Latest(); historical schema IDs referenced
    // by data files can still be opened explicitly through the underlying FS.
    if (!schemaPath_.empty() && path == schemaDir_) {
      out->emplace_back(schemaPath_, false);
      return ::paimon::Status::OK();
    }
    return readFileOperation<::paimon::Status>([&] {
      auto fs = filesystems::getFileSystem(path, config_);
      for (const auto& entry : fs->list(path)) {
        out->emplace_back(entry, fs->isDirectory(entry));
      }
      return ::paimon::Status::OK();
    });
  }
  ::paimon::Status ListFileStatus(const std::string& path, std::vector<::paimon::FileStatus>* out) const override {
    if (!schemaPath_.empty() && path == schemaDir_) {
      out->emplace_back(schemaPath_, schema_.size());
      return ::paimon::Status::OK();
    }
    return readFileOperation<::paimon::Status>([&] {
      for (const auto& entry : filesystems::getFileSystem(path, config_)->list(path)) {
        PAIMON_ASSIGN_OR_RAISE(::paimon::FileStatus status, GetFileStatus(entry));
        out->emplace_back(std::move(status));
      }
      return ::paimon::Status::OK();
    });
  }

  ::paimon::Result<std::unique_ptr<::paimon::OutputStream>> Create(const std::string&, bool) const override {
    return readOnly();
  }
  ::paimon::Status Mkdirs(const std::string&) const override {
    return readOnly();
  }
  ::paimon::Status Rename(const std::string&, const std::string&) const override {
    return readOnly();
  }
  ::paimon::Status Delete(const std::string&, bool) const override {
    return readOnly();
  }

 private:
  static ::paimon::Status readOnly() {
    return ::paimon::Status::NotImplemented("Read-only Paimon filesystem");
  }
  const std::shared_ptr<const config::ConfigBase> config_;
  const std::string schemaPath_;
  const std::string schemaDir_;
  const std::string schema_;
  const std::shared_ptr<io::IoStatistics> stats_;
  const filesystems::FileOptions fileOptions_;
};
} // namespace

std::shared_ptr<::paimon::FileSystem> makePaimonFileSystem(
    std::shared_ptr<const facebook::velox::config::ConfigBase> config,
    const std::string& schemaPath,
    const std::string& tableSchema,
    std::shared_ptr<facebook::velox::io::IoStatistics> stats,
    facebook::velox::filesystems::FileOptions fileOptions) {
  return std::make_shared<PaimonFileSystem>(
      std::move(config), schemaPath, tableSchema, std::move(stats), std::move(fileOptions));
}
} // namespace gluten
