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

#include "paimon/reader/batch_reader.h"
#include "velox/vector/ComplexVector.h"

namespace gluten {

facebook::velox::RowVectorPtr importPaimonBatch(
    ::paimon::BatchReader::ReadBatch batch,
    facebook::velox::memory::MemoryPool* pool);

// Turn the SDK's valid positions into a DWIO deletion mask, reusing scratch storage.
// A fully valid batch needs no mask.
const uint64_t* paimonDeletedRows(
    ::paimon::RoaringBitmap32 validRows,
    facebook::velox::vector_size_t numRows,
    facebook::velox::memory::MemoryPool* pool,
    facebook::velox::BufferPtr& scratch);

} // namespace gluten
