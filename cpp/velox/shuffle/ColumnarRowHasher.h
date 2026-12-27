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

#include <cstdint>
#include <vector>

#include "velox/vector/ComplexVector.h"
#include "velox/vector/DecodedVector.h"

namespace gluten {

/// Computes one 64-bit hash per row of a RowVector, one column at a time, for the order-independent
/// shuffle row checksum (SPARK-51756).
///
/// Within one schema, a row's hash depends only on its logical content: the column order, each
/// value's exact bits (floating point included; timestamps to the nanosecond, as the writer keeps them),
/// and which values are null. It does not depend on the vector encoding (flat, dictionary, constant),
/// on the batch the row is in, or on the bytes under a null value or a null element, which are never
/// read. A map's hash does not depend on its entry order, nor on whether it is a map or a flat map: a
/// flat map has no entry order, and flattening can copy one into a map. The hash differs from the one
/// vanilla Spark computes from UnsafeRow bytes: Spark compares the checksum of a map task only with
/// those of earlier attempts of the same task, which run the same Gluten writer.
class ColumnarRowHasher {
 public:
  /// Sets hashes[i] to the hash of row i of `rows`, for i in [0, rows.size()). A top-level null
  /// buffer of `rows` is ignored.
  void hashRows(const facebook::velox::RowVector& rows, std::vector<uint64_t>& hashes);

 private:
  facebook::velox::DecodedVector decoded_;
};

} // namespace gluten
