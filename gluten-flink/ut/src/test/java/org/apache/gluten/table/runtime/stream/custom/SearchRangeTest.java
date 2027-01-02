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
package org.apache.gluten.table.runtime.stream.custom;

import org.apache.gluten.table.runtime.stream.common.GlutenStreamingTestBase;

import org.apache.flink.types.Row;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

/** Bounded SEARCH predicates in Flink SQL, including the price bands in Nexmark Q17. */
class SearchRangeTest extends GlutenStreamingTestBase {

  @Test
  void testBoundedPriceRanges() {
    createSimpleBoundedValuesTable(
        "bids",
        "price BIGINT",
        Arrays.asList(
            Row.of(9999L),
            Row.of(10000L),
            Row.of(10001L),
            Row.of(1000000L),
            Row.of(1000001L),
            Row.of((Object) null)));
    String query =
        "SELECT price, price >= 10000 AND price < 1000000, "
            + "price > 10000 AND price <= 1000000, "
            + "price > 10000 AND price < 1000000, "
            + "price BETWEEN 10000 AND 1000000 FROM bids";
    runAndCheck(
        query,
        Arrays.asList(
            "+I[9999, false, false, false, false]",
            "+I[10000, true, false, false, true]",
            "+I[10001, true, true, true, true]",
            "+I[1000000, false, true, false, true]",
            "+I[1000001, false, false, false, false]",
            "+I[null, null, null, null, null]"));
  }
}
