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
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Joins fed by native (non-gluten) filesystem sources receive plain {@code BinaryRowData} on their
 * input edges instead of {@code StatefulRecord}. The offload generator must not attach a {@code
 * GlutenKeySelector} key context to the offloaded join in that shape: the selector assumes {@code
 * StatefulRecord} and throws {@code ClassCastException} on bare rows.
 */
class StreamJoinBareSourceTest extends GlutenStreamingTestBase {

  @TempDir Path tempDir;

  private void createBoundedCsvTable(String tableName, String schema, String fileName, String csv)
      throws Exception {
    Path csvPath = tempDir.resolve(fileName);
    Files.write(csvPath, csv.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    tEnv()
        .executeSql(
            String.format(
                "CREATE TABLE %s (%s) WITH ("
                    + "'connector' = 'filesystem', "
                    + "'path' = 'file://%s', "
                    + "'format' = 'csv')",
                tableName, schema, csvPath));
  }

  @Test
  void testBareSourceInnerJoin() throws Exception {
    createBoundedCsvTable(
        "bid_src",
        "auction bigint, bidder bigint, price bigint",
        "bid.csv",
        "1,10,100\n2,11,200\n3,12,300\n");
    createBoundedCsvTable(
        "auction_src", "id bigint, item_name string", "auction.csv", "1,item-1\n2,item-2\n");
    String query =
        "select b.auction, b.bidder, b.price, a.item_name from bid_src b "
            + "join auction_src a on b.auction = a.id";
    assertThat(stripSubtaskPrefixes(runQuery(query)))
        .containsExactlyInAnyOrder("+I[1, 10, 100, item-1]", "+I[2, 11, 200, item-2]");
  }

  @Test
  void testMixedNullFilters() throws Exception {
    createSimpleBoundedValuesTable(
        "left_src",
        "id bigint, k bigint, v bigint",
        List.of(Row.of(1L, null, 10L), Row.of(null, 2L, 20L), Row.of(3L, 4L, 30L)));
    createSimpleBoundedValuesTable(
        "right_src",
        "id bigint, k bigint, v bigint",
        List.of(Row.of(1L, null, 11L), Row.of(null, 2L, 21L), Row.of(3L, 4L, 31L)));
    String query =
        "SELECT a.v, b.v FROM left_src a JOIN right_src b "
            + "ON a.id = b.id AND a.k IS NOT DISTINCT FROM b.k";
    assertThat(stripSubtaskPrefixes(runQuery(query)))
        .containsExactlyInAnyOrder("+I[10, 11]", "+I[30, 31]");
  }

  @Test
  void testJoinWithOneSideFilterPushdown() throws Exception {
    createBoundedCsvTable(
        "bid_src",
        "auction bigint, bidder bigint, price bigint",
        "bid.csv",
        "1,10,100\n2,11,200\n3,12,300\n");
    createBoundedCsvTable(
        "auction_src",
        "id bigint, item_name string, category bigint",
        "auction.csv",
        "1,item-1,1\n2,item-2,2\n");
    String query =
        "select b.auction, b.bidder, b.price, a.item_name from bid_src b "
            + "join auction_src a on b.auction = a.id where a.category = 1";
    assertThat(stripSubtaskPrefixes(runQuery(query)))
        .containsExactlyInAnyOrder("+I[1, 10, 100, item-1]");
  }

  /**
   * Two StreamJoin operators chained (join output feeds another join through a keyed exchange). The
   * exchange above an offloaded join wraps a TwoInputTransformation whose operator is a factory,
   * not a bare operator - the exchange and the offload generator must both handle that shape.
   * Regression for e2e q23.
   */
  @Test
  void testThreeWayJoinCascade() throws Exception {
    createBoundedCsvTable(
        "bid_src",
        "auction bigint, bidder bigint, price bigint",
        "bid.csv",
        "1,10,100\n2,11,200\n3,12,300\n");
    createBoundedCsvTable(
        "person_src", "id bigint, name string", "person.csv", "10,alice\n11,bob\n");
    createBoundedCsvTable(
        "auction_src",
        "id bigint, seller bigint, item_name string",
        "auction2.csv",
        "1,10,item-1\n2,10,item-2\n3,11,item-3\n");
    String query =
        "select b.auction, p.name, a.item_name from bid_src b "
            + "join person_src p on p.id = b.bidder "
            + "join auction_src a on a.seller = b.bidder";
    assertThat(stripSubtaskPrefixes(runQuery(query)))
        .containsExactlyInAnyOrder(
            "+I[1, alice, item-1]", "+I[1, alice, item-2]", "+I[2, bob, item-3]");
  }

  /**
   * Cascade whose second join consumes every column of the first join's output, so no projection
   * calc is pushed between them and the keyed exchange sits directly above the offloaded join. The
   * exchange's gluten detection then faces the join transformation's factory wrapper itself:
   * reading the operator through the SimpleOperatorFactory-only test helper getOperator() throws
   * ClassCastException on GlutenTwoInputOperatorFactory. Regression for the e2e q23 submission
   * failure.
   */
  @Test
  void testThreeWayJoinExchangeDirectlyAboveJoin() throws Exception {
    createBoundedCsvTable(
        "bid_src",
        "auction bigint, bidder bigint, price bigint",
        "bid.csv",
        "1,10,100\n2,11,200\n3,12,300\n");
    createBoundedCsvTable(
        "person_src", "id bigint, name string", "person.csv", "10,alice\n11,bob\n");
    createBoundedCsvTable(
        "auction_src",
        "id bigint, seller bigint, item_name string",
        "auction2.csv",
        "1,10,item-1\n2,10,item-2\n3,11,item-3\n");
    String query =
        "select b.auction, b.bidder, b.price, p.id, p.name, a.item_name from bid_src b "
            + "join person_src p on p.id = b.bidder "
            + "join auction_src a on a.seller = b.bidder";
    assertThat(stripSubtaskPrefixes(runQuery(query)))
        .containsExactlyInAnyOrder(
            "+I[1, 10, 100, 10, alice, item-1]",
            "+I[1, 10, 100, 10, alice, item-2]",
            "+I[2, 11, 200, 11, bob, item-3]");
  }

  private static List<String> stripSubtaskPrefixes(List<String> rows) {
    return rows.stream()
        .map(row -> row.replaceFirst("^\\d+> ", ""))
        .collect(java.util.stream.Collectors.toList());
  }
}
