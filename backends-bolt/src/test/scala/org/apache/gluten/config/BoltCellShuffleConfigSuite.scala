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
package org.apache.gluten.config

import org.apache.gluten.proto.ShuffleReaderInfo

import org.apache.spark.sql.internal.SQLConf

import org.scalatest.funsuite.AnyFunSuite

class BoltCellShuffleConfigSuite extends AnyFunSuite {
  test("Cell shuffle configuration defaults") {
    val conf = new BoltConfig(new SQLConf)

    val config = conf.shuffleConfig
    assert(conf.forceShuffleWriterType == 0)
    assert(config.preferCellShuffle)
    assert(config.cell.getEnableStringDictionary)
    assert(config.cell.getStringDictionaryProbeRowCount == 64L)
    assert(config.cell.getEnableNonTemporalStores)
    assert(config.cell.getStreamCompression)
    assert(config.cell.getNativeNestedTypes)
    assert(config.cell.getAdaptiveCompression)
    assert(config.cell.getSpillMemoryBytes == -1L)
    assert(config.cell.getCellMemorySpillRatio == 0.0)
    assert(config.cell.getCellSpillBytesPerStream == 512L << 10)
  }

  test("Cell shuffle flags accept overrides") {
    val sqlConf = new SQLConf
    val conf = new BoltConfig(sqlConf)
    sqlConf.setConfString(BoltConfig.PREFER_CELL_SHUFFLE.key, "false")
    sqlConf.setConfString(BoltConfig.CELL_ENABLE_STRING_DICTIONARY.key, "false")
    sqlConf.setConfString(BoltConfig.CELL_ENABLE_NON_TEMPORAL_STORES.key, "false")
    sqlConf.setConfString(BoltConfig.CELL_STREAM_COMPRESSION.key, "false")
    sqlConf.setConfString(BoltConfig.CELL_NATIVE_NESTED_TYPES.key, "false")
    sqlConf.setConfString(BoltConfig.CELL_ADAPTIVE_COMPRESSION.key, "false")

    val config = conf.shuffleConfig
    assert(!config.preferCellShuffle)
    assert(!config.cell.getEnableStringDictionary)
    assert(!config.cell.getEnableNonTemporalStores)
    assert(!config.cell.getStreamCompression)
    assert(!config.cell.getNativeNestedTypes)
    assert(!config.cell.getAdaptiveCompression)
  }

  test("Uniffle keeps its reader format when Cell is preferred and rejects forced Cell") {
    val sqlConf = new SQLConf
    sqlConf.setConfString(
      "spark.shuffle.manager",
      "org.apache.spark.shuffle.gluten.uniffle.UniffleShuffleManager")
    val conf = new BoltConfig(sqlConf)
    assert(!conf.shuffleConfig.preferCellShuffle)
    assert(!conf.shuffleConfig.newReaderInfoBuilder().getPreferCellShuffle)
    sqlConf.setConfString(BoltConfig.PREFER_CELL_SHUFFLE.key, "true")
    assert(!conf.shuffleConfig.newReaderInfoBuilder().getPreferCellShuffle)
    sqlConf.setConfString(BoltConfig.FORCE_SHUFFLE_WRITER_TYPE.key, "4")
    assert(intercept[IllegalArgumentException](conf.shuffleConfig).getMessage.contains("Uniffle"))
  }

  test("shuffle writer type accepts Cell and rejects values outside 0 through 4") {
    val sqlConf = new SQLConf
    val conf = new BoltConfig(sqlConf)

    (0 to 4).foreach {
      writerType =>
        sqlConf.setConfString(BoltConfig.FORCE_SHUFFLE_WRITER_TYPE.key, writerType.toString)
        assert(conf.forceShuffleWriterType == writerType)
    }
    Seq(-1, 5).foreach {
      writerType =>
        assertThrows[IllegalArgumentException] {
          sqlConf.setConfString(BoltConfig.FORCE_SHUFFLE_WRITER_TYPE.key, writerType.toString)
        }
    }
  }

  test("Cell string dictionary probe row count accepts the full unsigned 32-bit range") {
    val sqlConf = new SQLConf
    val conf = new BoltConfig(sqlConf)
    Seq(0L, 1L, 128L, Int.MaxValue.toLong, Int.MaxValue.toLong + 1, 4294967295L).foreach {
      rowCount =>
        sqlConf.setConfString(
          BoltConfig.CELL_STRING_DICTIONARY_PROBE_ROW_COUNT.key,
          rowCount.toString)
        assert(conf.shuffleConfig.cell.getStringDictionaryProbeRowCount == rowCount)
    }
    Seq("-1", "4294967296").foreach {
      rowCount =>
        assertThrows[IllegalArgumentException] {
          sqlConf.setConfString(BoltConfig.CELL_STRING_DICTIONARY_PROBE_ROW_COUNT.key, rowCount)
        }
    }
  }

  test("Cell spill byte settings accept units and preserve 64-bit values") {
    val sqlConf = new SQLConf
    val conf = new BoltConfig(sqlConf)
    Seq("-1" -> -1L, "0" -> 0L, "5g" -> (5L << 30)).foreach {
      case (value, expected) =>
        sqlConf.setConfString(BoltConfig.CELL_SPILL_MEMORY_BYTES.key, value)
        assert(conf.shuffleConfig.cell.getSpillMemoryBytes == expected)
    }
    Seq("1" -> 1L, "1m" -> (1L << 20), "5g" -> (5L << 30)).foreach {
      case (value, expected) =>
        sqlConf.setConfString(BoltConfig.CELL_SPILL_BYTES_PER_STREAM.key, value)
        assert(conf.shuffleConfig.cell.getCellSpillBytesPerStream == expected)
    }
    assertThrows[IllegalArgumentException] {
      sqlConf.setConfString(BoltConfig.CELL_SPILL_MEMORY_BYTES.key, "-2")
    }
    sqlConf.unsetConf(BoltConfig.CELL_SPILL_MEMORY_BYTES.key)
    Seq("0", "-1").foreach {
      value =>
        assertThrows[IllegalArgumentException] {
          sqlConf.setConfString(BoltConfig.CELL_SPILL_BYTES_PER_STREAM.key, value)
        }
    }
  }

  test("Cell memory spill ratio accepts fractions and rejects invalid doubles") {
    val sqlConf = new SQLConf
    val conf = new BoltConfig(sqlConf)
    Seq(0.0, 0.375, 1.5, 2.0).foreach {
      ratio =>
        sqlConf.setConfString(BoltConfig.CELL_MEMORY_SPILL_RATIO.key, ratio.toString)
        assert(conf.shuffleConfig.cell.getCellMemorySpillRatio == ratio)
    }
    Seq("-0.1", "2.1", "NaN", "Infinity", "-Infinity").foreach {
      ratio =>
        assertThrows[IllegalArgumentException] {
          sqlConf.setConfString(BoltConfig.CELL_MEMORY_SPILL_RATIO.key, ratio)
        }
    }
  }

  test("shuffle reader uses the writer's captured Cell format") {
    val sqlConf = new SQLConf
    val conf = new BoltConfig(sqlConf)
    val defaults = conf.shuffleConfig
    sqlConf.setConfString(BoltConfig.PREFER_CELL_SHUFFLE.key, "false")
    sqlConf.setConfString(BoltConfig.CELL_NATIVE_NESTED_TYPES.key, "false")

    Seq(defaults, conf.shuffleConfig).foreach {
      config =>
        val reader = ShuffleReaderInfo.parseFrom(config.newReaderInfoBuilder().build().toByteArray)
        assert(reader.getCellNativeNestedTypes == config.cell.getNativeNestedTypes)
        assert(reader.getPreferCellShuffle == config.preferCellShuffle)
    }
  }
}
