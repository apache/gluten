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
package org.apache.spark.sql.execution

import org.apache.gluten.execution.{BroadcastHashJoinContext, HashTableBuildKey, SerializedBroadcastHashTable, VeloxBroadcastBuildSideCache}

import org.apache.spark.{SparkContext, SparkContextUtils}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.plans.physical.BroadcastMode
import org.apache.spark.sql.execution.joins.BuildSideRelation
import org.apache.spark.sql.execution.unsafe.UnsafeByteArray
import org.apache.spark.sql.vectorized.ColumnarBatch
import org.apache.spark.util.KnownSizeEstimation

import java.util.UUID

import scala.collection.mutable

/**
 * Broadcast relation that contains a pre-built and serialized hash table. This is similar to
 * Spark's native HashedRelation broadcast approach where the hash table is built once on the driver
 * and broadcast to executors.
 *
 * Unlike ColumnarBuildSideRelation which broadcasts raw data and builds hash table on each
 * executor, this class broadcasts the serialized hash table directly, saving CPU time on executors.
 *
 * @param serializedHashTable
 *   The serialized hash table built on driver
 * @param buildKey
 *   Identifies joins that can probe this hash table
 * @param safeBroadcastMode
 *   The broadcast mode (HashedRelationBroadcastMode or IdentityBroadcastMode)
 * @param output
 *   The output attributes
 * @param buildTimeMs
 *   Time spent building hash table on driver (milliseconds)
 * @param serializeTimeMs
 *   Time spent serializing hash table on driver (milliseconds)
 * @param originalBuildSide
 *   Original build-side relation retained on the driver. The executor broadcast omits it.
 */
case class SerializedHashTableBroadcastRelation(
    serializedHashTable: SerializedBroadcastHashTable,
    buildKey: HashTableBuildKey,
    safeBroadcastMode: SafeBroadcastMode,
    output: Seq[Attribute],
    buildTimeMs: Long,
    serializeTimeMs: Long,
    @transient private[execution] val originalBuildSide: BuildSideRelation)
  extends BuildSideRelation
  with KnownSizeEstimation {

  // Rebuild the real BroadcastMode on demand; never serialize it.
  @transient override lazy val mode: BroadcastMode =
    BroadcastModeUtils.fromSafe(safeBroadcastMode, output)

  override def broadcast(sc: SparkContext): Broadcast[BuildSideRelation] = {
    val initialBroadcast = broadcastSerialized(sc)
    new DriverHashTableBroadcast(sc, this, initialBroadcast)
  }

  private[execution] def broadcastSerialized(sc: SparkContext): Broadcast[BuildSideRelation] = {
    var published = false
    try {
      val broadcast =
        SparkContextUtils.broadcastInternal[BuildSideRelation](sc, copy(originalBuildSide = null))
      published = true
      broadcast
    } finally {
      if (!published) {
        serializedHashTable.serializedData.release()
      }
    }
  }

  // Row conversion and DPP read the exchange's original batches on the driver.
  private def originalBuildSideOnDriver: BuildSideRelation = {
    require(
      originalBuildSide != null,
      "The original broadcast batches are only available on the driver")
    originalBuildSide
  }

  override def deserialized: Iterator[ColumnarBatch] = originalBuildSideOnDriver.deserialized

  override def asReadOnlyCopy(): SerializedHashTableBroadcastRelation = this

  /**
   * Get the serialized hash table for use in join operations. This is the primary interface for
   * consuming this broadcast relation.
   */
  def getSerializedHashTable: SerializedBroadcastHashTable = serializedHashTable

  /** Extract dynamic partition pruning keys from the input retained on the driver. */
  override def transform(key: Expression): Array[InternalRow] = {
    originalBuildSideOnDriver.transform(key)
  }

  override def estimatedSize: Long = {
    serializedHashTable.sizeInBytes
  }

  /**
   * Get metrics for monitoring.
   */
  def getMetrics: (Long, Long, Long, Long) = {
    (
      serializedHashTable.numRows,
      serializedHashTable.sizeInBytes,
      buildTimeMs,
      serializeTimeMs
    )
  }
}

object SerializedHashTableBroadcastRelation {

  def newBuildId(): String = s"broadcast_${UUID.randomUUID()}"

  def broadcastForJoin(
      broadcast: Broadcast[BuildSideRelation],
      context: BroadcastHashJoinContext): Broadcast[BuildSideRelation] = broadcast match {
    case driverBroadcast: DriverHashTableBroadcast => driverBroadcast.forJoin(context)
    case other => other
  }

  /**
   * Create SerializedHashTableBroadcastRelation from ColumnarBuildSideRelation by building and
   * serializing the hash table on the driver.
   */
  def fromColumnarRelation(
      columnarRelation: ColumnarBuildSideRelation,
      broadcastContext: BroadcastHashJoinContext,
      numRows: Long)
      : SerializedHashTableBroadcastRelation = {

    val startBuildTime = System.currentTimeMillis()

    // Build and serialize hash table on driver
    val serializedHashTable = VeloxBroadcastBuildSideCache
      .buildAndSerializeOnDriver(columnarRelation, broadcastContext, numRows)

    val buildTimeMs = System.currentTimeMillis() - startBuildTime
    val serializeTimeMs = 0L // This is tracked inside SerializedBroadcastHashTable

    SerializedHashTableBroadcastRelation(
      serializedHashTable,
      broadcastContext.hashTableBuildKey,
      columnarRelation.safeBroadcastMode,
      columnarRelation.output,
      buildTimeMs,
      serializeTimeMs,
      columnarRelation
    )
  }
}

/** Retains the original build side and all Spark broadcasts referenced by the exchange. */
private class DriverHashTableBroadcast(
    @transient private val sc: SparkContext,
    @transient private var initialRelation: SerializedHashTableBroadcastRelation,
    initialBroadcast: Broadcast[BuildSideRelation])
  extends Broadcast[BuildSideRelation](initialBroadcast.id) {

  // Serialized copies retain only the initial broadcast handle.
  @transient private var tables = mutable.Map(initialRelation.buildKey -> initialBroadcast)
  @transient private var additionalTableBuffers = List.empty[UnsafeByteArray]
  @transient private lazy val fallback = initialRelation.originalBuildSide.broadcast(sc)

  override protected def getValue(): BuildSideRelation =
    Option(initialRelation).getOrElse(initialBroadcast.value)

  // Several build keys may share the same fallback broadcast.
  private def activeBroadcasts: Seq[Broadcast[BuildSideRelation]] =
    Option(tables).fold(Vector(initialBroadcast))(_.values.toVector).distinct.filter(_.isValid)

  override protected def doUnpersist(blocking: Boolean): Unit = synchronized {
    activeBroadcasts.foreach(_.unpersist(blocking))
  }

  override protected def doDestroy(blocking: Boolean): Unit = synchronized {
    activeBroadcasts.foreach(_.destroy(blocking))
    Option(initialRelation).foreach(_.serializedHashTable.serializedData.release())
    Option(additionalTableBuffers).foreach(_.foreach(_.release()))
    additionalTableBuffers = Nil
    tables = null
    initialRelation = null
  }

  def forJoin(context: BroadcastHashJoinContext): Broadcast[BuildSideRelation] = synchronized {
    assertValid()
    val key = context.hashTableBuildKey
    tables.getOrElseUpdate(key, buildTable(key, context))
  }

  private def buildTable(
      key: HashTableBuildKey,
      context: BroadcastHashJoinContext): Broadcast[BuildSideRelation] = {
    val buildId = SerializedHashTableBroadcastRelation.newBuildId()
    val serialized =
      try {
        VeloxBroadcastBuildSideCache.buildAndSerializeOnDriver(
          initialRelation.originalBuildSide,
          context.copy(buildHashTableId = buildId),
          initialRelation.serializedHashTable.numRows)
      } catch {
        case e: Exception =>
          logWarning(
            s"Failed to build $buildId on driver for broadcast $id and key $key, " +
              "using executor-side build",
            e)
          return fallback
      }
    val broadcast = initialRelation
      .copy(serializedHashTable = serialized, buildKey = key)
      .broadcastSerialized(sc)
    additionalTableBuffers = serialized.serializedData :: additionalTableBuffers
    broadcast
  }
}
