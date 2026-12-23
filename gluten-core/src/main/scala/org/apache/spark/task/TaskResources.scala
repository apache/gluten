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
package org.apache.spark.task

import org.apache.gluten.config.GlutenCoreConfig
import org.apache.gluten.memory.SimpleMemoryUsageRecorder
import org.apache.gluten.task.{TaskErrorLogger, TaskListener}

import org.apache.spark.{TaskContext, TaskFailedReason, UnknownReason}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.{SparkTaskUtil, TaskCompletionListener, TaskFailureListener}

import java.util.{Properties, UUID}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.compat.Platform.ConcurrentModificationException
import scala.util.control.NonFatal

object TaskResources extends TaskListener with Logging {
  // And open java assert mode to get memory stack
  val DEBUG: Boolean = {
    SQLConf.get
      .getConfString("spark.gluten.sql.memory.debug", "true")
      .toBoolean
  }
  val ACCUMULATED_LEAK_BYTES = new AtomicLong(0L)

  private def newUnsafeTaskContext(properties: Properties): TaskContext = {
    SparkTaskUtil.createTestTaskContext(properties)
  }

  implicit private class PropertiesOps(properties: Properties) {
    def setIfMissing(key: String, value: String): Unit = {
      if (!properties.containsKey(key)) {
        properties.setProperty(key, value)
      }
    }
  }

  private def setUnsafeTaskContext(): Unit = {
    if (inSparkTask()) {
      throw new UnsupportedOperationException(
        "TaskResources#setUnsafeTaskContext should only be called outside Spark task")
    }
    val properties = new Properties()
    SQLConf.get.getAllConfs.foreach {
      case (key, value) if key.startsWith("spark") =>
        properties.put(key, value)
      case _ =>
    }
    properties.setIfMissing(GlutenCoreConfig.SPARK_OFFHEAP_ENABLED_KEY, "true")
    properties.setIfMissing(GlutenCoreConfig.SPARK_OFFHEAP_SIZE_KEY, "1TB")
    TaskContext.setTaskContext(newUnsafeTaskContext(properties))
  }

  private def unsetUnsafeTaskContext(): Unit = {
    if (!inSparkTask()) {
      throw new IllegalStateException()
    }
    if (getLocalTaskContext().taskAttemptId() != -1) {
      throw new IllegalStateException()
    }
    TaskContext.unset()
  }

  // Run code with unsafe task context. If the call took place from Spark driver or test code
  // without a Spark task context registered, a temporary unsafe task context instance will
  // be created and used. Since unsafe task context is not managed by Spark's task memory manager,
  // Spark may not be aware of the allocations happened inside the user code.
  //
  // The API should typically be used in the following cases:
  //
  // 1. Run code on driver
  // 2. Run test code
  def runUnsafe[T](body: => T): T = {
    if (inSparkTask()) {
      return body
    }
    TaskResources.setUnsafeTaskContext()
    onTaskStart()
    val context = getLocalTaskContext()
    try {
      val out =
        try {
          body
        } catch {
          case t: Throwable =>
            // Similar code with those in Task.scala
            try {
              context.markTaskFailed(t)
            } catch {
              case markFailure: Throwable =>
                t.addSuppressed(markFailure)
            }
            context.markTaskCompleted(Some(t))
            throw t
        } finally {
          try {
            context.markTaskCompleted(None)
          } finally {
            TaskResources.unsetUnsafeTaskContext()
          }
        }
      onTaskSucceeded()
      out
    } catch {
      case t: Throwable =>
        onTaskFailed(UnknownReason)
        throw t
    }
  }

  private val RESOURCE_REGISTRIES =
    new java.util.IdentityHashMap[TaskContext, TaskResourceRegistry]()

  // Visible for testing.
  private[task] def numRegistries(): Int = RESOURCE_REGISTRIES.synchronized {
    RESOURCE_REGISTRIES.size()
  }

  def getLocalTaskContext(): TaskContext = {
    TaskContext.get()
  }

  def inSparkTask(): Boolean = {
    TaskContext.get() != null
  }

  private def getTaskResourceRegistry(): TaskResourceRegistry = {
    if (!inSparkTask()) {
      throw new UnsupportedOperationException(
        "Not in a Spark task. If the code is running on driver or for testing purpose, " +
          "try using TaskResources#runUnsafe. Current thread: " + Thread.currentThread().getName)
    }
    val tc = getLocalTaskContext()
    RESOURCE_REGISTRIES.synchronized {
      if (!RESOURCE_REGISTRIES.containsKey(tc)) {
        throw new IllegalStateException(
          "" +
            "TaskResourceRegistry is not initialized, please ensure TaskResources " +
            "is added to GlutenExecutorPlugin's task listener list")
      }
      return RESOURCE_REGISTRIES.get(tc)
    }
  }

  def addRecycler(name: String, prio: Int)(f: => Unit): Unit = {
    addAnonymousResource(new TaskResource {
      override def release(): Unit = f

      override def priority(): Int = prio

      override def resourceName(): String = name
    })
  }

  def addResource[T <: TaskResource](id: String, resource: T): T = {
    getTaskResourceRegistry().addResource(id, resource)
  }

  def releaseResource(id: String): Unit = {
    getTaskResourceRegistry().releaseResource(id)
  }

  def addResourceIfNotRegistered[T <: TaskResource](id: String, factory: () => T): T = {
    getTaskResourceRegistry().addResourceIfNotRegistered(id, factory)
  }

  def addAnonymousResource[T <: TaskResource](resource: T): T = {
    getTaskResourceRegistry().addResource(UUID.randomUUID().toString, resource)
  }

  def isResourceRegistered(id: String): Boolean = {
    getTaskResourceRegistry().isResourceRegistered(id)
  }

  def getResource[T <: TaskResource](id: String): T = {
    getTaskResourceRegistry().getResource(id)
  }

  def getSharedUsage(): SimpleMemoryUsageRecorder = {
    getTaskResourceRegistry().getSharedUsage()
  }

  override def onTaskStart(): Unit = {
    if (!inSparkTask()) {
      throw new IllegalStateException("Not in a Spark task")
    }
    val tc = getLocalTaskContext()
    RESOURCE_REGISTRIES.synchronized {
      if (RESOURCE_REGISTRIES.containsKey(tc)) {
        throw new IllegalStateException(
          "TaskResourceRegistry is already initialized, this should not happen")
      }
      val registry = new TaskResourceRegistry
      RESOURCE_REGISTRIES.put(tc, registry)
      // TODO: Propose upstream Spark changes for resilient error logging when
      // CompletionListener crashes. Using TaskErrorLogger as workaround
      tc.addTaskFailureListener(
        // in case of crashing in task completion listener, errors may be swallowed
        new TaskFailureListener {
          override def onTaskFailure(context: TaskContext, error: Throwable): Unit = {
            // Delegate error logging to TaskErrorLogger utility
            TaskErrorLogger.logTaskFailure(context, error)
          }
        })
      // Look the registry up by `tc`, the context it was registered under, rather than by the
      // listener's argument. A barrier task's `TaskContext.get()` is a `BarrierTaskContext`
      // that hands its listeners to the inner `TaskContextImpl`, which then passes itself to
      // them, so the argument is not the object the registry is keyed by.
      tc.addTaskCompletionListener(new TaskCompletionListener {
        override def onTaskCompletion(context: TaskContext): Unit = {
          val currentTaskRegistries = RESOURCE_REGISTRIES.synchronized {
            val r = RESOURCE_REGISTRIES.get(tc)
            if (r == null) {
              throw new IllegalStateException(
                "TaskResourceRegistry is not initialized, this should not happen")
            }
            r
          }
          // Release outside the JVM-global RESOURCE_REGISTRIES lock: the release callbacks
          // do native teardown (ms-scale), and holding the lock across them serializes every
          // other task's completion and registration. The registry is per-task with its own
          // internal lock, so the map is the only state that needs the global lock.
          // Take the usage recorder first: releaseAll marks the registry released, after
          // which the registry rejects every call, getSharedUsage included.
          val sharedUsage = currentTaskRegistries.getSharedUsage()
          try {
            currentTaskRegistries.releaseAll()
          } finally {
            // Remove the map entry even if releaseAll or the metrics update throws, or the
            // registry leaks across tasks. Metrics is best-effort so it cannot mask a
            // releaseAll failure propagating from the outer try.
            try {
              context
                .taskMetrics()
                .incPeakExecutionMemory(sharedUsage.peak())
            } catch {
              case NonFatal(e) =>
                logWarning("Failed to record peak execution memory", e)
            } finally {
              RESOURCE_REGISTRIES.synchronized {
                // Remove only if the map still points at the registry we released.
                if (RESOURCE_REGISTRIES.get(tc) eq currentTaskRegistries) {
                  RESOURCE_REGISTRIES.remove(tc)
                }
              }
            }
          }
        }
      })
    }
  }

  private def onTaskExit(): Unit = {
    // no-op
  }

  override def onTaskSucceeded(): Unit = {
    onTaskExit()
  }

  override def onTaskFailed(failureReason: TaskFailedReason): Unit = {
    onTaskExit()
  }
}

// thread safe
class TaskResourceRegistry extends Logging {
  private val sharedUsage = new SimpleMemoryUsageRecorder()
  private val resources = mutable.Map.empty[String, TaskResource]
  private val priorityToResourcesMapping: mutable.Map[Int, mutable.LinkedHashSet[TaskResource]] =
    mutable.Map.empty[Int, mutable.LinkedHashSet[TaskResource]]

  private var exclusiveLockAcquired: Boolean = false
  // Set once releaseAll has run. The completion listener releases outside the global
  // registry lock, so a thread that fetched this registry before the map entry is
  // removed must fail here rather than register a resource nothing will release.
  private var released: Boolean = false
  private def lock[T](body: => T): T = {
    synchronized {
      if (released) {
        throw new IllegalStateException("TaskResourceRegistry is already released")
      }
      if (exclusiveLockAcquired) {
        throw new ConcurrentModificationException
      }
      body
    }
  }
  private def exclusiveLock[T](body: => T): T = {
    synchronized {
      if (exclusiveLockAcquired) {
        throw new ConcurrentModificationException
      }
      exclusiveLockAcquired = true
      try {
        body
      } finally {
        exclusiveLockAcquired = false
      }
    }
  }

  private def addResource0(id: String, resource: TaskResource): Unit = lock {
    resources.put(id, resource)
    priorityToResourcesMapping
      .getOrElseUpdate(resource.priority(), mutable.LinkedHashSet.empty[TaskResource])
      .add(resource)
  }

  private def release(resource: TaskResource): Unit = exclusiveLock {
    // We disallow modification on registry's members when calling the user-defined release code.
    resource.release()
  }

  /** Release all managed resources according to priority and reversed order */
  private[task] def releaseAll(): Unit = lock {
    // Mark released on every exit: a fatal throwable from a release callback skips the rest
    // of the pass, but the completion listener still removes the map entry.
    try releaseAll0()
    finally released = true
  }

  private def releaseAll0(): Unit = {
    val failures = mutable.ArrayBuffer.empty[Throwable]
    def safeResourceName(resource: TaskResource): String =
      try resource.resourceName()
      catch {
        // Best-effort log label only: catch everything, including fatal errors, so a
        // throwing resourceName() can never abort the release loop before the remaining
        // resources are freed and the maps are cleared. Fatal errors from release()
        // itself are still left to propagate (see the NonFatal handler below).
        case _: Throwable => s"resource@${System.identityHashCode(resource)}"
      }
    priorityToResourcesMapping.toSeq.sortBy(-_._1).foreach {
      case (_, resources) =>
        resources.toSeq.reverse.foreach {
          resource =>
            try release(resource)
            catch {
              case e: InterruptedException =>
                // The catch cleared the interrupt status; restore it so task
                // cancellation still propagates, then record and keep releasing so
                // the remaining resources are freed and the registry is cleared.
                Thread.currentThread().interrupt()
                failures += e
                logError(s"Interrupted while releasing resource ${safeResourceName(resource)}", e)
              case NonFatal(e) =>
                // One failing release must not skip the remaining ones or leave the
                // registry uncleared; record the failure and rethrow it after the
                // loop so callers still see the error. Fatal throwables are left to
                // propagate immediately.
                failures += e
                logError(s"Failed to release resource ${safeResourceName(resource)}", e)
            }
        }
    }
    priorityToResourcesMapping.clear()
    resources.clear()
    failures.headOption.foreach {
      failure =>
        // Keep the remaining failures attached; the logs are the only other
        // record and may be swallowed by the completion-listener machinery.
        // Skip entries identical to `failure` by reference: addSuppressed throws
        // IllegalArgumentException on self-suppression.
        failures.tail.filterNot(_ eq failure).foreach(failure.addSuppressed)
        throw failure
    }
  }

  /** Release single resource by ID */
  private[task] def releaseResource(id: String): Unit = lock {
    val resource = resources.getOrElse(
      id,
      throw new IllegalArgumentException(
        String.format("TaskResource with ID %s is not registered", id)))
    val samePrio = priorityToResourcesMapping.getOrElse(
      resource.priority(),
      throw new IllegalStateException("TaskResource's priority not found in priority mapping"))

    if (!samePrio.contains(resource)) {
      throw new IllegalStateException("TaskResource not found in priority mapping")
    }
    release(resource)
    samePrio.remove(resource)
    resources.remove(id)
  }

  private[task] def addResourceIfNotRegistered[T <: TaskResource](id: String, factory: () => T): T =
    lock {
      resources
        .getOrElse(
          id, {
            val resource = factory.apply()
            addResource0(id, resource)
            resource
          })
        .asInstanceOf[T]
    }

  private[task] def addResource[T <: TaskResource](id: String, resource: T): T = lock {
    if (resources.contains(id)) {
      throw new IllegalArgumentException(
        String.format("TaskResource with ID %s is already registered", id))
    }
    addResource0(id, resource)
    resource
  }

  private[task] def isResourceRegistered(id: String): Boolean = lock {
    resources.contains(id)
  }

  private[task] def getResource[T <: TaskResource](id: String): T = lock {
    resources
      .getOrElse(
        id,
        throw new IllegalArgumentException(
          String.format("TaskResource with ID %s is not registered", id)))
      .asInstanceOf[T]
  }

  private[task] def getSharedUsage(): SimpleMemoryUsageRecorder = lock {
    sharedUsage
  }
}
