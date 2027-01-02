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
package org.apache.spark.sql.errors

import org.apache.spark.QueryContext
import org.apache.spark.sql.catalyst.trees.SQLQueryContext

import java.util.{ArrayList => JArrayList, HashMap => JHashMap}

/**
 * The Spark query contexts of the expressions of a plan that runs natively. They are shipped to the
 * executors with the plan, so a native error can report the query context of its expression.
 *
 * Like Spark, which renders the summary of a query context only when it raises an error, this keeps
 * the contexts unrendered. A SQL context is kept as its positions, object type and name, with its
 * SQL text in a table that holds each distinct text once, as all the expressions of a query share
 * one text. Any other context, such as a DataFrame context, is kept as is.
 *
 * A context has a 1-based ID, which the plan sends to the native engine with its expression. The
 * plan registers the contexts on the driver; the executors only read them.
 */
final class NativeQueryContexts extends Serializable {
  import NativeQueryContexts._

  // The distinct SQL texts, object types and object names of the contexts.
  private val strings = new JArrayList[String]()
  private val entries = new JArrayList[Entry]()
  @transient private lazy val stringIds = indexOf(strings)
  @transient private lazy val entryIds = indexOf(entries)

  /**
   * Registers a query context. A context equal to a registered one gets the ID of that one.
   * @return
   *   the ID of the context, which is positive
   */
  def register(context: QueryContext): Int = {
    val entry = context match {
      case c: SQLQueryContext =>
        SQLEntry(
          stringId(c.sqlText),
          intValue(c.line),
          intValue(c.startPosition),
          intValue(c.originStartIndex),
          intValue(c.originStopIndex),
          stringId(c.originObjectType),
          stringId(c.originObjectName)
        )
      case c => OtherEntry(c)
    }
    val index = entryIds.get(entry)
    if (index != null) {
      index + 1
    } else {
      entryIds.put(entry, entries.size)
      entries.add(entry)
      entries.size
    }
  }

  /** The number of registered contexts. Their IDs are 1 to size. */
  def size: Int = entries.size

  /** The query context with the given ID, or None if no context has the ID. */
  def get(id: Int): Option[QueryContext] =
    if (id < 1 || id > entries.size) {
      None
    } else {
      Some(entries.get(id - 1) match {
        case e: SQLEntry =>
          SQLQueryContext(
            intOption(e.line),
            intOption(e.startPosition),
            intOption(e.startIndex),
            intOption(e.stopIndex),
            stringOption(e.sqlText),
            stringOption(e.objectType),
            stringOption(e.objectName)
          )
        case OtherEntry(c) => c
      })
    }

  private def stringId(value: Option[String]): Int = value match {
    case Some(s) =>
      val id = stringIds.get(s)
      if (id != null) {
        id
      } else {
        stringIds.put(s, strings.size)
        strings.add(s)
        strings.size - 1
      }
    case None => NoString
  }

  private def stringOption(id: Int): Option[String] =
    if (id == NoString) None else Some(strings.get(id))
}

object NativeQueryContexts {
  private val NoString = -1
  // Spark never sets a line, position or index to Int.MinValue.
  private val NoInt = Int.MinValue

  sealed private trait Entry extends Serializable

  // The ints are string IDs or values of the SQL context; NoString and NoInt stand for None.
  private case class SQLEntry(
      sqlText: Int,
      line: Int,
      startPosition: Int,
      startIndex: Int,
      stopIndex: Int,
      objectType: Int,
      objectName: Int)
    extends Entry

  private case class OtherEntry(context: QueryContext) extends Entry

  private def intValue(value: Option[Int]): Int = value.getOrElse(NoInt)

  private def intOption(value: Int): Option[Int] = if (value == NoInt) None else Some(value)

  private def indexOf[T](values: JArrayList[T]): JHashMap[T, Integer] = {
    val ids = new JHashMap[T, Integer]()
    for (i <- 0 until values.size) {
      ids.put(values.get(i), i)
    }
    ids
  }
}
