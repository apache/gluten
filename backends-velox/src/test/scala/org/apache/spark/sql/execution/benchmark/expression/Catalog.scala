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
package org.apache.spark.sql.execution.benchmark.expression

import org.apache.gluten.utils.Arm

import com.vladsch.flexmark.ast.{Code, Heading, Paragraph, SoftLineBreak, Text}
import com.vladsch.flexmark.ext.tables.{TableBlock, TableCell, TableHead, TableRow, TableSeparator, TablesExtension}
import com.vladsch.flexmark.parser.Parser
import com.vladsch.flexmark.util.ast.Node
import com.vladsch.flexmark.util.data.MutableDataSet
import org.apache.commons.io.IOUtils

import java.io.FileNotFoundException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.{Collections, Locale}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.control.NonFatal

/**
 * Version-controlled scalar expression cases.
 *
 * Each `<function>.md` resource listed in `index.txt` holds one table with the columns `case`,
 * `inputs`, `expression` and `description`. Inputs bind generated columns, for example
 * `s = string(length = 16, nullPercent = 10); n = int()`. Loading is independent of Spark and of
 * benchmark execution, so malformed cases fail with a source location before any work starts.
 */
private[expression] object Catalog {
  final case class SourceLocation(file: String, line: Int, column: Int) {
    override def toString: String = s"$file:$line:$column"
  }

  sealed trait Argument
  final case class StringArgument(value: String) extends Argument
  final case class LongArgument(value: Long) extends Argument
  final case class BooleanArgument(value: Boolean) extends Argument

  final case class Binding(name: String, generator: String, arguments: Seq[(String, Argument)])

  final case class CaseDef(
      id: String,
      inputs: Seq[Binding],
      sql: String,
      description: String,
      sourceLocation: SourceLocation)

  val DefaultRoot = "expression-benchmark/cases"

  private val IdPattern = "[a-z0-9_-]+"
  private val Header = Seq("case", "inputs", "expression", "description")

  private val markdown = Parser
    .builder(
      new MutableDataSet()
        .set(
          Parser.EXTENSIONS,
          Collections.singletonList[com.vladsch.flexmark.util.misc.Extension](
            TablesExtension.create()))
        .set(TablesExtension.COLUMN_SPANS, java.lang.Boolean.FALSE)
        .set(TablesExtension.APPEND_MISSING_COLUMNS, java.lang.Boolean.FALSE)
        .set(TablesExtension.DISCARD_EXTRA_COLUMNS, java.lang.Boolean.FALSE)
        .set(TablesExtension.HEADER_SEPARATOR_COLUMN_MATCH, java.lang.Boolean.TRUE))
    .build()

  private def fail(location: SourceLocation, caseId: String, message: String): Nothing =
    throw new IllegalArgumentException(s"$location case=$caseId: $message")

  private def checked[T](location: SourceLocation, caseId: String)(f: => T): T =
    try f
    catch {
      case NonFatal(cause) =>
        throw new IllegalArgumentException(s"$location case=$caseId: ${cause.getMessage}", cause)
    }

  def parseMarkdown(function: String, file: String, text: String): Seq[CaseDef] = {
    def location(node: Node): SourceLocation = {
      val offset = node.getStartOffset
      SourceLocation(file, node.getStartLineNumber + 1, offset - text.lastIndexOf('\n', offset - 1))
    }
    def check(condition: Boolean, node: Node, id: String, message: String): Unit =
      if (!condition) fail(location(node), id, message)

    if (!function.matches(IdPattern)) {
      fail(SourceLocation(file, 1, 1), function, s"Invalid function ID: $function")
    }
    val document = markdown.parse(text)
    val tables = document.getDescendants.asScala.collect { case t: TableBlock => t }.toVector
    check(tables.size == 1, document, function, "Expected exactly one case table")
    val table = tables.head
    document.getChildren.asScala.foreach {
      node =>
        val explanation = (node.isInstanceOf[Paragraph] || node.isInstanceOf[Heading]) &&
          node.getChildren.asScala.forall {
            case _: Text | _: SoftLineBreak => true
            case _ => false
          } && !node.getChars.toString.contains('|')
        // A malformed table row must not be accepted as an explanation paragraph.
        check(
          (node eq table) || explanation,
          node,
          function,
          "Only plain headings, explanation paragraphs and the case table are allowed")
    }

    def plain(cell: TableCell, id: String): String = {
      check(
        cell.getChildren.asScala.forall(_.isInstanceOf[Text]),
        cell,
        id,
        "Expected plain text without links or markup")
      val value = cell.getText.toString.trim
      check(value.nonEmpty, cell, id, "Expected a nonempty cell")
      value
    }
    def code(cell: TableCell, id: String): (String, SourceLocation) = {
      val children = cell.getChildren.asScala.filterNot {
        case text: Text => text.getChars.toString.trim.isEmpty
        case _ => false
      }.toVector
      check(
        children.size == 1 && children.head.isInstanceOf[Code],
        cell,
        id,
        "Expected one complete code span")
      val span = children.head.asInstanceOf[Code]
      // Only the table-level escape before a pipe is removed.
      val value = span.getText.toString.replace("\\|", "|").trim
      check(value.nonEmpty, cell, id, "Expected a nonempty code span")
      (value, location(span))
    }

    val rows = table.getDescendants.asScala.collect {
      case row: TableRow if !row.getParent.isInstanceOf[TableSeparator] => row
    }.toVector
    check(
      rows.nonEmpty && rows.head.getParent.isInstanceOf[TableHead],
      table,
      function,
      "Missing table header")
    val seen = mutable.HashSet.empty[String]
    val cases = rows.zipWithIndex.flatMap {
      case (row, index) =>
        val cells = row.getChildren.asScala.collect { case cell: TableCell => cell }.toVector
        val hint = cells.headOption.map(_.getText.toString.trim).getOrElse("?")
        val id = s"$function/$hint"
        check(cells.size == Header.size, row, id, s"Expected four columns, found ${cells.size}")
        if (index == 0) {
          check(
            cells.map(plain(_, function)) == Header,
            row,
            function,
            s"Expected header: ${Header.mkString(" | ")}")
          None
        } else {
          val localId = plain(cells(0), id)
          check(localId.matches(IdPattern), cells(0), id, "Invalid case ID")
          check(seen.add(localId), cells(0), id, "Duplicate case ID")
          val (inputs, inputLocation) = code(cells(1), id)
          val (sql, _) = code(cells(2), id)
          Some(
            CaseDef(
              id,
              checked(inputLocation, id)(parseInputs(inputs)),
              sql,
              plain(cells(3), id),
              location(cells(0))))
        }
    }
    if (cases.isEmpty) fail(location(table), function, "Empty case table")
    cases
  }

  /** Parses `name = generator(arg = value, ...)` bindings separated by `;`, or `none`. */
  def parseInputs(text: String): Seq[Binding] = {
    val bindings =
      if (text.trim == "none") Seq.empty
      else new InputsParser(text).bindings()
    Data.validate(bindings)
    bindings
  }

  /** A small recursive-descent parser; Scala parser combinators are not on every classpath. */
  final private class InputsParser(text: String) {
    private var pos = 0

    def bindings(): Seq[Binding] = {
      val result = mutable.ArrayBuffer(binding())
      while (accept(';')) result += binding()
      skipSpaces()
      if (pos != text.length) error("Expected ';' or end of inputs")
      result.toVector
    }

    private def binding(): Binding = {
      val name = identifier()
      expect('=')
      val generator = identifier()
      expect('(')
      val arguments = mutable.ArrayBuffer.empty[(String, Argument)]
      if (!accept(')')) {
        var more = true
        while (more) {
          val argument = identifier()
          expect('=')
          arguments += argument -> value()
          more = accept(',')
        }
        expect(')')
      }
      Binding(name, generator, arguments.toVector)
    }

    private def value(): Argument = {
      skipSpaces()
      if (pos < text.length && text.charAt(pos) == '"') {
        val builder = new StringBuilder
        pos += 1
        while (pos < text.length && text.charAt(pos) != '"') {
          if (text.charAt(pos) == '\\' && pos + 1 < text.length) pos += 1
          builder.append(text.charAt(pos))
          pos += 1
        }
        if (pos >= text.length) error("Unterminated string")
        pos += 1
        StringArgument(builder.toString)
      } else {
        val start = pos
        while (pos < text.length && (text.charAt(pos).isLetterOrDigit || text.charAt(pos) == '-')) {
          pos += 1
        }
        text.substring(start, pos) match {
          case "true" => BooleanArgument(true)
          case "false" => BooleanArgument(false)
          case number if number.matches("-?(0|[1-9][0-9]*)") => LongArgument(number.toLong)
          case other => error(s"Invalid argument value: '$other'")
        }
      }
    }

    private def identifier(): String = {
      skipSpaces()
      val start = pos
      if (pos < text.length && (text.charAt(pos).isLetter || text.charAt(pos) == '_')) {
        pos += 1
        while (pos < text.length && (text.charAt(pos).isLetterOrDigit || text.charAt(pos) == '_')) {
          pos += 1
        }
      }
      if (start == pos) error("Expected an identifier")
      text.substring(start, pos)
    }

    private def accept(c: Char): Boolean = {
      skipSpaces()
      if (pos < text.length && text.charAt(pos) == c) {
        pos += 1
        true
      } else {
        false
      }
    }

    private def expect(c: Char): Unit = if (!accept(c)) error(s"Expected '$c'")

    private def skipSpaces(): Unit =
      while (pos < text.length && text.charAt(pos).isWhitespace) pos += 1

    private def error(message: String): Nothing =
      throw new IllegalArgumentException(s"Invalid inputs at offset $pos: $message")
  }

  def parseIndex(text: String, file: String): Seq[String] = {
    val entries = text.linesIterator.zipWithIndex.flatMap {
      case (line, index) =>
        val entry = line.trim
        if (entry.isEmpty) None else Some(entry -> (index + 1))
    }.toVector
    if (entries.isEmpty) fail(SourceLocation(file, 1, 1), "index", "Empty index")
    val seen = mutable.HashSet.empty[String]
    entries.foreach {
      case (entry, line) =>
        val location = SourceLocation(file, line, 1)
        if (!entry.matches(s"$IdPattern\\.md")) {
          fail(location, "index", s"Invalid filename: $entry")
        }
        if (!seen.add(entry)) {
          fail(location, "index", s"Duplicate index entry: $entry")
        }
    }
    entries.map(_._1)
  }

  def load(
      loader: ClassLoader = getClass.getClassLoader,
      root: String = DefaultRoot): Seq[CaseDef] = {
    def read(file: String): String = checked(SourceLocation(file, 1, 1), "index") {
      Arm.withResource(
        Option(loader.getResourceAsStream(file))
          .getOrElse(throw new FileNotFoundException(file))) {
        input =>
          // Report malformed UTF-8 rather than silently replacing bytes in SQL or IDs.
          UTF_8.newDecoder().decode(ByteBuffer.wrap(IOUtils.toByteArray(input))).toString
      }
    }
    val index = s"$root/index.txt"
    parseIndex(read(index), index).flatMap {
      file => parseMarkdown(file.stripSuffix(".md"), s"$root/$file", read(s"$root/$file"))
    }
  }

  /** Selects cases by exact ID or function name (optionally with a slash-star suffix). */
  def select(cases: Seq[CaseDef], patterns: Seq[String]): Seq[CaseDef] = {
    require(patterns.nonEmpty, "Select cases with at least one nonempty selector")
    require(
      patterns.forall(_.trim.nonEmpty),
      "Case selectors must not be empty")
    val normalized = patterns.map(_.trim.toLowerCase(Locale.ROOT)).filter(_.nonEmpty)
    def matches(pattern: String, c: CaseDef): Boolean = {
      val function = c.id.takeWhile(_ != '/')
      pattern == c.id || pattern == function || pattern == s"$function/*"
    }
    normalized.foreach {
      pattern => require(cases.exists(matches(pattern, _)), s"No case matches: $pattern")
    }
    cases.filter(c => normalized.exists(matches(_, c)))
  }
}
