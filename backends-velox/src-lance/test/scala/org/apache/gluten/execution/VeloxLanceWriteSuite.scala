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
package org.apache.gluten.execution

import org.apache.gluten.config.{GlutenConfig, GlutenLanceConfig}
import org.apache.gluten.connector.write.LanceColumnarBatchDataWriterFactory

import org.apache.spark.{SparkConf, Success}
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.connector.write.{BatchWrite, DataWriterFactory, PhysicalWriteInfo, Write, WriterCommitMessage}
import org.apache.spark.sql.execution.{ColumnarToRowTransition, QueryExecution, RowToColumnarTransition, SparkPlan}
import org.apache.spark.sql.execution.datasources.v2.{AppendDataExec, OverwriteByExpressionExec}
import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{MetadataBuilder, StructType}
import org.apache.spark.sql.util.QueryExecutionListener
import org.apache.spark.task.TaskResources
import org.apache.spark.utils.GlutenSuiteUtils

import org.apache.arrow.vector.{BaseFixedWidthVector, BitVector, BitVectorHelper}
import org.apache.commons.lang3.exception.ExceptionUtils
import org.lance.Dataset
import org.lance.spark.utils.{BlobUtils, JsonUtils}

import java.io.File
import java.util.Collections
import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/** Native Lance writes, and the writes that fall back to lance-spark's writer. */
class VeloxLanceWriteSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.shuffle.manager", "org.apache.spark.shuffle.sort.ColumnarShuffleManager")
      .set("spark.sql.shuffle.partitions", "1")
      .set("spark.memory.offHeap.size", "2g")
      // ANSI mode, the default on Spark 4.x, makes Gluten fall back every query.
      .set("spark.sql.ansi.enabled", "false")
      .set("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
      .set(GlutenLanceConfig.ENABLE_NATIVE_WRITE.key, "true")
  }

  /** Rows of the common types the native write supports. Only `s` has nulls. */
  private def rows(start: Long, n: Long, partitions: Int = 1): DataFrame =
    spark
      .range(start, start + n, 1, partitions)
      .selectExpr(
        "cast(id as int) as id",
        "id * 3 as l",
        "cast(id as double) / 2 as d",
        "case when id % 7 = 0 then null else concat('s', cast(id as string)) end as s",
        "cast(id as decimal(10, 2)) as dec",
        "date_add(date'2020-01-01', cast(id as int)) as dt",
        "timestamp_seconds(id * 1000) as ts",
        "id % 2 = 0 as b",
        "cast(concat('b', cast(id as string)) as binary) as bin"
      )

  private def read(uri: String): DataFrame = spark.read.format("lance").option("path", uri).load()

  private def withLanceTable(initial: DataFrame)(f: String => Unit): Unit = {
    withTempPath {
      path =>
        val uri = s"${path.getCanonicalPath}/t.lance"
        initial.write.format("lance").option("path", uri).save()
        f(uri)
    }
  }

  private val catalogs = new AtomicLong()

  /** Runs `f` with a Lance catalog on a temp directory. */
  private def withLanceCatalog(f: String => Unit): Unit = {
    withTempDir {
      dir =>
        // Spark caches catalogs by name, so use a new name each time.
        val catalog = s"lance_write_${catalogs.incrementAndGet()}"
        withSQLConf(
          s"spark.sql.catalog.$catalog" -> "org.lance.spark.LanceNamespaceSparkCatalog",
          s"spark.sql.catalog.$catalog.impl" -> "dir",
          s"spark.sql.catalog.$catalog.root" -> dir.getCanonicalPath
        ) {
          spark.sql(s"CREATE NAMESPACE IF NOT EXISTS $catalog.default")
          f(catalog)
        }
    }
  }

  private def sqlRows(start: Int, end: Int): String =
    s"SELECT cast(id as int) as id, concat('s', cast(id as string)) as s FROM range($start, $end)"

  private def expectedSqlRows(start: Int, end: Int): Seq[Row] =
    (start until end).map(i => Row(i, s"s$i"))

  /** Runs `f` and checks its tasks didn't leak Arrow memory. */
  private def assertNoArrowLeak(f: => Unit): Unit = {
    val before = TaskResources.ACCUMULATED_LEAK_BYTES.get()
    f
    GlutenSuiteUtils.waitUntilEmpty(spark.sparkContext)
    assert(TaskResources.ACCUMULATED_LEAK_BYTES.get() == before, "Arrow memory leaked")
  }

  private def causedBy(e: Throwable, text: String): Boolean =
    ExceptionUtils.getThrowableList(e).asScala.exists(
      t => String.valueOf(t.getMessage).contains(text))

  /**
   * Executed plans of the queries `action` runs, including ones that fail while running. Catch the
   * failure inside `action`, so the listener still sees the query.
   */
  private def executedPlans(action: => Unit): Seq[SparkPlan] = {
    val plans = ArrayBuffer[SparkPlan]()
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit =
        plans.synchronized(plans += qe.executedPlan)
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit =
        plans.synchronized(plans += qe.executedPlan)
    }
    // Listener events are async; flush earlier ones (e.g. setup writes) so we don't collect them.
    GlutenSuiteUtils.waitUntilEmpty(spark.sparkContext)
    spark.listenerManager.register(listener)
    try {
      action
      GlutenSuiteUtils.waitUntilEmpty(spark.sparkContext)
    } finally {
      spark.listenerManager.unregister(listener)
    }
    plans.synchronized(plans.toList)
  }

  private def fileFormatVersions(uri: String): Seq[String] = withDataset(uri) {
    dataset =>
      for {
        fragment <- dataset.getFragments.asScala.toSeq
        file <- fragment.metadata().getFiles.asScala
      } yield s"${file.getFileMajorVersion}.${file.getFileMinorVersion}"
  }

  private def withDataset[T](uri: String)(f: Dataset => T): T = {
    val dataset = Dataset.open(uri)
    try f(dataset)
    finally dataset.close()
  }

  /**
   * Null rows whose value Lance stored as non-zero, by column. Reads the value buffers directly,
   * since the validity bitmap hides them from a SQL readback.
   */
  private def nonZeroNullSlots(uri: String): Map[String, Int] = withDataset(uri) {
    dataset =>
      val scanner = dataset.newScan()
      try {
        val reader = scanner.scanBatches()
        try {
          val counts = scala.collection.mutable.Map[String, Int]().withDefaultValue(0)
          while (reader.loadNextBatch()) {
            reader.getVectorSchemaRoot.getFieldVectors.asScala.foreach {
              case v: BaseFixedWidthVector =>
                (0 until v.getValueCount).filter(v.isNull).foreach {
                  row =>
                    val zero = v match {
                      case _: BitVector => BitVectorHelper.get(v.getDataBuffer, row) == 0
                      case _ =>
                        val width = v.getTypeWidth
                        (0 until width).forall(
                          i => v.getDataBuffer.getByte(row.toLong * width + i) == 0)
                    }
                    if (!zero) counts(v.getName) += 1
                }
              case _ =>
            }
          }
          counts.toMap
        } finally reader.close()
      } finally scanner.close()
  }

  private def assertOffloaded[T <: LanceWriteExec: scala.reflect.ClassTag](plans: Seq[SparkPlan])
      : Unit = {
    val cls = implicitly[scala.reflect.ClassTag[T]].runtimeClass
    assert(plans.exists(_.exists(cls.isInstance(_))), s"Expected ${cls.getSimpleName} in:\n$plans")
  }

  /** Checks the write stayed vanilla and, if given, that the offload refused it for `reason`. */
  private def assertFellBack(plans: Seq[SparkPlan], reason: String = ""): Unit = {
    assert(!plans.exists(_.exists(_.isInstanceOf[LanceWriteExec])), s"Unexpected offload:\n$plans")
    val vanilla = plans.flatMap(_.collect {
      case w @ (_: AppendDataExec | _: OverwriteByExpressionExec) => w
    })
    assert(vanilla.nonEmpty, s"Expected a vanilla write in:\n$plans")
    if (reason.nonEmpty) {
      val refusals = vanilla.collect {
        case a: AppendDataExec => VeloxLanceAppendDataExec(a).doValidateInternal()
      }
      assert(
        refusals.exists(r => !r.ok() && r.reason().contains(reason)),
        refusals.map(r => if (r.ok()) "passes validation" else r.reason()))
    }
  }

  test("append offloads to Velox and keeps every value") {
    withLanceTable(rows(0, 50)) {
      uri =>
        // range() makes 1,000-row batches, so each of the 4 tasks writes 4 batches.
        val plans = executedPlans {
          assertNoArrowLeak {
            rows(50, 16000, partitions = 4).write
              .format("lance")
              .mode("append")
              .option("path", uri)
              .save()
          }
        }
        assertOffloaded[VeloxLanceAppendDataExec](plans)
        checkAnswer(read(uri), rows(0, 16050))
    }
  }

  test("the write node passes the write configs to its writer factory") {
    withSQLConf(
      GlutenLanceConfig.WRITE_QUEUE_CAPACITY.key -> "1",
      GlutenLanceConfig.WRITE_STOP_TIMEOUT.key -> "7s",
      GlutenLanceConfig.WRITE_POLL_INTERVAL.key -> "50ms") {
      withLanceTable(rows(0, 10)) {
        uri =>
          val plans = executedPlans {
            rows(10, 8000, partitions = 2).write
              .format("lance")
              .mode("append")
              .option("path", uri)
              .save()
          }
          val node = plans.flatMap(_.collect { case w: VeloxLanceAppendDataExec => w }).head
          // Builds the factory again on the driver, as the node did before sending it to the
          // tasks. Scala compiles the protected method to a public one.
          val factory = node.getClass
            .getMethod("createBatchWriterFactory", classOf[StructType])
            .invoke(node, node.query.schema)
            .asInstanceOf[LanceColumnarBatchDataWriterFactory]
          assert(factory.queueCapacity == 1, factory)
          assert(factory.stopTimeoutMs == 7000, factory)
          assert(factory.pollIntervalMs == 50, factory)
          checkAnswer(read(uri), rows(0, 8010))
      }
    }
  }

  test("append with write_mode=overwrite replaces the table") {
    withLanceTable(rows(0, 50)) {
      uri =>
        val plans = executedPlans {
          rows(200, 20).write
            .format("lance")
            .mode("append")
            .option("write_mode", "overwrite")
            .option("path", uri)
            .save()
        }
        assertOffloaded[VeloxLanceAppendDataExec](plans)
        checkAnswer(read(uri), rows(200, 20))
    }
  }

  test("an empty append commits no fragments") {
    withLanceTable(rows(0, 20)) {
      uri =>
        // lance-spark skips the commit when there are no fragments.
        val plans = executedPlans {
          rows(0, 0).write.format("lance").mode("append").option("path", uri).save()
        }
        assertOffloaded[VeloxLanceAppendDataExec](plans)
        checkAnswer(read(uri), rows(0, 20))
    }
  }

  test("append to a table with a dropped column") {
    withTempPath {
      path =>
        val uri = s"${path.getCanonicalPath}/t.lance"
        spark
          .range(0, 10)
          .selectExpr("cast(id as int) as a", "cast(id as int) as b", "cast(id * 10 as int) as c")
          .write
          .format("lance")
          .option("path", uri)
          .save()
        withDataset(uri)(_.dropColumns(Collections.singletonList("b")))

        val plans = executedPlans {
          spark
            .range(10, 20)
            .selectExpr("cast(id as int) as a", "cast(id * 10 as int) as c")
            .write
            .format("lance")
            .mode("append")
            .option("path", uri)
            .save()
        }
        assertOffloaded[VeloxLanceAppendDataExec](plans)
        checkAnswer(read(uri), (0 until 20).map(i => Row(i, i * 10)))
    }
  }

  test("append keeps the table's file format version") {
    withTempPath {
      path =>
        val uri = s"${path.getCanonicalPath}/t.lance"
        // 2.1 isn't Lance's default, so 2.1 files from the append mean it kept the table's version.
        rows(0, 20).write
          .format("lance")
          .option("file_format_version", "2.1")
          .option("path", uri)
          .save()
        val plans = executedPlans {
          rows(20, 50).write
            .format("lance")
            .mode("append")
            .option("max_row_per_file", "10")
            .option("path", uri)
            .save()
        }
        assertOffloaded[VeloxLanceAppendDataExec](plans)
        val versions = fileFormatVersions(uri)
        // The first file plus at least five 10-row files from the append.
        assert(versions.size >= 6, s"Expected the append to roll files: $versions")
        assert(versions.forall(_ == "2.1"), s"Expected only 2.1 files: $versions")
        checkAnswer(read(uri), rows(0, 70))
    }
  }

  test("failed task leaves the table unchanged and no files behind") {
    withLanceTable(rows(0, 50)) {
      uri =>
        val dataFiles = new File(uri, "data").list().toSet
        // 1,000-row batches and files, so Lance has finished several files before id 19000 fails.
        val failing = rows(50, 20000).where("assert_true(id < 19000) is null")
        // The output metrics of each failed task, as Spark adds them to the stage.
        val failedTasks = new ConcurrentLinkedQueue[(Long, Long)]()
        val listener = new SparkListener {
          override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
            if (taskEnd.reason != Success) {
              Option(taskEnd.taskMetrics).foreach {
                metrics =>
                  failedTasks.add(
                    (metrics.outputMetrics.recordsWritten, metrics.outputMetrics.bytesWritten))
              }
            }
          }
        }
        GlutenSuiteUtils.waitUntilEmpty(spark.sparkContext)
        spark.sparkContext.addSparkListener(listener)
        val plans =
          try {
            executedPlans {
              assertNoArrowLeak {
                val e = intercept[Exception] {
                  failing.write
                    .format("lance")
                    .mode("append")
                    .option("path", uri)
                    .option("max_row_per_file", "1000")
                    .save()
                }
                assert(causedBy(e, "is not true"), e)
              }
            }
          } finally {
            GlutenSuiteUtils.waitUntilEmpty(spark.sparkContext)
            spark.sparkContext.removeSparkListener(listener)
          }
        assertOffloaded[VeloxLanceAppendDataExec](plans)
        // abort() resets the task's metrics, so a retry wouldn't count these rows twice.
        assert(!failedTasks.isEmpty, "No failed task reported its metrics")
        failedTasks.asScala.foreach {
          case (records, bytes) => assert(records == 0 && bytes == 0, (records, bytes))
        }
        checkAnswer(read(uri), rows(0, 50))
        // Abort fails the stream, so Lance deletes everything it wrote for the task.
        assert(new File(uri, "data").list().toSet == dataFiles)
    }
  }

  test("write metrics") {
    withLanceTable(rows(0, 10)) {
      uri =>
        val stageRecords = new AtomicLong()
        val stageBytes = new AtomicLong()
        val listener = new SparkListener {
          override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
            Option(taskEnd.taskMetrics).foreach {
              metrics =>
                stageRecords.addAndGet(metrics.outputMetrics.recordsWritten)
                stageBytes.addAndGet(metrics.outputMetrics.bytesWritten)
            }
          }
        }
        GlutenSuiteUtils.waitUntilEmpty(spark.sparkContext)
        spark.sparkContext.addSparkListener(listener)
        val plans =
          try {
            executedPlans {
              rows(10, 100, partitions = 2).write
                .format("lance")
                .mode("append")
                .option("path", uri)
                .save()
            }
          } finally {
            spark.sparkContext.removeSparkListener(listener)
          }
        val node = plans.flatMap(_.collect { case w: VeloxLanceAppendDataExec => w }).head
        assert(node.metrics("recordsWritten").value == 100)
        assert(node.metrics("numWrittenFiles").value >= 2)
        assert(node.metrics("numWrittenBytes").value > 0)
        assert(stageRecords.get == 100)
        assert(stageBytes.get == node.metrics("numWrittenBytes").value)
    }
  }

  test("killed task stops the writer and frees its batches") {
    withLanceTable(rows(0, 50)) {
      uri =>
        // Like a task kill: the interrupt flag is still set when the writer is aborted.
        val killAt = udf {
          id: Long =>
            if (id == 2500) {
              Thread.currentThread().interrupt()
              throw new IllegalStateException("task killed")
            }
            id
        }
        val failing = rows(50, 3000).withColumn("id", killAt(col("id")))
        // Small batches, so the writer holds a few when the task fails.
        withSQLConf(GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "100") {
          val plans = executedPlans {
            assertNoArrowLeak {
              val e = intercept[Exception] {
                failing.write.format("lance").mode("append").option("path", uri).save()
              }
              assert(causedBy(e, "task killed"), e)
            }
          }
          assertOffloaded[VeloxLanceAppendDataExec](plans)
        }
        assert(
          !Thread.getAllStackTraces.keySet.asScala
            .exists(t => t.getName == "gluten-lance-write" && t.isAlive))
        checkAnswer(read(uri), rows(0, 50))
    }
  }

  test("write time doesn't include time waiting for input") {
    withSQLConf(GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "1") {
      withLanceTable(rows(0, 10)) {
        uri =>
          // One row per batch and 1 s per row, so Lance waits ~4 s for input.
          val slow = rows(10, 5).where(
            "reflect('java.lang.Thread', 'sleep', cast(id * 0 + 1000 as bigint)) = 'null'")
          val plans = executedPlans {
            slow.write.format("lance").mode("append").option("path", uri).save()
          }
          val node = plans.flatMap(_.collect { case w: VeloxLanceAppendDataExec => w }).head
          val writeNs = node.metrics("writeWallNs").value
          assert(writeNs > 0 && writeNs < TimeUnit.SECONDS.toNanos(2), writeNs)
          checkAnswer(read(uri), rows(0, 15))
      }
    }
  }

  test("INSERT INTO") {
    withLanceCatalog {
      catalog =>
        val table = s"$catalog.default.t"
        spark.sql(s"CREATE TABLE $table (id INT, s STRING) USING lance")

        val inserted = executedPlans(spark.sql(s"INSERT INTO $table ${sqlRows(0, 10)}"))
        assertOffloaded[VeloxLanceAppendDataExec](inserted)
        checkAnswer(spark.table(table), expectedSqlRows(0, 10))
    }
  }

  test("INSERT OVERWRITE falls back") {
    withLanceCatalog {
      catalog =>
        val table = s"$catalog.default.t"
        spark.sql(s"CREATE TABLE $table (id INT, s STRING) USING lance")
        spark.sql(s"INSERT INTO $table ${sqlRows(0, 10)}")

        val overwritten =
          executedPlans(spark.sql(s"INSERT OVERWRITE $table ${sqlRows(20, 25)}"))
        assertFellBack(overwritten)
    }
  }

  test("CTAS and RTAS") {
    withLanceCatalog {
      catalog =>
        val table = s"$catalog.default.ctas"
        // CTAS writes the staged table with a nested append, which is offloaded. RTAS only does
        // that on Spark 3.5. Spark 4.x uses a nested overwrite, which falls back.
        val created =
          executedPlans(spark.sql(s"CREATE TABLE $table USING lance AS ${sqlRows(0, 10)}"))
        assertOffloaded[LanceWriteExec](created)
        checkAnswer(spark.table(table), expectedSqlRows(0, 10))

        val replaced = executedPlans {
          spark.sql(
            s"REPLACE TABLE $table USING lance AS " +
              "SELECT id as k, cast(id as double) / 4 as d FROM range(0, 6)")
        }
        if (isSparkVersionGE("3.5") && !isSparkVersionGE("4.0")) {
          assertOffloaded[LanceWriteExec](replaced)
        } else {
          assert(!replaced.exists(_.exists(_.isInstanceOf[LanceWriteExec])), replaced)
        }
        checkAnswer(spark.table(table), (0 until 6).map(i => Row(i.toLong, i / 4.0)))
    }
  }

  test("all supported types round-trip from Parquet") {
    def nullEvery(n: Int, expr: String, name: String): String =
      s"case when id % $n = 0 then null else $expr end as $name"
    withTempPath {
      dir =>
        val parquet = s"${dir.getCanonicalPath}/input"
        spark
          .range(0, 3000, 1, 2)
          .selectExpr(
            "cast(id as int) as id",
            nullEvery(2, "cast(id % 100 as tinyint)", "i8"),
            nullEvery(3, "cast(id % 1000 as smallint)", "i16"),
            nullEvery(5, "cast(id % 100 + 1 as int)", "i32"),
            nullEvery(7, "id * 1000003", "i64"),
            nullEvery(4, "cast(id as float) / 3", "f32"),
            nullEvery(6, "cast(id as double) / 7", "f64"),
            nullEvery(8, "cast(id % 50 - 25 as decimal(7, 2))", "dec"),
            nullEvery(9, "cast(id * 1234567890123.0123456789 - 5e14 as decimal(38, 10))", "wide"),
            nullEvery(10, "date_add(date'2020-01-01', cast(id as int))", "dt"),
            nullEvery(11, "timestamp_seconds(id * 1000)", "ts"),
            nullEvery(12, "id % 3 = 0", "b"),
            nullEvery(13, "concat('s', cast(id as string))", "s"),
            nullEvery(14, "cast(concat('b', cast(id as string)) as binary)", "bin")
          )
          .write
          .parquet(parquet)
        val uri = s"${dir.getCanonicalPath}/t.lance"
        // Small batches, so the scan reuses its buffers and leaves old values under nulls.
        withSQLConf(GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "256") {
          // Saving to a new path: Spark creates the table, then appends to it.
          val plans = executedPlans {
            assertNoArrowLeak {
              spark.read.parquet(parquet).write.format("lance").option("path", uri).save()
            }
          }
          assertOffloaded[VeloxLanceAppendDataExec](plans)
        }
        checkAnswer(read(uri), spark.read.parquet(parquet))
        assert(nonZeroNullSlots(uri).isEmpty)
    }
  }

  test("no row conversion between a native query and the write") {
    withTempPath {
      dir =>
        val parquet = s"${dir.getCanonicalPath}/input"
        rows(0, 2000, partitions = 2).write.parquet(parquet)
        def query: DataFrame =
          spark.read.parquet(parquet).where("id % 3 <> 0").selectExpr("id", "l + 1 as l", "s", "ts")
        val uri = s"${dir.getCanonicalPath}/native.lance"
        val plans = executedPlans(query.write.format("lance").option("path", uri).save())
        assertOffloaded[VeloxLanceAppendDataExec](plans)
        val conversions = plans.flatMap(collect(_) {
          case t @ (_: ColumnarToRowTransition | _: RowToColumnarTransition) => t
        })
        assert(conversions.isEmpty, plans)
        checkAnswer(read(uri), query)
    }
  }

  test("timestamps with a non-UTC session time zone") {
    // Every 30 min across the 2024 DST change in Los Angeles.
    def times(start: Long, n: Long): DataFrame =
      spark
        .range(start, start + n)
        .selectExpr(
          "cast(id as int) as id",
          "case when id % 5 = 0 then null else timestamp_seconds(1710054000 + id * 1800) end as ts")
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
      withLanceTable(times(0, 10)) {
        uri =>
          val plans = executedPlans {
            times(10, 40).write.format("lance").mode("append").option("path", uri).save()
          }
          assertOffloaded[VeloxLanceAppendDataExec](plans)
          // Read with lance-spark, so a bug Velox's Arrow export and import share can't cancel out.
          withSQLConf(GlutenLanceConfig.ENABLE_NATIVE_READ.key -> "false") {
            checkAnswer(
              read(uri).selectExpr("id", "unix_micros(ts)"),
              times(0, 50).selectExpr("id", "unix_micros(ts)"))
          }
      }
    }
  }

  test("TimestampNTZ falls back") {
    def local(start: Long, n: Long): DataFrame =
      spark
        .range(start, start + n)
        .selectExpr("cast(id as int) as id", "cast(timestamp_seconds(id) as timestamp_ntz) as ntz")
    withLanceTable(local(0, 10)) {
      uri =>
        // Gluten's NTZ validator keeps the write on Spark, and the Lance write refuses it too.
        val plans = executedPlans {
          local(10, 20).write.format("lance").mode("append").option("path", uri).save()
        }
        assertFellBack(plans, "TimestampNTZ column ntz")
    }
  }

  test("Lance failure fails the task and leaves the table unchanged") {
    withSQLConf(GlutenConfig.COLUMNAR_MAX_BATCH_SIZE.key -> "8") {
      withLanceTable(rows(0, 10)) {
        uri =>
          // Replace the data dir with a file so Lance can't write. (A read-only dir doesn't work
          // on CI, which runs as root.)
          val data = new File(uri, "data")
          val moved = new File(uri, "data.moved")
          assert(data.isDirectory && data.renameTo(moved) && data.createNewFile())
          try {
            assertNoArrowLeak {
              val e = intercept[Exception] {
                rows(10, 200).write.format("lance").mode("append").option("path", uri).save()
              }
              assert(causedBy(e, "Lance native write failed"), e)
            }
          } finally {
            assert(data.delete() && moved.renameTo(data))
          }
          checkAnswer(read(uri), rows(0, 10))
      }
    }
  }

  test("nested and vector columns fall back") {
    def nested(start: Long, n: Long): DataFrame =
      spark
        .range(start, start + n)
        .selectExpr(
          "cast(id as int) as id",
          "named_struct('x', cast(id as int), 'y', cast(id as string)) as st",
          "array(id, id + 1) as arr",
          "map('k', cast(id as int)) as m"
        )
    val fixedSize = new MetadataBuilder().putLong("arrow.fixed-size-list.size", 2).build()
    def vectors(start: Long, n: Long): DataFrame =
      spark
        .range(start, start + n)
        .selectExpr("cast(id as int) as id", "array(cast(id as float), cast(-id as float)) as v")
        .withColumn("v", col("v").as("v", fixedSize))
    for (data <- Seq(nested _, vectors _)) {
      withLanceTable(data(0, 10)) {
        uri =>
          val plans = executedPlans {
            data(10, 10).write.format("lance").mode("append").option("path", uri).save()
          }
          assertFellBack(plans, "Nested column")
      }
    }
  }

  test("large string types fall back") {
    withTempPath {
      path =>
        val uri = s"${path.getCanonicalPath}/t.lance"
        def write(df: DataFrame, mode: String): Unit =
          df.write
            .format("lance")
            .mode(mode)
            .option("use_large_var_types", "true")
            .option("path", uri)
            .save()
        write(rows(0, 20), "errorifexists")
        val plans = executedPlans(write(rows(20, 20), "append"))
        assertFellBack(plans, "LargeUtf8")
    }
  }

  test("blob columns fall back") {
    // 2.1 writes blob v1, 2.2 blob v2.
    for (version <- Seq("2.1", "2.2")) {
      withLanceCatalog {
        catalog =>
          val table = s"$catalog.default.t"
          spark.sql(
            s"CREATE TABLE $table (id INT, data BINARY) USING lance TBLPROPERTIES " +
              s"('data.lance.encoding' = 'blob', 'file_format_version' = '$version')")
          val plans = executedPlans(spark.sql(
            s"INSERT INTO $table SELECT cast(id as int) as id, cast(id as binary) as data " +
              "FROM range(10)"))
          // Blob v1 is committed as LargeBinary and v2 as a struct, and both are refused as blobs.
          assertFellBack(plans, "Blob column data")
      }
    }
  }

  test("JSON columns are written natively") {
    // JSON is Utf8 with the arrow.json extension in the commit schema; Lance converts it to JSONB.
    val json = new MetadataBuilder()
      .putString(BlobUtils.ARROW_EXTENSION_NAME_KEY, JsonUtils.ARROW_JSON_EXTENSION_NAME)
      .build()
    def docs: DataFrame =
      spark
        .range(0, 200)
        .selectExpr(
          "cast(id as int) as id",
          "case when id % 7 = 0 then null " +
            "else to_json(named_struct('n', id, 's', concat('v', cast(id as string)))) end " +
            "as payload"
        )
        .withColumn("payload", col("payload").as("payload", json))
    withTempPath {
      dir =>
        val native = s"${dir.getCanonicalPath}/native.lance"
        val plans = executedPlans(docs.write.format("lance").option("path", native).save())
        assertOffloaded[VeloxLanceAppendDataExec](plans)
        val rowWriter = s"${dir.getCanonicalPath}/rows.lance"
        withSQLConf(GlutenLanceConfig.ENABLE_NATIVE_WRITE.key -> "false") {
          docs.write.format("lance").option("path", rowWriter).save()
        }
        // The Gluten scan can't read JSONB yet, so read with lance-spark.
        withSQLConf(GlutenConfig.COLUMNAR_BATCHSCAN_ENABLED.key -> "false") {
          assert(JsonUtils.isJsonSparkField(read(native).schema("payload")))
          checkAnswer(read(native), read(rowWriter))
          checkAnswer(
            read(native).selectExpr("id", "get_json_object(payload, '$.n')"),
            docs.selectExpr("id", "get_json_object(payload, '$.n')"))
        }
    }
  }

  test("batch write is built once per planned write") {
    withLanceTable(rows(0, 10)) {
      uri =>
        var plans: Seq[SparkPlan] = Nil
        withSQLConf(GlutenLanceConfig.ENABLE_NATIVE_WRITE.key -> "false") {
          plans = executedPlans {
            rows(10, 1).write.format("lance").mode("append").option("path", uri).save()
          }
        }
        val planned = plans.flatMap(_.collect { case a: AppendDataExec => a }).head
        var built = 0
        val write = new Write {
          override def toBatch: BatchWrite = {
            built += 1
            new BatchWrite {
              override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory =
                throw new UnsupportedOperationException
              override def commit(messages: Array[WriterCommitMessage]): Unit = {}
              override def abort(messages: Array[WriterCommitMessage]): Unit = {}
            }
          }
        }
        // A new vanilla node, with no cached batch write.
        def vanilla(): AppendDataExec = planned.copy(write = write)
        // The planner offloads a node twice (validate, then replace) and copies it later.
        val append = vanilla()
        val node = VeloxLanceAppendDataExec(append)
        assert(VeloxLanceAppendDataExec(append).batchWrite eq node.batchWrite)
        val copy = node.withNewQuery(node.query).asInstanceOf[LanceWriteExec]
        assert(copy.batchWrite eq node.batchWrite)
        assert(built == 1)
        // A different write gets its own.
        assert(VeloxLanceAppendDataExec(vanilla()).batchWrite ne node.batchWrite)
        assert(built == 2)
    }
  }

  test("sharded table falls back") {
    withLanceCatalog {
      catalog =>
        val table = s"$catalog.default.t"
        // Partition columns make Lance ask Spark for a write distribution.
        spark.sql(s"CREATE TABLE $table (id INT, s STRING) USING lance PARTITIONED BY (s)")
        val plans = executedPlans(spark.sql(s"INSERT INTO $table ${sqlRows(0, 10)}"))
        assertFellBack(plans, "requires a write distribution")
    }
  }

  test("writes stay vanilla when the native write is off") {
    withSQLConf(GlutenLanceConfig.ENABLE_NATIVE_WRITE.key -> "false") {
      withLanceTable(rows(0, 20)) {
        uri =>
          val plans = executedPlans {
            rows(20, 20).write.format("lance").mode("append").option("path", uri).save()
          }
          assertFellBack(plans)
          checkAnswer(read(uri), rows(0, 40))
      }
    }
  }
}
