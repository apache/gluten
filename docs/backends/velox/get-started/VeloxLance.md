---
layout: page
title: Lance Support in Velox Backend
nav_order: 9
parent: Getting-Started
---

# Lance Support in Velox Backend

Gluten can offload reads of [Lance](https://lancedb.github.io/lance/) datasets (via
[lance-spark](https://github.com/lance-format/lance-spark)) to the Velox backend. The scan is
handed to Velox through the Arrow C Data Interface: lance-spark exports each fragment as an Arrow C
stream and Gluten imports it, so only the Arrow C-struct address crosses the boundary.

Appends can be offloaded too. This is experimental and off by default, see [Writing](#writing).

## Requirements

- **lance-spark** 0.9.0 or later on the classpath, e.g.
  `org.lance:lance-spark-bundle-3.5_2.12:0.9.0`. The pinned version is the `lance.version` property
  in the root `pom.xml`.
- **Arrow:** the native write passes Arrow Java objects from Gluten to lance-spark, so both must
  use the same Arrow version. They do from Spark 3.5 on. On Spark 3.4 lance-spark uses Arrow 14 and
  Gluten Arrow 15, so writes aren't offloaded there.
- **Platform:** lance-core ships its native library for `linux-x86-64`, `linux-aarch64` and
  `darwin-aarch64`.
- **Spark:** CI runs the Lance tests on Spark 3.5, 4.0, 4.1 and 4.2.

## Building

Enable the `lance` profile alongside the Velox backend:

```
./build/mvn clean package -Pbackends-velox -Pspark-3.5 -Plance -DskipTests
```

The code is split in two. `gluten-lance` holds the parts that don't depend on Velox, such as the
scan, its offload rule and the fragment writer. `backends-velox/src-lance` holds the Velox write
node and batch export, and registers everything with the Velox backend. Add `-Plance-test` to also
compile and run the Lance tests:

```
./build/mvn test -pl gluten-lance,backends-velox -am -Pbackends-velox -Pspark-3.5 -Plance -Plance-test \
  -Dtest=none \
  -DwildcardSuites=org.apache.gluten.execution.VeloxLance,org.apache.gluten.execution.LanceFixedSizeListsSuite,org.apache.gluten.connector.write.LanceColumnarBatchDataWriterSuite,org.apache.gluten.connector.write.LanceNullSlotsSuite
```

## Reading

A plain columnar Lance scan is offloaded:

```scala
spark.read.format("lance").option("path", "/data/table.lance").load().createOrReplaceTempView("t")
spark.sql("SELECT id, v FROM t WHERE id < 100")
```

Projection and filters are pushed into the Lance scan by lance-spark before export, so they stay
offloaded. A scan is left on vanilla Spark (fallback, not an error) when the export path cannot
serve it:

| Query shape                    | Behavior |
|--------------------------------|----------|
| Projection / filter            | Offload  |
| Vector (`FixedSizeList`) columns | Offload  |
| Pushed-down aggregation (e.g. `COUNT(*)`) | Fallback |
| Full-text query (`_score`)     | Fallback |

Vector columns are Arrow `FixedSizeList`s, which neither Spark's `ArrowColumnVector` nor Velox
reads, so the scan rewrites them as variable-size lists, the `ArrayType` lance-spark already
exposes. The vector values are not copied; each vector column only gets an offsets buffer. This
also applies to vectors nested in a struct or a list.

The offload decision is made at plan time (`LanceScanTransformer.isExportable`), so a
non-offloadable scan is detected before execution rather than failing inside Velox.

## Writing

Set `spark.gluten.sql.columnar.lance.enableNativeWrite=true` to offload appends to Lance tables:

```scala
df.write.format("lance").option("path", "/data/table.lance").save()
df.write.format("lance").mode("append").option("path", "/data/table.lance").save()
```

On Spark 4.x, `spark.sql.ansi.enabled` is on by default, and Gluten falls back every query in ANSI
mode (`spark.gluten.sql.ansiFallback.enabled`), so the write stays on lance-spark's writer even
with `enableNativeWrite` set. The Lance tests run with `spark.sql.ansi.enabled=false`. Turning ANSI
off also changes Spark's SQL behavior: for example, an invalid cast returns null instead of failing
the query.

To check that a write runs natively, look at its plan in the Spark UI's SQL tab, or explain an
`INSERT INTO`:

```sql
EXPLAIN INSERT INTO lance.default.t SELECT * FROM src
```

The physical plan starts with `VeloxLanceAppendData` when the append is offloaded, and with
`AppendData` when it runs on lance-spark's writer. `CREATE TABLE AS SELECT` and saving to a new
path run the append as a separate query, as does `REPLACE TABLE AS SELECT` on Spark 3.5, so look
for it in the SQL tab rather than in the statement's `EXPLAIN`.

Each task exports its Velox batches as an Arrow C stream and Lance writes them into fragments,
with the settings lance-spark picks for the table, such as the file format version and file size
limits. lance-spark's `LanceBatchWrite` then commits them on the driver, so the commit and its
metrics are the same as with lance-spark's writer.

Writes Velox can't handle fall back to lance-spark's writer:

| Write                                                      | Behavior |
|------------------------------------------------------------|----------|
| Append (`INSERT INTO`)                                     | Offload  |
| Saving to a new path                                       | Offload  |
| Append with the `write_mode=overwrite` option (lance-spark replaces the table at commit) | Offload |
| `CREATE TABLE AS SELECT`                                   | Offload  |
| Overwrite (`INSERT OVERWRITE`)                             | Fallback |
| `REPLACE TABLE AS SELECT`                                  | Offload on Spark 3.5, fallback on Spark 4.x |
| Nested columns (structs, arrays, maps), vector columns     | Fallback |
| Table with a sharding key                                  | Fallback |
| Blob columns                                               | Fallback |
| `TimestampNTZ` columns                                     | Fallback |
| Timestamps not in microseconds, dates in milliseconds      | Fallback |
| Large strings or binaries, fixed-size binaries, unsigned integers | Fallback |
| `void` (`NullType`) columns                                | Fallback |
| Row-level operations (`UPDATE`, `DELETE`, `MERGE`) and column backfills | Fallback |
| Any write on Spark 3.4                                     | Fallback |

The fallback is decided at planning time. Each exported batch is also checked against the table's
Arrow schema, so if Velox exports a type differently, the task fails and names the column instead
of writing bad data.

If a task fails, the table is unchanged and Lance deletes the files that task wrote. A task killed
after Lance got its last batch, such as a losing speculative attempt, can leave files behind, but
they are never committed.

## Configuration

Catalog, read and write options go to lance-spark as usual. The native write ignores `batch_size`,
`max_batch_bytes`, `queue_depth` and `use_queued_write_buffer` and writes Velox's batches as they
are (see `spark.gluten.sql.columnar.maxBatchSize`).

### Gluten Options

| Gluten option | Default | Description |
| --- | --- | --- |
| spark.gluten.sql.columnar.lance.enableNativeRead | true | Enable offloading Lance scans to the native backend. When disabled, Lance scans fall back to vanilla Spark while scans of other formats stay offloaded. |
| spark.gluten.sql.columnar.lance.enableNativeWrite | false | Experimental. Enable offloading Lance writes to the native backend. When disabled, Lance writes fall back to lance-spark's writer. Note the Velox backend additionally requires `spark.gluten.sql.enable.enhancedFeatures` and `spark.gluten.sql.columnar.appendData` to be enabled. |
| spark.gluten.sql.columnar.lance.writeQueueCapacity | 4 | How many exported batches each task can queue for Lance in a native write, so Lance encodes while the task exports the next one. Queued batches are native memory and count against the task. |
| spark.gluten.sql.columnar.lance.writeStopTimeout | 5m | How long a native write waits for Lance to stop when its task is stopped, and for Lance to release the task's batches when the write fails. Each wait has this limit. See [Limitations](#limitations). |
| spark.gluten.sql.columnar.lance.writePollInterval | 100ms | How often a native write checks on Lance while it waits for it: whether Lance failed, while the task waits on a full queue, and whether Lance let go of the task's batches, after a failed write. |

## Limitations

- lance-spark's commands, such as index creation and compaction, are not offloaded.
- No streaming writes, since lance-spark has none.
- The native write passes lance-spark's storage options and credentials to Lance, but has only
  been tested on the local filesystem.
- No native Velox scan pushdown for Lance — filters and projection are applied by lance-spark
  (in the Lance reader) before the Arrow stream is exported, not inside Velox.
- Rare schemas that require JVM post-processing (for example `_rowid` / `_rowaddr` / blob columns)
  are not offloaded.
- Velox can export at most 2 GiB of string or binary data per column in a batch, so very large
  values need smaller batches.
- The batches Gluten hands to Lance count as task memory, but Lance's own encode and upload buffers
  don't, so leave room in `spark.executor.memoryOverhead` (lance-spark's writer has the same gap).
  By default Lance buffers up to 8 MiB per column per file. On an object store it also buffers up
  to about 55 MiB per file for files up to ~500 MiB: the part being filled and up to 10 in flight
  (`LANCE_UPLOAD_CONCURRENCY`), 5 MiB each. Larger files use larger parts, so they need more, and so
  does a larger `LANCE_INITIAL_UPLOAD_SIZE` (see Lance's
  [`object_writer.rs`](https://github.com/lance-format/lance/blob/v14.0.3/rust/lance-io/src/object_writer.rs#L354-L361)).
  So 8 tasks writing 20 columns to S3, in files under ~500 MiB, can use about
  8 × (20 × 8 + 55) MiB, or 1.7 GiB.
- If a task is stopped while Lance is blocked, for example retrying an object store request, it
  waits up to `spark.gluten.sql.columnar.lance.writeStopTimeout` (5 minutes by default) for Lance
  to stop. If Lance is still running after that, the task logs an error and ends without freeing
  the batches Lance holds, because Lance may still be reading them. That can abort the executor.
- When a write fails inside Lance, for example on an upload error, Lance can still be encoding the
  task's last batch on its own threads for a moment. The task waits up to the same
  `writeStopTimeout` for Lance to let go of it, and if Lance doesn't, logs an error and ends the
  same way.
