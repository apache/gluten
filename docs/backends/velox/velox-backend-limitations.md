---
layout: page
title: Velox Backend Limitations
nav_order: 5
---
This document describes the limitations of velox backend by listing some known cases where exception will be thrown, gluten behaves incompatibly with spark, or certain plan's execution
must fall back to vanilla spark, etc.

### Override of Spark classes
Gluten avoids modifying Spark's existing code and prefers Spark APIs when possible. However, some APIs are not exposed by vanilla Spark, so we have to copy the Spark file and apply hardcoded changes. The list of overridden classes can be found as `ignoreClasses` in `package/pom.xml`. If you use a customized Spark, check whether these files are modified in your Spark distribution, otherwise your changes will be overridden.

So you need to ensure preferentially load the Gluten jar to overwrite the jar of vanilla spark. Refer to [How to prioritize loading Gluten jars in Spark](https://github.com/apache/gluten/blob/main/docs/backends/velox/velox-backend-troubleshooting.md#incompatible-class-error-when-using-native-writer).

If an unofficially supported Spark version is used, NoSuchMethodError can be thrown at runtime. More details see [issue-4514](https://github.com/apache/gluten/issues/4514).

### Fallbacks
Except the unsupported operators, functions, file formats, data sources listed in , there are some known cases also fall back to Vanilla Spark. 

#### ANSI
Gluten currently doesn't support ANSI mode. If ANSI is enabled, Spark plan's execution will always fall back to vanilla Spark.
We now have a issue tracker on ANSI support progress. Please check [issue-10134](https://github.com/apache/gluten/issues/10134).

#### ANSI table inserts
With `spark.sql.storeAssignmentPolicy=ANSI`, Spark can require an ANSI cast even when
`spark.sql.ansi.enabled=false`. Velox offloads `CheckOverflowInTableInsert` for scalar
numeric inputs cast to integral or decimal types, preserving the cast's ANSI mode.
This includes casts pushed into `IF`/`CASE WHEN` value branches by Spark's optimizer,
provided every value branch is a supported ANSI numeric cast, a typed numeric
literal, or another supported conditional. Unsupported branches still fall back.
Overflow fails the write, but the native exception does not reproduce Spark's
`CAST_OVERFLOW_IN_TABLE_INSERT` error class or its destination-column context.
Complex-type casts and other unsupported wrapper shapes still fall back to Spark.
The existing whole-plan ANSI fallback policy is unchanged.

#### Case Sensitive mode
Gluten only supports spark default case-insensitive mode. If case-sensitive mode is enabled, user may get incorrect result.

#### Regexp functions
In Velox, regexp functions (`rlike`, `regexp_extract`, etc.) are implemented based on RE2, while in Spark they are based on `java.util.regex`.
* Lookaround (lookahead/lookbehind) pattern is not supported in RE2.
* When matching white space with pattern "\\s", RE2 doesn't treat "\v" (or "\x0b") as white space, but `java.util.regex` does.

There are a few unknown incompatible cases. If user cannot tolerate the incompatibility risk, please enable the below configuration property.
```
spark.gluten.sql.fallbackRegexpExpressions
```

#### FileSource format
Currently, Gluten only fully supports parquet file format and partially support ORC. If other format is used, scan operator falls back to vanilla spark.

#### Partitioned Table Scan
Gluten only support the partitioned table scan when the file path contain the partition info, otherwise will fall back to vanilla spark.

### Incompatible behavior
In certain cases, Gluten result may be different from Vanilla spark.

#### JSON functions
Spark parses JSON with Jackson, which accepts some input that is not standard JSON: strings in single quotes
(`{'a':'b'}`) and unescaped control characters, such as a raw newline, inside strings. Velox parses JSON with
simdjson, which accepts only standard JSON. To match Spark, Velox rewrites the input before parsing it:
`get_json_object`, `json_tuple` and `from_json` convert single-quoted strings, and `get_json_object` and `json_tuple`
also escape control characters and ignore text after the root JSON value.

`json_array_length` and `json_object_keys` don't rewrite the input. For JSON that uses single quotes, they return
NULL where Spark returns a result.

Velox doesn't support [*] in path when get_json_object function is called and returns null instead.

#### Case conversion functions
For non-ASCII input, `upper` and `initcap` can return different results from Spark, because Velox maps each character
to one character while Spark uses the full Unicode case mapping. For example, `upper('straße')` is `STRASSE` in Spark
but `STRAẞE` in Velox ([velox#20208](https://github.com/velox-foundation/velox/issues/20208)). To run them in Spark
instead, set:
```
spark.gluten.expression.blacklist=upper,initcap
```

#### Parquet read conf
The native scan can't skip corrupt files. When Spark would skip them, file source and Hive table scans fall back to Spark: when `spark.sql.files.ignoreCorruptFiles` or the `ignoreCorruptFiles` read option is true, or, for Hive tables before Spark 4.0, `spark.files.ignoreCorruptFiles`. This applies to every such scan, also when no file is corrupt, so setting it session-wide moves these scans to Spark. `spark.gluten.sql.scan.fallbackOnIgnoreCorruptFiles.enabled=false` keeps them native, where a corrupt file fails the query.
Gluten ignores `spark.sql.parquet.datetimeRebaseModeInRead`, it only returns what write in parquet file. It does not consider the difference between legacy
hybrid (Julian Gregorian) calendar and Proleptic Gregorian calendar. The result may be different with vanilla spark.

#### Parquet write conf
Spark has `spark.sql.parquet.datetimeRebaseModeInWrite` config to decide whether legacy hybrid (Julian + Gregorian) calendar 
or Proleptic Gregorian calendar should be used during parquet writing for dates/timestamps. If the parquet to read is written
by Spark with this config as true, Velox's TableScan will output different result when reading it back.

#### Partition write

Gluten supports static partition writes and dynamic partition writes.

```scala
spark.sql("CREATE TABLE t (c int, d long, e long) STORED AS PARQUET partitioned by (c, d)")
spark.sql("INSERT OVERWRITE TABLE t partition(c=1, d) SELECT 2 as d, 3 as e")
```

Gluten does not support bucket write, and will fall back to vanilla Spark.

```scala
spark.range(100).selectExpr("id as c1", "id % 7 as p")
  .write
  .format("parquet")
  .bucketBy(2, "c1")
  .save(f.getCanonicalPath)
```

#### CTAS write

Gluten supports create table as select with parquet file format.

```scala
spark.range(100).toDF("id")
  .write
  .format("parquet")
  .saveAsTable("velox_ctas")
```

#### HiveFileFormat write

Gluten supports writes of HiveFileFormat when the output file type is of type `parquet` only

#### NaN support

Velox does NOT support NaN. So unexpected result can be obtained for a few cases, e.g., comparing a number with NaN.

#### Configuration

Not all parquet configurations are honored by Gluten. Check docs/velox-parquet-write-configuration.md for details.

### Fetal error caused by Spark's columnar reading

If the user enables Spark's columnar reading, error can occur due to Spark's columnar vector is not compatible with
Gluten's.

### Spill

`OutOfMemoryException` may still be triggered within current implementation of spill-to-disk feature, when shuffle partitions is set to a large number. When this case happens, please try to reduce the partition number to get rid of the OOM.

### Unsupported Data type support in ParquetScan

- Byte type causes fallback to vanilla spark

### Utilizing Map Type as Hash Keys in ColumnarShuffleExchange
Spark's `spark.sql.legacy.allowHashOnMapType` configuration controls whether hashing is allowed on map-type keys.
Gluten enables this configuration when creating `ColumnarShuffleExchange`, as shown [here](https://github.com/apache/gluten/blob/0dacac84d3bf3d2759a5dd7e0735147852d2845d/backends-velox/src/main/scala/org/apache/gluten/backendsapi/velox/VeloxSparkPlanExecApi.scala#L355-L363).
This bypasses Spark's unresolved-expression checks and lets projects using the `hash(mapType)` operator be created before `ColumnarShuffleExchange`.
However, if `spark.sql.legacy.allowHashOnMapType` is disabled in a test environment, projects using the `hash(mapType)` expression may throw an
`Invalid call to dataType on unresolved object` exception during validation, causing them to fall back to vanilla Spark, as referenced [here](https://github.com/apache/spark/blob/de5fa426e23b84fc3c2bddeabcd2e1eda515abd5/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/hash.scala#L291-L296).
Enabling this configuration allows the project to be offloaded to Velox.
