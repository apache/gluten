---
layout: page
title: Velox UDF and UDAF
nav_order: 13
has_children: true
parent: /developer-overview/
---
# Velox User-Defined Functions (UDF) and User-Defined Aggregate Functions (UDAF)

## Introduction

Velox backend supports User-Defined Functions (UDF) and User-Defined Aggregate Functions (UDAF).
Users can implement custom functions using the UDF interface provided by Velox and compile them into libraries.
At runtime, these UDFs are registered alongside their Java implementations via `CREATE TEMPORARY FUNCTION`.
Once registered, Gluten can parse and offload these UDFs to Velox during execution, 
meanwhile ensuring proper fallback to Java UDFs when necessary.
Registered UDAFs can be used both as regular aggregate functions and as aggregate window functions.

## Create and Build UDF/UDAF library

The following steps demonstrate how to set up a UDF library project:

- **Include the UDF Interface Header:**
  First, include the UDF interface header file [Udf.h](../../../../cpp/velox/udf/Udf.h) in the project file.
  The header file defines the `UdfEntry` struct, along with the macros for declaring the necessary functions to integrate the UDF into Gluten and Velox.

- **Implement the UDF:**
  Implement UDF. These functions should be able to register to Velox.

- **Implement the Interface Functions:**
  Implement the following interface functions that integrate UDF into Project Gluten:

    - `getNumUdf()`:
      This function should return the number of UDF in the library.
      This is used to allocating udfEntries array as the argument for the next function `getUdfEntries`.

    - `getUdfEntries(gluten::UdfEntry* udfEntries)`:
      This function should populate the provided udfEntries array with the details of the UDF, including function names and signatures.

    - `registerUdf()`:
      This function is called to register the UDF to Velox function registry.
      This is where users should register functions by calling `facebook::velox::exec::registerVectorFunction` or other Velox APIs.

    - The interface functions are mapped to marcos in [Udf.h](../../../../cpp/velox/udf/Udf.h).
  
  Assuming there is an existing Hive UDF `org.apache.gluten.sql.hive.MyUDF`, its native UDF can be implemented as follows.

  ```
  #include <velox/expression/VectorFunction.h>
  #include <velox/udf/Udf.h>

  namespace {
  static const char* kInteger = "integer";
  static const char* kMyUdfFunctionName = "org.apache.gluten.sql.hive.MyUDF";
  }

  const int kNumMyUdf = 1;

  const char* myUdfArgs[] = {kInteger}:
  gluten::UdfEntry myUdfSig = {kMyUdfFunctionName, kInteger, 1, myUdfArgs};

  class MyUdf : public facebook::velox::exec::VectorFunction {
    ... // Omit concrete implementation
  }

  static std::vector<std::shared_ptr<exec::FunctionSignature>>
  myUdfSignatures() {
    return {facebook::velox::exec::FunctionSignatureBuilder()
                .returnType(myUdfSig.dataType)
                .argumentType(myUdfSig.argTypes[0])
                .build()};
  }

  DEFINE_GET_NUM_UDF { return kNumMyUdf; }

  DEFINE_GET_UDF_ENTRIES { udfEntries[0] = myUdfSig; }

  DEFINE_REGISTER_UDF {
    facebook::velox::exec::registerVectorFunction(
        myUdf[0].name, myUdfSignatures(), std::make_unique<MyUdf>());
  }

  ```

To build the UDF library, users need to compile the C++ code and link to `libvelox.so`.
It's recommended to create a CMakeLists.txt for the project. Here's an example:

```
project(myudf)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(GLUTEN_HOME /path/to/gluten)

add_library(myudf SHARED "MyUDF.cpp")

find_library(VELOX_LIBRARY REQUIRED NAMES velox HINTS ${GLUTEN_HOME}/cpp/build/releases NO_DEFAULT_PATH)

target_include_directories(myudf PRIVATE ${GLUTEN_HOME}/cpp ${GLUTEN_HOME}/ep/build-velox/build/velox_ep)
target_link_libraries(myudf PRIVATE ${VELOX_LIBRARY})
```

The steps for creating and building a UDAF library are quite similar to those for a UDF library.
The major difference lies in including and defining specific functions within the UDAF header file [Udaf.h](../../../../cpp/velox/udf/Udaf.h)

- `getNumUdaf()`
- `getUdafEntries(gluten::UdafEntry* udafEntries)`
- `registerUdaf()`

`gluten::UdafEntry` requires an additional field `intermediateType`, to specify the output type from partial aggregation.
For detailed implementation, you can refer to the example code in [MyUDAF.cc](../../../../cpp/velox/udf/examples/MyUDAF.cc)

## Declaring a UDF/UDAF by name

A `UdfEntry` restates a signature that the registered Velox function has already declared. The two
are written separately and can disagree, and a function can only be called with the combinations the
library thought to list. For a UDAF the intermediate type is restated too, and a wrong one is not
visible until a partial aggregation exchanges a state the other side cannot read.

A function can instead be declared by name alone, leaving its signature where it already is:

```
#include "udf/Udf.h"

const std::string kMyUdfName = "my_udf";

DEFINE_GET_NUM_REGISTRY_UDF { return 1; }

DEFINE_GET_REGISTRY_UDF_ENTRIES { registryUdfEntries[0] = {kMyUdfName.c_str()}; }
```

The UDAF form is the same, using `DEFINE_GET_NUM_REGISTRY_UDAF` and
`DEFINE_GET_REGISTRY_UDAF_ENTRIES` from [Udaf.h](../../cpp/velox/udf/Udaf.h). Either way the library
still registers the function itself through `registerUdf()`, exactly as it does for a `UdfEntry`.

When Gluten plans a call to such a function, it asks Velox to bind the actual argument types against
the signatures the library registered, and takes the return type — and, for a UDAF, the intermediate
type — from the signature that binds.

This is worth doing for any function, and it is the only practical option for one whose signature
carries type variables — `array(T) -> T`, or `(K, V) -> map(K,V)` — where a `UdfEntry` would mean one
entry per type combination.

Notes:

- A `UdfEntry` wins over a by-name declaration of the same name, so a library can pin one call shape
  by hand and leave the rest to Velox.
- Binding is exact first. Where nothing matches as it stands, an argument may be widened to reach
  a signature, including the concrete positions of a partly generic one such as
  `map(K,V), bigint -> bigint`. The widening is applied as a Spark `Cast`. Note that Spark itself
  never coerces a Gluten UDF call: `UDFExpression` does not implement `ExpectsInputTypes`, so
  nothing in the analyzer inserts a cast and Gluten does it or nobody does.
- Widening follows Hive's implicit conversions, and only where Hive itself resolves an overload.
  Which regime applies depends on what the native function is standing in for:

  | The call Gluten is replacing | Binding |
  | --- | --- |
  | `HiveSimpleUDF` | Hive's implicit conversions |
  | old-style `UDAF`, wrapped by Spark in a `GenericUDAFBridge` | Hive's implicit conversions |
  | `HiveGenericUDF`, `HiveGenericUDTF` | exact |
  | `HiveUDAFFunction` over an `AbstractGenericUDAFResolver` | exact |
  | a function called by its own name | exact |

  The two on the left of the first group are the cases where Hive picks an `evaluate` or `iterate`
  method, using those conversions to do it. Everything else is handed the actual
  `ObjectInspector`s and decides for itself, so there is no conversion of Hive's to reproduce — and
  a function called by its own name stands in for nothing at all. Like Hive, only primitives are
  widened; `array(int)` will not bind `array(bigint)`.
- Decimals are carried back to the JVM with their precision and scale, as a return type, an
  intermediate type or a coercion target. Hive ranks decimal between `bigint` and `float`, so an
  integer widens into a decimal argument when the decimal has room for every value of it: `int`
  needs ten integral digits and `bigint` nineteen, so an `int` binds `decimal(12, 2)` and a
  `bigint` does not. A decimal widens on to `float`, `double` and `string`. Hive's `string` to
  `decimal` is not one of its implicit conversions, so it is not one here either.
- `udfAllowTypeConversion` does not apply here. It gates a stated `UdfEntry`, which the library
  opted into by writing a signature down; a by-name declaration states none, so the rules follow
  from what the call is standing in for.
- Where two signatures are reachable at the same cost, neither is chosen and the call falls back
  rather than a widening being guessed.
- A call that binds to no signature falls back to the JVM, the same as an unmatched `UdfEntry`.
- A UDAF must be registered with Velox companion functions to survive a grouped aggregation. This
  is not specific to declaring by name — it is how Gluten has resolved aggregate names since
  [#11931](https://github.com/apache/gluten/pull/11931) — but it is easy to hit while writing one.
  When an aggregate splits into partial and final stages the plan validator looks up
  `<name>_partial` and `<name>_merge_extract`, and without them the aggregate falls back to the JVM
  even though its types resolve.
- Every type combination the Velox signature admits becomes offloadable. Where a list of `UdfEntry`
  signatures doubles as an allowlist, a by-name declaration delegates that entirely to the
  constraints declared in the Velox signature.

`myudf_map_cardinality` in [MyUDF.cc](../../cpp/velox/udf/examples/MyUDF.cc) and
`myudaf_arbitrary` in [MyUDAF.cc](../../cpp/velox/udf/examples/MyUDAF.cc) are working examples.

## Using UDF/UDAF in Gluten

Gluten loads the UDF libraries at runtime. You can upload UDF libraries via `--files` or `--archives`, and configure the library paths using the provided Spark configuration, which accepts comma separated list of library paths.

Note if running on Yarn client mode, the uploaded files are not reachable on driver side. Users should copy those files to somewhere reachable for driver and set `spark.gluten.sql.columnar.backend.velox.driver.udfLibraryPaths`.
This configuration is also useful when the `udfLibraryPaths` is different between driver side and executor side.

- Use the `--files` option to upload a library and configure its relative path

```shell
--files /path/to/gluten/cpp/build/velox/udf/examples/libmyudf.so
--conf spark.gluten.sql.columnar.backend.velox.udfLibraryPaths=libmyudf.so
# Needed for Yarn client mode
--conf spark.gluten.sql.columnar.backend.velox.driver.udfLibraryPaths=file:///path/to/gluten/cpp/build/velox/udf/examples/libmyudf.so
```

- Use the `--archives` option to upload an archive and configure its relative path

```shell
--archives /path/to/udf_archives.zip#udf_archives
--conf spark.gluten.sql.columnar.backend.velox.udfLibraryPaths=udf_archives
# Needed for Yarn client mode
--conf spark.gluten.sql.columnar.backend.velox.driver.udfLibraryPaths=file:///path/to/udf_archives.zip
```

- Configure URI

You can also specify the local or HDFS URIs to the UDF libraries or archives. Local URIs should exist on driver and every worker nodes.

```shell
--conf spark.gluten.sql.columnar.backend.velox.udfLibraryPaths=file:///path/to/library_or_archive
```

## Try the example

We provided Velox UDF examples in file [MyUDF.cc](../../../../cpp/velox/udf/examples/MyUDF.cc) and UDAF examples in file [MyUDAF.cc](../../../../cpp/velox/udf/examples/MyUDAF.cc).
You need to build the gluten project with `--build_example=ON` to get the example libraries.

```shell
./dev/buildbundle-veloxbe.sh --build_examples=ON
```

Then, you can find the example libraries at /path/to/gluten/cpp/build/velox/udf/examples/

Start spark-shell or spark-sql with below configuration

```shell
# Use the `--files` option to upload a library and configure its relative path
--files /path/to/gluten/cpp/build/velox/udf/examples/libmyudf.so
--conf spark.gluten.sql.columnar.backend.velox.udfLibraryPaths=libmyudf.so
```

or

```shell
# Only configure URI
--conf spark.gluten.sql.columnar.backend.velox.udfLibraryPaths=file:///path/to/gluten/cpp/build/velox/udf/examples/libmyudf.so
```

Start `spark-sql` and run query. You need to add jar "spark-hive_2.12-<spark.version>-tests.jar" to the classpath for hive udf `org.apache.spark.sql.hive.execution.UDFStringString`

```
spark-sql (default)> create table tbl as select * from values ('hello');
Time taken: 3.656 seconds
spark-sql (default)> CREATE TEMPORARY FUNCTION hive_string_string AS 'org.apache.spark.sql.hive.execution.UDFStringString';
Time taken: 0.047 seconds
spark-sql (default)> select hive_string_string(col1, 'world') from tbl;
hello world
Time taken: 1.217 seconds, Fetched 1 row(s)
```

You can verify the offload with "explain".
```
spark-sql (default)> explain select hive_string_string(col1, 'world') from tbl;
VeloxColumnarToRow
+- ^(2) ProjectExecTransformer [HiveSimpleUDF#org.apache.spark.sql.hive.execution.UDFStringString(col1#11,world) AS hive_string_string(col1, world)#12]
   +- ^(2) InputIteratorTransformer[col1#11]
      +- RowToVeloxColumnar
         +- Scan hive spark_catalog.default.tbl [col1#11], HiveTableRelation [`spark_catalog`.`default`.`tbl`, org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe, Data Cols: [col1#11], Partition Cols: []]
```

## Natively Only UDF Registration

This is an alternative to the registration described above, for a UDF that is implemented only in Velox and has no Java counterpart.

This is off by default. Set `spark.gluten.sql.columnar.backend.velox.nativeUDF.bypassRegistration=true` to turn it on.

Once enabled, a UDF whose registered name contains no dot is added to the session's function registry under that name, provided the name is not already a Spark built-in and no other loaded UDF differs from it only in case. It needs no matching Hive UDF class, no jar on the classpath, and no `CREATE TEMPORARY FUNCTION` — register it under a name with no dot, such as `my_udf`, and call it directly:

```
spark-sql (default)> select my_udf(col1) from tbl;
```

**There is no fallback with this method.** A name registered this way has no Java implementation behind it, so a query that Gluten cannot offload fails instead of falling back to the JVM. Use the registration described above whenever the fallback path is required.

## Configurations

| Parameters                                                     | Description                                                                                                 |
|----------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------|
| spark.gluten.sql.columnar.backend.velox.udfLibraryPaths        | Path to the udf/udaf libraries.                                                                             |
| spark.gluten.sql.columnar.backend.velox.driver.udfLibraryPaths | Path to the udf/udaf libraries on driver node. Only applicable on yarn-client mode.                         |
| spark.gluten.sql.columnar.backend.velox.udfAllowTypeConversion | Whether to inject possible `cast` to convert mismatched data types from input to one registered signatures. |
| spark.gluten.sql.columnar.backend.velox.nativeUDF.bypassRegistration | Call a UDF by the name it was registered with, without writing a Java class for it. There is then no Java version to fall back to, so a query Gluten cannot run natively will fail. Defaults to `false`. |

# Pandas UDFs (a.k.a. Vectorized UDFs)

## Introduction

Pandas UDFs are user defined functions that are executed by Spark using Arrow to transfer data and Pandas to work with the data, which allows vectorized operations. A Pandas UDF is defined using the pandas_udf() as a decorator or to wrap the function, and no additional configuration is required.
A Pandas UDF behaves as a regular PySpark function API in general. For more details, you can refer [doc](https://spark.apache.org/docs/latest/api/python/user_guide/sql/arrow_pandas.html).

## Using Pandas UDFs in Gluten with Velox Backend

Similar as in vanilla Spark, user needs to set up pyspark/arrow dependencies properly first. You may can refer following steps:

```
pip3 install pyspark==$SPARK_VERSION cython
pip3 install pandas pyarrow
```

Gluten provides a config to control enable `ColumnarArrowEvalPython` or not, with `true` as default.

```
spark.gluten.sql.columnar.arrowUdf
```

Then take following `PySpark` code for example:

```
from pyspark.sql.functions import pandas_udf, PandasUDFType
import pyspark.sql.functions as F
import os
@pandas_udf('long')
def pandas_plus_one(v):
    return (v + 1)
df = spark.read.orc("path_to_file").select("quantity").withColumn("processed_quantity", pandas_plus_one("quantity")).select("quantity")
```

The expected physical plan will be:

```
== Physical Plan ==
VeloxColumnarToRowExec
+- ^(2) ProjectExecTransformer [pythonUDF0#45L AS processed_quantity#41L]
   +- ^(2) InputIteratorTransformer[quantity#2L, pythonUDF0#45L]
      +- ^(2) InputAdapter
         +- ^(2) ColumnarArrowEvalPython [pandas_plus_one(quantity#2L)#40L], [pythonUDF0#45L], 200
            +- ^(1) NativeFileScan orc [quantity#2L] Batched: true, DataFilters: [], Format: ORC, Location: InMemoryFileIndex(1 paths)[file:/***], PartitionFilters: [], PushedFilters: [], ReadSchema: struct<quantity:bigint>
```
