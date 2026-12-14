# Native Spark Python UDF support (Velox backend)

## Summary

Plain (non-vectorized) Spark Python UDFs currently fall back to vanilla Spark in Gluten: the
row-based `BatchEvalPythonExec` is offloaded only through `EvalPythonExecTransformer`, which can
express a UDF in Substrait only when it is registered in `UDFMappings`, so an ordinary `@udf`
Python function runs off-heap on the JVM.

This change evaluates plain Python UDFs **natively in Velox**, on top of the Velox `PythonCall`
operator added in [facebookincubator/velox#20713](https://github.com/facebookincubator/velox/pull/20713)
(`core::PythonCallNode` + `exec::PythonCall`). Velox runs each UDF in a per-driver Python worker
process and exchanges Arrow batches with it; PySpark's plain `PythonUDF.command` (a pickle of
`(function, returnType)`) is passed to the worker unchanged, so no Python runs on the JVM side.

Scope of this first cut: `PythonEvalType.SQL_BATCHED_UDF` only (the `BatchEvalPythonExec` operator).
Arrow/Pandas UDFs keep their existing `ColumnarArrowEvalPythonExec` path. Off by default.

## Configuration

| Config | Default | Meaning |
| --- | --- | --- |
| `spark.gluten.sql.columnar.python.udf.native.enabled` | `false` | Enable the native path. |
| `spark.gluten.sql.columnar.python.udf.native.environmentUri` | `""` | Python environment URI, e.g. `file:///usr/bin/python3`. Empty disables the path. |
| `spark.gluten.sql.columnar.python.udf.native.pythonVersion` | `""` | Python `major.minor` the UDFs were pickled with, e.g. `3.12`. Must match the interpreter. |

The interpreter must be Python 3.10+ with `pyarrow` importable (and `pyspark` for UDFs with struct
arguments). When the feature is off, the environment is unset, or a plan is not supported, the node
falls back to vanilla Spark exactly as before.

## Design

### Carrier

Plain Python UDFs cannot be expressed as ordinary Substrait expressions, so the UDF metadata is
carried out-of-band in a new protobuf message packed into the `ProjectRel`'s
`advanced_extension.enhancement` — the same mechanism `RequiredSubfieldsExtension` and
`IcebergReadExtension` use.

`backends-velox/.../proto/PythonUdfExtension.proto`:

```
message PythonUdfExtension {
  message PythonUdf {
    string name = 1;            // for Velox error messages
    bytes  command = 2;         // PySpark PythonUDF.command, passed to the worker unchanged
    bool   deterministic = 3;
    bytes  result_type = 4;     // serialized substrait.Type (keeps this proto import-free)
    repeated int32 arg_indices = 5; // source-column positions of the UDF arguments
  }
  string environment_uri = 1;
  string python_version = 2;
  int32  eval_type = 3;         // SQL_BATCHED_UDF (100)
  repeated PythonUdf udfs = 4;
}
```

### Scala (plan build)

- `BatchEvalPythonExecTransformer` (new, Velox) serializes the UDFs into `PythonUdfExtension`,
  packs it as the `ProjectRel` enhancement, and emits pass-through selections for the source
  columns. Output is `child.output ++ resultAttrs`, matching `BatchEvalPythonExec`.
- Offload is routed through a new `SparkPlanExecApi.genBatchEvalPythonExecTransformer` hook, whose
  default keeps the existing `EvalPythonExecTransformer` behavior (so ClickHouse and the disabled
  Velox path are unchanged); `VeloxSparkPlanExecApi` overrides it to use the native transformer when
  the feature is enabled.
- `PullOutPreProject` now pulls non-trivial UDF arguments of a `BatchEvalPythonExec` into a child
  `ProjectExec` (gated on the config), so every argument reaching the native node is a plain column
  reference — the Velox `PythonCallNode` requires call arguments to be field accesses / constants /
  nested Python calls.
- Validation requires: feature enabled, environment URI and Python version set, every UDF scalar and
  of `SQL_BATCHED_UDF` type, and every argument a child column reference. Failing any of these falls
  back to vanilla Spark.

### C++ (plan conversion)

- `SubstraitToVeloxPlanConverter::toVeloxPlan(ProjectRel)` detects the `PythonUdfExtension`
  enhancement and delegates to `toVeloxPythonCallPlan`, which builds a `core::PythonCallNode`:
  one `CallTypedExpr` per UDF (arguments are `FieldAccessTypedExpr` of the source columns named by
  `arg_indices`), the pickled `command` as the function's code, and an output row type of the source
  columns followed by the UDF result columns.
- `WholeStageResultIterator::createNewVeloxQueryCtx` registers a `FileEnvironmentResolver` (scheme
  `file://`) in the `PythonEnvironmentResolvers` registry on the `QueryCtx`, which the operator reads
  to start its worker.
- `SubstraitToVeloxPlanValidator::validate(ProjectRel)` short-circuits the Python carrier: accepted
  when Velox is built with the operator, rejected (falls back) otherwise.
- All of the above operator-facing code is guarded by `VELOX_ENABLE_PYTHON_CALL`. The proto headers
  and the `enhancement().Is<...>()` detection are unconditional, so a build without the operator
  fails a Python-UDF plan with a clear message instead of mis-building a `ProjectNode`.

### Build wiring

- `ep/build-velox/src/build-velox.sh` adds `-DVELOX_ENABLE_PYTHON_CALL=ON` so the operator is folded
  into the mono `libvelox`.
- `cpp/velox/CMakeLists.txt` propagates `VELOX_ENABLE_PYTHON_CALL` from the Velox CMake cache to
  `gluten_velox_impl` (mirroring `VELOX_ENABLE_PARQUET`), so the `#ifdef`-guarded code compiles
  exactly when the operator is present.
- The Velox side requires a Velox that contains velox#20677 (the Python worker) and velox#20713
  (`PythonCallNode` and the `PythonCall` operator).

## Supported Spark versions

The transformer extends the per-version `EvalPythonExecBase` shim, exactly like the existing
`EvalPythonExecTransformer`, so it covers the same versions (Spark 3.4 / 3.5 / 4.0 / 4.1 / 4.2) with
no per-shim code. `PythonUDF` (`name`/`func`/`dataType`/`children`/`evalType`/`udfDeterministic`) and
`PythonFunction.command: Seq[Byte]` are stable across these versions.

## Testing

`NativeBatchEvalPythonExecSuite` (backends-velox) asserts that a plain Python UDF offloads to a
`BatchEvalPythonExecTransformer` (not a fallback), covers the pre-projected non-column-argument case,
and checks that an unset environment falls back. It is skipped when the test Python environment is
unavailable.

## Temporary Velox worker perf patch

`ep/build-velox/src/velox-python-worker-perf.patch` backports velox-foundation/velox#21150 to the
Velox Python worker: it checks a batch for unconvertible arguments once instead of per row and calls
the UDF directly in one loop, which cuts the per-row Python overhead and is what makes the native
path beat the fallback for scalar UDFs. It is merged upstream; `get-velox.sh` applies it until the
pinned Velox branch carries it, at which point this patch and its wiring should be removed.

## Status / follow-ups

- Not yet covered: Arrow/Pandas UDFs, chained Python UDFs within one node, and non-`file://`
  environment schemes. These fall back to vanilla Spark.
