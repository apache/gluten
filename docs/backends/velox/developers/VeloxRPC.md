---
layout: page
title: Velox RPC functions
nav_order: 23
parent: Developer Overview
---

# Velox RPC functions in Spark SQL

Velox RPC functions (`AsyncRPCFunction`, registered in `AsyncRPCFunctionRegistry`) call a remote
service for each row or batch of rows, with asynchronous dispatch, admission control and
congestion control in Velox's `RPCOperator`. Gluten loads libraries of such functions, makes
their functions callable by name in Spark SQL, and runs each call as one native `RPCOperator`.
Velox's guide [How to add an async RPC function](https://velox-lib.io/docs/develop/async-rpc-functions.html)
describes the function interface and the operator. Unlike a [UDF library](VeloxUDF.md), whose
functions run as ordinary native scalar functions, an RPC function runs in an operator of its own.

## Build

The native side is always built. The Spark side is in `backends-velox/src-rpc`, enabled by the
Maven profile `rpc`:

```bash
./build/mvn clean install -Pspark-3.5 -Pjava-17 -Pbackends-velox -Prpc -DskipTests
```

## Configuration

The prefix is `spark.gluten.sql.columnar.backend.velox.`.

| Key | Default | Meaning |
|---|---|---|
| `rpcLibraryPaths` | unset | Comma-separated RPC function libraries, in load order: names shipped with `--files`/`--archives`, or URIs such as `file:///abs/libmyrpc.so`. Loaded on the driver and on every executor with `RTLD_NOW \| RTLD_GLOBAL`; `registerExtensions()` is called if the library has it. |
| `driver.rpcLibraryPaths` | `rpcLibraryPaths` | Driver-side paths (YARN client mode). |
| `rpc.streamingMode` | `PER_ROW` | `PER_ROW` or `BATCH`, for calls that do not choose. |
| `rpc.dispatchBatchSize` | `0` | Rows per batch in `BATCH` mode; `0` sends the task's whole input as one batch. |
| `rpc.allowScalarFallback` | `false` | Lets a call the RPC operator cannot serve run as the native scalar function of the same name. |
| `rpc.congestion.*`, `rpc.ratelimiter.*` | Velox defaults | Passed to Velox's `rpc.*` [query configs](https://velox-lib.io/docs/configs.html). |

The rate limiter of an admission key is configured by the first query that reaches it in an
executor process; later queries cannot change it. Set `spark.speculation=false`: a speculative or
retried task sends its requests again.

### ANSI mode

With `spark.sql.ansi.enabled=true` (Spark 4's default) and `spark.gluten.sql.ansiFallback.enabled`
at its default, `true`, Gluten runs the whole query in vanilla Spark. An RPC call has no JVM
implementation, so such a query fails, and the error names the two ways out:

- `spark.gluten.sql.ansiFallback.enabled=false` runs the query natively with ANSI semantics. The
  RPC calls run in their operator, and Velox raises the ANSI errors of the native expressions
  around them (an overflowing cast, say).
- `spark.sql.ansi.enabled=false` turns ANSI mode off.

Gluten's ANSI CI job runs with `spark.gluten.sql.ansiFallback.enabled=false`.

## Planning

At driver start, the Velox backend sends the signatures of every registered RPC function to the
JVM. A signature with type variables is sent with its arity, its return type and the concrete
argument types; signatures whose return type is a type variable are skipped. Names with a dot,
names of Spark built-ins and names that differ only in case are not registered.

A call resolves to an `RPCFunctionCall` (nondeterministic, so Spark neither merges two calls nor
moves one across a join), with the return type of the first signature of that arity. Then:

1. `NormalizeRPCPositions` (post-hoc resolution) moves calls out of aggregate-function arguments
   into a projection below the aggregate, and the RPC conjuncts of an inner or cross join
   condition into a filter above the join. A call in any other join condition fails analysis.
2. `PushDownPastRPC` (optimizer) pushes deterministic conjuncts that do not read an RPC result
   below a projection holding RPC calls; and, for a filter that calls an RPC function itself,
   evaluates its deterministic, call-free conjuncts first, in a filter below.
3. `ExtractRPCCalls` (pre-CBO) gives each call its own `RPCEval` node, whose arguments are
   attributes or literals of a projection below it. Inner calls go first; equal calls are not
   merged. A call inside a lambda function stays where it is. A call that reads a column its
   operator's input lacks fails analysis; in Spark 3.5 that is a call in a correlated `EXISTS` or
   `IN` subquery, which decorrelation turns into a semi or anti join condition.
   `PushLimitBelowRPC` (pre-CBO, after it) pushes a `LocalLimit` below the calls of a projection,
   as Spark's `LimitPushDown` does for Python UDFs: an `RPCEval` returns a row per input row.
4. `RPCEval` is planned as `RPCEvalExec` and offloaded to `RPCEvalExecTransformer`, which emits a
   Substrait `RPCRel` (`input`, `function_name`, `arguments`, `output_type`, `streaming_mode`,
   `dispatch_batch_size`). The driver validates it natively: the function must be registered and
   one of its signatures must bind the argument types exactly and return `output_type`. The
   `RPCNode` is built with Velox's inline execution phase; Velox's deferred RPC execution is not
   used.
5. A query fails if a call is left in a plan node that runs in vanilla Spark.
6. `KeepLimitInRPCStage` (post-transform): Spark plans a top-level `LIMIT n` as a collect limit,
   which has no native counterpart in the stage. Above a native stage that runs an RPC operator, a
   native limit of `n` (plus the offset) is added under it, so that a library can read the limit
   from the task's plan (to stop asking about rows no one will read). It returns the same rows.
7. `ShuffleRPCResultsBeforeRangeExchange` (query-stage preparation, and pre-transform without AQE):
   a range exchange (global `ORDER BY`) samples its input in a job of its own, which would run
   the RPC calls below it a second time. A round-robin exchange is put under it, so the calls run
   once and both the sampling and the range shuffle read their results.

A call left inside a lambda runs as a scalar function of the same name, which the library must
register with Velox's function registry, if `rpc.allowScalarFallback` is true.

## Supported positions

| Position | How the call runs |
|---|---|
| `SELECT` list, `WHERE`, nested in built-in functions, nested in another RPC call | RPC operator, one per call |
| Aggregate-function argument or `FILTER`, `GROUP BY` expression, result over groups | RPC operator, in a projection below or above the aggregate |
| Window-function argument, partition or order expression | RPC operator (Spark pre-projects it) |
| Inner or cross join condition, or `WHERE` over a join | RPC operator, in a filter above the join |
| Lambda body | Native scalar function, with `rpc.allowScalarFallback=true` |
| Left, right, full outer, semi or anti join condition; correlated subquery | Fails analysis |

## Output order

In `PER_ROW` mode the operator emits rows as their requests complete, so `RPCEvalExecTransformer`
reports no output ordering.

## Metrics

The `RPCEvalExecTransformer` node shows the operator's output rows and time, and its runtime
counters: requests dispatched, responses received, errors, retries, peak in-flight requests, the
final congestion window, round-trip times and the rate-limiter settings. A counter is summed over
tasks; a per-task maximum (peak, window, limiter setting) is also added up over tasks.

Every other runtime stat of the operator, including the stats the function itself reports, is
summed over tasks by name in the accumulator `RPCEvalExecTransformer.runtimeStats`
(`Map[String, Long]`), which the Spark UI lists as `rpcRuntimeStats`.

## Writing an RPC function library

`cpp/velox/tests/RpcDemoPluginRegistration.cc` (built as `librpc_demo_plugin.so` with
`--build_tests=ON`) is a small library that the tests load.

- Register functions with `VELOX_REGISTER_RPC_FUNCTION` or in `extern "C" void registerExtensions()`.
- Link against Gluten's `libvelox.so` (`DT_NEEDED`), as a UDF library does, to share its folly and
  Velox registries; never link a second copy of folly.
- A library linked with `-static-libgcc` has its own unwinder, and an exception that unwinds
  through its frames before it has thrown once aborts the process. Throw and catch one exception
  at the start of `registerExtensions()`.
- A function that does not implement `accumulateBatch`/`flushBatch` fails in `BATCH` mode, and
  one that does not implement `dispatchPerRow` fails in `PER_ROW` mode.
