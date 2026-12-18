---
layout: page
title: Velox RPC functions
nav_order: 23
parent: Developer Overview
---

# Velox RPC functions

Velox RPC functions (`AsyncRPCFunction`, registered in `AsyncRPCFunctionRegistry`) call a remote
service for each row or batch of rows, with asynchronous dispatch, admission control and
congestion control in Velox's `RPCOperator`. Gluten loads libraries of such functions into the
driver and every executor, and runs a Substrait `RPCRel` as one native `RPCOperator`.
Velox's guide [How to add an async RPC function](https://velox-lib.io/docs/develop/async-rpc-functions.html)
describes the function interface and the operator. Unlike a [UDF library](VeloxUDF.md), whose
functions run as ordinary native scalar functions, an RPC function runs in an operator of its own.

## Loading RPC function libraries

The prefix is `spark.gluten.sql.columnar.backend.velox.`.

| Key | Default | Meaning |
|---|---|---|
| `rpcLibraryPaths` | unset | Comma-separated RPC function libraries, in load order: names shipped with `--files`/`--archives`, or URIs such as `file:///abs/libmyrpc.so`. Loaded on the driver and on every executor with `RTLD_NOW \| RTLD_GLOBAL`; `registerExtensions()` is called if the library has it. |
| `driver.rpcLibraryPaths` | `rpcLibraryPaths` | Driver-side paths (YARN client mode). |

A library that cannot be loaded, or whose `registerExtensions()` throws, fails the backend's
initialization with the error.

## The `RPCRel` relation

`RPCRel` (`Rel.rpc`, a Gluten-local relation) calls an RPC function on each input row and appends
its result as the last column. Its fields are `input`, `function_name`, `arguments` (input columns
or literals; a projection below it computes anything else), `output_type`, `streaming_mode`
(`PER_ROW` or `BATCH`; unspecified is `PER_ROW`) and `dispatch_batch_size` (rows per request in
`BATCH` mode; `0` sends the task's whole input as one batch).

It is converted to Velox's `RPCNode`, built with Velox's inline execution phase; Velox's deferred
RPC execution is not used. Native validation refuses a function that is not registered, an
argument that is neither an input column nor a literal, a negative `dispatch_batch_size`, and a
call that no signature of the function binds to `output_type`.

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
