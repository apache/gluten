---
layout: page
title: Scalar Expression Benchmark
nav_order: 19
parent: Developer Overview
---

# Scalar Expression Benchmark

The scalar expression benchmark compares Spark JVM and Gluten Velox evaluation of one SQL
expression over generated inputs. It is a local execution-path microbenchmark: it does not run a
Spark query, and it is not a bare native function loop. Use it to explain how an expression and its
input characteristics, such as string width or null frequency, affect performance. It does not
replace end-to-end query benchmarks.

The sources are in
`backends-velox/src/test/scala/org/apache/spark/sql/execution/benchmark/expression/`, and the cases
are in `backends-velox/src/test/resources/expression-benchmark/cases/`.

## What is measured

Both engines start from the same analyzed expression. Runtime replacements, the current
time/catalog and constant folding are resolved once before evaluation.

- **Spark JVM:** generated code evaluates the expression over prepared `UnsafeRow`s. Each result
  is passed to a compiler blackhole, so it is neither boxed nor written to an output row.
- **Gluten Velox:** the expression is converted with Gluten's production expression converter and
  must pass the standalone native expression validator. This checks expression support, not
  production planner or projection offload eligibility. Inputs are converted to Velox batches and
  prepared once. Each iteration evaluates every prepared batch through JNI and releases the result,
  so native timings include JNI and result-ownership costs.

Input generation, conversion, preparation and compilation are outside the measured iterations.
Cross-batch expression memoization is disabled by default so repeated iterations measure the
function rather than cached dictionary results; `--memoization` keeps Velox's default behavior.
A case unsupported by the standalone scalar evaluator is reported as `UNSUPPORTED` and is not
timed.

Timed runs do not check results. Correctness is qualified separately by
`ScalarExpressionCorrectnessSuite`, which runs every registered case through both engines and
compares the results over several batches, including a partial final batch.

## Run

Build the native libraries first. Then qualify the cases:

```bash
./dev/run-scala-test.sh -Pjava-17,spark-3.5,scala-2.12,backends-velox -pl backends-velox \
  -s org.apache.spark.sql.execution.benchmark.expression.ScalarExpressionCorrectnessSuite \
  -s org.apache.spark.sql.execution.benchmark.expression.CatalogSuite
```

Timed runs require JDK 17 or later, because the JVM blackhole relies on HotSpot's `blackhole`
compile command. Run `ExpressionBenchmark` from the test classpath with Gluten's test JVM
arguments and the blackhole options below. The command retrieves `extraJavaTestArgs` from the
active Maven profiles and expands them into an argument array:

For example, after `./build/mvn -Pjava-17,spark-3.5,scala-2.12,backends-velox -pl backends-velox -am
install -DskipTests`:

```bash
PROFILES=-Pjava-17,spark-3.5,scala-2.12,backends-velox
./build/mvn $PROFILES -pl backends-velox dependency:build-classpath -DincludeScope=test \
  -Dmdep.outputFile=/tmp/expression-benchmark.classpath
TARGET=backends-velox/target/scala-2.12
GLUTEN_TEST_JVM_ARGS="$(
  ./build/mvn "$PROFILES" help:evaluate -Dexpression=extraJavaTestArgs -q -DforceStdout |
    tr '\n' ' '
)"
read -r -a GLUTEN_TEST_JVM_ARGS <<< "$GLUTEN_TEST_JVM_ARGS"
java "${GLUTEN_TEST_JVM_ARGS[@]}" -XX:+UnlockExperimentalVMOptions \
  -XX:CompileCommand=blackhole,org.apache.spark.sql.execution.benchmark.expression.BenchmarkBlackhole::consume \
  -cp "$TARGET/test-classes:$TARGET/classes:$(cat /tmp/expression-benchmark.classpath)" \
  org.apache.spark.sql.execution.benchmark.expression.ExpressionBenchmark --cases rtrim/nulls
```

Each invocation measures exactly one case. Run cases in separate JVMs so other generated
`SpecificPredicate` classes cannot change the HotSpot profile at the shared `jvm.eval` call site.
Each JVM gets a unique results-file suffix, so repeated cases and runs do not overwrite earlier
results.
The benchmark invalidates cached ASCII metadata on native string inputs before each timed
evaluation, matching fresh production batches rather than allowing warmup to skip the scan. The
reset runs in per-iteration setup outside the measured interval; the string scan remains timed.

For a short timed smoke run, select one case, reduce the input, and keep the warmup and measurement
windows short:

```bash
java "${GLUTEN_TEST_JVM_ARGS[@]}" -XX:+UnlockExperimentalVMOptions \
  -XX:CompileCommand=blackhole,org.apache.spark.sql.execution.benchmark.expression.BenchmarkBlackhole::consume \
  -cp "$TARGET/test-classes:$TARGET/classes:$(cat /tmp/expression-benchmark.classpath)" \
  org.apache.spark.sql.execution.benchmark.expression.ExpressionBenchmark \
  --cases abs/int-nulls --rows 1024 --batch-size 256 \
  --iterations 1 --warmup-seconds 1 --measurement-seconds 1
```

Confirm the output contains both `Spark JVM` and `Gluten Velox` measurements for each selected
case; this exercises the same no-collector JVM codegen path used by timing.

Options:

| Option | Default | Meaning |
| --- | --- | --- |
| `--list` | | Print the registered cases. |
| `--cases` | | A case ID, for example `rtrim/nulls`. Run each case in a separate JVM invocation. |
| `--rows` | 1000000 | Input rows per iteration. |
| `--batch-size` | 4096 | Rows per native input batch. |
| `--seed` | 0 | Input generator seed. |
| `--iterations` | 3 | Minimum measured iterations per engine. |
| `--warmup-seconds` | 2 | Warmup time per engine. |
| `--measurement-seconds` | 5 | Minimum measured time per engine. |
| `--memoization` | off | Keep Velox cross-batch expression memoization enabled. |

Results use Spark's benchmark report format. Run settings and unsupported-case notices are included
in the results file. If every selected case is unsupported, the process exits with an error instead
of reporting a successful run with no measurements. Set `SPARK_GENERATE_BENCHMARK_FILES=1` to write
results to a file. For performance claims, use repeated runs without profilers, record the source
revisions and build configuration, and qualify the same cases with the correctness suite.

## Add a case

Add a row to the function's Markdown file, or add a file and list it in `index.txt`. Each file has
one table:

```markdown
| case | inputs | expression | description |
| --- | --- | --- | --- |
| trailing-spaces | `s = string(length = 16, trailingSpaces = 4)` | `rtrim(s)` | 12 bytes and 4 spaces. |
```

`inputs` binds columns with `name = generator(argument = value, ...)`, separated by `;`, or `none`.
The available generators are:

| Generator | Arguments | Values |
| --- | --- | --- |
| `long()` | `nullPercent` | Signed BIGINT values below 1e9 in magnitude. |
| `int()` | `nullPercent` | Signed INT values below 1e6 in magnitude. |
| `double()` | `nullPercent` | Signed DOUBLE values below 1e6 in magnitude. |
| `date()` | `nullPercent` | Dates from 2020 to 2029. |
| `string()` | `length` (16), `trailingSpaces` (0), `nullPercent` | Lowercase hexadecimal ASCII. |

Values are deterministic for a given seed, column position and row. Every registered case must
pass `ScalarExpressionCorrectnessSuite`.

## Current limitations

- Only deterministic scalar expressions are supported. Aggregates, windows, generators and
  subqueries are rejected.
- Inputs are generated in memory. Heap admission assumes uncompressed object references; the
  conversion buffer is sized from serialized rows. Oversized requests fail before allocation
  instead of being reduced. At most 4096 native input batches are retained per case; increase
  `--batch-size` or lower `--rows` to stay within the limit.
- Native timings cover expression evaluation only, not a full Gluten pipeline with scans,
  projections around the expression, or columnar-to-row conversion.
