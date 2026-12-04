---
layout: page
title: New To Gluten
nav_order: 2
parent: Developer Overview
---

# Guide for New Developers

## Environment

Gluten supports Ubuntu 20.04/22.04, CentOS 8, and MacOS.

### JDK

Gluten supports JDK 8 for Spark 3.4 and 3.5, and also supports JDK 11 and 17 for those
versions.

Note: Starting with Spark 4.0, the minimum required JDK version is 17. JDK 21 and 25 are also
supported for Spark 4.0 and later versions.
We recommend using a higher JDK version now to ease migration when deploying Gluten for Spark 4.0
in the future. In addition, we may upgrade Arrow from 15.0.0 to a newer release, which will require
JDK 11 as the minimum version.

By default, Gluten compiles packages using JDK 8. Enable maven profile by `-Pjava-17`, `-Pjava-21`, `-Pjava-25` or `-Pjava-11` to use the corresponding JDK version, and ensure that the JDK version is available in your environment.

If JDK 11 or a higher version is used, Spark and Arrow require setting the java args `-Dio.netty.tryReflectionSetAccessible=true`, see [SPARK-29924](https://issues.apache.org/jira/browse/SPARK-29924) and [ARROW-6206](https://issues.apache.org/jira/browse/ARROW-6206).

Add the following configs in `spark-defaults.conf`:

```
spark.driver.extraJavaOptions=-Dio.netty.tryReflectionSetAccessible=true
spark.executor.extraJavaOptions=-Dio.netty.tryReflectionSetAccessible=true
```

### Maven

Gluten requires Maven  3.6.3 or above.

`./build/mvn` uses the Maven version pinned in `pom.xml`, downloading it if needed
and retrying transient download failures.

### GCC

Gluten requires GCC 11 or above.

### Dev Container

To skip the manual environment setup, you can develop Gluten inside a pre-built Docker
image using the [Dev Container](https://containers.dev/) configurations under
`.devcontainer/`. See [Dev Containers](./dev-container.md) for configuration,
build and test instructions.

## Development

To debug Java/Scala code, follow the steps in [build-gluten-with-velox-backend](../backends/velox/get-started/Velox.md#build-gluten-with-velox-backend).

To debug C++ code, compile the backend code and gluten C++ code in debug mode.

```bash
## compile Velox backend with benchmark and tests to debug
gluten_home/dev/builddeps-veloxbe.sh --build_tests=ON --build_benchmarks=ON --build_type=Debug
```

Note: To debug the tests under `<gluten_home>/gluten-ut/`, you must compile java code with `-Pspark-ut`.

### Java/scala code development

#### Linux IntelliJ local debug

Install the Linux IntelliJ version, and debug code locally.

- Ask your linux maintainer to install the desktop, and then restart the server.
- If you use Moba-XTerm to connect, you don't need to install x11 server. If you are using another tool, such as putty, follow this guide:
  [X11 Forwarding: Setup Instructions for Linux and Mac](https://www.businessnewsdaily.com/11035-how-to-use-x11-forwarding.html)

- Download [IntelliJ Linux community version](https://www.jetbrains.com/idea/download/?fromIDE=#section=linux) to Linux server.
- Start Idea using the following command:

  `bash <idea_dir>/idea.sh`

#### Set up Gluten project

- Make sure you have compiled Gluten.
- Load the Gluten by **File**->**Open**, select **<gluten_home/pom.xml>**.
- Activate your profiles such as `<backends-velox>`, then **Reload Maven Project** to activate all the needed modules.
- Create breakpoints and debug as you wish. You can use `CTRL+N` to locate a test class to start your test.

#### Java/Scala code style

IntelliJ supports importing settings for Java/Scala code style. You can import [intellij-codestyle.xml](../../dev/intellij-codestyle.xml) to your IDE.
See [IntelliJ guide](https://www.jetbrains.com/help/idea/configuring-code-style.html#import-code-style).

To format Java/Scala code using the [Spotless](https://github.com/diffplug/spotless) plugin, run the following command:

```
./dev/format-scala-code.sh
```

### Java exceptions crossing native code

JNI callbacks must call `checkException(env)` after invoking Java. It throws
`gluten::JavaException`, which owns a shared global reference to the original Java
throwable. `JNI_METHOD_END` restores that same object with JNI `Throw`, retaining
its class, cause, suppressed exceptions, stack trace, and structured Spark error
metadata. Native diagnostic formatting is best-effort after capturing the throwable.
If native carrier construction fails within a guarded JNI entry on the current
thread, `checkException` restores the original throwable before local-reference
cleanup unless a newer Java exception is pending. Without such an entry, it clears
pending JNI state before propagating the native failure so an attached worker can
be reused. Successfully captured carriers remain transferable across threads.
Successful carrier propagation keeps JNI clear until the return boundary restores
the throwable.
Do not replace this carrier with an exception constructed from `what()`.

Same-object preservation applies at the JNI return boundary. Public iterator
`hasNext()`/`next()` may apply existing Java wrappers, usually `GlutenException`;
existing schema-error translation also retains the original as a cause. Inspect
the cause chain rather than assuming a top-level exception class or `SparkThrowable`.
These wrappers catch `Exception`, not every `Throwable`.

Copies and `std::exception_ptr` instances keep the throwable alive until the last
owner releases it. Cleanup uses the current thread's JNI environment and detaches
only threads it attached itself. Failures while describing the captured throwable
do not replace it; if creating its global reference fails within a guarded JNI
entry, the pending Java allocation error is preserved.

`JNI_METHOD_END` also restores carriers inside standard `std::nested_exception`
wrappers. Native errors without registered metadata keep their `GlutenException` fallback.
If carrier restoration leaves no pending Java exception, the boundary attempts
that same fallback using the caught exception's diagnostic. A newer pending Java
exception is left untouched; failure to throw the fallback is logged.

A backend can register a `JniExceptionMetadataRegistration` to describe its own
native errors to Java. The boundary asks the registered providers only when no
Java exception is pending or carried. Providers must not call JNI; they return
the backend's name for the function that failed, the error's reason, its
diagnostic and, if it has one, its Spark error condition (such as
`DIVIDE_BY_ZERO`) as owned strings. The function name can differ from the name of the
Spark expression. If a provider throws, the boundary inspects and releases its
reference to that exception before releasing the registry lock, so destroying a
registration waits for that. A provider that rethrows an exception it still
references, for example through a `std::exception_ptr`, remains responsible for
that reference. After releasing the registry lock, the boundary raises a
`GlutenNativeException` carrying these fields. They pass through as UTF-8 bytes,
so NULs are kept. Backends don't name Java classes: Java code that catches the
`GlutenNativeException`, such as an iterator's `translateException`, chooses the
exception users see. A Java exception raised while creating the
`GlutenNativeException`, such as `OutOfMemoryError`, stays pending. Any other
failure, such as a provider exception of any type, keeps the `GlutenException`
fallback with the original diagnostic.

For every backend, `NativeErrorTranslator` raises the Spark exception for the
conditions `DIVIDE_BY_ZERO`, `REMAINDER_BY_ZERO` and
`INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION`. For the Velox backend,
`VeloxErrorConditionTranslator` raises it for the conditions `ARITHMETIC_OVERFLOW`,
`CANNOT_PARSE_TIMESTAMP`, `DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION`,
`ILLEGAL_DAY_OF_WEEK`, `INVALID_FRACTION_OF_SECOND` and `INVALID_TIMEZONE`. Both use
the condition and message parameters of the running Spark version:

- `CANNOT_PARSE_TIMESTAMP`, `DATETIME_FIELD_OUT_OF_BOUNDS.WITHOUT_SUGGESTION`,
  `ILLEGAL_DAY_OF_WEEK`, `INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION`,
  `INVALID_FRACTION_OF_SECOND` and `INVALID_TIMEZONE` are translated only on Spark
  4.0+, even though Spark 3.x raises some of them.
- `ARITHMETIC_OVERFLOW` is translated on all Spark versions, except for a `TINYINT`
  or `SMALLINT` overflow, which is translated only on Spark 4.0+, and for a `ceil` or
  `floor` overflow of a `DOUBLE`, which is translated only on Spark 4.3+.
- `REMAINDER_BY_ZERO` is raised as `DIVIDE_BY_ZERO` before Spark 4.1, as Spark does.

A native error that is not translated keeps the `GlutenException` fallback.

The Velox JNI input iterator uses `wrapJavaException` for both initial inputs
and inputs added later through `addIteratorSplits`. This preserves the throwable
before the driver, whose generic native-exception handler keeps only the message.
Velox registers how to extract a `VeloxException`'s wrapped cause at backend
initialization. The ordinary `JNI_METHOD_END` handler follows registered and
standard nested causes without a runtime, including when lazy loading fails.
It leaves an already-pending Java exception alone. Native callers still see the
native exception. The runtime/system wrapper prevents TRY expressions from suppressing
failed Java callbacks. Unwrapping a Java cause is separate from describing a
[native cast failure](#native-velox-cast-failures).
Preserving the throwable does not merge Java and C++ frames into a hybrid stack
trace (see [#9642](https://github.com/apache/gluten/issues/9642)).
When a wrapped Java exception ends a Velox task, `WholeStageResultIterator` logs
the operator context Velox recorded in the wrapper, since the restored Java
throwable does not carry it.

Velox also wraps Java `reserve` and `unreserve` failures at the JNI allocation
listener for task and global memory managers. Velox plan and expression
validation propagate Java reservation failures instead of treating the plan or
expression as unsupported. Shared memory accounting is unchanged.

`gluten-arrow/src/test/java/org/apache/gluten/jni/JavaExceptionJniTest.java` runs
these cases through JUnit and Maven Surefire without starting Spark or a backend.
After configuring the native core, build its test-only bridge with
`cmake --build cpp/build --target java_exception_jni_test`, then run
`./build/mvn test -pl gluten-arrow -Pbackends-velox -Pspark-3.5 -Pjava-17 -Pjni-test`.
The explicit `jni-test` profile requires the bridge in `cpp/build/test-libs`;
a missing library fails the tests rather than skipping them. The existing
`cpp-test-udf-test` CI job builds the bridge locally and enables this profile in
its Java 17 Maven step. No separate test artifact is needed, and the bridge is
neither installed nor bundled in production jars.

`GlutenDeltaNativeConstraintSuite` checks CHECK, NOT NULL, and replaceWhere violations
through native writes, including partitioned writes. It requires the original Delta
exception type and compares structured metadata with the JVM writer, including the
replaceWhere invariant-violation cause, then verifies that a rejected write leaves
the Delta version, active files, and rows unchanged.
Successful writes are checked through Parquet footers so JVM fallback cannot make
the native-path regression pass unnoticed.

### Native Velox cast failures

Native C++ iterators throw the original Velox error, even when a JVM is loaded.
Velox registers a `JniExceptionMetadataRegistration` provider (see
[Java exceptions crossing native code](#java-exceptions-crossing-native-code))
for `USER` / `INVALID_ARGUMENT` errors whose reason starts with `Cannot cast `
and that `ExpressionExceptionProperties` attribute to a built-in `cast`. The
JNI boundary reports these as `GlutenNativeException` with function name `cast`.
If a field contains a NUL, the diagnostic is built from Velox's length-aware
fields and original captured stack rather than the NUL-terminated `what()` string.

`NativeErrorTranslator` checks the function name before translating numeric
overflow, decimal precision, and string-to-integral failures into Spark exceptions.
The `GlutenNativeException` is kept as the cause. Recognition depends on the
pinned Velox cast-reason grammar, not diagnostic stack traces. Unrecognized types
or reasons and ambiguous unescaped string delimiters keep the original exception.
An out-of-bounds decimal-to-integral cast reports `CAST_OVERFLOW` with the original
decimal type and value. For finite double-to-decimal failures, Gluten reports a
precision error only if the value also fails Spark's precision check after rounding.
For string-to-integral failures, Spark's exact parser checks the reported value
against the target type. If Spark accepts it, the iterator preserves the native
failure rather than reporting `CAST_INVALID_INPUT`. When the optional
`spark.gluten.velox.castFromVarcharAddTrimNode` is enabled (off by default),
Velox receives the trimmed string. The `expression` parameter of `CAST_INVALID_INPUT`
can therefore omit whitespace from the original input.
The translator never applies unrelated message-based rules to a cast diagnostic,
which can contain user data. Other functions keep their existing handling.
`ColumnarBatchOutIterator` preserves Spark exceptions from nested iterators, so
Spark 4 reports the original error instead of "Job aborted". The translator
checks the typed cause of `ExecutionException` and `CompletionException` before
matching the wrapper's message. Velox doesn't carry
the SQL query context, so `CAST_INVALID_INPUT` and `NUMERIC_VALUE_OUT_OF_RANGE`
errors have none. When updating Velox, run the native cast-attribution and JVM
exception-metadata tests together. Cast evaluation and ANSI, legacy, and TRY
behavior are unchanged.

### C++ code development

This guide is for remote debugging by connecting to the remote Linux server using `SSH`.

Download and install [Visual Studio Code](https://code.visualstudio.com/Download).

Key components found on the left side bar are:
- Explorer (Project structure)
- Search
- Run and Debug
- Extensions (Install the C/C++ Extension Pack, Remote Development, and GitLens. C++ Test Mate is also suggested.)
- Remote Explorer (To connect to the linux server using ssh, click **+**, then enter `ssh USERNAME@REMOTE_SERVER_IP_ADDRESS`)
- Manage (Settings)

Input your password in the above pop-up window. It will take a few minutes to install the Linux VSCode server in the folder `~/.vscode-server` on the remote machine.

If the download fails, delete this folder and try again.

Note: If VSCode is upgraded, you must download the linux server again. We recommend switching the update mode to `off`. Search `update` in **Manage**->**Settings** to turn off update mode.

#### Set up project

- Select **File**->**Open Folder**, then select the Gluten folder.
- After the project loads, you will be prompted to **Select CMakeLists.txt**. Select the
  `${workspaceFolder}/cpp/CMakeLists.txt` file.
- Next, you will be prompted to **Select a Kit** for the Gluten project. Select **GCC 11** or above.

#### Settings

VSCode supports two ways to configure user settings.

- **Manage**->**Command Palette** (Open `settings.json`, search by `Preferences: Open Settings (JSON)`)
- **Manage**->**Settings** (Common setting)

#### Build using VSCode

VSCode will try to compile using debug mode in `<gluten_home>/build`. You must compile Velox debug mode before
compiling Gluten.

Note: If you have previously compiled Velox in release mode, use the command below to compile in debug mode.

```bash
cd gluten/ep/build-velox/build/velox_ep

# Build the Velox debug version in <velox_home>/_build/debug
make debug EXTRA_CMAKE_FLAGS="-DVELOX_ENABLE_PARQUET=ON -DENABLE_HDFS=ON -DVELOX_BUILD_TESTING=OFF  -DVELOX_ENABLE_DUCKDB=ON -DVELOX_BUILD_TEST_UTILS=ON"
```

Then Gluten will link the Velox debug library.

Click **build** in the bottom bar to enable IntelliSense features like search and navigation.

#### Debug setting

The default compile command does not enable tests and benchmarks, so the corresponding executable files are not generated.
To enable the test and benchmark args, create or edit the `<gluten_home>/.vscode/settings.json` to add the
configurations below:

```json
{
    "cmake.configureArgs": [
        "-DBUILD_BENCHMARKS=ON",
        "-DBUILD_TESTS=ON"
    ],
    "C_Cpp.default.configurationProvider": "ms-vscode.cmake-tools"
}
```

After compiling with these updated configs, you should have executable files, such as
`<gluten_home>/cpp/build/velox/tests/velox_shuffle_writer_test`.

Open the **Run and Debug** panel (Ctrl-Shift-D) and then click the link to create a `launch.json` file. If prompted,
select a debugger like  **C++ (GDB/LLDB)**. The `launch.json` will be created under `<gluten_home>/.vscode/`.

Note: Change `name`, `program`, `args` for your environment.

Click the **Add Configuration** button in `launch.json`, and select gdb **launch** to start a program for debugging or
**attach** to attach a running program for debugging.

Then you can create breakpoints and debug using **Run and Debug** in Visual Studio Code.

#### Debug Velox code

For some Velox tests such as `ParquetReaderTest`, tests need to read the parquet file in `<velox_home>/velox/dwio/parquet/tests/examples`.
Select `ParquetReaderTest.cpp` in the IDE window, then click **Start Debugging**, otherwise `No such file or directory` exception will be raised.

#### Clang format

Gluten uses clang-format 15 to format source files.

```bash
apt-get install clang-format-15
```

Set config in `settings.json`

```json
"clang-format.executable": "clang-format-15",
"editor.formatOnSave": true,
```

If multiple clang-format versions are installed, `formatOnSave` may not take effect. To specify the default formatter,
search for `default formatter` in **Settings**, then select **Clang-Format**.

If `formatOnSave` still has no effect, select a single file and use `SHIFT+ALT+F` to format it manually.

#### CMake format

To format cmake files like `CMakeLists.txt` and `*.cmake`, install `cmake-format`.
```
pip3 install --user cmake-format
```
Here is an example of how to format a file using the command line:
```
cmake-format --first-comment-is-literal True --in-place cpp/velox/CMakeLists.txt
```

After the above installation, you can optionally do some configuration in Visual Studio Code to easily format cmake files.
1. Install `cmake-format` extension in Visual Studio Code.
2. Configure the extension. To do this, open the settings (**File** -> **Preferences** -> **Settings**), search for `cmake-format`,
   and configure the following settings as shown:
   * Set **Args**: `--first-comment-is-literal=True`.
   * Set **Exe Path** to the path of the `cmake-format` command. If you installed `cmake-format` in a standard
      location, you might not need to change this setting.
3. Format your CMake files by right-clicking in a file and selecting `Format Document`.

#### Add unit tests

1. For Native Code Modifications: If you have modified native code, use gtest to test the native code.
   A secondary option is to add Gluten UT to ensure coverage.

2. For Gluten-Related Code Modifications: If you have modified code related to Gluten, it is preferable to add scalatest rather than JUnit. 
   Additionally, the test classes should be placed in the org.apache.gluten package.

3. For Spark-Related Code Modifications: If you have modified code related to Spark, it is preferable to add scalatest rather than JUnit. 
   Additionally, the test classes should be placed in the org.apache.spark package.

4. Placement of Non-Native Code UTs: Ensure that unit tests for non-native code are placed within org.apache.gluten and org.apache.spark packages. 
   This is important because the CI system runs unit tests from these two paths in parallel. Placing tests in other paths might cause your tests to be ignored.

#### View Surefire reports of Scala unit tests in GHA

Surefire reports are invaluable tools in the ecosystem of Java-based applications that utilize the Maven build automation tool.  
These reports are generated by the Maven Surefire Plugin during the testing phase of your build process.  
They compile results from unit tests, providing detailed insights into which tests passed or failed, what errors were encountered, and other essential metrics.  

Surefire reports play a crucial role in the development and maintenance of high-quality software.  
In GitHub Actions, we expose Surefire test reports so developers can review error messages and stack traces from failing unit tests.

To check Surefire reports:

1. Click the **Checks** Tab in PR.
2. Find **Report test results** in **Dev PR**.
3. There, you can check the results with summary and annotations.

![](../image/surefire-report.png)  

### Mac development

#### Compile
Gluten does not provide a prebuilt JAR for macOS. However, you can compile it yourself and run or debug it locally using an IDE.

First, set the installation prefix for dependencies:
```bash
export INSTALL_PREFIX=$HOME/velox/deps-install
```

All Velox-related libraries will be installed under the directory specified by `INSTALL_PREFIX`.

Use the following commands to build Gluten. Note that on macOS you must disable tests (--build_tests=OFF), as some tests do not run successfully.

```bash
# Build velox and gluten-cpp
./dev/builddeps-veloxbe.sh --run_setup_script=ON --build_arrow=ON --build_tests=OFF
# Build java code
mvn clean install -Pbackends-velox -Pspark-3.4 -DskipTests
```

Note: follow the steps in [build-gluten-with-velox-backend](../backends/velox/get-started/Velox.md#build-gluten-with-velox-backend).

After the build completes, you can use your IDE to run and debug Gluten locally.

#### Intellij debug

Intellij requires two extra config to execute the unit test.
1. Set the JDK to Azul zulu - aarch64

![](../image/IDEA-jdk.png)

2. Set scala compiler `Incrementality type` to `IDEA`

![](../image/IDEA-scala-compiler.png)

## Debug C++ Code with Core Dump

```bash
mkdir -p /mnt/DP_disk1/core
sysctl -w kernel.core_pattern=/mnt/DP_disk1/core/core-%e-%p-%t
cat /proc/sys/kernel/core_pattern
# set the core file to unlimited size
echo "ulimit -c unlimited" >> ~/.bashrc
# then you will get the core file at `/mnt/DP_disk1/core` when the program crashes
# gdb -c corefile
# gdb <gluten_home>/cpp/build/releases/libgluten.so 'core-Executor task l-2000883-1671542526'
```

`core-Executor task l-2000883-1671542526` is the generated core file name.

```bash
(gdb) bt
(gdb) f7
(gdb) set print pretty on
(gdb) p *this
```

- Get the backtrace
- Switch to 7th stack
- Print the variable in a more readable way
- Print the variable fields

Sometimes you only get the C++ exception message. If that happens, you can generate a core dump file by running the following code:
```cpp
char* p = nullptr;
*p = 'a';
```
or by the following commands:
- `gcore <pid>`
- `kill -s SIGSEGV <pid>`

## Debug C++ with GDB

You can use GDB to debug tests, benchmarks, and JNI calls.
Place the following code to your debug path.

```cpp
pid_t pid = getpid();
printf("----------------------------------pid: %lun", pid);
sleep(10);
```

You can also get the pid by java command or grep java program when executing unit test.

```bash
jps
1375551 ScalaTestRunner
ps ux | grep TestOperator
```

Execute GDB command to debug:
```bash
gdb attach <pid>
```

```bash
gdb attach 1375551
wait to attach....
(gdb) b <velox_home>/velox/substrait/SubstraitToVeloxPlan.cpp:577
(gdb) c
```

## Debug Memory Leaks

### Arrow memory allocator leak

If you receive an error message like the following:

```bash
4/04/18 08:15:38 WARN ArrowBufferAllocators$ArrowBufferAllocatorManager: Detected leaked Arrow allocator [Default], size: 191, process accumulated leaked size: 191...
24/04/18 08:15:38 WARN ArrowBufferAllocators$ArrowBufferAllocatorManager: Leaked allocator stack Allocator(ROOT) 0/191/319/9223372036854775807 (res/actual/peak/limit)
```
You can open the Arrow allocator debug config by adding the VP option `-Darrow.memory.debug.allocator=true`. That gives you more details, like the following example:

```bash
child allocators: 0
  ledgers: 7
    ledger[10] allocator: ROOT), isOwning: , size: , references: 1, life: 10483701311283711..0, allocatorManager: [, life: ] holds 1 buffers. 
        ArrowBuf[11], address:140100698555856, capacity:128
     event log for: ArrowBuf[11]
       10483701311362601 create()
              at org.apache.arrow.memory.util.HistoricalLog$Event.<init>(HistoricalLog.java:175)
              at org.apache.arrow.memory.util.HistoricalLog.recordEvent(HistoricalLog.java:83)
              at org.apache.arrow.memory.ArrowBuf.<init>(ArrowBuf.java:97)
              at org.apache.arrow.memory.BufferLedger.newArrowBuf(BufferLedger.java:271)
              at org.apache.arrow.memory.BaseAllocator.bufferWithoutReservation(BaseAllocator.java:340)
              at org.apache.arrow.memory.BaseAllocator.buffer(BaseAllocator.java:316)
              at org.apache.arrow.memory.RootAllocator.buffer(RootAllocator.java:29)
              at org.apache.arrow.memory.BaseAllocator.buffer(BaseAllocator.java:280)
              at org.apache.arrow.memory.RootAllocator.buffer(RootAllocator.java:29)
              at org.apache.arrow.c.ArrowArray.allocateNew(ArrowArray.java:116)
              at org.apache.arrow.c.ArrayImporter.importArray(ArrayImporter.java:61)
              at org.apache.arrow.c.Data.importIntoVector(Data.java:289)
              at org.apache.arrow.c.Data.importIntoVectorSchemaRoot(Data.java:332)
              at org.apache.arrow.dataset.jni.NativeScanner$NativeReader.loadNextBatch(NativeScanner.java:151)
              at org.apache.gluten.datasource.ArrowFileFormat$$anon$1.hasNext(ArrowFileFormat.scala:99)
              at org.apache.gluten.utils.IteratorCompleter.hasNext(Iterators.scala:69)
              at org.apache.spark.memory.SparkMemoryUtil$UnsafeItr.hasNext(SparkMemoryUtil.scala:246)
```

### CPP code memory leak

Sometimes you cannot get the coredump symbols when debugging a memory leak. You can write a GoogleTest to use valgrind for detection.

```bash
apt install valgrind
valgrind --leak-check=yes ./exec_backend_test
```

## Run TPC-H and TPC-DS

We supply `<gluten_home>/tools/gluten-it` to execute these queries.
See [velox_backend_x86.yml](https://github.com/apache/gluten/blob/main/.github/workflows/velox_backend_x86.yml).

## Enable Gluten for Spark

To enable Gluten Velox backend for Spark, run the following command:
```
spark-shell --name run_gluten \
 --master yarn --deploy-mode client \
 --conf spark.plugins=org.apache.gluten.GlutenPlugin \
 --conf spark.memory.offHeap.enabled=true \
 --conf spark.memory.offHeap.size=20g \
 --jars https://dlcdn.apache.org/gluten/1.6.0/apache-gluten-1.6.0-bin-spark-3.5.tar.gz \
 --conf spark.shuffle.manager=org.apache.spark.shuffle.sort.ColumnarShuffleManager
```

## Gluten Plan Validation and Updates

`VeloxTPCHSuite` can verify the executed Gluten plans for the TPC-H benchmark to avoid unintentional changes.
This verification is based on comparisons with the golden files that record the expected Gluten plans.

The following failure may occur in GitHub CI or local tests:
```log
- TPC-H q5 *** FAILED ***
  Mismatch for query 5
  Actual Plan path: /tmp/tpch-approved-plan/v1-bhj/spark35/5.txt
  Golden Plan path: /opt/gluten/backends-velox/target/scala-2.12/test-classes/tpch-approved-plan/v1-bhj/spark35/5.txt (VeloxTPCHSuite.scala)
```
To update the golden files, find the actual Gluten plans in GitHub CI Artifacts or the local `/tmp/` directory, then update the corresponding golden files in the `tpch-approved-plan/` directory.
