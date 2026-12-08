# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import signal
import subprocess
import tempfile
import unittest
from contextlib import suppress
from pathlib import Path


class ReportSelectionTest(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory(prefix="delta-report-scope-")
        self.addCleanup(workspace.cleanup)
        self.workspace = Path(workspace.name)
        self.shard = self.workspace.name
        self.util = self.workspace / ".github/workflows/util/delta-spark-ut"
        self.util.parent.mkdir(parents=True)
        self.util.symlink_to(Path(__file__).resolve().parent, target_is_directory=True)

        sbt = self.workspace / "delta/build/sbt"
        sbt.parent.mkdir(parents=True)
        sbt.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="ascii")

        for prefix, suffix in (
            ("sbt-spark-test-shard-", ".log"),
            ("sbt-done-shard-", ""),
            ("sbt-watchdog-killed-shard-", ""),
        ):
            self.addCleanup((Path("/tmp") / f"{prefix}{self.shard}{suffix}").unlink, missing_ok=True)

    def write_report(self, directory, result=""):
        path = self.workspace / "delta" / directory / "TEST-CIProbe.xml"
        path.parent.mkdir(parents=True)
        path.write_text(
            f'<testsuite name="CIProbe"><testcase name="example">{result}</testcase></testsuite>',
            encoding="ascii",
        )

    def run_shard(self):
        env = dict(
            os.environ,
            GITHUB_WORKSPACE=str(self.workspace),
            SHARD_ID=self.shard,
            SPARK_VERSION="4.1",
            DELTA_SCALA_VERSION="2.13.17",
            UPDATE_BASELINE="false",
            FAIL_ON_FIXED="false",
        )
        with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as log:
            with subprocess.Popen(
                ["bash", self.util / "run-delta-tests.sh"],
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            ) as runner:
                try:
                    status = runner.wait(timeout=20)
                finally:
                    # Clean up any sleeping watchdog child in this test's process group.
                    with suppress(ProcessLookupError):
                        os.killpg(runner.pid, signal.SIGTERM)
            log.seek(0)
            return status, log.read()

    def test_archived_failure_does_not_override_generated_pass(self):
        self.write_report("spark/target/test-reports")
        self.write_report("spark/src/test/resources/archive", '<failure message="old result"/>')
        status, log = self.run_shard()
        self.assertEqual(status, 0, log)
        ran = (self.workspace / f"gate-out/ran-shard-{self.shard}.txt").read_text(encoding="utf-8")
        self.assertEqual(ran.strip(), "CIProbe#example")

    def test_other_module_reports_do_not_satisfy_missing_spark_reports(self):
        self.write_report("other/target/test-reports")
        status, log = self.run_shard()
        self.assertEqual(status, 1, log)
        self.assertIn("sbt produced no test reports", log)


if __name__ == "__main__":
    unittest.main()
