# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import ast
import itertools
import json
import re
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

import select_ci as ci


class SelectionTest(unittest.TestCase):
    def test_paths(self):
        path = ci.PG_TESTS + "PostgresTestBase.java"
        other = ci.PG_TESTS + "table/PostgreSQLConnectorITCase.java"
        self.assertTrue(ci.classify(f"M\0{path}\0M\0{other}\0")[0])
        for name in (path, other):
            self.assertTrue(ci.classify(f"M\0{name}\0")[0])
            self.assertFalse(ci.classify(f"A\0{name}\0")[0])
        for name in (ci.PG_TESTS + "Foo.java", ci.SOURCE + "/src/test/resources/log4j2-test.properties",
                     ci.SOURCE + "/src/test/resources/META-INF/services/org.apache.flink.table.factories.Factory"):
            self.assertFalse(ci.classify(f"M\0{name}\0")[0])
            self.assertFalse(ci.classify(f"M\0{path}\0M\0{name}\0")[0])
        for diff in ["", "M\0", "M\0" + path, "D\0" + path + "\0",
                     "R100\0old\0" + path + "\0", "M\0pom.xml\0",
                     "M\0" + path.replace("test/", "main/") + "\0",
                     "M\0" + path + "\0A\0unknown\0"]:
            with self.subTest(diff=diff):
                self.assertFalse(ci.classify(diff)[0])

    def test_git_failure(self):
        for error in [OSError(), subprocess.CalledProcessError(1, "git")]:
            with patch.object(ci, "git", side_effect=error):
                self.assertFalse(ci.select("a" * 40, "b" * 40)[0])
        self.assertFalse(ci.select("", "")[0])

    def test_incomplete_history(self):
        for replies in [["true"], ["false", "a\nb"], ["false", ""]]:
            with patch.object(ci, "git", side_effect=replies):
                self.assertFalse(ci.select("a" * 40, "b" * 40)[0])

    def test_dependency_drift_and_file_modes(self):
        path = ci.PG_TESTS + "PostgresTestBase.java"
        for mode in ["120000", "100644"]:
            replies = ["false", "a", "M\0" + path + "\0",
                       f":100644 {mode} a b M\0{path}\0", "unknown/pom.xml"]
            with patch.object(ci, "git", side_effect=replies):
                self.assertFalse(ci.select("a" * 40, "b" * 40)[0])

    @patch.object(ci, "select", return_value=(True, "eligible"))
    def test_opt_in(self, select):
        env = dict(GITHUB_EVENT_NAME="pull_request", FORK="true", PILOT="enabled")
        self.assertTrue(ci.plan(env)[1])
        for change in [dict(FORK="false"), dict(PILOT=""), dict(FULL="true"),
                       dict(GITHUB_EVENT_NAME="push"), dict(GITHUB_EVENT_NAME="schedule"),
                       dict(GITHUB_EVENT_NAME="workflow_dispatch")]:
            self.assertFalse(ci.plan({**env, **change})[1])

    def test_gate(self):
        for reduced in [False, True]:
            needs = {k: {"result": "skipped" if reduced and k in ci.SKIP else "success"}
                     for k in ci.KEEP | ci.SKIP | {"selection"}}
            ci.check(needs, reduced)
            for result in ["cancelled", "failure", "skipped"]:
                with self.assertRaises(SystemExit):
                    ci.check({**needs, "pipeline-ut": {"result": result}}, reduced)
            del needs["source-ut"]
            with self.assertRaises(SystemExit):
                ci.check(needs, reduced)
        jobs = [dict(name=name, conclusion="success") for name in ci.cells()]
        ci.check_cells(jobs)
        with self.assertRaises(SystemExit):
            ci.check_cells(jobs[:-1])
        jobs[-1]["conclusion"] = "skipped"
        with self.assertRaises(SystemExit):
            ci.check_cells(jobs)

    def test_workflow(self):
        # Ubuntu runners include Ruby and its standard YAML library.
        workflow = Path(__file__).with_name("flink_cdc_ci.yml")
        jobs = json.loads(subprocess.check_output([
            "ruby", "-ryaml", "-rjson", "-e",
            'puts JSON.generate(YAML.load_file(ARGV[0])["jobs"])', str(workflow)]))
        self.assertEqual(set(jobs["ci-result"]["needs"]), ci.KEEP | ci.SKIP | {"selection"})
        for reduced in [False, True]:
            names = [jobs["license_check"]["name"]]
            for key in (ci.KEEP | ci.SKIP) - {"license_check"}:
                job = jobs[key]
                if reduced and "!= 'true'" in job["if"]:
                    continue
                def axis(name, default):
                    value = job["with"].get(name, default)
                    if value.startswith("$"):
                        value = re.findall(r"'(\[.*?\])'", value)[0 if reduced else 1]
                    return ast.literal_eval(value)
                for version, module, stage in itertools.product(
                        axis("flink-versions", "['1.20.6']"), axis("modules", "[]"),
                        axis("e2e-stages", "['']")):
                    suffix = ", " + stage if stage else ""
                    names.append(f"{job['name']} / jdk11-flink-{version}, {module}{suffix}")
            if reduced:
                self.assertCountEqual(names, ci.cells())
            else:
                self.assertEqual(len(names), 28)

    def test_module_mapping(self):
        script = Path(__file__).with_name("modules.py")
        for key, module in [("postgres-source", ci.SOURCE), ("postgres-pipeline", ci.PIPELINE),
                            ("pipeline_e2e", ci.E2E)]:
            for mode in ["test", "compile"]:
                paths = subprocess.check_output(["python3", str(script), mode, key],
                                                text=True).strip().split(",")
                self.assertIn(module, paths)
                self.assertTrue(all(Path(p, "pom.xml").exists() for p in paths))
