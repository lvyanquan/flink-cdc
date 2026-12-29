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

"""Report the PostgreSQL pilot plan. Only an explicitly enabled fork may apply it."""

import json
import os
import re
import subprocess
import sys

SOURCE = "flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc"
PG_TESTS = SOURCE + "/src/test/java/org/apache/flink/cdc/connectors/postgres/"
# Test resources (including service descriptors) can affect other E2E stages.
REVIEWED = {PG_TESTS + "PostgresTestBase.java", PG_TESTS + "table/PostgreSQLConnectorITCase.java"}
PIPELINE = "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres"
E2E = "flink-cdc-e2e-tests/flink-cdc-pipeline-e2e-tests"
VERSIONS = ("1.20.6", "2.2.2", "2.3.1", "2.4.0")
KEEP = {"license_check", "source-ut", "source-ut-2-x", "pipeline-ut",
        "pipeline-connectors-ut-2-x", "pipeline_e2e", "pipeline_e2e_2_x"}
SKIP = {"common", "common_2_x", "source_e2e"}


def git(*args):
    return subprocess.check_output(["git", *args]).decode()


def classify(diff):
    # --no-renames represents every rename as a deletion and an addition.
    fields = diff.split("\0")
    if fields.pop() or not fields or len(fields) % 2:
        return False, "Empty or incomplete diff"
    for status, path in zip(fields[::2], fields[1::2]):
        if status != "M":
            return False, "Deletion, rename or unsupported change"
        if path not in REVIEWED:
            return False, "Change outside reviewed PostgreSQL test classes"
    return True, "PostgreSQL source tests only"


def dependencies_known():
    # A new test-JAR consumer or stage requires reviewing the pilot.
    poms = git("grep", "-l", "flink-connector-postgres-cdc", "--", "*pom.xml")
    expected = {SOURCE, PIPELINE, E2E, SOURCE.rsplit("/", 1)[0],
                SOURCE.replace("/flink-connector-", "/flink-sql-connector-")}
    if set(poms.splitlines()) != {p + "/pom.xml" for p in expected}:
        return False
    imports = git("grep", "-Fl", "org.apache.flink.cdc.connectors.postgres",
                  "--", E2E + "/src/test/java")
    return all("/stage3/" in p for p in imports.splitlines()) and bool(imports)


def select(base, head):
    try:
        if not all(re.fullmatch("[a-f0-9]{40}", ref) for ref in (base, head)):
            return False, "Missing PR revisions"
        if git("rev-parse", "--is-shallow-repository").strip() != "false":
            return False, "Shallow checkout"
        bases = git("merge-base", "--all", base, head).splitlines()
        if len(bases) != 1:
            return False, "Ambiguous merge base"
        plan = classify(git("diff", "--no-renames", "--name-status", "-z", bases[0], head))
        if plan[0]:
            modes = git("diff", "--no-renames", "--raw", "-z", bases[0], head)
            if not modes or any(item.split()[1] != "100644" for item in modes.split("\0")[:-1:2]):
                return False, "Unexpected file mode"
        if plan[0] and not dependencies_known():
            return False, "Unrecognized PostgreSQL dependencies"
        return plan
    except (OSError, subprocess.CalledProcessError, UnicodeError):
        return False, "Cannot verify complete diff or dependencies"


def plan(env):
    if env.get("GITHUB_EVENT_NAME") != "pull_request" or env.get("FULL") == "true":
        return False, False, "Non-PR or full run requested"
    candidate, reason = select(env.get("BASE", ""), env.get("HEAD_SHA", ""))
    apply = candidate and env.get("FORK") == "true" and env.get("PILOT") == "enabled"
    return candidate, apply, reason


def check(needs, reduced):
    expected = dict.fromkeys(KEEP | SKIP | {"selection"}, "success")
    if reduced:
        expected.update(dict.fromkeys(SKIP, "skipped"))
    actual = {job: value["result"] for job, value in needs.items()}
    if actual != expected:
        raise SystemExit(f"Expected {expected}, got {actual}")


def cells():
    yield "License Check"
    for version in VERSIONS:
        suffix = "" if version == VERSIONS[0] else " 2.x"
        prefix = f" / jdk11-flink-{version}, "
        yield "Pipeline E2E Tests" + suffix + prefix + "pipeline_e2e, stage3"
        if version in (VERSIONS[0], VERSIONS[-1]):
            yield "Source Unit Tests" + suffix + prefix + "postgres-source"
            pipeline = "Pipeline Unit Tests" if not suffix else "Pipeline Connectors Unit Tests 2.x"
            yield pipeline + prefix + "postgres-pipeline"


def check_cells(jobs):
    successful = {job["name"] for job in jobs if job["conclusion"] == "success"}
    missing = set(cells()) - successful
    if missing:
        raise SystemExit(f"Missing successful jobs: {sorted(missing)}")


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        reduced = os.environ["REDUCED"] == "true"
        check(json.loads(os.environ["NEEDS"]), reduced)
        if reduced:
            check_cells(json.load(sys.stdin)["jobs"])
    else:
        candidate, reduced, reason = plan(os.environ)
        report = [f"### CI selection: {reason}", "Executing: " + ("pilot" if reduced else "full")]
        if candidate:
            report += ["Candidate (9 jobs; stage3 imports PostgresTestBase and UniqueDatabase):"]
            report += ["- " + name for name in cells()]
            report += ["Would omit core, source E2E, pipeline stages 1–2 and unrelated connectors."]
        else:
            report += ["Candidate: full matrix, no skips."]
        print(*report, sep="\n")
        if "GITHUB_OUTPUT" in os.environ:
            with open(os.environ["GITHUB_OUTPUT"], "a") as out:
                print("reduced=" + str(reduced).lower(), file=out)
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
                print(*report, sep="\n", file=summary)
