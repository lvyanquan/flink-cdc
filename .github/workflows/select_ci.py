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

"""Plan test-only connector PRs. Only opted-in forks apply the plan."""

import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import NamedTuple

ROOT = "flink-cdc-connect/flink-cdc-source-connectors/"
PIPELINE = "flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-"
SOURCE_E2E = "flink-cdc-e2e-tests/flink-cdc-source-e2e-tests"
PIPELINE_E2E = "flink-cdc-e2e-tests/flink-cdc-pipeline-e2e-tests"
VERSIONS = ("1.20.6", "2.2.2", "2.3.1", "2.4.0")
ALL_STAGES = ("stage1", "stage2", "stage3")


class Route(NamedTuple):
    source: str
    pipeline: str
    source_e2e: bool
    stages: tuple


# MySQL fixtures are used by both E2E base classes. Oracle's pipeline
# connector uses the main jar only, but keep its tests as a precaution.
ROUTES = {
    "mysql": Route("mysql-source", "mysql-pipeline", True, ALL_STAGES),
    "mongodb": Route("mongodb", "", True, ()),
    "postgres": Route("postgres-source", "postgres-pipeline", False, ("stage3",)),
    "oracle": Route("oracle", "oracle-pipeline", True, ("stage3",)),
    "db2": Route("db2", "", True, ()),
}
# Pipeline tests do not change the upstream source jar. Keep every stage
# for MySQL (shared fixtures) and StarRocks (no isolated stage).
# Values runs in core, SQL Server has no separate CI alias, and Hudi has
# different version coverage. Leave all three on the full path.
PIPELINE_STAGES = {
    "mysql": ALL_STAGES, "starrocks": ALL_STAGES,
    "postgres": ("stage3",), "oracle": ("stage3",),
    "kafka": ("stage2",), "paimon": ("stage1", "stage2"), "iceberg": ("stage2",),
    "doris": ("stage2",),
    # No Pipeline E2E test-jar consumer. Production jars are unchanged.
    "elasticsearch": (), "fluss": (), "maxcompute": (), "oceanbase": (),
}
for name, stages in PIPELINE_STAGES.items():
    alias = name + "-pipeline" if name in ("mysql", "postgres", "oracle", "oceanbase") else name
    ROUTES["pipeline:" + name] = Route("", alias, False, stages)

GROUPS = {"selection", "license_check", "common", "common_2_x", "source-ut",
          "source-ut-2-x", "pipeline-ut", "pipeline-connectors-ut-2-x",
          "pipeline_e2e", "pipeline_e2e_2_x", "source_e2e"}


def git(*args):
    return subprocess.check_output(["git", *args]).decode()


def classify(diff):
    # --no-renames represents a rename as delete/add. Only regular-file
    # modifications to existing tests in one connector are eligible.
    parts = diff.split("\0")
    if parts.pop() or not parts or len(parts) % 2:
        return "", "Empty or incomplete diff"
    connector = ""
    for meta, path in zip(parts[::2], parts[1::2]):
        if not re.fullmatch(r":100644 100644 [a-f0-9]+ [a-f0-9]+ M", meta):
            return "", "Unsupported change type or file mode"
        module, _, relative = path.partition("/src/test/java/org/apache/flink/cdc/connectors/")
        name = relative.split("/")[0]
        if not re.fullmatch(r"\w+/(?:\w+/)*\w+(?:ITCase|Test|TestBase)\.java", relative):
            return "", "Outside supported connector tests"
        if module == PIPELINE + name:
            key = "pipeline:" + name
        elif module == ROOT + f"flink-connector-{name}-cdc":
            key = name
        else:
            return "", "Unknown module"
        if key not in ROUTES or connector and connector != key:
            return "", "Unsupported or mixed changes"
        connector = key
    return connector, f"{connector} tests only"


def dependencies_known(connector):
    route = ROUTES[connector]
    name = connector.split(":")[-1]
    artifact = (f"flink-connector-{name}-cdc" if route.source
                else f"flink-cdc-pipeline-connector-{name}")
    consumers = set()
    for pom in git("grep", "-Fl", artifact, "--", "*pom.xml").splitlines():
        for dep in ET.parse(pom).iterfind(".//{*}dependency"):
            if dep.findtext("{*}artifactId") != artifact:
                continue
            if dep.findtext("{*}type") == "test-jar" or dep.findtext("{*}classifier") == "tests":
                consumers.add(os.path.dirname(pom))
    expected = set()
    if route.source_e2e:
        expected.add(SOURCE_E2E)
    if connector in ("mysql", "postgres"):
        expected.add(PIPELINE + connector)
    if route.stages:
        expected.add(PIPELINE_E2E)
        if route.stages != ALL_STAGES:
            # Some tests load jars by name without importing a fixture.
            files = git("grep", "-Fil", name, "--", PIPELINE_E2E + "/src/test/java")
            if not files:
                return False
            for path in files.splitlines():
                # A JVM property (-Doracle.jdbc...) is unrelated to the connector.
                if name == "oracle" and "/utils/" in path:
                    if name not in Path(path).read_text().lower().replace("-doracle.jdbc", ""):
                        continue
                if not any(f"/{stage}/" in path for stage in route.stages):
                    return False
    return consumers == expected


def select(env):
    if env.get("GITHUB_EVENT_NAME") != "pull_request" or env.get("FULL") == "true":
        return "", "Non-PR or full run requested"
    base, head = env.get("BASE", ""), env.get("HEAD_SHA", "")
    try:
        if not all(re.fullmatch("[a-f0-9]{40}", ref) for ref in (base, head)):
            return "", "Missing PR revisions"
        if git("rev-parse", "--is-shallow-repository").strip() != "false":
            return "", "Shallow checkout"
        bases = git("merge-base", "--all", base, head).splitlines()
        if len(bases) != 1:
            return "", "Ambiguous merge base"
        connector, reason = classify(git("diff", "--no-renames", "--raw", "-z", bases[0], head))
        if connector and not dependencies_known(connector):
            return "", "Unrecognized test dependencies"
        return connector, reason
    except (OSError, subprocess.CalledProcessError, UnicodeError, ET.ParseError):
        return "", "Cannot verify diff or dependencies"


def skipped(route):
    groups = {"common", "common_2_x"}
    if not route.source:
        groups.update(("source-ut", "source-ut-2-x"))
    if not route.source_e2e:
        groups.add("source_e2e")
    if not route.pipeline:
        groups.update(("pipeline-ut", "pipeline-connectors-ut-2-x"))
    if not route.stages:
        groups.update(("pipeline_e2e", "pipeline_e2e_2_x"))
    return groups


def cells(route):
    yield "License Check"
    if route.source_e2e:
        yield f"Source E2E Tests / jdk11-flink-{VERSIONS[0]}, source_e2e"
    for version in VERSIONS:
        suffix = "" if version == VERSIONS[0] else " 2.x"
        prefix = f" / jdk11-flink-{version}, "
        for stage in route.stages:
            yield "Pipeline E2E Tests" + suffix + prefix + "pipeline_e2e, " + stage
        if version in (VERSIONS[0], VERSIONS[-1]):
            if route.source:
                yield "Source Unit Tests" + suffix + prefix + route.source
            if route.pipeline:
                name = "Pipeline Unit Tests" if not suffix else "Pipeline Connectors Unit Tests 2.x"
                yield name + prefix + route.pipeline


def check(needs, route, jobs):
    expected = dict.fromkeys(GROUPS, "success")
    if route:
        expected.update(dict.fromkeys(skipped(route), "skipped"))
    actual = {job: value["result"] for job, value in needs.items()}
    if actual != expected:
        raise SystemExit(f"Expected {expected}, got {actual}")
    if route:
        successful = {job["name"] for job in jobs if job["conclusion"] == "success"}
        missing = set(cells(route)) - successful
        if missing:
            raise SystemExit(f"Missing successful jobs: {sorted(missing)}")


def plan(env):
    connector, reason = select(env)
    route = ROUTES.get(connector)
    apply = route and env.get("FORK") == "true" and env.get("PILOT") == "enabled"
    report = [f"### CI selection: {reason}", "Executing: " + ("pilot" if apply else "full")]
    if route:
        names = list(cells(route))
        report += [f"Candidate ({len(names)} jobs):"] + ["- " + n for n in names]
        report += ["Omit groups: " + ", ".join(sorted(skipped(route))),
                   "Only listed connector modules and E2E stages would run."]
    else:
        report += ["Candidate: full matrix, no skips."]
    outputs = {"connector": connector if apply else ""}
    if apply:
        outputs.update(source=json.dumps([route.source]), pipeline=json.dumps([route.pipeline]),
                       stages=json.dumps(route.stages), skip=json.dumps(sorted(skipped(route))))
    return outputs, report


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        key = os.environ["CONNECTOR"]
        check(json.loads(os.environ["NEEDS"]), ROUTES[key] if key else None,
              json.load(sys.stdin)["jobs"] if key else [])
    else:
        outputs, report = plan(os.environ)
        print(*report, sep="\n")
        if "GITHUB_OUTPUT" in os.environ:
            with open(os.environ["GITHUB_OUTPUT"], "a") as out:
                for key, value in outputs.items():
                    print(f"{key}={value}", file=out)
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
                print(*report, sep="\n", file=summary)
