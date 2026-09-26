from __future__ import annotations

import hashlib
import io
import sys
import zipfile
from dataclasses import asdict
from pathlib import Path

import pytest
import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
E2E_SCRIPTS = REPOSITORY_ROOT / "skills/connector-e2e/scripts"
sys.path.insert(0, str(E2E_SCRIPTS))

from e2e_contract import E2EContractError, validate_e2e_attempt  # noqa: E402
from harness_core.fingerprinting import collect_project_files, fingerprint_project  # noqa: E402


MAGIC_ATTEMPT = "magic-0001"
OPTIMIZE_ATTEMPT = "optimize-0001"
EVALUATE_ATTEMPT = "evaluate-0001"


def _write_yaml(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True), encoding="utf-8")


def _project(project: Path) -> None:
    (project / "source/src/main/java/io/automq/demo").mkdir(parents=True)
    (project / "distribution").mkdir()
    (project / "e2e-tests/src/test/java/demo").mkdir(parents=True)
    (project / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "source/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "source/src/main/java/io/automq/demo/Demo.java").write_text(
        "package io.automq.demo;\nclass Demo {}\n", encoding="utf-8"
    )
    (project / "distribution/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/src/test/java/demo/DemoTest.java").write_text(
        "class DemoTest {}\n", encoding="utf-8"
    )
    _write_yaml(
        project / "e2e-tests/test-contract.yaml",
        {
            "schema_version": 1,
            "plugin_zip_property": "connector.plugin.zip",
            "runtime_profile_property": "connector.runtime.profile",
            "original_test_command": "mvn verify -Dconnector.runtime.profile=original",
            "rewritten_test_command": "mvn verify -Dconnector.runtime.profile=rewritten",
            "runtime_profiles": {
                "original": {
                    "package_origin": "open_source",
                    "connect_distribution": "apache",
                    "kafka_version": "3.9.1",
                    "kafka_connect_version": "3.9.1",
                },
                "rewritten": {
                    "connect_distribution": "apache",
                    "kafka_version": "3.9.1",
                    "kafka_connect_version": "3.9.1",
                },
            },
        },
    )


def _baseline(path: Path) -> None:
    _write_yaml(
        path,
        {
            "schema_version": 1,
            "source_zip_sha256": "a" * 64,
            "scenarios": [
                {"scenario_id": "basic"},
                {"scenario_id": "restart"},
            ],
        },
    )


def _attempt(tmp_path: Path, status: str = "SUCCEEDED") -> tuple[Path, Path, Path]:
    attempt = tmp_path / "e2e-0001"
    project = tmp_path / "project/demo"
    baseline = tmp_path / "evaluate-0001/outputs/behavior-baseline.yaml"
    _project(project)
    _baseline(baseline)
    (attempt / "evidence/scenarios").mkdir(parents=True)
    (attempt / "evidence/runtime").mkdir(parents=True)
    (attempt / "report.md").write_text("# E2E\n", encoding="utf-8")
    (attempt / "evidence/runtime/connect.log").write_text("connected\n", encoding="utf-8")
    (attempt / "evidence/build/maven.log").parent.mkdir(parents=True, exist_ok=True)
    (attempt / "evidence/build/maven.log").write_text("BUILD SUCCESS\n", encoding="utf-8")
    (attempt / "evidence/scenarios/basic.json").write_text("{}\n", encoding="utf-8")
    (attempt / "evidence/scenarios/restart.json").write_text("{}\n", encoding="utf-8")

    project_fingerprint = fingerprint_project(project)
    (attempt / "outputs").mkdir(parents=True)
    (attempt / "outputs/project-fingerprint.txt").write_text(
        f"{project_fingerprint}\n", encoding="ascii"
    )
    _write_yaml(
        attempt / "evidence/project-before.yaml",
        {
            "schema_version": 1,
            "project_root": "project/demo",
            "fingerprint": project_fingerprint,
            "files": [asdict(entry) for entry in collect_project_files(project)],
        },
    )

    artifact = io.BytesIO()
    with zipfile.ZipFile(artifact, "w") as archive:
        archive.writestr("demo.txt", "tested\n")
    artifact_bytes = artifact.getvalue()
    artifact_path = attempt / "outputs/tested-artifact.zip"
    artifact_path.write_bytes(artifact_bytes)
    artifact_sha = hashlib.sha256(artifact_bytes).hexdigest()
    (attempt / "outputs/tested-artifact.zip.sha256").write_text(
        f"{artifact_sha}\n", encoding="ascii"
    )

    scenario_status = "PASSED" if status == "SUCCEEDED" else "FAILED"
    issues = []
    if status != "SUCCEEDED":
        issues = [
            {
                "id": "E2E-BEHAVIOR-001",
                "category": "behavior",
                "severity": "high",
                "scenario": "restart",
                "summary": "重启后输出与基线不一致。",
                "expected": "不重复输出。",
                "actual": "出现重复输出。",
                "reproducible": True,
                "evidence": ["evidence/scenarios/restart.json"],
            }
        ]
    _write_yaml(
        attempt / "outputs/issues.yaml",
        {"schema_version": 1, "issues": issues},
    )
    _write_yaml(
        attempt / "outputs/test-summary.yaml",
        {
            "schema_version": 1,
            "status": status,
            "summary": "全部场景通过。" if status == "SUCCEEDED" else "存在行为差异。",
            "magic_attempt": MAGIC_ATTEMPT,
            "optimize_attempt": OPTIMIZE_ATTEMPT,
            "evaluate_attempt": EVALUATE_ATTEMPT,
            "project_root": "project/demo",
            "project_fingerprint": project_fingerprint,
            "test_command": (
                "mvn -B verify -Dconnector.plugin.zip=/tmp/tested.zip "
                "-Dconnector.runtime.profile=rewritten"
            ),
            "runtime": {
                "profile": "rewritten",
                "connect_distribution": "apache",
                "kafka_version": "3.9.1",
                "kafka_connect_version": "3.9.1",
                "evidence": ["evidence/runtime/connect.log"],
            },
            "build": {
                "status": "SUCCEEDED",
                "command": "mvn -B clean verify",
                "exit_code": 0,
                "evidence": ["evidence/build/maven.log"],
            },
            "plugin": {
                "discovered": True,
                "connector_started": True,
                "task_started": True,
            },
            "scenario_counts": {
                "PASSED": 1 if status != "SUCCEEDED" else 2,
                "FAILED": 1 if status != "SUCCEEDED" else 0,
                "BLOCKED": 0,
                "NOT_RUN": 0,
            },
            "scenarios": [
                {
                    "scenario_id": "basic",
                    "status": "PASSED",
                    "expected": "输出一条记录。",
                    "actual": "输出一条记录。",
                    "evidence": ["evidence/scenarios/basic.json"],
                },
                {
                    "scenario_id": "restart",
                    "status": scenario_status,
                    "expected": "不重复输出。",
                    "actual": "不重复输出。" if status == "SUCCEEDED" else "出现重复输出。",
                    "evidence": ["evidence/scenarios/restart.json"],
                },
            ],
            "artifact": {
                "path": "outputs/tested-artifact.zip",
                "sha256": artifact_sha,
                "available": True,
            },
            "issues": issues,
        },
    )
    return attempt, project, baseline


def _validate(attempt: Path, project: Path, baseline: Path, status: str = "SUCCEEDED"):
    return validate_e2e_attempt(
        attempt_dir=attempt,
        project_root=project,
        expected_magic_attempt=MAGIC_ATTEMPT,
        expected_evaluate_attempt=EVALUATE_ATTEMPT,
        expected_optimize_attempt=OPTIMIZE_ATTEMPT,
        evaluate_baseline_path=baseline,
        expected_project_relative="project/demo",
    )


def test_valid_e2e_attempt_passes_contract(tmp_path: Path) -> None:
    attempt, project, baseline = _attempt(tmp_path)

    outcome = _validate(attempt, project, baseline)

    assert outcome.status == "SUCCEEDED"
    assert outcome.issues == []
    assert len(outcome.project_fingerprint) == 64


def test_failed_e2e_attempt_requires_structured_issue(tmp_path: Path) -> None:
    attempt, project, baseline = _attempt(tmp_path, status="FAILED")

    outcome = _validate(attempt, project, baseline, status="FAILED")

    assert outcome.status == "FAILED"
    assert [issue["id"] for issue in outcome.issues] == ["E2E-BEHAVIOR-001"]


def test_success_rejects_changed_project_after_prepare(tmp_path: Path) -> None:
    attempt, project, baseline = _attempt(tmp_path)
    (project / "source/src/main/java/io/automq/demo/Demo.java").write_text(
        "package io.automq.demo;\nclass Demo { int changed; }\n", encoding="utf-8"
    )

    with pytest.raises(E2EContractError, match="project-fingerprint"):
        _validate(attempt, project, baseline)


def test_success_rejects_missing_baseline_scenario(tmp_path: Path) -> None:
    attempt, project, baseline = _attempt(tmp_path)
    summary_path = attempt / "outputs/test-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary["scenarios"] = summary["scenarios"][:1]
    _write_yaml(summary_path, summary)

    with pytest.raises(E2EContractError, match="精确覆盖行为基线"):
        _validate(attempt, project, baseline)


def test_success_requires_clean_build_record(tmp_path: Path) -> None:
    attempt, project, baseline = _attempt(tmp_path)
    summary_path = attempt / "outputs/test-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary.pop("build")
    _write_yaml(summary_path, summary)

    with pytest.raises(E2EContractError, match="test-summary.build"):
        _validate(attempt, project, baseline)


def test_prepare_fingerprint_cannot_be_rebased_in_result(tmp_path: Path) -> None:
    attempt, project, baseline = _attempt(tmp_path)
    original_fingerprint = fingerprint_project(project)
    (project / "source/src/main/java/io/automq/demo/Demo.java").write_text(
        "package io.automq.demo;\nclass Demo { int changed; }\n", encoding="utf-8"
    )
    changed_fingerprint = fingerprint_project(project)
    (attempt / "outputs/project-fingerprint.txt").write_text(
        f"{changed_fingerprint}\n", encoding="ascii"
    )

    with pytest.raises(E2EContractError, match="冻结的 project 指纹"):
        validate_e2e_attempt(
            attempt_dir=attempt,
            project_root=project,
            expected_magic_attempt=MAGIC_ATTEMPT,
            expected_evaluate_attempt=EVALUATE_ATTEMPT,
            expected_optimize_attempt=OPTIMIZE_ATTEMPT,
            evaluate_baseline_path=baseline,
            expected_project_relative="project/demo",
            expected_project_fingerprint=original_fingerprint,
        )
