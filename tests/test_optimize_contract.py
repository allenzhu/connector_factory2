from __future__ import annotations

import sys
from dataclasses import asdict
from pathlib import Path

import pytest
import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
OPTIMIZE_SCRIPTS = REPOSITORY_ROOT / "skills/connector-optimize/scripts"
sys.path.insert(0, str(OPTIMIZE_SCRIPTS))

from optimize_contract import (  # noqa: E402
    OptimizeContractError,
    REQUIRED_CHECKS,
    validate_optimize_attempt,
)
from harness_core.fingerprinting import collect_project_files, fingerprint_project  # noqa: E402


def _write_yaml(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True), encoding="utf-8")


def _state(project: Path) -> dict[str, dict]:
    return {entry.relative_path: asdict(entry) for entry in collect_project_files(project)}


def _changes(before: dict[str, dict], after: dict[str, dict]) -> dict[str, str]:
    result: dict[str, str] = {}
    for path in sorted(set(before) | set(after)):
        if path not in before:
            result[path] = "added"
        elif path not in after:
            result[path] = "deleted"
        elif before[path] != after[path]:
            result[path] = "modified"
    return result


def _fixture(
    tmp_path: Path, mode: str = "initial"
) -> tuple[Path, Path, Path, dict]:
    attempt = tmp_path / "optimize-0001"
    project = tmp_path / "project" / "demo"
    baseline = tmp_path / "evaluate-0001" / "outputs/behavior-baseline.yaml"
    (attempt / "outputs").mkdir(parents=True)
    (attempt / "evidence/changes").mkdir(parents=True)
    (attempt / "evidence/checks").mkdir(parents=True)
    (attempt / "evidence/distribution").mkdir(parents=True)
    (project / "source/src/main/java/io/automq/demo").mkdir(parents=True)
    (project / "distribution").mkdir()
    (project / "e2e-tests/src/test/java/demo").mkdir(parents=True)

    (project / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "source/pom.xml").write_text("<project/>\n", encoding="utf-8")
    source_path = project / "source/src/main/java/io/automq/demo/Demo.java"
    source_path.write_text(
        "package io.automq.demo;\nclass Demo { int value() { return 1; } }\n",
        encoding="utf-8",
    )
    (project / "distribution/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/src/test/java/demo/DemoTest.java").write_text(
        "class DemoTest {}\n", encoding="utf-8"
    )

    before_fingerprint = fingerprint_project(project)
    before_state = _state(project)
    (attempt / "outputs/project-fingerprint-before.txt").write_text(
        f"{before_fingerprint}\n", encoding="ascii"
    )
    _write_yaml(
        attempt / "evidence/project-before.yaml",
        {
            "schema_version": 1,
            "work_item_id": "demo-work-item",
            "attempt_id": "optimize-0001",
            "project_root": "project/demo",
            "fingerprint": before_fingerprint,
            "files": list(before_state.values()),
        },
    )

    source_path.write_text(
        "package io.automq.demo;\nclass Demo { int value() { return 2; } }\n",
        encoding="utf-8",
    )
    source_issue_ids: set[str] = set()
    expected_e2e_attempt: str | None = None
    if mode == "repair":
        source_issue_ids = {"E2E-BEHAVIOR-001"}
        expected_e2e_attempt = "e2e-0001"
        (project / "e2e-tests/src/test/java/demo/RepairRegressionTest.java").write_text(
            "class RepairRegressionTest {}\n", encoding="utf-8"
        )

    after_fingerprint = fingerprint_project(project)
    after_state = _state(project)
    actual_changes = _changes(before_state, after_state)
    (attempt / "outputs/project-fingerprint-after.txt").write_text(
        f"{after_fingerprint}\n", encoding="ascii"
    )
    (attempt / "evidence/changes/changes.md").write_text(
        "Recorded project changes.\n", encoding="utf-8"
    )
    for check_id in REQUIRED_CHECKS:
        (attempt / f"evidence/checks/{check_id}.log").write_text(
            f"{check_id} passed\n", encoding="utf-8"
        )
    (attempt / "evidence/distribution/zip-listing.txt").write_text(
        "demo.jar\n", encoding="utf-8"
    )
    (attempt / "report.md").write_text("# Optimize\n", encoding="utf-8")

    _write_yaml(
        baseline,
        {
            "schema_version": 1,
            "source_zip_sha256": "a" * 64,
            "scenarios": [{"scenario_id": "basic"}, {"scenario_id": "restart"}],
        },
    )
    change_entries = []
    for path, action in actual_changes.items():
        change_entries.append(
            {
                "path": path,
                "action": action,
                "rationale": "完成工程收敛或修复 E2E 问题。",
                "issue_ids": sorted(source_issue_ids),
                "evidence": ["evidence/changes/changes.md"],
            }
        )
    _write_yaml(
        attempt / "outputs/change-set.yaml",
        {
            "schema_version": 1,
            "before_project_fingerprint": before_fingerprint,
            "after_project_fingerprint": after_fingerprint,
            "changes": change_entries,
        },
    )

    resolutions = []
    if mode == "repair":
        resolutions.append(
            {
                "issue_id": "E2E-BEHAVIOR-001",
                "status": "RESOLVED",
                "summary": "实现差异已修复，并新增定向回归测试。",
                "changed_files": sorted(actual_changes),
                "regression_tests": [
                    "e2e-tests/src/test/java/demo/RepairRegressionTest.java"
                ],
                "verification_checks": ["unit_tests", "distribution"],
                "evidence": ["evidence/checks/unit_tests.log"],
            }
        )
    _write_yaml(
        attempt / "outputs/issue-resolution.yaml",
        {
            "schema_version": 1,
            "mode": mode,
            "source_e2e_attempt": expected_e2e_attempt,
            "source_issue_ids": sorted(source_issue_ids),
            "resolutions": resolutions,
        },
    )

    checks = [
        {
            "id": check_id,
            "status": "PASSED",
            "method": f"fixture {check_id}",
            "exit_code": 0,
            "summary": "检查通过。",
            "evidence": [f"evidence/checks/{check_id}.log"],
        }
        for check_id in sorted(REQUIRED_CHECKS)
    ]
    _write_yaml(
        attempt / "outputs/verification-summary.yaml",
        {
            "schema_version": 1,
            "status": "SUCCEEDED",
            "mode": mode,
            "checks": checks,
            "distribution": {
                "path": "distribution/target/demo-1.0.0.zip",
                "sha256": "d" * 64,
                "retained": False,
                "cleaned": True,
                "evidence": ["evidence/distribution/zip-listing.txt"],
            },
        },
    )

    changed_test_paths = sorted(
        path
        for path in actual_changes
        if path == "e2e-tests" or path.startswith("e2e-tests/")
    )
    _write_yaml(
        attempt / "outputs/baseline-guard.yaml",
        {
            "schema_version": 1,
            "mode": mode,
            "evaluate_attempt": "evaluate-0001",
            "baseline_scenario_ids": ["basic", "restart"],
            "changed_test_paths": changed_test_paths,
            "reviews": [
                {
                    "path": path,
                    "kind": "regression_test",
                    "effect": "REGRESSION_COVERAGE",
                    "rationale": "新增定向回归覆盖，未削弱既有断言。",
                    "evidence": ["evidence/checks/unit_tests.log"],
                }
                for path in changed_test_paths
            ],
            "removed_scenario_ids": [],
            "weakened_assertions": [],
            "expanded_tolerances": [],
            "baseline_revalidation_required": False,
        },
    )
    _write_yaml(
        attempt / "outputs/optimize-summary.yaml",
        {
            "schema_version": 1,
            "status": "SUCCEEDED",
            "mode": mode,
            "summary": "工程优化和验证均已完成。",
            "magic_attempt": "magic-0001",
            "e2e_attempt": expected_e2e_attempt,
            "project_root": "project/demo",
            "before_project_fingerprint": before_fingerprint,
            "after_project_fingerprint": after_fingerprint,
            "changed_file_count": len(actual_changes),
            "key_findings": ["完成工程收敛。"],
            "issues": [],
        },
    )
    args = {
        "attempt_dir": attempt,
        "project_root": project,
        "mode": mode,
        "expected_magic_attempt": "magic-0001",
        "expected_e2e_attempt": expected_e2e_attempt,
        "expected_source_issue_ids": source_issue_ids,
        "expected_project_relative": "project/demo",
        "expected_before_fingerprint": before_fingerprint,
        "expected_evaluate_attempt": "evaluate-0001",
        "evaluate_baseline_path": baseline,
        "e2e_tests_path": "e2e-tests",
        "distribution_path": "distribution",
    }
    return attempt, project, baseline, args


def test_valid_initial_optimize_attempt_passes_contract(tmp_path: Path) -> None:
    _, _, _, args = _fixture(tmp_path, "initial")

    outcome = validate_optimize_attempt(**args)

    assert outcome.status == "SUCCEEDED"
    assert len(outcome.project_fingerprint) == 64


def test_valid_repair_optimize_attempt_passes_contract(tmp_path: Path) -> None:
    _, _, _, args = _fixture(tmp_path, "repair")

    outcome = validate_optimize_attempt(**args)

    assert outcome.status == "SUCCEEDED"


def test_change_set_must_match_real_project_diff(tmp_path: Path) -> None:
    attempt, _, _, args = _fixture(tmp_path)
    path = attempt / "outputs/change-set.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    payload["changes"] = []
    _write_yaml(path, payload)

    with pytest.raises(OptimizeContractError, match="精确覆盖真实文件变化"):
        validate_optimize_attempt(**args)


def test_repair_must_resolve_every_source_issue(tmp_path: Path) -> None:
    attempt, _, _, args = _fixture(tmp_path, "repair")
    path = attempt / "outputs/issue-resolution.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    payload["resolutions"] = []
    _write_yaml(path, payload)

    with pytest.raises(OptimizeContractError, match="逐项处理全部源 E2E issue"):
        validate_optimize_attempt(**args)


def test_success_rejects_weakened_baseline(tmp_path: Path) -> None:
    attempt, _, _, args = _fixture(tmp_path)
    path = attempt / "outputs/baseline-guard.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    payload["weakened_assertions"] = ["忽略全部 headers"]
    _write_yaml(path, payload)

    with pytest.raises(OptimizeContractError, match="不得削弱"):
        validate_optimize_attempt(**args)


def test_success_requires_all_engineering_checks_to_pass(tmp_path: Path) -> None:
    attempt, _, _, args = _fixture(tmp_path)
    path = attempt / "outputs/verification-summary.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    payload["checks"][0]["status"] = "FAILED"
    payload["checks"][0]["exit_code"] = 1
    _write_yaml(path, payload)

    with pytest.raises(OptimizeContractError, match="强制检查必须全部 PASSED"):
        validate_optimize_attempt(**args)


def test_after_fingerprint_detects_late_project_changes(tmp_path: Path) -> None:
    _, project, _, args = _fixture(tmp_path)
    (project / "source/src/main/java/io/automq/demo/Demo.java").write_text(
        "package io.automq.demo;\nclass Demo { int value() { return 3; } }\n",
        encoding="utf-8",
    )

    with pytest.raises(OptimizeContractError, match="当前 project/ 内容不一致"):
        validate_optimize_attempt(**args)
