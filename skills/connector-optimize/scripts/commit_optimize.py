#!/usr/bin/env python3
"""Validate and commit one connector-optimize attempt."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import HarnessError  # noqa: E402
from harness_core.models import Issue, Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402
from optimize_contract import (  # noqa: E402
    FINGERPRINT_PATTERN,
    OptimizeContractError,
    iter_result_files,
    read_e2e_issue_ids,
    validate_optimize_attempt,
)


def build_result(core: HarnessCore, work_item_id: str, attempt_id: str) -> Result:
    """Build a Core result after validating the Optimize output contract."""

    task = core.load_task(work_item_id, attempt_id, "optimize")
    attempt_dir = core.paths.attempt_dir(work_item_id, "optimize", attempt_id)
    work_item_dir = core.paths.work_item_dir(work_item_id)

    mode = _input_string(task.inputs, "mode")
    magic_attempt = _input_string(task.inputs, "magic_attempt")
    project_relative = _input_string(task.inputs, "project_root")
    before_fingerprint = _input_string(task.inputs, "project_fingerprint_before")
    if not FINGERPRINT_PATTERN.fullmatch(before_fingerprint):
        raise OptimizeContractError("task.yaml 的 project_fingerprint_before 无效")
    evaluate_attempt = _input_string(task.inputs, "evaluate_attempt")
    baseline_relative = _input_string(task.inputs, "evaluate_baseline")
    e2e_tests_path = _input_string(task.inputs, "e2e_tests_path")
    distribution_path = _input_string(task.inputs, "distribution_path")

    project_root = _resolve_under(
        work_item_dir,
        project_relative,
        work_item_dir / "project",
        "project_root",
    )
    baseline_path = _resolve_under(
        work_item_dir,
        baseline_relative,
        work_item_dir / "stages/02-evaluate",
        "evaluate_baseline",
    )

    expected_e2e_attempt: str | None = None
    expected_issue_ids: set[str] = set()
    e2e_failure = task.inputs.get("e2e_failure")
    if mode == "repair":
        failure = _input_mapping(e2e_failure, "e2e_failure")
        expected_e2e_attempt = _input_string(failure, "attempt_id")
        issues_relative = _input_string(failure, "issues")
        issues_path = _resolve_under(
            work_item_dir,
            issues_relative,
            work_item_dir / "stages/05-e2e",
            "e2e_failure.issues",
        )
        expected_issue_ids = read_e2e_issue_ids(issues_path)
        task_issue_ids = set(
            _input_string_list(failure.get("issue_ids"), "e2e_failure.issue_ids")
        )
        if task_issue_ids != expected_issue_ids:
            raise OptimizeContractError(
                "task.yaml 的 e2e_failure.issue_ids 与引用的 issues.yaml 不一致"
            )
    elif mode == "initial":
        if e2e_failure is not None:
            raise OptimizeContractError("initial 模式不得包含 e2e_failure")
    else:
        raise OptimizeContractError(f"task.yaml 的 Optimize mode 无效：{mode}")

    outcome = validate_optimize_attempt(
        attempt_dir=attempt_dir,
        project_root=project_root,
        mode=mode,
        expected_magic_attempt=magic_attempt,
        expected_e2e_attempt=expected_e2e_attempt,
        expected_source_issue_ids=expected_issue_ids,
        expected_project_relative=project_relative,
        expected_before_fingerprint=before_fingerprint,
        expected_evaluate_attempt=evaluate_attempt,
        evaluate_baseline_path=baseline_path,
        e2e_tests_path=e2e_tests_path,
        distribution_path=distribution_path,
    )
    output_files = iter_result_files(attempt_dir / "outputs")
    evidence_files = iter_result_files(attempt_dir / "evidence")
    if not evidence_files:
        raise OptimizeContractError("Optimize attempt 至少需要一个 evidence 文件")

    return Result(
        work_item_id=work_item_id,
        attempt_id=attempt_id,
        stage="optimize",
        status=ResultStatus(outcome.status),
        started_at=task.created_at,
        finished_at=utc_now(),
        summary=outcome.summary,
        outputs=[
            {
                "path": path.relative_to(attempt_dir).as_posix(),
                "sha256": sha256_file(path),
            }
            for path in output_files
        ],
        evidence=[{"path": path.relative_to(attempt_dir).as_posix()} for path in evidence_files],
        issues=[Issue.model_validate(issue) for issue in outcome.issues],
        project_fingerprint=outcome.project_fingerprint,
    )


def _resolve_under(root: Path, value: str, expected_root: Path, label: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise OptimizeContractError(f"{label} 必须是安全的相对路径：{value}")
    candidate = (root / relative).resolve()
    expected = expected_root.resolve()
    try:
        candidate.relative_to(expected)
    except ValueError as exc:
        raise OptimizeContractError(f"{label} 必须位于 {expected} 内") from exc
    return candidate


def _input_mapping(value: object, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise OptimizeContractError(f"task.yaml 的 {label} 必须是映射")
    return value


def _input_string(mapping: object, key: str) -> str:
    if not isinstance(mapping, dict):
        raise OptimizeContractError(f"task.yaml 的 {key} 所在字段必须是映射")
    value = mapping.get(key)
    if not isinstance(value, str) or not value.strip():
        raise OptimizeContractError(f"task.yaml 缺少非空 {key}")
    return value.strip()


def _input_string_list(value: object, label: str) -> list[str]:
    if not isinstance(value, list) or not value:
        raise OptimizeContractError(f"task.yaml 的 {label} 必须是非空列表")
    result: list[str] = []
    for entry in value:
        if not isinstance(entry, str) or not entry.strip():
            raise OptimizeContractError(f"task.yaml 的 {label} 必须只包含非空字符串")
        result.append(entry.strip())
    if len(result) != len(set(result)):
        raise OptimizeContractError(f"task.yaml 的 {label} 不得包含重复值")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-item", required=True)
    parser.add_argument("--attempt", required=True)
    parser.add_argument("--work-root", type=Path, default=Path("work-items"))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    try:
        core = HarnessCore(args.work_root)
        result = build_result(core, args.work_item, args.attempt)
        if not args.dry_run:
            result = core.commit_result(result)
    except (OptimizeContractError, HarnessError, OSError, ValueError) as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False))
        raise SystemExit(1)

    print(
        json.dumps(
            {
                "status": result.status.value,
                "work_item_id": result.work_item_id,
                "attempt_id": result.attempt_id,
                "summary": result.summary,
                "project_fingerprint": result.project_fingerprint,
                "validated": True,
                "result_committed": not args.dry_run,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
