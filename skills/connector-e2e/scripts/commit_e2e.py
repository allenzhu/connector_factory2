#!/usr/bin/env python3
"""Validate and commit one connector-e2e attempt."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from e2e_contract import (  # noqa: E402
    E2EContractError,
    iter_result_files,
    validate_e2e_attempt,
)
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import HarnessError  # noqa: E402
from harness_core.models import Issue, Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402


def build_result(core: HarnessCore, work_item_id: str, attempt_id: str) -> Result:
    """Build a Core result after validating the E2E output contract."""

    task = core.load_task(work_item_id, attempt_id, "e2e")
    attempt_dir = core.paths.attempt_dir(work_item_id, "e2e", attempt_id)
    work_item_dir = core.paths.work_item_dir(work_item_id)

    magic_attempt = _input_string(task.inputs, "magic_attempt")
    evaluate_attempt = _input_string(task.inputs, "evaluate_attempt")
    project_relative = _input_string(task.inputs, "project_root")
    baseline_relative = _input_string(task.inputs, "evaluate_baseline")
    expected_source_sha256 = _input_string(task.inputs, "baseline_source_zip_sha256")
    expected_project_fingerprint = _input_string(
        task.inputs, "project_fingerprint_before"
    )
    expected_optimize_attempt = task.inputs.get("optimize_attempt")
    if expected_optimize_attempt is not None:
        expected_optimize_attempt = _input_optional_string(
            expected_optimize_attempt, "optimize_attempt"
        )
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

    outcome = validate_e2e_attempt(
        attempt_dir=attempt_dir,
        project_root=project_root,
        expected_magic_attempt=magic_attempt,
        expected_evaluate_attempt=evaluate_attempt,
        expected_optimize_attempt=expected_optimize_attempt,
        evaluate_baseline_path=baseline_path,
        expected_project_relative=project_relative,
        e2e_tests_path=e2e_tests_path,
        distribution_path=distribution_path,
        expected_project_fingerprint=expected_project_fingerprint,
        expected_source_zip_sha256=expected_source_sha256,
    )
    output_files = iter_result_files(attempt_dir / "outputs")
    evidence_files = iter_result_files(attempt_dir / "evidence")
    if not evidence_files:
        raise E2EContractError("E2E attempt 至少需要一个 evidence 文件")

    return Result(
        work_item_id=work_item_id,
        attempt_id=attempt_id,
        stage="e2e",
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
        raise E2EContractError(f"{label} 必须是安全的相对路径：{value}")
    candidate = (root / relative).resolve()
    expected = expected_root.resolve()
    try:
        candidate.relative_to(expected)
    except ValueError as exc:
        raise E2EContractError(f"{label} 必须位于 {expected} 内") from exc
    return candidate


def _input_string(mapping: object, key: str) -> str:
    if not isinstance(mapping, dict):
        raise E2EContractError(f"task.yaml 的 {key} 所在字段必须是映射")
    value = mapping.get(key)
    if not isinstance(value, str) or not value.strip():
        raise E2EContractError(f"task.yaml 缺少非空 {key}")
    return value.strip()


def _input_optional_string(value: object, key: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise E2EContractError(f"task.yaml 的 {key} 必须是非空字符串或 null")
    return value.strip()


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
    except (E2EContractError, HarnessError, OSError, ValueError) as exc:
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
