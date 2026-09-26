#!/usr/bin/env python3
"""Validate and commit one connector-evaluate attempt."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from evaluate_contract import (  # noqa: E402
    EvaluateContractError,
    iter_result_files,
    validate_evaluate_attempt,
)
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import HarnessError  # noqa: E402
from harness_core.models import Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402


def build_result(core: HarnessCore, work_item_id: str, attempt_id: str) -> Result:
    task = core.load_task(work_item_id, attempt_id, "evaluate")
    attempt_dir = core.paths.attempt_dir(work_item_id, "evaluate", attempt_id)
    work_item = core.load_work_item(work_item_id)
    expected_sha256 = work_item.source.sha256
    if not expected_sha256:
        raise EvaluateContractError("工作项缺少源 ZIP SHA-256")

    outcome = validate_evaluate_attempt(attempt_dir, expected_sha256)
    output_files = iter_result_files(attempt_dir / "outputs")
    evidence_files = iter_result_files(attempt_dir / "evidence")
    if not evidence_files:
        raise EvaluateContractError("Evaluate attempt 至少需要一个 evidence 文件")
    return Result(
        work_item_id=work_item_id,
        attempt_id=attempt_id,
        stage="evaluate",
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
        issues=outcome.issues,
    )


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
    except (EvaluateContractError, HarnessError, OSError, ValueError) as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False))
        raise SystemExit(1)

    print(
        json.dumps(
            {
                "status": result.status.value,
                "work_item_id": result.work_item_id,
                "attempt_id": result.attempt_id,
                "summary": result.summary,
                "validated": True,
                "result_committed": not args.dry_run,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
