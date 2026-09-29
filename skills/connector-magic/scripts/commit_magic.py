#!/usr/bin/env python3
"""Validate and commit one connector-magic attempt."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import HarnessError  # noqa: E402
from harness_core.models import Issue, Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402
from magic_contract import (  # noqa: E402
    MagicContractError,
    iter_result_files,
    validate_magic_attempt,
)


def build_result(core: HarnessCore, work_item_id: str, attempt_id: str) -> Result:
    """Build a Core result after validating the Magic output contract."""

    task = core.load_task(work_item_id, attempt_id, "magic")
    attempt_dir = core.paths.attempt_dir(work_item_id, "magic", attempt_id)
    work_item = core.load_work_item(work_item_id)
    expected_sha256 = work_item.source.sha256
    if not expected_sha256:
        raise MagicContractError("工作项缺少源 ZIP SHA-256")
    expected_project_version = work_item.connector.version
    if not expected_project_version:
        raise MagicContractError("工作项缺少 Connector 版本")

    evaluate_attempt = _input_string(task.inputs, "evaluate_attempt")
    work_item_dir = core.paths.work_item_dir(work_item_id)
    evaluate_dir = core.paths.attempt_dir(work_item_id, "evaluate", evaluate_attempt)

    evaluate_outputs = task.inputs.get("evaluate_outputs")
    if not isinstance(evaluate_outputs, dict):
        raise MagicContractError("task.yaml 缺少 evaluate_outputs 映射")
    baseline_path = _resolve_stage_input(
        work_item_dir,
        evaluate_dir,
        _input_string(evaluate_outputs, "behavior_baseline"),
        "behavior_baseline",
    )
    connectors_path = _resolve_stage_input(
        work_item_dir,
        evaluate_dir,
        _input_string(evaluate_outputs, "analysis_connectors"),
        "analysis_connectors",
    )
    dependencies_path = _resolve_stage_input(
        work_item_dir,
        evaluate_dir,
        _input_string(evaluate_outputs, "analysis_dependencies"),
        "analysis_dependencies",
    )
    dynamic_loading_path = _resolve_stage_input(
        work_item_dir,
        evaluate_dir,
        _input_string(evaluate_outputs, "analysis_dynamic_loading"),
        "analysis_dynamic_loading",
    )
    scenario_catalog_path = _resolve_stage_input(
        work_item_dir,
        evaluate_dir,
        _input_string(evaluate_outputs, "scenario_catalog"),
        "scenario_catalog",
    )

    component_inventory_relative = _input_string(task.inputs, "component_inventory")
    _ensure_safe_relative(component_inventory_relative, "component_inventory")
    component_inventory_path = work_item_dir / component_inventory_relative
    _ensure_under(
        work_item_dir / "stages/01-init/attempts",
        component_inventory_path,
        "component_inventory",
    )
    if not component_inventory_path.is_file():
        raise MagicContractError(
            f"component_inventory 不存在：{component_inventory_relative}"
        )
    project_relative = _input_string(task.inputs, "project_root")
    _ensure_safe_relative(project_relative, "project_root")
    project_root = work_item_dir / project_relative
    project_dir = core.paths.project_dir(work_item_id)
    canonical_project_root = core.paths.connector_project_dir(
        work_item_id, work_item.connector.normalized_name
    )
    canonical_project_relative = canonical_project_root.relative_to(
        work_item_dir
    ).as_posix()
    if project_relative != canonical_project_relative:
        raise MagicContractError(
            "task.yaml 的 project_root 必须是当前 Connector 的规范工程目录："
            f"{canonical_project_relative}"
        )

    _ensure_under(project_dir, project_root, "project_root")
    outcome = validate_magic_attempt(
        attempt_dir=attempt_dir,
        expected_sha256=expected_sha256,
        expected_project_version=expected_project_version,
        project_dir=project_dir,
        project_root=project_root,
        expected_evaluate_attempt=evaluate_attempt,
        evaluate_baseline_path=baseline_path,
        evaluate_connectors_path=connectors_path,
        evaluate_dependencies_path=dependencies_path,
        evaluate_dynamic_loading_path=dynamic_loading_path,
        evaluate_scenario_catalog_path=scenario_catalog_path,
        component_inventory_path=component_inventory_path,
        expected_project_relative=project_relative,
    )
    output_files = iter_result_files(attempt_dir / "outputs")
    evidence_files = iter_result_files(attempt_dir / "evidence")
    if not evidence_files:
        raise MagicContractError("Magic attempt 至少需要一个 evidence 文件")

    issues = [Issue.model_validate(issue) for issue in outcome.issues]
    return Result(
        work_item_id=work_item_id,
        attempt_id=attempt_id,
        stage="magic",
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
        issues=issues,
        project_fingerprint=outcome.project_fingerprint,
    )


def _input_string(mapping: object, key: str) -> str:
    if not isinstance(mapping, dict):
        raise MagicContractError(f"task.yaml 的 {key} 所在字段必须是映射")
    value = mapping.get(key)
    if not isinstance(value, str) or not value.strip():
        raise MagicContractError(f"task.yaml 缺少非空 {key}")
    return value.strip()


def _ensure_under(root: Path, candidate: Path, label: str) -> None:
    root = root.resolve()
    candidate = candidate.resolve()
    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise MagicContractError(f"{label} 必须位于 {root} 内") from exc


def _resolve_stage_input(
    work_item_dir: Path,
    attempt_dir: Path,
    relative: str,
    label: str,
) -> Path:
    _ensure_safe_relative(relative, label)
    path = work_item_dir / relative
    _ensure_under(attempt_dir, path, label)
    if not path.is_file():
        raise MagicContractError(f"{label} 不存在：{relative}")
    return path


def _ensure_safe_relative(value: str, label: str) -> None:
    path = Path(value)
    if path.is_absolute() or ".." in path.parts or not path.parts:
        raise MagicContractError(f"{label} 必须是安全的相对路径：{value}")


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
    except (MagicContractError, HarnessError, OSError, ValueError) as exc:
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
