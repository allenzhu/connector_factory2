#!/usr/bin/env python3
"""Create an Optimize attempt from the current generated project state."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import ContractError  # noqa: E402
from harness_core.fingerprinting import collect_project_files, fingerprint_project  # noqa: E402
from harness_core.models import Result, ResultStatus, Task  # noqa: E402
from harness_core.yamlio import atomic_write_text, atomic_write_yaml, load_model, read_yaml  # noqa: E402


MAGIC_OUTPUTS = {
    "project_manifest": "outputs/project-manifest.yaml",
    "compatibility": "outputs/analysis/compatibility.yaml",
    "dependencies": "outputs/analysis/dependencies.yaml",
    "e2e_migration": "outputs/e2e-migration.yaml",
    "build_summary": "outputs/build-summary.yaml",
    "project_fingerprint": "outputs/project-fingerprint.txt",
}


def prepare_optimize(
    core: HarnessCore,
    work_item_id: str,
    *,
    trigger_mode: str = "manual",
    requested_by: str = "user",
) -> Task:
    """Prepare initial optimization or a repair of the latest failed E2E."""

    magic_attempt = core.latest_successful_attempt(work_item_id, "magic")
    if magic_attempt is None:
        raise ContractError("Optimize 必须先存在成功的 Magic attempt")

    work_item_dir = core.paths.work_item_dir(work_item_id)
    magic_dir = core.paths.attempt_dir(work_item_id, "magic", magic_attempt)
    magic_result_path = magic_dir / "result.yaml"
    if not magic_result_path.is_file():
        raise ContractError(f"成功的 Magic attempt 缺少 result.yaml：{magic_result_path}")

    magic_outputs: dict[str, str] = {}
    for key, relative in MAGIC_OUTPUTS.items():
        path = magic_dir / relative
        if not path.is_file():
            raise ContractError(f"成功的 Magic attempt 缺少必需输出：{path}")
        magic_outputs[key] = path.relative_to(work_item_dir).as_posix()

    magic_task = core.load_task(work_item_id, magic_attempt, "magic")
    project_relative = _mapping_string(magic_task.inputs, "project_root", "Magic task inputs")
    project_root = _work_item_path(
        work_item_dir,
        project_relative,
        work_item_dir / "project",
        "project_root",
    )
    if not project_root.is_dir():
        raise ContractError(f"Magic 声明的项目目录不存在：{project_root}")

    project_manifest = read_yaml(magic_dir / MAGIC_OUTPUTS["project_manifest"])
    _require_schema(project_manifest, "Magic project-manifest.yaml")
    if project_manifest.get("project_root") != project_relative:
        raise ContractError("Magic project-manifest.project_root 与 task.yaml 不一致")
    e2e_tests = _mapping(project_manifest.get("e2e_tests"), "Magic project-manifest.e2e_tests")
    distribution = _mapping(
        project_manifest.get("distribution"), "Magic project-manifest.distribution"
    )
    e2e_tests_path = _project_subpath(
        project_root,
        _mapping_string(e2e_tests, "path", "Magic project-manifest.e2e_tests"),
        "e2e_tests.path",
    )
    distribution_path = _project_subpath(
        project_root,
        _mapping_string(distribution, "path", "Magic project-manifest.distribution"),
        "distribution.path",
    )
    if not e2e_tests_path.is_dir() or not distribution_path.is_dir():
        raise ContractError("Magic 项目清单引用的 e2e-tests 或 distribution 目录不存在")

    evaluate_outputs = _mapping(
        magic_task.inputs.get("evaluate_outputs"), "Magic task inputs.evaluate_outputs"
    )
    baseline_relative = _mapping_string(
        evaluate_outputs, "behavior_baseline", "Magic task evaluate_outputs"
    )
    baseline_path = _work_item_path(
        work_item_dir,
        baseline_relative,
        work_item_dir / "stages/02-evaluate",
        "behavior_baseline",
    )
    baseline_ids = _read_baseline_ids(baseline_path)

    e2e_migration = read_yaml(magic_dir / MAGIC_OUTPUTS["e2e_migration"])
    _require_schema(e2e_migration, "Magic e2e-migration.yaml")
    evaluate_attempt = _mapping_string(
        e2e_migration, "evaluate_attempt", "Magic e2e-migration"
    )
    migrated_ids = _string_set(
        e2e_migration.get("baseline_scenario_ids"),
        "Magic e2e-migration.baseline_scenario_ids",
    )
    if migrated_ids != baseline_ids:
        raise ContractError("Magic 迁移的基线场景与 Evaluate 行为基线不一致")

    try:
        before_fingerprint = fingerprint_project(project_root)
        before_files = [asdict(entry) for entry in collect_project_files(project_root)]
    except (OSError, ValueError) as exc:
        raise ContractError(f"无法记录 Optimize 修改前的项目状态：{exc}") from exc

    mode = "initial"
    e2e_failure: dict[str, Any] | None = None
    pipeline = core.load_pipeline(work_item_id)
    latest_e2e = pipeline.stages["e2e"].latest_attempt
    if latest_e2e is not None:
        e2e_dir = core.paths.attempt_dir(work_item_id, "e2e", latest_e2e)
        e2e_result_path = e2e_dir / "result.yaml"
        e2e_result = load_model(e2e_result_path, Result)
        e2e_task = core.load_task(work_item_id, latest_e2e, "e2e")
        if (
            e2e_task.work_item_id != work_item_id
            or e2e_task.attempt_id != latest_e2e
            or e2e_task.stage != "e2e"
        ):
            raise ContractError("最新 E2E task 身份与 attempt 不一致")
        if (
            e2e_result.work_item_id != work_item_id
            or e2e_result.attempt_id != latest_e2e
            or e2e_result.stage != "e2e"
        ):
            raise ContractError("最新 E2E result 身份与 attempt 不一致")
        failure_matches_current_lineage = (
            e2e_task.inputs.get("magic_attempt") == magic_attempt
            and e2e_task.inputs.get("evaluate_attempt") == evaluate_attempt
            and e2e_task.inputs.get("project_root") == project_relative
        )
        if e2e_result.status == ResultStatus.FAILED and failure_matches_current_lineage:
            _validate_e2e_optimize_lineage(
                core,
                work_item_id,
                work_item_dir,
                e2e_task,
                magic_attempt=magic_attempt,
                evaluate_attempt=evaluate_attempt,
                project_relative=project_relative,
                project_fingerprint=before_fingerprint,
            )
            issues_path = e2e_dir / "outputs/issues.yaml"
            issue_ids = _read_e2e_issue_ids(issues_path)
            result_issue_ids = {issue.id for issue in e2e_result.issues}
            if result_issue_ids != issue_ids:
                raise ContractError("失败 E2E result.yaml 与 outputs/issues.yaml 的 issue 集合不一致")
            if not e2e_result.project_fingerprint:
                raise ContractError("失败 E2E result.yaml 缺少 project_fingerprint")
            if e2e_result.project_fingerprint != before_fingerprint:
                raise ContractError(
                    "当前 project/ 指纹与最近失败 E2E 实际测试的源码不一致，"
                    "不能基于过期问题记录执行 repair"
                )
            mode = "repair"
            e2e_failure = {
                "attempt_id": latest_e2e,
                "result": e2e_result_path.relative_to(work_item_dir).as_posix(),
                "issues": issues_path.relative_to(work_item_dir).as_posix(),
                "issue_ids": sorted(issue_ids),
                "project_fingerprint": e2e_result.project_fingerprint,
            }

    inputs: dict[str, Any] = {
        "mode": mode,
        "magic_attempt": magic_attempt,
        "magic_result": magic_result_path.relative_to(work_item_dir).as_posix(),
        "magic_outputs": magic_outputs,
        "evaluate_attempt": evaluate_attempt,
        "evaluate_baseline": baseline_relative,
        "baseline_scenario_ids": sorted(baseline_ids),
        "project_root": project_relative,
        "project_fingerprint_before": before_fingerprint,
        "e2e_tests_path": e2e_tests_path.relative_to(project_root).as_posix(),
        "distribution_path": distribution_path.relative_to(project_root).as_posix(),
    }
    if e2e_failure is not None:
        inputs["e2e_failure"] = e2e_failure

    task = core.prepare_attempt(
        work_item_id,
        "optimize",
        trigger={"mode": trigger_mode, "requested_by": requested_by},
        inputs=inputs,
        runtime={
            "mode": mode,
            "java_version": "17",
            "maven_required": True,
            "project_writable": True,
            "full_e2e_deferred": True,
        },
    )
    attempt_dir = core.paths.attempt_dir(work_item_id, "optimize", task.attempt_id)
    atomic_write_text(
        attempt_dir / "outputs/project-fingerprint-before.txt",
        f"{before_fingerprint}\n",
    )
    atomic_write_yaml(
        attempt_dir / "evidence/project-before.yaml",
        {
            "schema_version": 1,
            "work_item_id": work_item_id,
            "attempt_id": task.attempt_id,
            "project_root": project_relative,
            "fingerprint": before_fingerprint,
            "files": before_files,
        },
    )
    return task


def _validate_e2e_optimize_lineage(
    core: HarnessCore,
    work_item_id: str,
    work_item_dir: Path,
    e2e_task: Task,
    *,
    magic_attempt: str,
    evaluate_attempt: str,
    project_relative: str,
    project_fingerprint: str,
) -> None:
    e2e_project_fingerprint = _mapping_string(
        e2e_task.inputs,
        "project_fingerprint_before",
        "失败 E2E task inputs",
    )
    if (
        e2e_task.inputs.get("project_fingerprint_before") != e2e_project_fingerprint
        or e2e_project_fingerprint != project_fingerprint
    ):
        raise ContractError("失败 E2E 的测试前项目指纹与当前 project 不一致")

    optimize_attempt_value = e2e_task.inputs.get("optimize_attempt")
    if optimize_attempt_value is None:
        if any(
            e2e_task.inputs.get(key) is not None
            for key in ("optimize_result", "optimize_project_fingerprint")
        ):
            raise ContractError(
                "失败 E2E 的 optimize_attempt 为空时不得声明 Optimize result 或项目指纹"
            )
        return

    optimize_attempt = _mapping_string(
        e2e_task.inputs,
        "optimize_attempt",
        "失败 E2E task inputs",
    )
    if optimize_attempt_value != optimize_attempt:
        raise ContractError("失败 E2E 的 optimize_attempt 必须是规范的非空字符串")
    optimize_dir = core.paths.attempt_dir(work_item_id, "optimize", optimize_attempt)
    optimize_result_path = optimize_dir / "result.yaml"
    if not optimize_result_path.is_file():
        raise ContractError(f"失败 E2E 引用的 Optimize result 不存在：{optimize_result_path}")

    optimize_task = core.load_task(work_item_id, optimize_attempt, "optimize")
    if (
        optimize_task.work_item_id != work_item_id
        or optimize_task.attempt_id != optimize_attempt
        or optimize_task.stage != "optimize"
    ):
        raise ContractError("失败 E2E 引用的 Optimize task 身份与 attempt 不一致")
    if _mapping_string(
        optimize_task.inputs,
        "magic_attempt",
        "Optimize task inputs",
    ) != magic_attempt:
        raise ContractError("失败 E2E 引用的 Optimize Magic lineage 与当前 Magic 不一致")
    if _mapping_string(
        optimize_task.inputs,
        "evaluate_attempt",
        "Optimize task inputs",
    ) != evaluate_attempt:
        raise ContractError("失败 E2E 引用的 Optimize Evaluate lineage 与当前 Evaluate 不一致")
    if _mapping_string(
        optimize_task.inputs,
        "project_root",
        "Optimize task inputs",
    ) != project_relative:
        raise ContractError("失败 E2E 引用的 Optimize project_root 与当前项目不一致")

    optimize_result = load_model(optimize_result_path, Result)
    if (
        optimize_result.work_item_id != work_item_id
        or optimize_result.attempt_id != optimize_attempt
        or optimize_result.stage != "optimize"
    ):
        raise ContractError("失败 E2E 引用的 Optimize result 身份与 attempt 不一致")
    if optimize_result.status != ResultStatus.SUCCEEDED:
        raise ContractError("失败 E2E 引用的 Optimize result 状态不是 SUCCEEDED")
    optimize_fingerprint = optimize_result.project_fingerprint
    if not optimize_fingerprint:
        raise ContractError("失败 E2E 引用的 Optimize result 缺少 project_fingerprint")
    if optimize_fingerprint != project_fingerprint:
        raise ContractError("失败 E2E 引用的 Optimize 项目指纹与当前 project 不一致")

    expected_result = optimize_result_path.relative_to(work_item_dir).as_posix()
    _mapping_string(
        e2e_task.inputs,
        "optimize_result",
        "失败 E2E task inputs",
    )
    if e2e_task.inputs.get("optimize_result") != expected_result:
        raise ContractError("失败 E2E 的 optimize_result 与 Optimize attempt 不一致")
    _mapping_string(
        e2e_task.inputs,
        "optimize_project_fingerprint",
        "失败 E2E task inputs",
    )
    if e2e_task.inputs.get("optimize_project_fingerprint") != optimize_fingerprint:
        raise ContractError("失败 E2E 的 Optimize 项目指纹与 Optimize result 不一致")
    if e2e_project_fingerprint != optimize_fingerprint:
        raise ContractError("失败 E2E 的测试前项目指纹与 Optimize result 不一致")


def _read_baseline_ids(path: Path) -> set[str]:
    payload = read_yaml(path)
    _require_schema(payload, "Evaluate behavior-baseline.yaml")
    scenarios = payload.get("scenarios")
    if not isinstance(scenarios, list) or not scenarios:
        raise ContractError("Evaluate 行为基线必须包含至少一个场景")
    identifiers: set[str] = set()
    for entry in scenarios:
        mapping = _mapping(entry, "Evaluate baseline scenario")
        identifier = _mapping_string(mapping, "scenario_id", "Evaluate baseline scenario")
        if identifier in identifiers:
            raise ContractError(f"Evaluate 行为基线场景重复：{identifier}")
        identifiers.add(identifier)
    return identifiers


def _read_e2e_issue_ids(path: Path) -> set[str]:
    payload = read_yaml(path)
    _require_schema(payload, "E2E issues.yaml")
    issues = payload.get("issues")
    if not isinstance(issues, list) or not issues:
        raise ContractError("失败 E2E 的 outputs/issues.yaml 必须包含至少一个 issue")
    identifiers: set[str] = set()
    for entry in issues:
        issue = _mapping(entry, "E2E issue")
        identifier = _mapping_string(issue, "id", "E2E issue")
        _mapping_string(issue, "category", f"E2E issue {identifier}")
        _mapping_string(issue, "summary", f"E2E issue {identifier}")
        if identifier in identifiers:
            raise ContractError(f"E2E issue ID 重复：{identifier}")
        identifiers.add(identifier)
    return identifiers


def _work_item_path(root: Path, value: str, expected_root: Path, label: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise ContractError(f"{label} 必须是工作项内的安全相对路径：{value}")
    candidate = (root / relative).resolve()
    expected = expected_root.resolve()
    try:
        candidate.relative_to(expected)
    except ValueError as exc:
        raise ContractError(f"{label} 必须位于 {expected} 内") from exc
    return candidate


def _project_subpath(project_root: Path, value: str, label: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise ContractError(f"{label} 必须是 project 内的安全相对路径：{value}")
    candidate = (project_root / relative).resolve()
    try:
        candidate.relative_to(project_root.resolve())
    except ValueError as exc:
        raise ContractError(f"{label} 解析后超出 project：{value}") from exc
    return candidate


def _mapping(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ContractError(f"{label} 必须是映射")
    return value


def _mapping_string(mapping: object, key: str, label: str) -> str:
    if not isinstance(mapping, dict):
        raise ContractError(f"{label} 必须是映射")
    value = mapping.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ContractError(f"{label} 缺少非空 {key}")
    return value.strip()


def _string_set(value: Any, label: str) -> set[str]:
    if not isinstance(value, list) or not value:
        raise ContractError(f"{label} 必须是非空列表")
    result: set[str] = set()
    for entry in value:
        if not isinstance(entry, str) or not entry.strip():
            raise ContractError(f"{label} 必须只包含非空字符串")
        item = entry.strip()
        if item in result:
            raise ContractError(f"{label} 不得包含重复值：{item}")
        result.add(item)
    return result


def _require_schema(payload: dict[str, Any], label: str) -> None:
    if payload.get("schema_version") != 1:
        raise ContractError(f"{label} 必须包含 schema_version: 1")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-item", required=True)
    parser.add_argument("--work-root", type=Path, default=Path("work-items"))
    parser.add_argument("--trigger-mode", default="manual")
    parser.add_argument("--requested-by", default="user")
    args = parser.parse_args()

    try:
        core = HarnessCore(args.work_root)
        task = prepare_optimize(
            core,
            args.work_item,
            trigger_mode=args.trigger_mode,
            requested_by=args.requested_by,
        )
    except (ContractError, OSError, ValueError) as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False))
        raise SystemExit(1)

    attempt_dir = core.paths.attempt_dir(task.work_item_id, task.stage, task.attempt_id)
    response = {
        "status": "READY",
        "work_item_id": task.work_item_id,
        "attempt_id": task.attempt_id,
        "mode": task.inputs["mode"],
        "task_path": str(attempt_dir / "task.yaml"),
        "attempt_dir": str(attempt_dir),
        "project_root": str(
            core.paths.work_item_dir(task.work_item_id) / task.inputs["project_root"]
        ),
        "project_fingerprint_before": task.inputs["project_fingerprint_before"],
    }
    if "e2e_failure" in task.inputs:
        response["e2e_attempt"] = task.inputs["e2e_failure"]["attempt_id"]
        response["issue_ids"] = task.inputs["e2e_failure"]["issue_ids"]
    print(json.dumps(response, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
