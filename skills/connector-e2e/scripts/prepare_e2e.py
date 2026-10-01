#!/usr/bin/env python3
"""Create an E2E attempt and freeze the project state before testing."""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Any

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from e2e_contract import E2EContractError  # noqa: E402
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import ContractError  # noqa: E402
from harness_core.fingerprinting import collect_project_files, fingerprint_project  # noqa: E402
from harness_core.models import Result, ResultStatus, Task  # noqa: E402
from harness_core.yamlio import atomic_write_text, atomic_write_yaml, load_model, read_yaml  # noqa: E402


E2E_RUNTIME = {
    "java_version": "17",
    "maven_required": True,
    "docker_required": True,
    "project_writable": False,
    "runtime_profile": "rewritten",
    "kafka_version": "3.9.1",
    "kafka_connect_version": "3.9.1",
}

MAGIC_OUTPUTS = {
    "project_manifest": "outputs/project-manifest.yaml",
    "e2e_migration": "outputs/e2e-migration.yaml",
    "build_summary": "outputs/build-summary.yaml",
    "project_fingerprint": "outputs/project-fingerprint.txt",
}


def prepare_e2e(
    core: HarnessCore,
    work_item_id: str,
    *,
    trigger_mode: str = "manual",
    requested_by: str = "user",
) -> Task:
    """Prepare an E2E task from the latest successful Magic state."""

    magic_attempt = core.latest_successful_attempt(work_item_id, "magic")
    if magic_attempt is None:
        raise ContractError("E2E 必须先存在成功的 Magic attempt")

    work_item_dir = core.paths.work_item_dir(work_item_id)
    magic_dir = core.paths.attempt_dir(work_item_id, "magic", magic_attempt)
    magic_result_path = magic_dir / "result.yaml"
    if not magic_result_path.is_file():
        raise ContractError(f"成功的 Magic attempt 缺少 result.yaml：{magic_result_path}")

    magic_task = core.load_task(work_item_id, magic_attempt, "magic")
    project_relative = _input_string(magic_task.inputs, "project_root")
    project_root = _resolve_under(
        work_item_dir,
        project_relative,
        work_item_dir / "project",
        "project_root",
    )
    if not project_root.is_dir():
        raise ContractError(f"Magic 声明的项目目录不存在：{project_root}")

    evaluate_attempt = _input_string(magic_task.inputs, "evaluate_attempt")
    evaluate_outputs = _input_mapping(magic_task.inputs.get("evaluate_outputs"), "evaluate_outputs")
    baseline_relative = _input_string(evaluate_outputs, "behavior_baseline")
    baseline_path = _resolve_under(
        work_item_dir,
        baseline_relative,
        work_item_dir / "stages/02-evaluate",
        "evaluate_baseline",
    )
    baseline_ids, source_sha256 = _read_baseline(baseline_path)
    work_item = core.load_work_item(work_item_id)
    if work_item.source.sha256 != source_sha256:
        raise ContractError("Evaluate 行为基线的源 ZIP 指纹与工作项不一致")

    evaluate_references: dict[str, str] = {"behavior_baseline": baseline_relative}
    for key in ("normalization_rules", "scenario_catalog", "dimension_assessment"):
        relative = evaluate_outputs.get(key)
        if relative is None:
            continue
        relative = _input_string({key: relative}, key)
        path = _resolve_under(
            work_item_dir,
            relative,
            work_item_dir / "stages/02-evaluate",
            f"evaluate_outputs.{key}",
        )
        if not path.is_file():
            raise ContractError(f"Evaluate 输出不存在：{path}")
        evaluate_references[key] = relative

    magic_outputs: dict[str, str] = {}
    for key, relative in MAGIC_OUTPUTS.items():
        path = magic_dir / relative
        if not path.is_file():
            raise ContractError(f"成功的 Magic attempt 缺少必需输出：{path}")
        magic_outputs[key] = path.relative_to(work_item_dir).as_posix()

    manifest = read_yaml(magic_dir / MAGIC_OUTPUTS["project_manifest"])
    _require_schema(manifest, "Magic project-manifest.yaml")
    if manifest.get("project_root") != project_relative:
        raise ContractError("Magic project-manifest.project_root 与 task.yaml 不一致")
    e2e_tests = _mapping(manifest.get("e2e_tests"), "project-manifest.e2e_tests")
    distribution = _mapping(manifest.get("distribution"), "project-manifest.distribution")
    e2e_tests_path = _mapping_string(e2e_tests, "path", "project-manifest.e2e_tests")
    distribution_path = _mapping_string(distribution, "path", "project-manifest.distribution")
    e2e_tests_root = _project_subpath(project_root, e2e_tests_path, "e2e_tests.path")
    distribution_root = _project_subpath(project_root, distribution_path, "distribution.path")
    if not e2e_tests_root.is_dir():
        raise ContractError(f"e2e-tests 模块目录不存在：{e2e_tests_root}")
    if not distribution_root.is_dir():
        raise ContractError(f"distribution 模块目录不存在：{distribution_root}")

    try:
        project_fingerprint = fingerprint_project(project_root)
        project_files = [asdict(entry) for entry in collect_project_files(project_root)]
    except (OSError, ValueError) as exc:
        raise ContractError(f"无法记录 E2E 测试前的 project 状态：{exc}") from exc

    optimize_attempt = core.latest_successful_attempt(work_item_id, "optimize")
    optimize_result_relative: str | None = None
    optimize_fingerprint: str | None = None
    if optimize_attempt is not None:
        optimize_dir = core.paths.attempt_dir(work_item_id, "optimize", optimize_attempt)
        optimize_result_path = optimize_dir / "result.yaml"
        if not optimize_result_path.is_file():
            raise ContractError(f"成功的 Optimize attempt 缺少 result.yaml：{optimize_result_path}")
        optimize_task = core.load_task(work_item_id, optimize_attempt, "optimize")
        if (
            optimize_task.work_item_id != work_item_id
            or optimize_task.attempt_id != optimize_attempt
            or optimize_task.stage != "optimize"
        ):
            raise ContractError("最新成功的 Optimize task 身份与 attempt 不一致")
        _input_string(optimize_task.inputs, "magic_attempt")
        if optimize_task.inputs.get("magic_attempt") != magic_attempt:
            raise ContractError("最新成功的 Optimize 引用的 Magic attempt 与当前 Magic 不一致")
        _input_string(optimize_task.inputs, "evaluate_attempt")
        if optimize_task.inputs.get("evaluate_attempt") != evaluate_attempt:
            raise ContractError("最新成功的 Optimize 引用的 Evaluate attempt 与当前 Evaluate 不一致")
        _input_string(optimize_task.inputs, "project_root")
        if optimize_task.inputs.get("project_root") != project_relative:
            raise ContractError("最新成功的 Optimize project_root 与 Magic 不一致")
        optimize_result = load_model(optimize_result_path, Result)
        if (
            optimize_result.work_item_id != work_item_id
            or optimize_result.attempt_id != optimize_attempt
            or optimize_result.stage != "optimize"
        ):
            raise ContractError("最新成功的 Optimize result 身份与 attempt 不一致")
        if optimize_result.status != ResultStatus.SUCCEEDED:
            raise ContractError("最新成功的 Optimize result 状态不是 SUCCEEDED")
        if not optimize_result.project_fingerprint:
            raise ContractError("最新成功的 Optimize 项目指纹缺失")
        if optimize_result.project_fingerprint != project_fingerprint:
            raise ContractError("最新成功的 Optimize 项目指纹与当前 project 不一致")
        optimize_result_relative = optimize_result_path.relative_to(work_item_dir).as_posix()
        optimize_fingerprint = optimize_result.project_fingerprint

    inputs: dict[str, Any] = {
        "magic_attempt": magic_attempt,
        "magic_result": magic_result_path.relative_to(work_item_dir).as_posix(),
        "magic_outputs": magic_outputs,
        "evaluate_attempt": evaluate_attempt,
        "evaluate_baseline": baseline_relative,
        "evaluate_outputs": evaluate_references,
        "baseline_source_zip_sha256": source_sha256,
        "baseline_scenario_ids": sorted(baseline_ids),
        "project_root": project_relative,
        "project_fingerprint_before": project_fingerprint,
        "e2e_tests_path": e2e_tests_path,
        "distribution_path": distribution_path,
        "optimize_attempt": optimize_attempt,
        "optimize_result": optimize_result_relative,
        "optimize_project_fingerprint": optimize_fingerprint,
    }
    task = core.prepare_attempt(
        work_item_id,
        "e2e",
        trigger={"mode": trigger_mode, "requested_by": requested_by},
        inputs=inputs,
        runtime=E2E_RUNTIME,
    )
    attempt_dir = core.paths.attempt_dir(work_item_id, "e2e", task.attempt_id)
    atomic_write_text(attempt_dir / "outputs/project-fingerprint.txt", f"{project_fingerprint}\n")
    atomic_write_yaml(
        attempt_dir / "evidence/project-before.yaml",
        {
            "schema_version": 1,
            "work_item_id": work_item_id,
            "attempt_id": task.attempt_id,
            "project_root": project_relative,
            "fingerprint": project_fingerprint,
            "files": project_files,
        },
    )
    return task


def _read_baseline(path: Path) -> tuple[set[str], str]:
    try:
        payload = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise ContractError(f"无法读取 Evaluate 行为基线：{path}") from exc
    if not isinstance(payload, dict) or payload.get("schema_version") != 1:
        raise ContractError("Evaluate 行为基线必须包含 schema_version: 1")
    source_sha256 = payload.get("source_zip_sha256")
    if not isinstance(source_sha256, str) or not source_sha256.strip():
        raise ContractError("Evaluate 行为基线缺少 source_zip_sha256")
    source_sha256 = source_sha256.strip()
    if re.fullmatch(r"[0-9a-f]{64}", source_sha256) is None:
        raise ContractError("Evaluate 行为基线 source_zip_sha256 无效")
    scenarios = payload.get("scenarios")
    if not isinstance(scenarios, list) or not scenarios:
        raise ContractError("Evaluate 行为基线必须包含至少一个场景")
    identifiers: set[str] = set()
    for entry in scenarios:
        if not isinstance(entry, dict):
            raise ContractError("Evaluate 行为基线场景必须是映射")
        identifier = entry.get("scenario_id")
        if not isinstance(identifier, str) or not identifier.strip():
            raise ContractError("Evaluate 行为基线场景缺少 scenario_id")
        identifier = identifier.strip()
        if identifier in identifiers:
            raise ContractError(f"Evaluate 行为基线场景重复：{identifier}")
        identifiers.add(identifier)
    return identifiers, source_sha256


def _resolve_under(root: Path, value: str, expected_root: Path, label: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise ContractError(f"{label} 必须是安全的相对路径：{value}")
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


def _input_mapping(value: object, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ContractError(f"task.yaml 的 {label} 必须是映射")
    return value


def _input_string(mapping: object, key: str) -> str:
    if not isinstance(mapping, dict):
        raise ContractError(f"task.yaml 的 {key} 所在字段必须是映射")
    value = mapping.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ContractError(f"task.yaml 缺少非空 {key}")
    return value.strip()


def _mapping(value: object, label: str) -> dict[str, Any]:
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
        task = prepare_e2e(
            HarnessCore(args.work_root),
            args.work_item,
            trigger_mode=args.trigger_mode,
            requested_by=args.requested_by,
        )
    except (ContractError, E2EContractError, OSError, ValueError) as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False))
        raise SystemExit(1)

    core = HarnessCore(args.work_root)
    attempt_dir = core.paths.attempt_dir(task.work_item_id, task.stage, task.attempt_id)
    print(
        json.dumps(
            {
                "status": "READY",
                "work_item_id": task.work_item_id,
                "attempt_id": task.attempt_id,
                "task_path": str(attempt_dir / "task.yaml"),
                "attempt_dir": str(attempt_dir),
                "project_root": str(
                    core.paths.work_item_dir(task.work_item_id) / task.inputs["project_root"]
                ),
                "project_fingerprint_before": task.inputs["project_fingerprint_before"],
                "baseline_scenario_ids": task.inputs["baseline_scenario_ids"],
                "optimize_attempt": task.inputs["optimize_attempt"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
