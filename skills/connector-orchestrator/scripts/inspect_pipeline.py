#!/usr/bin/env python3
"""Inspect one work item's pipeline contracts, lineage, and incomplete attempts."""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.errors import ContractError  # noqa: E402
from harness_core.fingerprinting import fingerprint_project  # noqa: E402
from harness_core.models import Pipeline, Result, ResultStatus, Task, WorkItem  # noqa: E402
from harness_core.paths import STAGE_DIRS, STAGE_PREREQUISITES  # noqa: E402
from harness_core.yamlio import load_model, read_yaml, sha256_file  # noqa: E402


SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")


@dataclass
class AttemptRecord:
    stage: str
    attempt_id: str
    attempt_dir: Path
    registered: bool
    task: Task | None = None
    result: Result | None = None

    def as_json(self) -> dict[str, Any]:
        return {
            "attempt_id": self.attempt_id,
            "task_exists": (self.attempt_dir / "task.yaml").is_file(),
            "result_exists": (self.attempt_dir / "result.yaml").is_file(),
            "registered": self.registered,
            "status": self.result.status.value if self.result is not None else None,
        }


def _attempt_sort_key(name: str) -> tuple[str, int, str]:
    prefix, separator, suffix = name.rpartition("-")
    return (prefix, int(suffix) if separator and suffix.isdigit() else -1, name)


def _anomaly(
    anomalies: list[dict[str, str]],
    code: str,
    stage: str,
    detail: str,
    attempt_id: str | None = None,
) -> None:
    entry = {"code": code, "stage": stage, "detail": detail}
    if attempt_id is not None:
        entry["attempt_id"] = attempt_id
    anomalies.append(entry)


def _validate_result_files(
    record: AttemptRecord,
    anomalies: list[dict[str, str]],
) -> None:
    result = record.result
    if result is None:
        return
    report_path = record.attempt_dir / "report.md"
    if report_path.is_symlink() or not report_path.is_file():
        _anomaly(
            anomalies,
            "MISSING_REPORT",
            record.stage,
            "已提交的 attempt 缺少 report.md",
            record.attempt_id,
        )
    if result.status != ResultStatus.SUCCEEDED and not result.issues:
        _anomaly(
            anomalies,
            "MISSING_RESULT_ISSUE",
            record.stage,
            f"{result.status.value} 结果没有结构化 issue",
            record.attempt_id,
        )
    fingerprint_required = (
        result.status == ResultStatus.SUCCEEDED
        and record.stage in {"magic", "optimize", "e2e", "publish"}
    ) or (record.stage == "e2e" and result.status == ResultStatus.FAILED)
    if fingerprint_required and (
        not isinstance(result.project_fingerprint, str)
        or SHA256_PATTERN.fullmatch(result.project_fingerprint) is None
    ):
        _anomaly(
            anomalies,
            "MISSING_PROJECT_FINGERPRINT",
            record.stage,
            "该阶段结果缺少有效的 project_fingerprint",
            record.attempt_id,
        )
    for output in result.outputs:
        relative = _result_path(output.path, "outputs", record, anomalies)
        if relative is None:
            continue
        path = record.attempt_dir / relative
        if _path_uses_symlink(record.attempt_dir, relative):
            _anomaly(
                anomalies,
                "INVALID_OUTPUT_PATH",
                record.stage,
                f"声明的输出不得经过符号链接：{output.path}",
                record.attempt_id,
            )
        elif not path.is_file():
            _anomaly(
                anomalies,
                "MISSING_OUTPUT",
                record.stage,
                f"声明的输出不存在：{output.path}",
                record.attempt_id,
            )
        elif output.sha256 is not None and sha256_file(path) != output.sha256:
            _anomaly(
                anomalies,
                "OUTPUT_CHECKSUM_MISMATCH",
                record.stage,
                f"声明的输出校验和不匹配：{output.path}",
                record.attempt_id,
            )
    for evidence in result.evidence:
        relative = _result_path(evidence.path, "evidence", record, anomalies)
        if relative is None:
            continue
        evidence_path = record.attempt_dir / relative
        if _path_uses_symlink(record.attempt_dir, relative):
            _anomaly(
                anomalies,
                "INVALID_EVIDENCE_PATH",
                record.stage,
                f"声明的证据不得经过符号链接：{evidence.path}",
                record.attempt_id,
            )
        elif not evidence_path.exists():
            _anomaly(
                anomalies,
                "MISSING_EVIDENCE",
                record.stage,
                f"声明的证据不存在：{evidence.path}",
                record.attempt_id,
            )


def _result_path(
    value: str,
    expected_root: str,
    record: AttemptRecord,
    anomalies: list[dict[str, str]],
) -> Path | None:
    path = Path(value)
    if path.is_absolute() or ".." in path.parts or not path.parts or path.parts[0] != expected_root:
        _anomaly(
            anomalies,
            "INVALID_RESULT_PATH",
            record.stage,
            f"结果路径必须位于 {expected_root}/ 下：{value!r}",
            record.attempt_id,
        )
        return None
    return path


def _path_uses_symlink(root: Path, relative: Path) -> bool:
    """Return whether any existing component below root is a symbolic link."""

    current = root
    for part in relative.parts:
        current /= part
        if current.is_symlink():
            return True
    return False


def _load_attempt(
    work_item_id: str,
    stage: str,
    attempt_id: str,
    attempt_dir: Path,
    registered: bool,
    anomalies: list[dict[str, str]],
) -> AttemptRecord:
    record = AttemptRecord(stage, attempt_id, attempt_dir, registered)
    task_path = attempt_dir / "task.yaml"
    result_path = attempt_dir / "result.yaml"
    if task_path.is_symlink():
        _anomaly(
            anomalies,
            "SYMLINK_TASK",
            stage,
            "task.yaml 不得是符号链接",
            attempt_id,
        )
    elif not task_path.is_file():
        _anomaly(anomalies, "MISSING_TASK", stage, "attempt 目录缺少 task.yaml", attempt_id)
    else:
        try:
            record.task = load_model(task_path, Task)
        except ContractError as exc:
            _anomaly(anomalies, "INVALID_TASK", stage, str(exc), attempt_id)
        if record.task is not None and (
            record.task.work_item_id != work_item_id
            or record.task.stage != stage
            or record.task.attempt_id != attempt_id
        ):
            _anomaly(
                anomalies,
                "TASK_IDENTITY_MISMATCH",
                stage,
                "task.yaml 身份与路径不一致",
                attempt_id,
            )

    if result_path.is_symlink():
        _anomaly(
            anomalies,
            "SYMLINK_RESULT",
            stage,
            "result.yaml 不得是符号链接",
            attempt_id,
        )
    elif result_path.is_file():
        try:
            record.result = load_model(result_path, Result)
        except ContractError as exc:
            _anomaly(anomalies, "INVALID_RESULT", stage, str(exc), attempt_id)
        if record.result is not None and (
            record.result.work_item_id != work_item_id
            or record.result.stage != stage
            or record.result.attempt_id != attempt_id
        ):
            _anomaly(
                anomalies,
                "RESULT_IDENTITY_MISMATCH",
                stage,
                "result.yaml 身份与路径不一致",
                attempt_id,
            )
        if not registered:
            _anomaly(
                anomalies,
                "UNREGISTERED_RESULT",
                stage,
                "result.yaml 未登记到 pipeline.yaml",
                attempt_id,
            )
        _validate_result_files(record, anomalies)
    elif record.task is not None:
        _anomaly(
            anomalies,
            "INCOMPLETE_ATTEMPT",
            stage,
            "attempt 已创建但没有 result.yaml",
            attempt_id,
        )
    return record


def _require_reference(
    records: dict[tuple[str, str], AttemptRecord],
    anomalies: list[dict[str, str]],
    owner: AttemptRecord,
    referenced_stage: str,
    attempt_id: Any,
    expected_status: ResultStatus,
    label: str,
    *,
    optional: bool = False,
) -> AttemptRecord | None:
    if optional and attempt_id is None:
        return None
    if not isinstance(attempt_id, str) or not attempt_id:
        _anomaly(
            anomalies,
            "INVALID_UPSTREAM_REFERENCE",
            owner.stage,
            f"{label} 缺少有效 attempt ID",
            owner.attempt_id,
        )
        return None
    referenced = records.get((referenced_stage, attempt_id))
    if referenced is None or referenced.result is None:
        _anomaly(
            anomalies,
            "INVALID_UPSTREAM_REFERENCE",
            owner.stage,
            f"{label} 引用不存在的 {referenced_stage} attempt：{attempt_id}",
            owner.attempt_id,
        )
        return None
    if referenced.result.status != expected_status:
        _anomaly(
            anomalies,
            "INVALID_UPSTREAM_STATUS",
            owner.stage,
            (
                f"{label} 要求 {referenced_stage}={expected_status.value}，"
                f"实际为 {referenced.result.status.value}"
            ),
            owner.attempt_id,
        )
        return None
    return referenced


def _validate_lineage(
    work_item_dir: Path,
    records: dict[tuple[str, str], AttemptRecord],
    anomalies: list[dict[str, str]],
) -> None:
    for owner in records.values():
        if owner.task is None or owner.result is None:
            continue
        if owner.stage == "e2e" and owner.result.status == ResultStatus.FAILED:
            _validate_failed_e2e_issues(owner, anomalies)
        expected_prerequisites = STAGE_PREREQUISITES[owner.stage]
        actual_prerequisites = [item.stage for item in owner.task.prerequisites]
        if actual_prerequisites != expected_prerequisites:
            _anomaly(
                anomalies,
                "PREREQUISITE_SET_MISMATCH",
                owner.stage,
                f"prerequisites 应为 {expected_prerequisites}，实际为 {actual_prerequisites}",
                owner.attempt_id,
            )
        for prerequisite in owner.task.prerequisites:
            referenced = _require_reference(
                records,
                anomalies,
                owner,
                prerequisite.stage,
                prerequisite.attempt_id,
                ResultStatus.SUCCEEDED,
                "prerequisite",
            )
            if referenced is not None:
                expected_path = (
                    referenced.attempt_dir / "result.yaml"
                ).relative_to(work_item_dir).as_posix()
                if prerequisite.result != expected_path:
                    _anomaly(
                        anomalies,
                        "PREREQUISITE_PATH_MISMATCH",
                        owner.stage,
                        f"prerequisite result 路径不匹配：{prerequisite.result}",
                        owner.attempt_id,
                    )
                declared_result = owner.task.inputs.get(
                    f"{prerequisite.stage}_result"
                )
                if declared_result is not None and declared_result != expected_path:
                    _anomaly(
                        anomalies,
                        "UPSTREAM_RESULT_PATH_MISMATCH",
                        owner.stage,
                        (
                            f"inputs.{prerequisite.stage}_result 未引用 prerequisite "
                            f"选择的 {prerequisite.stage} attempt"
                        ),
                        owner.attempt_id,
                    )

        inputs = owner.task.inputs
        project_root = inputs.get("project_root")
        if project_root is not None:
            if not isinstance(project_root, str):
                _anomaly(
                    anomalies,
                    "INVALID_PROJECT_ROOT",
                    owner.stage,
                    "project_root 必须是安全的相对路径",
                    owner.attempt_id,
                )
            else:
                try:
                    _safe_project_path(work_item_dir, project_root)
                except ValueError as exc:
                    _anomaly(
                        anomalies,
                        "INVALID_PROJECT_ROOT",
                        owner.stage,
                        str(exc),
                        owner.attempt_id,
                    )
        if owner.stage == "magic":
            evaluate = _require_reference(
                records,
                anomalies,
                owner,
                "evaluate",
                inputs.get("evaluate_attempt"),
                ResultStatus.SUCCEEDED,
                "evaluate_attempt",
            )
            _compare_attempt_reference(
                anomalies,
                owner,
                _prerequisite_attempt(owner, "evaluate"),
                evaluate,
                "Magic prerequisite/evaluate_attempt",
            )
        elif owner.stage == "optimize":
            magic = _require_reference(
                records,
                anomalies,
                owner,
                "magic",
                inputs.get("magic_attempt"),
                ResultStatus.SUCCEEDED,
                "magic_attempt",
            )
            evaluate = _require_reference(
                records,
                anomalies,
                owner,
                "evaluate",
                inputs.get("evaluate_attempt"),
                ResultStatus.SUCCEEDED,
                "evaluate_attempt",
            )
            _compare_attempt_reference(
                anomalies,
                owner,
                _prerequisite_attempt(owner, "magic"),
                magic,
                "Optimize prerequisite/magic_attempt",
            )
            if magic is not None and evaluate is not None:
                _compare_attempt_reference(
                    anomalies,
                    owner,
                    magic.task.inputs.get("evaluate_attempt") if magic.task else None,
                    evaluate,
                    "Optimize Magic/Evaluate lineage",
                )
            if magic is not None and magic.task is not None:
                _compare_value_reference(
                    anomalies,
                    owner,
                    inputs.get("project_root"),
                    magic.task.inputs.get("project_root"),
                    "Optimize/Magic project_root",
                )
            _validate_optimize_repair(records, anomalies, owner)
        elif owner.stage == "e2e":
            magic = _require_reference(
                records,
                anomalies,
                owner,
                "magic",
                inputs.get("magic_attempt"),
                ResultStatus.SUCCEEDED,
                "magic_attempt",
            )
            evaluate = _require_reference(
                records,
                anomalies,
                owner,
                "evaluate",
                inputs.get("evaluate_attempt"),
                ResultStatus.SUCCEEDED,
                "evaluate_attempt",
            )
            optimize = _require_reference(
                records,
                anomalies,
                owner,
                "optimize",
                inputs.get("optimize_attempt"),
                ResultStatus.SUCCEEDED,
                "optimize_attempt",
                optional=True,
            )
            _compare_attempt_reference(
                anomalies,
                owner,
                _prerequisite_attempt(owner, "magic"),
                magic,
                "E2E prerequisite/magic_attempt",
            )
            if magic is not None and evaluate is not None:
                _compare_attempt_reference(
                    anomalies,
                    owner,
                    magic.task.inputs.get("evaluate_attempt") if magic.task else None,
                    evaluate,
                    "E2E Magic/Evaluate lineage",
                )
            if magic is not None and magic.task is not None:
                _compare_value_reference(
                    anomalies,
                    owner,
                    inputs.get("project_root"),
                    magic.task.inputs.get("project_root"),
                    "E2E/Magic project_root",
                )
            if optimize is not None:
                if magic is not None:
                    _compare_attempt_reference(
                        anomalies,
                        owner,
                        optimize.task.inputs.get("magic_attempt") if optimize.task else None,
                        magic,
                        "E2E Optimize/Magic lineage",
                    )
                if evaluate is not None:
                    _compare_attempt_reference(
                        anomalies,
                        owner,
                        optimize.task.inputs.get("evaluate_attempt") if optimize.task else None,
                        evaluate,
                        "E2E Optimize/Evaluate lineage",
                    )
                if optimize.task is not None:
                    _compare_value_reference(
                        anomalies,
                        owner,
                        inputs.get("project_root"),
                        optimize.task.inputs.get("project_root"),
                        "E2E/Optimize project_root",
                    )
                _compare_optional_result_path(
                    work_item_dir,
                    anomalies,
                    owner,
                    "optimize_result",
                    optimize,
                )
                _compare_fingerprint(
                    anomalies,
                    owner,
                    inputs.get("optimize_project_fingerprint"),
                    optimize.result.project_fingerprint,
                    "Optimize project fingerprint",
                )
                _compare_fingerprint(
                    anomalies,
                    owner,
                    inputs.get("project_fingerprint_before"),
                    optimize.result.project_fingerprint,
                    "E2E/Optimize project fingerprint",
                )
            elif any(
                inputs.get(key) is not None
                for key in ("optimize_result", "optimize_project_fingerprint")
            ):
                _anomaly(
                    anomalies,
                    "UNEXPECTED_OPTIMIZE_INPUT",
                    owner.stage,
                    "optimize_attempt 为空时不得声明 Optimize result 或项目指纹",
                    owner.attempt_id,
                )
            if (
                owner.result.status in {ResultStatus.SUCCEEDED, ResultStatus.FAILED}
                or owner.result.project_fingerprint is not None
            ):
                _compare_fingerprint(
                    anomalies,
                    owner,
                    inputs.get("project_fingerprint_before"),
                    owner.result.project_fingerprint,
                    "E2E project fingerprint",
                )
        elif owner.stage == "publish":
            e2e = _require_reference(
                records,
                anomalies,
                owner,
                "e2e",
                inputs.get("e2e_attempt"),
                ResultStatus.SUCCEEDED,
                "e2e_attempt",
            )
            evaluate = _require_reference(
                records,
                anomalies,
                owner,
                "evaluate",
                inputs.get("evaluate_attempt"),
                ResultStatus.SUCCEEDED,
                "evaluate_attempt",
            )
            _compare_attempt_reference(
                anomalies,
                owner,
                _prerequisite_attempt(owner, "e2e"),
                e2e,
                "Publish prerequisite/e2e_attempt",
            )
            if e2e is not None:
                declared_e2e_task = inputs.get("e2e_task")
                if declared_e2e_task is not None:
                    expected_e2e_task = (e2e.attempt_dir / "task.yaml").relative_to(
                        work_item_dir
                    ).as_posix()
                    if declared_e2e_task != expected_e2e_task:
                        _anomaly(
                            anomalies,
                            "UPSTREAM_TASK_PATH_MISMATCH",
                            owner.stage,
                            "inputs.e2e_task 未引用所选 E2E attempt 的 task.yaml",
                            owner.attempt_id,
                        )
                if evaluate is not None:
                    _compare_attempt_reference(
                        anomalies,
                        owner,
                        e2e.task.inputs.get("evaluate_attempt") if e2e.task else None,
                        evaluate,
                        "Publish E2E/Evaluate lineage",
                    )
                if e2e.task is not None:
                    _compare_value_reference(
                        anomalies,
                        owner,
                        inputs.get("project_root"),
                        e2e.task.inputs.get("project_root"),
                        "Publish/E2E project_root",
                    )
                _compare_fingerprint(
                    anomalies,
                    owner,
                    inputs.get("e2e_project_fingerprint"),
                    e2e.result.project_fingerprint,
                    "Publish E2E project fingerprint",
                )
                if (
                    owner.result.status == ResultStatus.SUCCEEDED
                    or owner.result.project_fingerprint is not None
                ):
                    _compare_fingerprint(
                        anomalies,
                        owner,
                        owner.result.project_fingerprint,
                        e2e.result.project_fingerprint,
                        "Publish result project fingerprint",
                    )


def _compare_optional_result_path(
    work_item_dir: Path,
    anomalies: list[dict[str, str]],
    owner: AttemptRecord,
    input_key: str,
    expected: AttemptRecord,
) -> None:
    declared = owner.task.inputs.get(input_key)
    if declared is None:
        return
    expected_path = (expected.attempt_dir / "result.yaml").relative_to(
        work_item_dir
    ).as_posix()
    if declared != expected_path:
        _anomaly(
            anomalies,
            "UPSTREAM_RESULT_PATH_MISMATCH",
            owner.stage,
            f"inputs.{input_key} 未引用所选 {expected.stage} attempt 的 result.yaml",
            owner.attempt_id,
        )


def _compare_value_reference(
    anomalies: list[dict[str, str]],
    owner: AttemptRecord,
    declared: Any,
    expected: Any,
    label: str,
) -> None:
    if not isinstance(expected, str) or declared != expected:
        _anomaly(
            anomalies,
            "UPSTREAM_LINEAGE_MISMATCH",
            owner.stage,
            f"{label} 不一致",
            owner.attempt_id,
        )


def _compare_attempt_reference(
    anomalies: list[dict[str, str]],
    owner: AttemptRecord,
    declared: Any,
    expected: AttemptRecord | None,
    label: str,
) -> None:
    if expected is not None and declared != expected.attempt_id:
        _anomaly(
            anomalies,
            "UPSTREAM_LINEAGE_MISMATCH",
            owner.stage,
            f"{label} 不一致",
            owner.attempt_id,
        )


def _validate_optimize_repair(
    records: dict[tuple[str, str], AttemptRecord],
    anomalies: list[dict[str, str]],
    owner: AttemptRecord,
) -> None:
    inputs = owner.task.inputs
    mode = inputs.get("mode")
    if mode not in {"initial", "repair"}:
        _anomaly(
            anomalies,
            "INVALID_OPTIMIZE_MODE",
            owner.stage,
            f"Optimize mode 无效：{mode!r}",
            owner.attempt_id,
        )
        return
    failure = inputs.get("e2e_failure")
    if mode == "initial":
        if failure is not None:
            _anomaly(
                anomalies,
                "UNEXPECTED_E2E_FAILURE_INPUT",
                owner.stage,
                "initial Optimize 不应包含 e2e_failure",
                owner.attempt_id,
            )
        return
    if not isinstance(failure, dict):
        _anomaly(
            anomalies,
            "MISSING_E2E_FAILURE_INPUT",
            owner.stage,
            "repair Optimize 缺少 e2e_failure mapping",
            owner.attempt_id,
        )
        return
    e2e = _require_reference(
        records,
        anomalies,
        owner,
        "e2e",
        failure.get("attempt_id"),
        ResultStatus.FAILED,
        "e2e_failure",
    )
    if e2e is not None:
        _compare_fingerprint(
            anomalies,
            owner,
            inputs.get("project_fingerprint_before"),
            e2e.result.project_fingerprint,
            "repair project_fingerprint_before",
        )
        _compare_fingerprint(
            anomalies,
            owner,
            failure.get("project_fingerprint"),
            e2e.result.project_fingerprint,
            "repair E2E project fingerprint",
        )
        expected_result = (e2e.attempt_dir / "result.yaml").relative_to(
            e2e.attempt_dir.parents[3]
        ).as_posix()
        expected_issues = (e2e.attempt_dir / "outputs/issues.yaml").relative_to(
            e2e.attempt_dir.parents[3]
        ).as_posix()
        if failure.get("result") != expected_result or failure.get("issues") != expected_issues:
            _anomaly(
                anomalies,
                "E2E_FAILURE_PATH_MISMATCH",
                owner.stage,
                "repair Optimize 的失败 E2E 路径引用不一致",
                owner.attempt_id,
            )
        result_issue_ids = sorted(issue.id for issue in e2e.result.issues)
        if failure.get("issue_ids") != result_issue_ids:
            _anomaly(
                anomalies,
                "E2E_FAILURE_ISSUE_MISMATCH",
                owner.stage,
                "repair Optimize 的 issue_ids 与失败 E2E 不一致",
                owner.attempt_id,
            )


def _validate_failed_e2e_issues(
    owner: AttemptRecord,
    anomalies: list[dict[str, str]],
) -> None:
    issues_path = owner.attempt_dir / "outputs/issues.yaml"
    if (
        _path_uses_symlink(owner.attempt_dir, Path("outputs/issues.yaml"))
        or not issues_path.is_file()
    ):
        _anomaly(
            anomalies,
            "MISSING_E2E_ISSUES",
            owner.stage,
            "失败 E2E 缺少普通文件 outputs/issues.yaml",
            owner.attempt_id,
        )
        return
    try:
        payload = read_yaml(issues_path)
    except ContractError as exc:
        _anomaly(
            anomalies,
            "INVALID_E2E_ISSUES",
            owner.stage,
            str(exc),
            owner.attempt_id,
        )
        return
    entries = payload.get("issues") if payload.get("schema_version") == 1 else None
    if not isinstance(entries, list) or not entries:
        _anomaly(
            anomalies,
            "INVALID_E2E_ISSUES",
            owner.stage,
            "outputs/issues.yaml 必须包含 schema_version: 1 和非空 issues",
            owner.attempt_id,
        )
        return
    file_issue_ids: list[str] = []
    for entry in entries:
        identifier = entry.get("id") if isinstance(entry, dict) else None
        if not isinstance(identifier, str) or not identifier:
            _anomaly(
                anomalies,
                "INVALID_E2E_ISSUES",
                owner.stage,
                "outputs/issues.yaml 包含无效 issue ID",
                owner.attempt_id,
            )
            return
        file_issue_ids.append(identifier)
    result_issue_ids = [issue.id for issue in owner.result.issues]
    if len(set(file_issue_ids)) != len(file_issue_ids) or set(file_issue_ids) != set(
        result_issue_ids
    ):
        _anomaly(
            anomalies,
            "E2E_ISSUE_SET_MISMATCH",
            owner.stage,
            "outputs/issues.yaml 与 result.yaml 的 issue 集合不一致",
            owner.attempt_id,
        )


def _compare_fingerprint(
    anomalies: list[dict[str, str]],
    owner: AttemptRecord,
    declared: Any,
    expected: Any,
    label: str,
) -> None:
    if not isinstance(declared, str) or not isinstance(expected, str) or declared != expected:
        _anomaly(
            anomalies,
            "FINGERPRINT_REFERENCE_MISMATCH",
            owner.stage,
            f"{label} 不一致",
            owner.attempt_id,
        )


def _current_lineage(
    work_item_dir: Path,
    pipeline: Pipeline,
    records: dict[tuple[str, str], AttemptRecord],
    anomalies: list[dict[str, str]],
) -> dict[str, Any]:
    current: dict[str, str | None] = {stage: None for stage in STAGE_DIRS}
    stale_reasons: list[str] = []

    def latest_success(stage: str) -> AttemptRecord | None:
        summary = pipeline.stages[stage]
        if (
            summary.status != ResultStatus.SUCCEEDED
            or summary.latest_attempt is None
            or summary.latest_attempt != summary.latest_successful_attempt
        ):
            return None
        record = records.get((stage, summary.latest_attempt))
        if record is None or record.task is None or record.result is None:
            return None
        return record

    init = latest_success("init")
    current["init"] = init.attempt_id if init is not None else None

    evaluate = latest_success("evaluate")
    if evaluate is not None and _prerequisite_attempt(evaluate, "init") == current["init"]:
        current["evaluate"] = evaluate.attempt_id
    elif evaluate is not None:
        stale_reasons.append("Evaluate 未引用当前 Init 成功结果")

    magic = latest_success("magic")
    if magic is not None and magic.task.inputs.get("evaluate_attempt") == current["evaluate"]:
        current["magic"] = magic.attempt_id
    elif magic is not None:
        stale_reasons.append("Magic 未引用当前 Evaluate 成功结果")

    # A project may legitimately differ from Magic after a successful Optimize,
    # but an Optimize from an older Magic lineage must not hide drift in a new one.
    optimize = latest_success("optimize")
    optimize_matches_magic = (
        optimize is not None
        and current["magic"] is not None
        and optimize.task.inputs.get("magic_attempt") == current["magic"]
        and optimize.task.inputs.get("evaluate_attempt") == current["evaluate"]
        and optimize.task.inputs.get("project_root")
        == magic.task.inputs.get("project_root")
    )
    if current["magic"] is not None and not optimize_matches_magic:
        project_root = magic.task.inputs.get("project_root")
        if isinstance(project_root, str):
            try:
                project_path = _safe_project_path(work_item_dir, project_root)
                actual_fingerprint = fingerprint_project(project_path)
            except (OSError, ValueError) as exc:
                _anomaly(
                    anomalies,
                    "PROJECT_FINGERPRINT_ERROR",
                    "magic",
                    str(exc),
                    magic.attempt_id,
                )
                current["magic"] = None
            else:
                if actual_fingerprint != magic.result.project_fingerprint:
                    current["magic"] = None
                    stale_reasons.append(
                        "当前 project/ 与最新成功 Magic 的项目指纹不一致"
                    )
        else:
            current["magic"] = None
            stale_reasons.append("最新成功 Magic 缺少 project_root")

    if optimize is not None and (
        optimize.task.inputs.get("magic_attempt") == current["magic"]
        and optimize.task.inputs.get("evaluate_attempt") == current["evaluate"]
        and magic is not None
        and optimize.task.inputs.get("project_root")
        == magic.task.inputs.get("project_root")
    ):
        project_root = optimize.task.inputs.get("project_root")
        if isinstance(project_root, str):
            try:
                project_path = _safe_project_path(work_item_dir, project_root)
                actual_fingerprint = fingerprint_project(project_path)
            except (OSError, ValueError) as exc:
                _anomaly(
                    anomalies,
                    "PROJECT_FINGERPRINT_ERROR",
                    "optimize",
                    str(exc),
                    optimize.attempt_id,
                )
            else:
                if actual_fingerprint == optimize.result.project_fingerprint:
                    current["optimize"] = optimize.attempt_id
                else:
                    stale_reasons.append(
                        "当前 project/ 与最新成功 Optimize 的项目指纹不一致"
                    )
        else:
            stale_reasons.append("最新成功 Optimize 缺少 project_root")
    elif optimize is not None:
        stale_reasons.append("Optimize 未引用当前 Magic/Evaluate 成功结果")

    e2e = latest_success("e2e")
    if e2e is not None and (
        current["optimize"] is not None
        and e2e.task.inputs.get("magic_attempt") == current["magic"]
        and e2e.task.inputs.get("evaluate_attempt") == current["evaluate"]
        and e2e.task.inputs.get("optimize_attempt") == current["optimize"]
        and magic is not None
        and optimize is not None
        and e2e.task.inputs.get("project_root") == magic.task.inputs.get("project_root")
        and e2e.task.inputs.get("project_root")
        == optimize.task.inputs.get("project_root")
        and e2e.task.inputs.get("optimize_project_fingerprint")
        == optimize.result.project_fingerprint
        and e2e.task.inputs.get("project_fingerprint_before")
        == optimize.result.project_fingerprint
    ):
        project_root = e2e.task.inputs.get("project_root")
        if isinstance(project_root, str):
            try:
                project_path = _safe_project_path(work_item_dir, project_root)
                actual_fingerprint = fingerprint_project(project_path)
            except (OSError, ValueError) as exc:
                _anomaly(
                    anomalies,
                    "PROJECT_FINGERPRINT_ERROR",
                    "e2e",
                    str(exc),
                    e2e.attempt_id,
                )
            else:
                if actual_fingerprint == e2e.result.project_fingerprint:
                    current["e2e"] = e2e.attempt_id
                else:
                    stale_reasons.append("当前 project/ 与最新成功 E2E 的项目指纹不一致")
        else:
            stale_reasons.append("最新成功 E2E 缺少 project_root")
    elif e2e is not None:
        stale_reasons.append("E2E 未引用当前 Magic/Evaluate/Optimize 成功结果")

    publish = latest_success("publish")
    if publish is not None and (
        publish.task.inputs.get("e2e_attempt") == current["e2e"]
        and e2e is not None
        and publish.task.inputs.get("evaluate_attempt")
        == e2e.task.inputs.get("evaluate_attempt")
        and publish.task.inputs.get("project_root")
        == e2e.task.inputs.get("project_root")
        and publish.task.inputs.get("e2e_project_fingerprint")
        == e2e.result.project_fingerprint
        and publish.result.project_fingerprint == e2e.result.project_fingerprint
    ):
        current["publish"] = publish.attempt_id
    elif publish is not None:
        stale_reasons.append("Publish 未引用当前 E2E 成功结果")

    first_stale_upstream = next(
        (stage for stage in ("init", "evaluate", "magic") if current[stage] is None),
        None,
    )
    latest_e2e = pipeline.stages["e2e"]
    if first_stale_upstream is not None:
        resume_stage = first_stale_upstream
    elif latest_e2e.status == ResultStatus.FAILED:
        latest_failure_id = latest_e2e.latest_attempt
        failure_consumed = False
        if (
            optimize is not None
            and current["optimize"] == optimize.attempt_id
            and latest_failure_id is not None
        ):
            failure = optimize.task.inputs.get("e2e_failure")
            failure_consumed = (
                optimize.task.inputs.get("mode") == "repair"
                and isinstance(failure, dict)
                and failure.get("attempt_id") == latest_failure_id
            )
        resume_stage = "e2e" if failure_consumed else "optimize"
    else:
        resume_stage = next((stage for stage, attempt_id in current.items() if attempt_id is None), None)
    return {
        "current_attempts": current,
        "recommended_resume_stage": resume_stage,
        "stale_reasons": stale_reasons,
    }


def _prerequisite_attempt(record: AttemptRecord, stage: str) -> str | None:
    for prerequisite in record.task.prerequisites:
        if prerequisite.stage == stage:
            return prerequisite.attempt_id
    return None


def _safe_project_path(work_item_dir: Path, value: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise ValueError(f"project_root 不是安全相对路径：{value!r}")
    if _path_uses_symlink(work_item_dir, relative):
        raise ValueError(f"project_root 不得经过符号链接：{value!r}")
    project_candidate = work_item_dir / "project"
    project_root = project_candidate.resolve()
    try:
        project_root.relative_to(work_item_dir.resolve())
    except ValueError as exc:
        raise ValueError("project/ 解析后超出工作项目录") from exc
    candidate = (work_item_dir / relative).resolve()
    try:
        candidate.relative_to(project_root)
    except ValueError as exc:
        raise ValueError(f"project_root 必须位于 {project_root} 内") from exc
    return candidate


def inspect_pipeline(work_root: Path, work_item_id: str) -> dict[str, Any]:
    if not work_item_id or Path(work_item_id).name != work_item_id or work_item_id in {".", ".."}:
        raise ValueError(f"工作项 ID 无效：{work_item_id!r}")
    resolved_root = work_root.expanduser().resolve()
    work_item_candidate = resolved_root / work_item_id
    if work_item_candidate.is_symlink():
        raise ValueError("工作项目录不得是符号链接")
    work_item_dir = work_item_candidate.resolve()
    if work_item_dir.parent != resolved_root:
        raise ValueError("工作项目录必须直接位于 work-root 下")
    work_item_path = work_item_dir / "work-item.yaml"
    pipeline_path = work_item_dir / "pipeline.yaml"
    if work_item_path.is_symlink() or pipeline_path.is_symlink():
        raise ValueError("work-item.yaml 和 pipeline.yaml 不得是符号链接")
    work_item = load_model(work_item_path, WorkItem)
    pipeline = load_model(pipeline_path, Pipeline)
    if work_item.work_item_id != work_item_id or pipeline.work_item_id != work_item_id:
        raise ValueError("工作项或 pipeline 身份与目录不匹配")

    anomalies: list[dict[str, str]] = []
    stages: dict[str, Any] = {}
    records: dict[tuple[str, str], AttemptRecord] = {}
    for stage, directory in STAGE_DIRS.items():
        summary = pipeline.stages.get(stage)
        if summary is None:
            raise ValueError(f"pipeline.yaml 缺少阶段 {stage!r}")
        registered = list(summary.attempts)
        if len(set(registered)) != len(registered):
            _anomaly(
                anomalies,
                "DUPLICATE_REGISTERED_ATTEMPT",
                stage,
                "pipeline attempts 不得重复",
            )

        stages_dir = work_item_dir / "stages"
        stage_dir = stages_dir / directory
        attempts_dir = stage_dir / "attempts"
        unsafe_attempts_root = (
            stages_dir.is_symlink() or stage_dir.is_symlink() or attempts_dir.is_symlink()
        )
        if unsafe_attempts_root:
            _anomaly(
                anomalies,
                "SYMLINK_ATTEMPTS_ROOT",
                stage,
                "阶段目录和 attempts 目录不得是符号链接",
            )
        filesystem_ids = (
            sorted(
                (child.name for child in attempts_dir.iterdir() if child.is_dir()),
                key=_attempt_sort_key,
            )
            if attempts_dir.is_dir() and not unsafe_attempts_root
            else []
        )
        attempt_records: list[AttemptRecord] = []
        for attempt_id in filesystem_ids:
            attempt_dir = attempts_dir / attempt_id
            if attempt_dir.is_symlink():
                _anomaly(
                    anomalies,
                    "SYMLINK_ATTEMPT",
                    stage,
                    "attempt 目录不得是符号链接",
                    attempt_id,
                )
                attempt_records.append(
                    AttemptRecord(stage, attempt_id, attempt_dir, attempt_id in registered)
                )
                records[(stage, attempt_id)] = attempt_records[-1]
                continue
            record = _load_attempt(
                work_item_id,
                stage,
                attempt_id,
                attempt_dir,
                attempt_id in registered,
                anomalies,
            )
            records[(stage, attempt_id)] = record
            attempt_records.append(record)

        for attempt_id in registered:
            record = records.get((stage, attempt_id))
            if record is None or record.result is None:
                _anomaly(
                    anomalies,
                    "REGISTERED_RESULT_MISSING",
                    stage,
                    "pipeline.yaml 登记的 attempt 没有合法结果",
                    attempt_id,
                )

        latest_attempt = summary.latest_attempt
        expected_latest = registered[-1] if registered else None
        if latest_attempt != expected_latest:
            _anomaly(
                anomalies,
                "LATEST_ATTEMPT_MISMATCH",
                stage,
                "latest_attempt 不是最新登记的 attempt",
            )
        latest_record = records.get((stage, latest_attempt)) if latest_attempt else None
        expected_status = (
            latest_record.result.status
            if latest_record is not None and latest_record.result is not None
            else None
        )
        if summary.status != expected_status:
            _anomaly(
                anomalies,
                "LATEST_STATUS_MISMATCH",
                stage,
                "pipeline status 与 latest result 不一致",
                latest_attempt,
            )
        if latest_attempt is not None and expected_status is None:
            _anomaly(
                anomalies,
                "LATEST_RESULT_MISSING",
                stage,
                "latest_attempt 没有合法结果",
                latest_attempt,
            )

        successful_ids = [
            attempt_id
            for attempt_id in registered
            if (record := records.get((stage, attempt_id))) is not None
            and record.result is not None
            and record.result.status == ResultStatus.SUCCEEDED
        ]
        expected_latest_successful = successful_ids[-1] if successful_ids else None
        if summary.latest_successful_attempt != expected_latest_successful:
            _anomaly(
                anomalies,
                "LATEST_SUCCESSFUL_MISMATCH",
                stage,
                "latest_successful_attempt 与已登记成功结果不一致",
            )
        stages[stage] = {
            "latest_attempt": summary.latest_attempt,
            "latest_successful_attempt": summary.latest_successful_attempt,
            "status": summary.status.value if summary.status is not None else None,
            "registered_attempts": registered,
            "filesystem_attempts": [record.as_json() for record in attempt_records],
        }

    _validate_lineage(work_item_dir, records, anomalies)
    lineage = _current_lineage(work_item_dir, pipeline, records, anomalies)
    return {
        "healthy": not anomalies,
        "work_item_id": work_item_id,
        "work_item_dir": str(work_item_dir),
        "connector": work_item.connector.model_dump(mode="json", exclude_none=False),
        "pipeline_version": pipeline.pipeline_version,
        "stages": stages,
        "lineage": lineage,
        "anomalies": anomalies,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-item", required=True)
    parser.add_argument("--work-root", type=Path, default=Path("work-items"))
    args = parser.parse_args()
    try:
        payload = inspect_pipeline(args.work_root, args.work_item)
    except (ContractError, OSError, ValueError) as exc:
        print(json.dumps({"healthy": False, "error": str(exc)}, ensure_ascii=False))
        return 1
    print(json.dumps(payload, ensure_ascii=False, indent=2, default=str))
    return 0 if payload["healthy"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
