#!/usr/bin/env python3
"""Write one immutable, concise orchestration summary under a work item."""

from __future__ import annotations

import argparse
import json
import os
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from inspect_pipeline import inspect_pipeline
from harness_core.errors import ContractError


STAGE_DIRS = {
    "init": "01-init",
    "evaluate": "02-evaluate",
    "magic": "03-magic",
    "optimize": "04-optimize",
    "e2e": "05-e2e",
    "publish": "06-publish",
}
HARD_MAX_REPAIR_ROUNDS = 10
SAFE_TOKEN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
STOP_REASON = re.compile(r"^[A-Z][A-Z0-9_]*$")
STOP_REASONS = {
    "TARGET_REACHED",
    "STAGE_FAILED",
    "NEEDS_HUMAN",
    "UNSUPPORTED",
    "REPAIR_STALLED",
    "REPAIR_LIMIT_REACHED",
    "INCOMPLETE_ATTEMPT",
    "STATE_INCONSISTENT",
    "SUBAGENT_FAILED",
}


def _mapping(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise ValueError(f"文件不存在：{path}")
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"YAML 顶层必须是 mapping：{path}")
    return payload


def _parse_time(value: str, label: str) -> str:
    normalized = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(f"{label} 必须是 ISO-8601 时间：{value!r}") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{label} 必须包含时区：{value!r}")
    return parsed.isoformat()


def _parse_attempt(value: str) -> tuple[str, str]:
    stage, separator, attempt_id = value.partition(":")
    if not separator or stage not in STAGE_DIRS or not SAFE_TOKEN.fullmatch(attempt_id):
        raise ValueError(f"attempt 必须使用 <stage:attempt_id>：{value!r}")
    return stage, attempt_id


def _cell(value: Any) -> str:
    text = " ".join(str(value).split())
    return text.replace("|", "\\|")


def _atomic_create(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.link(temporary_path, path)
    except FileExistsError as exc:
        raise ValueError(f"汇总文件已经存在，拒绝覆盖：{path}") from exc
    finally:
        temporary_path.unlink(missing_ok=True)


def _load_attempt(work_item_dir: Path, stage: str, attempt_id: str) -> dict[str, Any]:
    stages_dir = work_item_dir / "stages"
    stage_dir = stages_dir / STAGE_DIRS[stage]
    attempts_dir = stage_dir / "attempts"
    attempt_dir = attempts_dir / attempt_id
    errors: list[str] = []
    task: dict[str, Any] | None = None
    unsafe_parent = (
        stages_dir.is_symlink()
        or stage_dir.is_symlink()
        or attempts_dir.is_symlink()
        or attempt_dir.is_symlink()
    )
    if unsafe_parent:
        errors.append("阶段、attempts 和 attempt 目录不得是符号链接")
    else:
        try:
            task_path = attempt_dir / "task.yaml"
            if task_path.is_symlink():
                raise ValueError("task.yaml 不得是符号链接")
            task = _mapping(task_path)
        except (OSError, ValueError, yaml.YAMLError) as exc:
            errors.append(str(exc))
    if task is not None and (
        task.get("work_item_id") != work_item_dir.name
        or task.get("stage") != stage
        or task.get("attempt_id") != attempt_id
    ):
        errors.append("task.yaml 身份与路径不一致")

    result: dict[str, Any] | None = None
    result_path = attempt_dir / "result.yaml"
    if not unsafe_parent:
        if result_path.is_symlink():
            errors.append("result.yaml 不得是符号链接")
        elif result_path.is_file():
            try:
                result = _mapping(result_path)
            except (OSError, ValueError, yaml.YAMLError) as exc:
                errors.append(str(exc))
    if result is not None:
        if (
            result.get("work_item_id") != work_item_dir.name
            or result.get("stage") != stage
            or result.get("attempt_id") != attempt_id
        ):
            errors.append("result.yaml 身份与路径不一致")

    report_path = attempt_dir / "report.md"
    if not unsafe_parent and report_path.is_symlink():
        errors.append("report.md 不得是符号链接")
    if errors:
        status = "CORRUPT"
        summary = "；".join(errors)
    elif result is None:
        status = "INCOMPLETE"
        summary = "attempt 未提交 result.yaml"
    else:
        status = result.get("status", "CORRUPT")
        summary = result.get("summary", "result.yaml 未提供摘要")
    return {
        "stage": stage,
        "attempt_id": attempt_id,
        "attempt_dir": attempt_dir,
        "task": task,
        "result": result,
        "status": status,
        "summary": summary,
        "errors": errors,
        "report": (
            report_path
            if not unsafe_parent
            and not errors
            and report_path.is_file()
            and not report_path.is_symlink()
            else None
        ),
    }


def _validate_run_attempts(
    work_item_dir: Path,
    attempts: list[dict[str, Any]],
    run_id: str,
    target_stage: str,
    stop_reason: str,
    repair_rounds: int,
    max_repair_rounds: int,
) -> dict[str, Any] | None:
    tolerant_reasons = {"STATE_INCONSISTENT", "INCOMPLETE_ATTEMPT", "SUBAGENT_FAILED"}
    pipeline: dict[str, Any] | None = None
    try:
        pipeline_path = work_item_dir / "pipeline.yaml"
        if pipeline_path.is_symlink():
            raise ValueError("pipeline.yaml 不得是符号链接")
        pipeline = _mapping(pipeline_path)
        if not isinstance(pipeline.get("stages"), dict):
            raise ValueError("pipeline.yaml 的 stages 必须是 mapping")
    except (OSError, ValueError, yaml.YAMLError):
        if stop_reason not in tolerant_reasons:
            raise
        pipeline = None

    repair_attempts = 0
    unknown_optimize_attempts = 0
    expected_requester = f"connector-orchestrator:{run_id}"
    provided_attempts = {(entry["stage"], entry["attempt_id"]) for entry in attempts}
    discovered_attempts = _discover_run_attempts(work_item_dir, expected_requester)
    missing_attempts = sorted(discovered_attempts - provided_attempts)
    if missing_attempts:
        rendered = ", ".join(f"{stage}:{attempt_id}" for stage, attempt_id in missing_attempts)
        raise ValueError(f"汇总遗漏本次编排创建的 attempt：{rendered}")
    for entry in attempts:
        task = entry["task"]
        if task is None:
            if entry["stage"] == "optimize":
                unknown_optimize_attempts += 1
            if stop_reason not in tolerant_reasons:
                raise ValueError(
                    f"正常终止的汇总不能包含损坏 attempt：{entry['stage']}:{entry['attempt_id']}"
                )
            continue
        trigger = task.get("trigger")
        if not isinstance(trigger, dict) or (
            trigger.get("mode") != "orchestrated"
            or trigger.get("requested_by") != expected_requester
        ):
            raise ValueError(
                f"attempt 不属于本次编排 run：{entry['stage']}:{entry['attempt_id']}"
            )
        inputs = task.get("inputs")
        if entry["stage"] == "optimize":
            if isinstance(inputs, dict) and inputs.get("mode") == "repair":
                repair_attempts += 1
            elif not isinstance(inputs, dict) or inputs.get("mode") != "initial":
                unknown_optimize_attempts += 1
        if entry["errors"]:
            if stop_reason not in tolerant_reasons:
                raise ValueError(
                    f"正常终止的汇总不能包含损坏 attempt：{entry['stage']}:{entry['attempt_id']}"
                )
            continue
        if entry["result"] is not None and pipeline is not None:
            stage_summary = pipeline.get("stages", {}).get(entry["stage"], {})
            registered = stage_summary.get("attempts", []) if isinstance(stage_summary, dict) else []
            if entry["attempt_id"] not in registered and stop_reason not in tolerant_reasons:
                raise ValueError(
                    f"attempt 结果未登记到 pipeline：{entry['stage']}:{entry['attempt_id']}"
                )
    if not repair_attempts <= repair_rounds <= repair_attempts + unknown_optimize_attempts:
        raise ValueError(
            "repair-rounds 与本次可识别的 repair Optimize attempt 数不一致："
            f"{repair_rounds} 不在 {repair_attempts}.."
            f"{repair_attempts + unknown_optimize_attempts}"
        )

    if not attempts:
        if stop_reason in {"STATE_INCONSISTENT", "SUBAGENT_FAILED"}:
            return None
        inspection = _healthy_inspection(work_item_dir)
        if stop_reason == "TARGET_REACHED":
            current_attempts = inspection.get("lineage", {}).get("current_attempts", {})
            if not isinstance(current_attempts, dict) or not current_attempts.get(target_stage):
                raise ValueError("TARGET_REACHED 但目标阶段不在当前可复用成功链中")
            return None
        if stop_reason == "REPAIR_LIMIT_REACHED":
            if repair_rounds != 0 or max_repair_rounds != 0:
                raise ValueError(
                    "无本次 attempt 的 REPAIR_LIMIT_REACHED 仅适用于 max-repair-rounds=0"
                )
            lineage = inspection.get("lineage", {})
            if not isinstance(lineage, dict) or lineage.get("recommended_resume_stage") != "optimize":
                raise ValueError("REPAIR_LIMIT_REACHED 缺少当前待修复的历史 FAILED E2E")
            stage = inspection.get("stages", {}).get("e2e", {})
            attempt_id = stage.get("latest_attempt") if isinstance(stage, dict) else None
            if stage.get("status") != "FAILED" or not isinstance(attempt_id, str):
                raise ValueError("REPAIR_LIMIT_REACHED 缺少当前待修复的历史 FAILED E2E")
            historical_failure = _load_attempt(work_item_dir, "e2e", attempt_id)
            if historical_failure["status"] != "FAILED" or historical_failure["errors"]:
                raise ValueError("历史 FAILED E2E 无法安全读取")
            if not _failure_matches_current_lineage(
                work_item_dir,
                inspection,
                historical_failure,
            ):
                raise ValueError("历史 FAILED E2E 不属于当前可修复项目链")
            return historical_failure
        raise ValueError(f"{stop_reason} 停止原因必须包含本次阶段 attempt")
    final = attempts[-1]
    final_status = final["status"]
    if stop_reason == "TARGET_REACHED" and final_status != "SUCCEEDED":
        raise ValueError("TARGET_REACHED 的最后一次 attempt 必须为 SUCCEEDED")
    if stop_reason == "TARGET_REACHED" and final["stage"] != target_stage:
        raise ValueError("TARGET_REACHED 的最后一次 attempt 必须属于目标阶段")
    if stop_reason == "TARGET_REACHED":
        inspection = _healthy_inspection(work_item_dir)
        current_attempts = inspection.get("lineage", {}).get("current_attempts", {})
        if (
            not isinstance(current_attempts, dict)
            or current_attempts.get(target_stage) != final["attempt_id"]
        ):
            raise ValueError("TARGET_REACHED 的最后一次 attempt 不在当前可复用成功链中")
    if stop_reason == "STAGE_FAILED" and not (
        final_status == "FAILED" and final["stage"] != "e2e"
    ):
        raise ValueError("STAGE_FAILED 的最后一次 attempt 必须是非 E2E FAILED")
    if stop_reason in {"REPAIR_STALLED", "REPAIR_LIMIT_REACHED"} and not (
        final["stage"] == "e2e" and final_status == "FAILED"
    ):
        raise ValueError(f"{stop_reason} 的最后一次 attempt 必须是 FAILED E2E")
    if stop_reason == "REPAIR_LIMIT_REACHED" and repair_rounds != max_repair_rounds:
        raise ValueError("REPAIR_LIMIT_REACHED 时 repair-rounds 必须达到本次上限")
    if stop_reason == "NEEDS_HUMAN" and final_status != "NEEDS_HUMAN":
        raise ValueError("NEEDS_HUMAN 停止原因与最后一次 attempt 状态不一致")
    if stop_reason == "UNSUPPORTED" and final_status != "UNSUPPORTED":
        raise ValueError("UNSUPPORTED 停止原因与最后一次 attempt 状态不一致")
    if stop_reason == "INCOMPLETE_ATTEMPT" and final_status not in {
        "INCOMPLETE",
        "CORRUPT",
    }:
        raise ValueError("INCOMPLETE_ATTEMPT 的最后一次 attempt 必须未完成或已损坏")
    return None


def _validate_publish_metadata(
    attempts: list[dict[str, Any]],
    github_write_authorized: bool,
    github_visibility: str,
) -> None:
    for entry in attempts:
        if entry["stage"] != "publish" or not isinstance(entry.get("task"), dict):
            continue
        task = entry["task"]
        runtime = task.get("runtime")
        inputs = task.get("inputs")
        if not isinstance(runtime, dict) or not isinstance(inputs, dict):
            raise ValueError("Publish task 缺少 runtime 或 inputs，无法核对发布授权")
        task_authorized = runtime.get("github_write_authorized")
        task_visibility = inputs.get("github_visibility")
        if not isinstance(task_authorized, bool):
            raise ValueError("Publish task 的 github_write_authorized 必须是布尔值")
        if task_visibility not in {"private", "public"}:
            raise ValueError("Publish task 的 github_visibility 无效")
        if task_authorized != github_write_authorized:
            raise ValueError(
                "汇总的 GitHub 写入授权与 Publish task 不一致；必须使用实际 task 参数"
            )
        if task_visibility != github_visibility:
            raise ValueError(
                "汇总的 GitHub 可见性与 Publish task 不一致；必须使用实际 task 参数"
            )


def _healthy_inspection(work_item_dir: Path) -> dict[str, Any]:
    try:
        inspection = inspect_pipeline(work_item_dir.parent, work_item_dir.name)
    except (ContractError, OSError, ValueError) as exc:
        raise ValueError(f"无法验证当前流水线状态：{exc}") from exc
    if not inspection.get("healthy"):
        raise ValueError("当前流水线状态不一致，不能据此生成正常终态汇总")
    return inspection


def _failure_matches_current_lineage(
    work_item_dir: Path,
    inspection: dict[str, Any],
    failure: dict[str, Any],
) -> bool:
    task = failure.get("task")
    result = failure.get("result")
    lineage = inspection.get("lineage")
    current = lineage.get("current_attempts") if isinstance(lineage, dict) else None
    if not isinstance(task, dict) or not isinstance(result, dict) or not isinstance(current, dict):
        return False
    inputs = task.get("inputs")
    if not isinstance(inputs, dict):
        return False
    magic_attempt = current.get("magic")
    evaluate_attempt = current.get("evaluate")
    optimize_attempt = current.get("optimize")
    if (
        not isinstance(magic_attempt, str)
        or not isinstance(evaluate_attempt, str)
        or inputs.get("magic_attempt") != magic_attempt
        or inputs.get("evaluate_attempt") != evaluate_attempt
        or inputs.get("optimize_attempt") != optimize_attempt
    ):
        return False

    magic = _load_attempt(work_item_dir, "magic", magic_attempt)
    project_source = magic
    if optimize_attempt is not None:
        if not isinstance(optimize_attempt, str):
            return False
        project_source = _load_attempt(work_item_dir, "optimize", optimize_attempt)
    source_task = project_source.get("task")
    source_result = project_source.get("result")
    magic_task = magic.get("task")
    magic_inputs = magic_task.get("inputs") if isinstance(magic_task, dict) else None
    if (
        project_source.get("status") != "SUCCEEDED"
        or project_source.get("errors")
        or not isinstance(source_task, dict)
        or not isinstance(source_result, dict)
        or not isinstance(magic_task, dict)
        or not isinstance(magic_inputs, dict)
        or inputs.get("project_root") != magic_inputs.get("project_root")
    ):
        return False
    expected_fingerprint = source_result.get("project_fingerprint")
    return (
        isinstance(expected_fingerprint, str)
        and result.get("project_fingerprint") == expected_fingerprint
        and inputs.get("project_fingerprint_before") == expected_fingerprint
    )


def _discover_run_attempts(
    work_item_dir: Path,
    expected_requester: str,
) -> set[tuple[str, str]]:
    discovered: set[tuple[str, str]] = set()
    for stage, directory in STAGE_DIRS.items():
        stages_dir = work_item_dir / "stages"
        stage_dir = stages_dir / directory
        attempts_dir = stage_dir / "attempts"
        if (
            stages_dir.is_symlink()
            or stage_dir.is_symlink()
            or attempts_dir.is_symlink()
            or not attempts_dir.is_dir()
        ):
            continue
        for attempt_dir in attempts_dir.iterdir():
            if not attempt_dir.is_dir() or attempt_dir.is_symlink():
                continue
            task_path = attempt_dir / "task.yaml"
            if task_path.is_symlink() or not task_path.is_file():
                continue
            try:
                task = _mapping(task_path)
            except (OSError, ValueError, yaml.YAMLError):
                continue
            trigger = task.get("trigger")
            if isinstance(trigger, dict) and (
                trigger.get("mode") == "orchestrated"
                and trigger.get("requested_by") == expected_requester
            ):
                discovered.add((stage, attempt_dir.name))
    return discovered


def _repair_source_issues(
    work_item_dir: Path,
    entry: dict[str, Any],
) -> list[dict[str, Any]]:
    task = entry.get("task")
    if entry.get("stage") != "optimize" or not isinstance(task, dict):
        return []
    inputs = task.get("inputs")
    if not isinstance(inputs, dict) or inputs.get("mode") != "repair":
        return []
    failure = inputs.get("e2e_failure")
    if not isinstance(failure, dict):
        return []
    attempt_id = failure.get("attempt_id")
    if not isinstance(attempt_id, str) or SAFE_TOKEN.fullmatch(attempt_id) is None:
        return []
    stages_dir = work_item_dir / "stages"
    e2e_stage = stages_dir / STAGE_DIRS["e2e"]
    attempts_dir = e2e_stage / "attempts"
    attempt_dir = attempts_dir / attempt_id
    result_path = attempt_dir / "result.yaml"
    if (
        stages_dir.is_symlink()
        or e2e_stage.is_symlink()
        or attempts_dir.is_symlink()
        or attempt_dir.is_symlink()
        or result_path.is_symlink()
        or not result_path.is_file()
    ):
        return []
    expected_relative = result_path.relative_to(work_item_dir).as_posix()
    if failure.get("result") != expected_relative:
        return []
    try:
        result = _mapping(result_path)
    except (OSError, ValueError, yaml.YAMLError):
        return []
    if (
        result.get("work_item_id") != work_item_dir.name
        or result.get("stage") != "e2e"
        or result.get("attempt_id") != attempt_id
        or result.get("status") != "FAILED"
    ):
        return []
    issues = result.get("issues")
    if not isinstance(issues, list):
        return []
    return [issue for issue in issues if isinstance(issue, dict)]


def _release_details(attempts: list[dict[str, Any]]) -> list[str]:
    publish_attempts = [entry for entry in attempts if entry["stage"] == "publish"]
    if not publish_attempts:
        return []
    output_root = publish_attempts[-1]["attempt_dir"] / "outputs"
    summary_path = output_root / "release-summary.yaml"
    if output_root.is_symlink() or summary_path.is_symlink() or not summary_path.is_file():
        return []
    try:
        payload = _mapping(summary_path)
    except (OSError, ValueError, yaml.YAMLError):
        return ["- 发布摘要无法读取；请检查对应 Publish attempt 的原始证据。"]
    release = payload.get("release") if isinstance(payload.get("release"), dict) else {}
    github = payload.get("github") if isinstance(payload.get("github"), dict) else {}
    lines = [f"- 本地 release 已写入：`{str(bool(payload.get('release_written'))).lower()}`"]
    if release.get("artifact"):
        lines.append(f"- Release 产物：`{release['artifact']}`")
    if github.get("repository_url"):
        lines.append(f"- GitHub 仓库：{github['repository_url']}")
    if github.get("branch"):
        lines.append(f"- GitHub 分支：`{github['branch']}`")
    if github.get("commit_sha"):
        lines.append(f"- GitHub commit：`{github['commit_sha']}`")
    if github.get("pull_request_url"):
        lines.append(f"- Pull Request：{github['pull_request_url']}")
    if github.get("pending_approval") is not None:
        lines.append(f"- 等待审批：`{str(bool(github['pending_approval'])).lower()}`")
    return lines


def build_summary(
    *,
    work_item_dir: Path,
    work_item: dict[str, Any],
    attempts: list[dict[str, Any]],
    run_id: str,
    started_at: str,
    finished_at: str,
    target_stage: str,
    stop_reason: str,
    repair_rounds: int,
    max_repair_rounds: int,
    github_write_authorized: bool,
    github_visibility: str,
    next_action: str,
    notes: list[str],
    historical_failure: dict[str, Any] | None,
) -> str:
    connector = work_item.get("connector") if isinstance(work_item.get("connector"), dict) else {}
    lines = [
        f"# 流水线汇总：{work_item_dir.name}",
        "",
        f"- 连接器：{connector.get('name', connector.get('normalized_name', '未知'))}",
        f"- 工作项：`{work_item_dir.name}`",
        f"- Run ID：`{run_id}`",
        f"- 开始时间：`{started_at}`",
        f"- 结束时间：`{finished_at}`",
        f"- 目标阶段：`{target_stage}`",
        f"- 停止原因：`{stop_reason}`",
        f"- Repair 轮次：`{repair_rounds} / {max_repair_rounds}`",
        f"- GitHub 写入授权：`{str(github_write_authorized).lower()}`",
        f"- GitHub 可见性：`{github_visibility}`",
        "",
        "## 本次执行",
        "",
    ]
    if attempts:
        lines.extend(
            [
                "| # | 阶段 | Attempt | 状态 | 摘要 | 报告 |",
                "| ---: | --- | --- | --- | --- | --- |",
            ]
        )
        for index, entry in enumerate(attempts, start=1):
            attempt_relative = entry["attempt_dir"].relative_to(work_item_dir).as_posix()
            attempt_link = f"[{entry['attempt_id']}]({attempt_relative}/)"
            report = entry["report"]
            report_link = "无"
            if report is not None:
                report_relative = report.relative_to(work_item_dir).as_posix()
                report_link = f"[report.md]({report_relative})"
            lines.append(
                "| "
                + " | ".join(
                    [
                        str(index),
                        _cell(entry["stage"]),
                        attempt_link,
                        _cell(entry["status"]),
                        _cell(entry["summary"]),
                        report_link,
                    ]
                )
                + " |"
            )
    else:
        lines.append("本次编排未创建阶段 attempt。")

    final_issues: list[dict[str, Any]] = []
    issue_candidates: list[dict[str, Any]] = []
    if attempts and attempts[-1]["status"] != "SUCCEEDED":
        issue_candidates.extend(
            entry
            for entry in reversed(attempts)
            if entry["status"] != "SUCCEEDED" and isinstance(entry["result"], dict)
        )
    if historical_failure is not None:
        issue_candidates.append(historical_failure)
    for entry in issue_candidates:
        raw_issues = entry["result"].get("issues", [])
        if isinstance(raw_issues, list) and raw_issues:
            final_issues = [issue for issue in raw_issues if isinstance(issue, dict)]
            break
    if not final_issues and attempts and attempts[-1]["status"] in {"CORRUPT", "INCOMPLETE"}:
        for entry in reversed(attempts):
            final_issues = _repair_source_issues(work_item_dir, entry)
            if final_issues:
                break
    if final_issues:
        lines.extend(["", "## 停止问题", ""])
        for issue in final_issues:
            identifier = issue.get("id", "UNKNOWN")
            category = issue.get("category", "unknown")
            summary = issue.get("summary", "未提供摘要")
            lines.append(f"- `{identifier}` (`{category}`)：{summary}")

    release_lines = _release_details(attempts)
    if release_lines:
        lines.extend(["", "## 发布状态", "", *release_lines])

    if notes:
        lines.extend(["", "## 编排备注", ""])
        lines.extend(f"- {note}" for note in notes)

    lines.extend(["", "## 下一步", "", next_action.strip() or "无。", ""])
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-item", required=True)
    parser.add_argument("--work-root", type=Path, default=Path("work-items"))
    parser.add_argument("--started-at", required=True)
    parser.add_argument("--target-stage", choices=tuple(STAGE_DIRS), required=True)
    parser.add_argument("--stop-reason", required=True)
    parser.add_argument("--repair-rounds", type=int, required=True)
    parser.add_argument("--max-repair-rounds", type=int, default=HARD_MAX_REPAIR_ROUNDS)
    parser.add_argument("--attempt", action="append", default=[])
    parser.add_argument("--note", action="append", default=[])
    parser.add_argument("--next-action", default="无。")
    parser.add_argument("--github-write-authorized", action="store_true")
    parser.add_argument("--github-visibility", choices=("private", "public"), default="private")
    parser.add_argument("--run-id")
    args = parser.parse_args()

    try:
        if (
            not args.stop_reason
            or not STOP_REASON.fullmatch(args.stop_reason)
            or args.stop_reason not in STOP_REASONS
        ):
            raise ValueError("stop-reason 不是受支持的停止原因代码")
        if not 0 <= args.max_repair_rounds <= HARD_MAX_REPAIR_ROUNDS:
            raise ValueError(f"max-repair-rounds 必须在 0..{HARD_MAX_REPAIR_ROUNDS} 之间")
        if not 0 <= args.repair_rounds <= args.max_repair_rounds:
            raise ValueError("repair-rounds 必须在 0..max-repair-rounds 之间")
        started_at = _parse_time(args.started_at, "started-at")
        finished_at = datetime.now(timezone.utc).isoformat()
        run_id = args.run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        if not SAFE_TOKEN.fullmatch(run_id):
            raise ValueError("run-id 只能包含字母、数字、点、下划线和连字符")
        if (
            not args.work_item
            or Path(args.work_item).name != args.work_item
            or args.work_item in {".", ".."}
        ):
            raise ValueError(f"工作项 ID 无效：{args.work_item!r}")

        resolved_root = args.work_root.expanduser().resolve()
        work_item_candidate = resolved_root / args.work_item
        if work_item_candidate.is_symlink():
            raise ValueError("工作项目录不得是符号链接")
        work_item_dir = work_item_candidate.resolve()
        if work_item_dir.parent != resolved_root:
            raise ValueError("工作项目录必须直接位于 work-root 下")
        work_item_path = work_item_dir / "work-item.yaml"
        if work_item_path.is_symlink():
            raise ValueError("work-item.yaml 不得是符号链接")
        work_item = _mapping(work_item_path)
        if work_item.get("work_item_id") != args.work_item:
            raise ValueError("work-item.yaml 的 work_item_id 不匹配")
        attempt_pairs = [_parse_attempt(value) for value in args.attempt]
        if len(set(attempt_pairs)) != len(attempt_pairs):
            raise ValueError("同一 attempt 不能在汇总中重复")
        attempts = [
            _load_attempt(work_item_dir, stage, attempt_id)
            for stage, attempt_id in attempt_pairs
        ]
        _validate_publish_metadata(
            attempts,
            args.github_write_authorized,
            args.github_visibility,
        )
        historical_failure = _validate_run_attempts(
            work_item_dir,
            attempts,
            run_id,
            args.target_stage,
            args.stop_reason,
            args.repair_rounds,
            args.max_repair_rounds,
        )
        content = build_summary(
            work_item_dir=work_item_dir,
            work_item=work_item,
            attempts=attempts,
            run_id=run_id,
            started_at=started_at,
            finished_at=finished_at,
            target_stage=args.target_stage,
            stop_reason=args.stop_reason,
            repair_rounds=args.repair_rounds,
            max_repair_rounds=args.max_repair_rounds,
            github_write_authorized=args.github_write_authorized,
            github_visibility=args.github_visibility,
            next_action=args.next_action,
            notes=args.note,
            historical_failure=historical_failure,
        )
        output_path = work_item_dir / f"pipeline-summary-{run_id}.md"
        _atomic_create(output_path, content)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False))
        return 1

    print(
        json.dumps(
            {"status": "SUCCEEDED", "summary_path": str(output_path)},
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
