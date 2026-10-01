#!/usr/bin/env python3
"""Create a Magic attempt and acquire the source ZIP in a temporary runtime."""

from __future__ import annotations

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import ContractError, DownloadError  # noqa: E402
from harness_core.models import Issue, Result, ResultStatus, Task, utc_now  # noqa: E402
from harness_core.yamlio import atomic_write_text, atomic_write_yaml  # noqa: E402


MAGIC_RUNTIME = {
    "java_version": "17",
    "maven_required": True,
    "source_recovery": {
        "source_zip_in_runtime_only": True,
        "project_writable": True,
    },
}
EVALUATE_OUTPUTS = {
    "analysis_connectors": "outputs/analysis/connectors.yaml",
    "analysis_configuration": "outputs/analysis/configuration.yaml",
    "analysis_dependencies": "outputs/analysis/dependencies.yaml",
    "analysis_dynamic_loading": "outputs/analysis/dynamic-loading.yaml",
    "analysis_behavior": "outputs/analysis/behavior-analysis.md",
    "dimension_assessment": "outputs/dimension-assessment.yaml",
    "behavior_baseline": "outputs/behavior-baseline.yaml",
    "normalization_rules": "outputs/normalization-rules.yaml",
    "scenario_catalog": "outputs/scenario-catalog.yaml",
    "original_test_summary": "outputs/original-test-summary.yaml",
    "e2e_tests": "outputs/e2e-tests",
}


def prepare_magic(
    core: HarnessCore,
    work_item_id: str,
    *,
    trigger_mode: str = "manual",
    requested_by: str = "user",
) -> tuple[Task, Path] | tuple[Result, None]:
    """Prepare a Magic attempt using the latest successful Evaluate result."""

    evaluate_attempt = core.latest_successful_attempt(work_item_id, "evaluate")
    if evaluate_attempt is None:
        raise ContractError("Magic 必须先存在成功的 Evaluate attempt")

    work_item_dir = core.paths.work_item_dir(work_item_id)
    evaluate_dir = core.paths.attempt_dir(work_item_id, "evaluate", evaluate_attempt)
    evaluate_result_path = evaluate_dir / "result.yaml"
    if not evaluate_result_path.is_file():
        raise ContractError(f"成功的 Evaluate attempt 缺少 result.yaml：{evaluate_result_path}")

    evaluate_task = core.load_task(work_item_id, evaluate_attempt, "evaluate")
    component_inventory_relative = evaluate_task.inputs.get("component_inventory")
    if (
        not isinstance(component_inventory_relative, str)
        or not component_inventory_relative.strip()
    ):
        raise ContractError("成功的 Evaluate attempt 未引用 Init component inventory")
    component_inventory_relative = component_inventory_relative.strip()
    if Path(component_inventory_relative).is_absolute():
        raise ContractError("Evaluate 引用的 component inventory 必须是相对路径")
    component_inventory_path = (work_item_dir / component_inventory_relative).resolve()
    _containing_attempt_dir(
        work_item_dir / "stages/01-init/attempts",
        component_inventory_path,
        "component inventory",
    )
    if not component_inventory_path.is_file():
        raise ContractError(
            f"Evaluate 引用的 Init component inventory 不存在：{component_inventory_path}"
        )

    required_inputs: dict[str, str] = {}
    for key, relative in EVALUATE_OUTPUTS.items():
        path = evaluate_dir / relative
        if key == "e2e_tests":
            if not path.is_dir():
                raise ContractError(f"成功的 Evaluate attempt 缺少必需目录：{path}")
        elif not path.is_file():
            raise ContractError(f"成功的 Evaluate attempt 缺少必需输出：{path}")
        required_inputs[key] = path.relative_to(work_item_dir).as_posix()

    work_item = core.load_work_item(work_item_id)
    project_root = core.paths.connector_project_dir(
        work_item_id, work_item.connector.normalized_name
    )
    project_relative = project_root.relative_to(work_item_dir)
    project_root.mkdir(parents=True, exist_ok=True)

    inputs = {
        "evaluate_attempt": evaluate_attempt,
        "evaluate_result": evaluate_result_path.relative_to(work_item_dir).as_posix(),
        "evaluate_outputs": required_inputs,
        "component_inventory": component_inventory_path.relative_to(
            work_item_dir
        ).as_posix(),
        "project_root": project_relative.as_posix(),
    }
    task = core.prepare_attempt(
        work_item_id,
        "magic",
        trigger={"mode": trigger_mode, "requested_by": requested_by},
        inputs=inputs,
        runtime=MAGIC_RUNTIME,
    )
    attempt_dir = core.paths.attempt_dir(work_item_id, "magic", task.attempt_id)

    try:
        download = core.acquire_source(work_item_id)
    except DownloadError as exc:
        return _commit_terminal(
            core,
            task,
            ResultStatus.NEEDS_HUMAN,
            "无法重新获取与工作项指纹一致的原始 ZIP。",
            "MAGIC-SOURCE-001",
            "source_resolution",
            str(exc),
            "补充可访问且内容 SHA-256 不变的源 ZIP URI 后重新运行 Magic。",
        ), None
    except ContractError as exc:
        return _commit_terminal(
            core,
            task,
            ResultStatus.FAILED,
            "工作项源归档契约无效，无法开始 Magic。",
            "MAGIC-SOURCE-002",
            "contract",
            str(exc),
            "修复工作项源元数据后重新运行 Magic。",
        ), None
    except OSError as exc:
        return _commit_terminal(
            core,
            task,
            ResultStatus.FAILED,
            "重新获取源 ZIP 时发生宿主机 I/O 错误。",
            "MAGIC-SOURCE-003",
            "runtime",
            str(exc),
            "检查临时目录、工作项目录和文件锁后重新运行 Magic。",
        ), None

    runtime_dir: Path | None = None
    try:
        runtime_dir = Path(tempfile.mkdtemp(prefix=f"connector-factory2-magic-{task.attempt_id}-"))
        source_zip = runtime_dir / "source.zip"
        shutil.move(str(download.temporary_path), source_zip)
        runtime_context = {
            "schema_version": 1,
            "work_item_id": task.work_item_id,
            "attempt_id": task.attempt_id,
            "attempt_dir": str(attempt_dir),
            "source_zip": str(source_zip),
            "source_zip_sha256": download.sha256,
            "project_root": str(project_root),
        }
        atomic_write_text(
            runtime_dir / "runtime.json",
            json.dumps(runtime_context, ensure_ascii=False, indent=2) + "\n",
        )
        atomic_write_yaml(
            attempt_dir / "evidence/source-verification.yaml",
            {
                "schema_version": 1,
                "verified_at": utc_now(),
                "requested_uri": _redact_uri(download.requested_uri),
                "resolved_uri": _redact_uri(download.resolved_uri),
                "sha256": download.sha256,
                "size_bytes": download.size_bytes,
                "matches_work_item": True,
                "runtime_source": str(source_zip),
            },
        )
        return task, runtime_dir
    except (OSError, ValueError) as exc:
        download.temporary_path.unlink(missing_ok=True)
        if runtime_dir is not None:
            shutil.rmtree(runtime_dir, ignore_errors=True)
        return _commit_terminal(
            core,
            task,
            ResultStatus.FAILED,
            "创建 Magic 临时运行目录失败。",
            "MAGIC-RUNTIME-001",
            "runtime",
            str(exc),
            "检查宿主机临时目录的空间和权限后重试。",
        ), None


def _commit_terminal(
    core: HarnessCore,
    task: Task,
    status: ResultStatus,
    summary: str,
    issue_id: str,
    category: str,
    actual: str,
    suggested_action: str,
) -> Result:
    attempt_dir = core.paths.attempt_dir(task.work_item_id, task.stage, task.attempt_id)
    output_path = attempt_dir / "outputs/source-acquisition.yaml"
    evidence_path = attempt_dir / "evidence/source-verification.yaml"
    issue = Issue(
        id=issue_id,
        category=category,
        severity="high",
        summary=summary,
        actual=actual,
        reproducible=True,
        evidence=["evidence/source-verification.yaml"],
        suggested_action=suggested_action,
    )
    atomic_write_yaml(
        output_path,
        {
            "schema_version": 1,
            "status": status.value,
            "summary": summary,
            "issue_id": issue_id,
        },
    )
    atomic_write_yaml(
        evidence_path,
        {
            "schema_version": 1,
            "attempted_at": utc_now(),
            "status": status.value,
            "detail": actual,
        },
    )
    atomic_write_text(
        attempt_dir / "report.md",
        "\n".join(
            [
                f"# Magic 尝试（Magic）：{task.attempt_id}",
                "",
                "## 目标",
                "重新获取并校验原始插件 ZIP，准备源码恢复和 Maven 工程生成。",
                "",
                "## 执行概要",
                f"- 状态：`{status.value}`",
                f"- 摘要：{summary}",
                "",
                "## 问题",
                f"- `{issue_id}`：{actual}",
                "",
                "## 输出和证据",
                "- `outputs/source-acquisition.yaml`",
                "- `evidence/source-verification.yaml`",
                "",
                "## 下一步建议",
                suggested_action,
                "",
            ]
        ),
    )
    return core.commit_result(
        Result(
            work_item_id=task.work_item_id,
            attempt_id=task.attempt_id,
            stage=task.stage,
            status=status,
            started_at=task.created_at,
            finished_at=utc_now(),
            summary=summary,
            outputs=[{"path": "outputs/source-acquisition.yaml"}],
            evidence=[{"path": "evidence/source-verification.yaml"}],
            issues=[issue],
        )
    )


def _redact_uri(uri: str) -> str:
    parts = urlsplit(uri)
    host = parts.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    if parts.port is not None:
        host = f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


def _containing_attempt_dir(
    attempts_root: Path, candidate: Path, label: str
) -> Path:
    attempts_root = attempts_root.resolve()
    candidate = candidate.resolve()
    try:
        relative = candidate.relative_to(attempts_root)
    except ValueError as exc:
        raise ContractError(f"{label} 必须位于 Init attempt 内") from exc
    if len(relative.parts) < 2:
        raise ContractError(f"{label} 必须位于 Init attempt 内")
    return attempts_root / relative.parts[0]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-item", required=True)
    parser.add_argument("--work-root", type=Path, default=Path("work-items"))
    parser.add_argument("--trigger-mode", default="manual")
    parser.add_argument("--requested-by", default="user")
    args = parser.parse_args()

    try:
        result, runtime_dir = prepare_magic(
            HarnessCore(args.work_root),
            args.work_item,
            trigger_mode=args.trigger_mode,
            requested_by=args.requested_by,
        )
    except (ContractError, OSError, ValueError) as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False))
        raise SystemExit(1)

    if isinstance(result, Result):
        print(
            json.dumps(
                {
                    "status": result.status.value,
                    "work_item_id": result.work_item_id,
                    "attempt_id": result.attempt_id,
                    "summary": result.summary,
                    "result_committed": True,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        raise SystemExit(2 if result.status == ResultStatus.NEEDS_HUMAN else 1)

    task = result
    context = json.loads((runtime_dir / "runtime.json").read_text(encoding="utf-8"))
    attempt_dir = HarnessCore(args.work_root).paths.attempt_dir(
        task.work_item_id, task.stage, task.attempt_id
    )
    print(
        json.dumps(
            {
                "status": "READY",
                "work_item_id": task.work_item_id,
                "attempt_id": task.attempt_id,
                "task_path": str(attempt_dir / "task.yaml"),
                "attempt_dir": context["attempt_dir"],
                "runtime_dir": str(runtime_dir),
                "source_zip": context["source_zip"],
                "source_zip_sha256": context["source_zip_sha256"],
                "project_root": context["project_root"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
