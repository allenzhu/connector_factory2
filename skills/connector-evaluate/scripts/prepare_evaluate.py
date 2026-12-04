#!/usr/bin/env python3
"""Create an Evaluate attempt and acquire its source ZIP outside the work item."""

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
from harness_core.yamlio import atomic_write_text, atomic_write_yaml, sha256_file  # noqa: E402


INIT_OUTPUTS = {
    "archive_manifest": "outputs/archive-manifest.yaml",
    "component_inventory": "outputs/component-inventory.yaml",
    "source_resolution": "outputs/source-resolution.yaml",
    "version_detection": "outputs/version-detection.yaml",
}

EVALUATE_RUNTIME = {
    "original_evaluation": {
        "selection": "package_origin",
        "confluent_image": "confluentinc/cp-kafka-connect:7.9.6",
        "open_source_kafka_version": "3.9.1",
        "open_source_kafka_connect_version": "3.9.1",
    },
    "rewritten_e2e": {
        "kafka_version": "3.9.1",
        "kafka_connect_version": "3.9.1",
    },
}


def prepare_evaluate(
    core: HarnessCore,
    work_item_id: str,
    *,
    trigger_mode: str = "manual",
    requested_by: str = "user",
) -> tuple[Task, Path] | tuple[Result, None]:
    init_attempt = core.latest_successful_attempt(work_item_id, "init")
    if init_attempt is None:
        raise ContractError("Evaluate 必须先存在成功的 Init attempt")
    init_dir = core.paths.attempt_dir(work_item_id, "init", init_attempt)
    inputs: dict[str, str] = {}
    work_item_dir = core.paths.work_item_dir(work_item_id)
    for key, relative in INIT_OUTPUTS.items():
        path = init_dir / relative
        if not path.is_file():
            raise ContractError(f"成功的 Init attempt 缺少必需输出：{path}")
        inputs[key] = path.relative_to(work_item_dir).as_posix()

    task = core.prepare_attempt(
        work_item_id,
        "evaluate",
        trigger={"mode": trigger_mode, "requested_by": requested_by},
        inputs=inputs,
        runtime=EVALUATE_RUNTIME,
    )
    attempt_dir = core.paths.attempt_dir(work_item_id, "evaluate", task.attempt_id)
    try:
        download = core.acquire_source(work_item_id)
    except DownloadError as exc:
        return _commit_terminal(
            core,
            task,
            ResultStatus.NEEDS_HUMAN,
            "无法重新获取与工作项指纹一致的原始 ZIP。",
            "EVALUATE-SOURCE-001",
            "source_resolution",
            str(exc),
            "补充可访问且内容 SHA-256 不变的源 ZIP URI 后重新运行 Evaluate。",
        ), None
    except ContractError as exc:
        return _commit_terminal(
            core,
            task,
            ResultStatus.FAILED,
            "工作项源归档契约无效，无法开始 Evaluate。",
            "EVALUATE-SOURCE-002",
            "contract",
            str(exc),
            "修复工作项源元数据后重新运行 Evaluate。",
        ), None
    except OSError as exc:
        return _commit_terminal(
            core,
            task,
            ResultStatus.FAILED,
            "重新获取源 ZIP 时发生宿主机 I/O 错误。",
            "EVALUATE-SOURCE-003",
            "runtime",
            str(exc),
            "检查临时目录、工作项目录和文件锁后重新运行 Evaluate。",
        ), None

    runtime_dir: Path | None = None
    try:
        runtime_dir = Path(tempfile.mkdtemp(prefix=f"connector-factory2-evaluate-{task.attempt_id}-"))
        source_zip = runtime_dir / "source.zip"
        shutil.move(str(download.temporary_path), source_zip)
        runtime_context = {
            "schema_version": 1,
            "work_item_id": task.work_item_id,
            "attempt_id": task.attempt_id,
            "attempt_dir": str(attempt_dir),
            "source_zip": str(source_zip),
            "source_zip_sha256": download.sha256,
        }
        (runtime_dir / "runtime.json").write_text(
            json.dumps(runtime_context, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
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
            "创建 Evaluate 临时运行目录失败。",
            "EVALUATE-RUNTIME-001",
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
                f"# 评估尝试（Evaluate）：{task.attempt_id}",
                "",
                "## 目标",
                "重新获取并校验原始插件 ZIP，开始静态分析和动态行为评估。",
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
            outputs=[{"path": "outputs/source-acquisition.yaml", "sha256": sha256_file(output_path)}],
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


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-item", required=True)
    parser.add_argument("--work-root", type=Path, default=Path("work-items"))
    parser.add_argument("--trigger-mode", default="manual")
    parser.add_argument("--requested-by", default="user")
    args = parser.parse_args()

    try:
        result, runtime_dir = prepare_evaluate(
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
    print(
        json.dumps(
            {
                "status": "READY",
                "work_item_id": task.work_item_id,
                "attempt_id": task.attempt_id,
                "task_path": str(
                    HarnessCore(args.work_root).paths.attempt_dir(
                        task.work_item_id, task.stage, task.attempt_id
                    )
                    / "task.yaml"
                ),
                "attempt_dir": context["attempt_dir"],
                "runtime_dir": str(runtime_dir),
                "source_zip": context["source_zip"],
                "source_zip_sha256": context["source_zip_sha256"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
