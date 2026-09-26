#!/usr/bin/env python3
"""Publish the exact ZIP from the latest successful E2E attempt."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from publish_contract import (  # noqa: E402
    PublishContext,
    PublishContractError,
    PublishedRelease,
    prepare_publish_task,
    validate_publish_task,
    write_release,
)
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import ContractError, HarnessError  # noqa: E402
from harness_core.models import Issue, Result, ResultStatus, Task, utc_now  # noqa: E402
from harness_core.yamlio import (  # noqa: E402
    atomic_write_text,
    atomic_write_yaml,
    read_yaml,
    sha256_file,
)


def execute_publish(core: HarnessCore, work_item_id: str) -> Result:
    """Create, execute, and commit one deterministic Publish attempt."""

    task = prepare_publish_task(core, work_item_id)
    try:
        context = validate_publish_task(core, task)
        published_at = utc_now()
        release = write_release(context, task.attempt_id, published_at)
    except PublishContractError as exc:
        return _commit_failure(core, task, exc)
    except ContractError as exc:
        return _commit_failure(
            core,
            task,
            PublishContractError(
                issue_id="PUBLISH-CONTRACT-001",
                category="contract",
                summary="Publish 输入违反阶段文件契约。",
                actual=str(exc),
                suggested_action="修复对应阶段的文件契约或重新执行产生该输入的阶段。",
            ),
        )
    except (OSError, ValueError) as exc:
        return _commit_failure(
            core,
            task,
            PublishContractError(
                issue_id="PUBLISH-RUNTIME-001",
                category="runtime",
                summary="写入发布产物时发生宿主机错误。",
                actual=str(exc),
                suggested_action="检查工作项目录的空间、权限和文件状态后重新运行 Publish。",
            ),
        )
    return _commit_success(core, task, context, release, published_at)


def _commit_success(
    core: HarnessCore,
    task: Task,
    context: PublishContext,
    release: PublishedRelease,
    published_at,
) -> Result:
    attempt_dir = core.paths.attempt_dir(task.work_item_id, task.stage, task.attempt_id)
    release_artifact_relative = release.artifact_path.relative_to(context.work_item_dir).as_posix()
    release_checksum_relative = release.checksum_path.relative_to(context.work_item_dir).as_posix()
    release_metadata_relative = release.metadata_path.relative_to(context.work_item_dir).as_posix()
    summary_path = attempt_dir / "outputs/release-summary.yaml"
    evidence_path = attempt_dir / "evidence/publish-verification.yaml"
    summary = "已发布最近一次成功 E2E 实际验证的插件 ZIP。"

    atomic_write_yaml(
        summary_path,
        {
            "schema_version": 1,
            "status": ResultStatus.SUCCEEDED.value,
            "summary": summary,
            "connector_name": context.connector_name,
            "version": context.version,
            "published_at": published_at,
            "source_zip_sha256": context.source_zip_sha256,
            "project_root": context.project_relative,
            "project_fingerprint": context.project_fingerprint,
            "evaluate_attempt": context.evaluate_attempt,
            "e2e_attempt": context.e2e_attempt,
            "publish_attempt": task.attempt_id,
            "tested_artifact": {
                "path": context.tested_artifact_relative,
                "sha256": context.artifact_sha256,
                "size_bytes": context.artifact_size_bytes,
            },
            "release": {
                "directory": context.release_relative,
                "artifact": release_artifact_relative,
                "checksum": release_checksum_relative,
                "metadata": release_metadata_relative,
                "replaced_existing": release.replaced_existing,
            },
        },
    )
    atomic_write_yaml(
        evidence_path,
        {
            "schema_version": 1,
            "verified_at": published_at,
            "e2e_result": context.e2e_result_path.relative_to(context.work_item_dir).as_posix(),
            "expected_project_fingerprint": context.project_fingerprint,
            "current_project_fingerprint": context.project_fingerprint,
            "tested_artifact": context.tested_artifact_relative,
            "tested_artifact_sha256": context.artifact_sha256,
            "release_artifact": release_artifact_relative,
            "release_artifact_sha256": sha256_file(release.artifact_path),
            "byte_identical": True,
            "zip_valid": True,
            "rebuild_performed": False,
            "replaced_existing": release.replaced_existing,
        },
    )
    atomic_write_text(
        attempt_dir / "report.md",
        "\n".join(
            [
                f"# 发布尝试（Publish）：{task.attempt_id}",
                "",
                "## 目标",
                "发布最近一次成功 E2E 实际测试过的插件 ZIP，不重新构建产物。",
                "",
                "## 执行概要",
                f"- 状态：`{ResultStatus.SUCCEEDED.value}`",
                f"- 连接器：`{context.connector_name}`",
                f"- 版本：`{context.version}`",
                f"- E2E attempt：`{context.e2e_attempt}`",
                f"- 项目指纹：`{context.project_fingerprint}`",
                f"- 发布 SHA-256：`{context.artifact_sha256}`",
                f"- 覆盖已有 release：`{str(release.replaced_existing).lower()}`",
                "",
                "## 验收结果",
                "当前项目指纹与成功 E2E 记录一致，发布 ZIP 与 tested-artifact.zip 内容一致。",
                "",
                "## 输出和证据",
                "- `outputs/release-summary.yaml`",
                "- `evidence/publish-verification.yaml`",
                f"- `{release_artifact_relative}`",
                f"- `{release_checksum_relative}`",
                f"- `{release_metadata_relative}`",
                "",
                "## 下一步建议",
                "使用 release.yaml 和 checksum 部署或分发该插件。",
                "",
            ]
        ),
    )
    return core.commit_result(
        Result(
            work_item_id=task.work_item_id,
            attempt_id=task.attempt_id,
            stage=task.stage,
            status=ResultStatus.SUCCEEDED,
            started_at=task.created_at,
            finished_at=utc_now(),
            summary=summary,
            outputs=[
                {
                    "path": "outputs/release-summary.yaml",
                    "sha256": sha256_file(summary_path),
                }
            ],
            evidence=[{"path": "evidence/publish-verification.yaml"}],
            issues=[],
            project_fingerprint=context.project_fingerprint,
        )
    )


def _commit_failure(
    core: HarnessCore,
    task: Task,
    error: PublishContractError,
) -> Result:
    attempt_dir = core.paths.attempt_dir(task.work_item_id, task.stage, task.attempt_id)
    summary_path = attempt_dir / "outputs/release-summary.yaml"
    evidence_path = attempt_dir / "evidence/publish-verification.yaml"
    issue = Issue(
        id=error.issue_id,
        category=error.category,
        severity="high",
        summary=error.summary,
        expected=error.expected,
        actual=error.actual,
        reproducible=True,
        evidence=["evidence/publish-verification.yaml"],
        suggested_action=error.suggested_action,
    )
    atomic_write_yaml(
        summary_path,
        {
            "schema_version": 1,
            "status": error.status.value,
            "summary": error.summary,
            "publish_attempt": task.attempt_id,
            "e2e_attempt": task.inputs.get("e2e_attempt"),
            "project_root": task.inputs.get("project_root"),
            "expected_project_fingerprint": task.inputs.get("e2e_project_fingerprint"),
            "release_written": False,
            "issue_id": error.issue_id,
        },
    )
    atomic_write_yaml(
        evidence_path,
        {
            "schema_version": 1,
            "verified_at": utc_now(),
            "status": error.status.value,
            "issue_id": error.issue_id,
            "category": error.category,
            "expected": error.expected,
            "actual": error.actual,
            "e2e_result": task.inputs.get("e2e_result"),
            "tested_artifact": task.inputs.get("tested_artifact"),
            "rebuild_performed": False,
        },
    )
    atomic_write_text(
        attempt_dir / "report.md",
        "\n".join(
            [
                f"# 发布尝试（Publish）：{task.attempt_id}",
                "",
                "## 目标",
                "发布最近一次成功 E2E 实际测试过的插件 ZIP，不重新构建产物。",
                "",
                "## 执行概要",
                f"- 状态：`{error.status.value}`",
                f"- 摘要：{error.summary}",
                "",
                "## 问题",
                f"- `{error.issue_id}`：{error.actual}",
                "",
                "## 输出和证据",
                "- `outputs/release-summary.yaml`",
                "- `evidence/publish-verification.yaml`",
                "",
                "## 下一步建议",
                error.suggested_action,
                "",
            ]
        ),
    )
    return core.commit_result(
        Result(
            work_item_id=task.work_item_id,
            attempt_id=task.attempt_id,
            stage=task.stage,
            status=error.status,
            started_at=task.created_at,
            finished_at=utc_now(),
            summary=error.summary,
            outputs=[
                {
                    "path": "outputs/release-summary.yaml",
                    "sha256": sha256_file(summary_path),
                }
            ],
            evidence=[{"path": "evidence/publish-verification.yaml"}],
            issues=[issue],
            project_fingerprint=task.inputs.get("e2e_project_fingerprint"),
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-item", required=True)
    parser.add_argument("--work-root", type=Path, default=Path("work-items"))
    args = parser.parse_args()

    try:
        core = HarnessCore(args.work_root)
        result = execute_publish(core, args.work_item)
    except (HarnessError, OSError, ValueError) as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False))
        raise SystemExit(1)

    attempt_dir = core.paths.attempt_dir(result.work_item_id, result.stage, result.attempt_id)
    response = {
        "status": result.status.value,
        "work_item_id": result.work_item_id,
        "attempt_id": result.attempt_id,
        "summary": result.summary,
        "report": str(attempt_dir / "report.md"),
        "result_committed": True,
    }
    summary_path = attempt_dir / "outputs/release-summary.yaml"
    if summary_path.is_file():
        summary = read_yaml(summary_path)
        release = summary.get("release")
        if isinstance(release, dict):
            response["release_artifact"] = str(
                core.paths.work_item_dir(result.work_item_id) / release["artifact"]
            )
            response["artifact_sha256"] = summary.get("tested_artifact", {}).get("sha256")
    print(json.dumps(response, ensure_ascii=False, indent=2, default=str))

    if result.status == ResultStatus.NEEDS_HUMAN:
        raise SystemExit(2)
    if result.status in {ResultStatus.FAILED, ResultStatus.UNSUPPORTED}:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
