"""connector-init 阶段的确定性实现。"""

from __future__ import annotations

from pathlib import Path
from typing import Optional

from .archive import inspect_archive
from .core import HarnessCore
from .downloader import DownloadResult
from .errors import ArchiveError, ContractError
from .models import Issue, Result, ResultStatus, SourceResolution, Task, VersionDetection, utc_now
from .versioning import detect_version
from .yamlio import atomic_write_text, atomic_write_yaml, sha256_file


def execute_init(
    core: HarnessCore,
    task: Task,
    download: DownloadResult,
    manual_version: Optional[str] = None,
) -> Result:
    """针对一次下载的源执行 Init，并提交且只提交一个结果。"""

    started_at = utc_now()
    attempt_dir = core.paths.attempt_dir(task.work_item_id, task.stage, task.attempt_id)
    output_dir = attempt_dir / "outputs"
    evidence_dir = attempt_dir / "evidence"
    output_dir.mkdir(parents=True, exist_ok=True)
    evidence_dir.mkdir(parents=True, exist_ok=True)

    source_resolution = SourceResolution(
        requested_uri=download.requested_uri,
        resolved_uri=download.resolved_uri,
        status_code=download.status_code,
        content_type=download.content_type,
        etag=download.etag,
        last_modified=download.last_modified,
        size_bytes=download.size_bytes,
        sha256=download.sha256,
    )
    atomic_write_yaml(output_dir / "source-resolution.yaml", source_resolution)

    issues: list[Issue] = []
    output_paths = [output_dir / "source-resolution.yaml"]
    status = ResultStatus.SUCCEEDED
    summary = "源归档初始化成功。"

    expected_sha256 = core.load_work_item(task.work_item_id).source.sha256
    if expected_sha256 != download.sha256:
        status = ResultStatus.FAILED
        summary = "下载源的内容指纹与工作项不一致。"
        issues.append(
            Issue(
                id="INIT-SOURCE-HASH-001",
                category="source_resolution",
                severity="critical",
                summary=summary,
                expected=expected_sha256 or "缺少源内容指纹",
                actual=download.sha256,
                reproducible=True,
            )
        )
    else:
        try:
            work_item = core.load_work_item(task.work_item_id)
            inspection = inspect_archive(
                download.temporary_path,
                archive_sha256=download.sha256,
                archive_size_bytes=download.size_bytes,
                normalized_name=work_item.connector.normalized_name,
            )
            atomic_write_yaml(output_dir / "archive-manifest.yaml", inspection.manifest)
            atomic_write_yaml(output_dir / "component-inventory.yaml", inspection.inventory)
            output_paths.extend(
                [output_dir / "archive-manifest.yaml", output_dir / "component-inventory.yaml"]
            )

            detection = detect_version(
                inspection.version_candidates,
                source_uri=download.resolved_uri,
                manual_override=manual_version,
                alternate_uris=[download.requested_uri],
            )
            atomic_write_yaml(output_dir / "version-detection.yaml", detection)
            output_paths.append(output_dir / "version-detection.yaml")
            if detection.selected_version is None:
                status = ResultStatus.NEEDS_HUMAN
                summary = "ZIP 检查完成，但连接器版本需要人工确认。"
                issues.append(_version_issue(detection))
            elif work_item.connector.version not in {None, detection.selected_version}:
                status = ResultStatus.NEEDS_HUMAN
                summary = "检测到的版本与工作项中已记录的版本冲突。"
                issues.append(
                    Issue(
                        id="INIT-VERSION-002",
                        category="version_detection",
                        severity="high",
                        summary=summary,
                        expected=work_item.connector.version,
                        actual=detection.selected_version,
                        reproducible=True,
                        evidence=["evidence/init-summary.txt"],
                        suggested_action="确认目标版本后使用 --version 重新执行 Init。",
                    )
                )
            else:
                core.update_connector_version(task.work_item_id, detection.selected_version)
        except ArchiveError as exc:
            status = ResultStatus.FAILED
            summary = "源下载成功，但不是可读取的有效 ZIP 归档。"
            error_output = output_dir / "error.yaml"
            atomic_write_yaml(
                error_output,
                {
                    "schema_version": 1,
                    "error_type": "archive",
                    "summary": summary,
                    "detail": str(exc),
                },
            )
            output_paths.append(error_output)
            issues.append(
                Issue(
                    id="INIT-ARCHIVE-001",
                    category="archive",
                    severity="critical",
                    summary=summary,
                    actual=str(exc),
                    reproducible=True,
                    suggested_action="提供包含连接器发行内容的可读取 ZIP。",
                )
            )
        except ContractError as exc:
            status = ResultStatus.NEEDS_HUMAN
            summary = "初始化阶段遇到需要人工审查的契约冲突。"
            error_output = output_dir / "error.yaml"
            atomic_write_yaml(
                error_output,
                {
                    "schema_version": 1,
                    "error_type": "contract",
                    "summary": summary,
                    "detail": str(exc),
                },
            )
            output_paths.append(error_output)
            issues.append(
                Issue(
                    id="INIT-CONTRACT-001",
                    category="contract",
                    severity="high",
                    summary=summary,
                    actual=str(exc),
                    reproducible=True,
                    suggested_action="检查已记录的元数据，解决冲突后重新执行初始化阶段。",
                )
            )

    finished_at = utc_now()
    evidence_path = evidence_dir / "init-summary.txt"
    atomic_write_text(
        evidence_path,
        _summary_text(task, download, status, summary, issues),
    )
    evidence_paths = [evidence_path]
    for issue in issues:
        if "evidence/init-summary.txt" not in issue.evidence:
            issue.evidence.append("evidence/init-summary.txt")

    report_path = attempt_dir / "report.md"
    atomic_write_text(report_path, _report_text(task, download, status, summary, issues, output_paths))

    result = Result(
        work_item_id=task.work_item_id,
        attempt_id=task.attempt_id,
        stage=task.stage,
        status=status,
        started_at=started_at,
        finished_at=finished_at,
        summary=summary,
        outputs=[
            {"path": path.relative_to(attempt_dir).as_posix(), "sha256": sha256_file(path)}
            for path in output_paths
            if path.exists()
        ],
        evidence=[{"path": path.relative_to(attempt_dir).as_posix()} for path in evidence_paths],
        issues=issues,
    )
    return core.commit_result(result)


def _version_issue(detection: VersionDetection) -> Issue:
    conflict_text = "; ".join(detection.conflicts) if detection.conflicts else "没有找到版本候选值。"
    return Issue(
        id="INIT-VERSION-001",
        category="version_detection",
        severity="high",
        summary="无法自动选择连接器版本。",
        actual=conflict_text,
        reproducible=True,
        suggested_action="确认版本后使用 --version 重新执行初始化阶段。",
    )


def _summary_text(task: Task, download: DownloadResult, status: ResultStatus, summary: str, issues: list[Issue]) -> str:
    lines = [
        f"工作项 ID: {task.work_item_id}",
        f"尝试 ID: {task.attempt_id}",
        f"阶段: {task.stage}",
        f"状态: {status.value}",
        f"请求 URI: {download.requested_uri}",
        f"解析后的 URI: {download.resolved_uri}",
        f"SHA-256: {download.sha256}",
        f"摘要: {summary}",
    ]
    if issues:
        lines.append("问题:")
        lines.extend(f"- {issue.id}: {issue.summary}" for issue in issues)
    return "\n".join(lines) + "\n"


def _report_text(
    task: Task,
    download: DownloadResult,
    status: ResultStatus,
    summary: str,
    issues: list[Issue],
    outputs: list[Path],
) -> str:
    lines = [
        f"# 初始化尝试（Init）：{task.attempt_id}",
        "",
        "## 目标",
        "检查下载的 Kafka Connect 插件 ZIP，并建立工作项元数据。",
        "",
        "## 执行摘要",
        f"- 请求 URI：`{download.requested_uri}`",
        f"- 解析后的 URI：`{download.resolved_uri}`",
        f"- SHA-256：`{download.sha256}`",
        f"- 状态：`{status.value}`",
        f"- 摘要：{summary}",
        "",
        "## 输出",
    ]
    lines.extend(f"- `{path.relative_to(outputs[0].parent.parent).as_posix()}`" for path in outputs)
    lines.append("- `evidence/init-summary.txt`（证据摘要）")
    if issues:
        lines.extend(["", "## 问题"])
        lines.extend(f"- `{issue.id}`: {issue.summary}" for issue in issues)
    lines.extend(["", "## 下一步", "检查已记录的问题；需要人工确认时重新执行初始化阶段。", ""])
    return "\n".join(lines)
