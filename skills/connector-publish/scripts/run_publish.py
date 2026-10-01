#!/usr/bin/env python3
"""Publish the latest E2E ZIP locally and its validated Maven project to GitHub."""

from __future__ import annotations

import argparse
import json
import sys
import zipfile
from pathlib import Path
from typing import Protocol


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from publish_contract import (  # noqa: E402
    PublishContext,
    PublishContractError,
    PublishedRelease,
    prepare_publish_task,
    validate_written_release,
    validate_publish_task,
    write_release,
)
from github_publish import (  # noqa: E402
    GitHubPublishError,
    GitHubPublishResult,
    publish_project_to_github,
)
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import ContractError, HarnessError  # noqa: E402
from harness_core.fingerprinting import fingerprint_project  # noqa: E402
from harness_core.models import Issue, Result, ResultStatus, Task, utc_now  # noqa: E402
from harness_core.yamlio import (  # noqa: E402
    atomic_write_text,
    atomic_write_yaml,
    read_yaml,
    sha256_file,
)


class GitHubPublisher(Protocol):
    def __call__(
        self,
        project_root: Path,
        connector_name: str,
        version: str,
        project_fingerprint: str,
        *,
        owner: str,
        visibility: str,
    ) -> GitHubPublishResult: ...


def execute_publish(
    core: HarnessCore,
    work_item_id: str,
    *,
    github_publisher: GitHubPublisher,
    github_visibility: str = "private",
    github_write_authorized: bool = False,
    trigger_mode: str = "manual",
    requested_by: str = "user",
) -> Result:
    """Create, execute, and commit one local-and-GitHub Publish attempt."""

    task = prepare_publish_task(
        core,
        work_item_id,
        github_visibility=github_visibility,
        github_write_authorized=github_write_authorized,
        trigger_mode=trigger_mode,
        requested_by=requested_by,
    )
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

    if not context.github_write_authorized:
        return _commit_post_release_problem(
            core,
            task,
            context,
            release,
            published_at,
            PublishContractError(
                issue_id="PUBLISH-GITHUB-AUTHORIZATION-001",
                category="github_authorization",
                summary="本地 release 已写入，但当前请求未明确授权 GitHub 写操作。",
                actual="github_write_authorized=false",
                suggested_action=(
                    "确认要把该工作项发布到固定 GitHub 仓库后，使用 "
                    "--confirm-github-write 重新运行 Publish。"
                ),
                status=ResultStatus.NEEDS_HUMAN,
            ),
            github_error_code="authorization_required",
        )

    try:
        github = github_publisher(
            context.project_root,
            context.connector_name,
            context.version,
            context.project_fingerprint,
            owner=context.github_owner,
            visibility=context.github_visibility,
        )
        try:
            current_fingerprint = fingerprint_project(context.project_root)
        except (OSError, ValueError) as exc:
            return _commit_post_release_problem(
                core,
                task,
                context,
                release,
                published_at,
                PublishContractError(
                    issue_id="PUBLISH-PROJECT-001",
                    category="project_fingerprint",
                    summary="GitHub 发布后无法重新验证当前源码。",
                    expected=context.project_fingerprint,
                    actual=str(exc),
                    suggested_action=(
                        "检查 project/ 的可读性和文件状态；确认远端结果后重新执行 E2E 和 Publish。"
                    ),
                    status=ResultStatus.NEEDS_HUMAN,
                ),
                github_result=github,
            )
        if current_fingerprint != context.project_fingerprint:
            return _commit_post_release_problem(
                core,
                task,
                context,
                release,
                published_at,
                PublishContractError(
                    issue_id="PUBLISH-PROJECT-001",
                    category="project_fingerprint",
                    summary="GitHub 发布期间当前源码发生了变化。",
                    expected=context.project_fingerprint,
                    actual=current_fingerprint,
                    suggested_action="对当前 project/ 重新执行 E2E，成功后再运行 Publish。",
                    status=ResultStatus.NEEDS_HUMAN,
                ),
                github_result=github,
            )
    except GitHubPublishError as exc:
        return _commit_post_release_problem(
            core,
            task,
            context,
            release,
            published_at,
            _github_publish_error(exc),
            github_error_code=exc.code,
            github_error_state=exc.state,
        )
    except (OSError, ValueError) as exc:
        return _commit_post_release_problem(
            core,
            task,
            context,
            release,
            published_at,
            PublishContractError(
                issue_id="PUBLISH-GITHUB-RUNTIME-001",
                category="github_runtime",
                summary="GitHub 发布时发生宿主机错误。",
                actual=str(exc),
                suggested_action="检查 Git、GitHub CLI、临时目录和网络状态后人工确认远端状态。",
                status=ResultStatus.NEEDS_HUMAN,
            ),
            github_error_code="runtime_error",
        )
    return _commit_github_outcome(core, task, context, release, github, published_at)


def _commit_github_outcome(
    core: HarnessCore,
    task: Task,
    context: PublishContext,
    release: PublishedRelease,
    github: GitHubPublishResult,
    published_at,
) -> Result:
    try:
        validate_written_release(context, release, task.attempt_id, published_at)
    except PublishContractError as exc:
        return _commit_post_release_problem(
            core,
            task,
            context,
            release,
            published_at,
            exc,
            github_result=github,
        )

    attempt_dir = core.paths.attempt_dir(task.work_item_id, task.stage, task.attempt_id)
    release_artifact_relative = release.artifact_path.relative_to(context.work_item_dir).as_posix()
    release_checksum_relative = release.checksum_path.relative_to(context.work_item_dir).as_posix()
    release_metadata_relative = release.metadata_path.relative_to(context.work_item_dir).as_posix()
    summary_path = attempt_dir / "outputs/release-summary.yaml"
    evidence_path = attempt_dir / "evidence/publish-verification.yaml"
    status = ResultStatus.NEEDS_HUMAN if github.pending_approval else ResultStatus.SUCCEEDED
    if github.pending_approval:
        summary = "本地 release 已写入，GitHub Pull Request 正在等待人工审批。"
        issue = Issue(
            id="PUBLISH-GITHUB-APPROVAL-001",
            category="github_pull_request_approval",
            severity="medium",
            summary="GitHub Pull Request 需要人工审批并合并到 main。",
            expected=f"{github.repository_url} 的 main 包含当前项目指纹",
            actual=github.pull_request_url,
            reproducible=True,
            evidence=["evidence/publish-verification.yaml"],
            suggested_action="人工审查并合并该 PR，然后重新运行 Publish 完成远端 main 验证。",
        )
        issues = [issue]
    else:
        summary = "已发布 E2E 验证的插件 ZIP，并将 Maven 工程发布到 GitHub main。"
        issues = []

    github_payload = _github_payload(github)
    release_payload = {
        "directory": context.release_relative,
        "artifact": release_artifact_relative,
        "checksum": release_checksum_relative,
        "metadata": release_metadata_relative,
        "replaced_existing": release.replaced_existing,
    }

    atomic_write_yaml(
        summary_path,
        {
            "schema_version": 1,
            "status": status.value,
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
            "release_written": True,
            "tested_artifact": {
                "path": context.tested_artifact_relative,
                "sha256": context.artifact_sha256,
                "size_bytes": context.artifact_size_bytes,
            },
            "release": release_payload,
            "github": github_payload,
        },
    )
    atomic_write_yaml(
        evidence_path,
        {
            "schema_version": 1,
            "verified_at": utc_now(),
            "e2e_result": context.e2e_result_path.relative_to(context.work_item_dir).as_posix(),
            "expected_project_fingerprint": context.project_fingerprint,
            "current_project_fingerprint": context.project_fingerprint,
            "tested_artifact": context.tested_artifact_relative,
            "tested_artifact_sha256": context.artifact_sha256,
            "release_artifact": release_artifact_relative,
            "release_artifact_sha256": context.artifact_sha256,
            "byte_identical": True,
            "zip_valid": True,
            "rebuild_performed": False,
            "replaced_existing": release.replaced_existing,
            "release_written": True,
            "github": github_payload,
        },
    )
    atomic_write_text(
        attempt_dir / "report.md",
        "\n".join(
            [
                f"# 发布尝试（Publish）：{task.attempt_id}",
                "",
                "## 目标",
                "发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。",
                "",
                "## 执行概要",
                f"- 状态：`{status.value}`",
                f"- 连接器：`{context.connector_name}`",
                f"- 版本：`{context.version}`",
                f"- E2E attempt：`{context.e2e_attempt}`",
                f"- 项目指纹：`{context.project_fingerprint}`",
                f"- 发布 SHA-256：`{context.artifact_sha256}`",
                f"- 覆盖已有 release：`{str(release.replaced_existing).lower()}`",
                f"- GitHub 仓库：`{github.repository_url}`",
                f"- GitHub 分支：`{github.branch}`",
                f"- GitHub commit：`{github.commit_sha}`",
                f"- Pull Request：`{github.pull_request_url or '无'}`",
                "",
                "## 验收结果",
                (
                    "本地 release 与 E2E 产物一致；GitHub PR 已创建或复用，等待人工审批。"
                    if github.pending_approval
                    else "本地 release 与 E2E 产物一致，GitHub main 已包含验证过的 Maven 工程。"
                ),
                "",
                "## 输出和证据",
                "- `outputs/release-summary.yaml`",
                "- `evidence/publish-verification.yaml`",
                f"- `{release_artifact_relative}`",
                f"- `{release_checksum_relative}`",
                f"- `{release_metadata_relative}`",
                "",
                "## 下一步建议",
                (
                    "人工审查并合并 Pull Request，然后重新运行 Publish。"
                    if github.pending_approval
                    else "使用 release.yaml、checksum 和 GitHub main 分发该插件工程。"
                ),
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
            outputs=[
                {
                    "path": "outputs/release-summary.yaml",
                    "sha256": sha256_file(summary_path),
                }
            ],
            evidence=[{"path": "evidence/publish-verification.yaml"}],
            issues=issues,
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
                "发布最近一次成功 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。",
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


def _commit_post_release_problem(
    core: HarnessCore,
    task: Task,
    context: PublishContext,
    release: PublishedRelease,
    published_at,
    error: PublishContractError,
    *,
    github_error_code: str | None = None,
    github_error_state: dict[str, object] | None = None,
    github_result: GitHubPublishResult | None = None,
) -> Result:
    errors = [error]
    release_verified = True
    try:
        validate_written_release(context, release, task.attempt_id, published_at)
    except PublishContractError as release_error:
        if (release_error.issue_id, release_error.actual) != (
            error.issue_id,
            error.actual,
        ):
            errors.append(release_error)
        release_verified = False

    release_artifact_sha256 = _sha256_if_regular_file(release.artifact_path)
    release_byte_identical = release_artifact_sha256 == context.artifact_sha256
    release_zip_valid = _is_valid_zip(release.artifact_path)

    status_priority = {
        ResultStatus.SUCCEEDED: 0,
        ResultStatus.NEEDS_HUMAN: 1,
        ResultStatus.UNSUPPORTED: 2,
        ResultStatus.FAILED: 3,
    }
    primary_error = max(errors, key=lambda item: status_priority[item.status])
    status = primary_error.status
    combined_summary = "；".join(item.summary.rstrip("。") for item in errors) + "。"

    attempt_dir = core.paths.attempt_dir(task.work_item_id, task.stage, task.attempt_id)
    summary_path = attempt_dir / "outputs/release-summary.yaml"
    evidence_path = attempt_dir / "evidence/publish-verification.yaml"
    release_artifact_relative = release.artifact_path.relative_to(context.work_item_dir).as_posix()
    release_checksum_relative = release.checksum_path.relative_to(context.work_item_dir).as_posix()
    release_metadata_relative = release.metadata_path.relative_to(context.work_item_dir).as_posix()
    github_payload = (
        _github_payload(github_result)
        if github_result is not None
        else {
            "repository_url": f"https://github.com/{context.github_repository}",
            "base_branch": context.github_base_branch,
            "requested_visibility": context.github_visibility,
            "visibility": None,
            "branch": None,
            "commit_sha": None,
            "pull_request_url": None,
            "repository_created": None,
            "branch_created": None,
            "pull_request_created": None,
            "pending_approval": None,
            "no_changes": None,
            "main_fingerprint": None,
            "error_code": github_error_code,
            "remote_state_verified": False,
            **(github_error_state or {}),
        }
    )
    issues = [
        Issue(
            id=item.issue_id,
            category=item.category,
            severity="high",
            summary=item.summary,
            expected=item.expected,
            actual=item.actual,
            reproducible=True,
            evidence=["evidence/publish-verification.yaml"],
            suggested_action=item.suggested_action,
        )
        for item in errors
    ]
    release_payload = {
        "directory": context.release_relative,
        "artifact": release_artifact_relative,
        "checksum": release_checksum_relative,
        "metadata": release_metadata_relative,
        "replaced_existing": release.replaced_existing,
    }
    atomic_write_yaml(
        summary_path,
        {
            "schema_version": 1,
            "status": status.value,
            "summary": combined_summary,
            "connector_name": context.connector_name,
            "version": context.version,
            "published_at": published_at,
            "source_zip_sha256": context.source_zip_sha256,
            "project_root": context.project_relative,
            "project_fingerprint": context.project_fingerprint,
            "evaluate_attempt": context.evaluate_attempt,
            "e2e_attempt": context.e2e_attempt,
            "publish_attempt": task.attempt_id,
            "release_written": release_verified,
            "issue_id": primary_error.issue_id,
            "issue_ids": [item.issue_id for item in errors],
            "tested_artifact": {
                "path": context.tested_artifact_relative,
                "sha256": context.artifact_sha256,
                "size_bytes": context.artifact_size_bytes,
            },
            "release": release_payload,
            "github": github_payload,
        },
    )
    atomic_write_yaml(
        evidence_path,
        {
            "schema_version": 1,
            "verified_at": utc_now(),
            "status": status.value,
            "issue_id": primary_error.issue_id,
            "issue_ids": [item.issue_id for item in errors],
            "category": primary_error.category,
            "expected": primary_error.expected,
            "actual": primary_error.actual,
            "issues": [
                {
                    "id": item.issue_id,
                    "category": item.category,
                    "expected": item.expected,
                    "actual": item.actual,
                }
                for item in errors
            ],
            "source_zip_sha256": context.source_zip_sha256,
            "evaluate_attempt": context.evaluate_attempt,
            "e2e_attempt": context.e2e_attempt,
            "e2e_result": context.e2e_result_path.relative_to(
                context.work_item_dir
            ).as_posix(),
            "expected_project_fingerprint": context.project_fingerprint,
            "tested_artifact": context.tested_artifact_relative,
            "tested_artifact_sha256": context.artifact_sha256,
            "release_artifact": release_artifact_relative,
            "release_artifact_sha256": release_artifact_sha256,
            "byte_identical": release_byte_identical,
            "zip_valid": release_zip_valid,
            "replaced_existing": release.replaced_existing,
            "release_written": release_verified,
            "rebuild_performed": False,
            "github": github_payload,
        },
    )
    atomic_write_text(
        attempt_dir / "report.md",
        "\n".join(
            [
                f"# 发布尝试（Publish）：{task.attempt_id}",
                "",
                "## 目标",
                "发布 E2E 实测 ZIP，并将对应 Maven 工程发布到 GitHub。",
                "",
                "## 执行概要",
                f"- 状态：`{status.value}`",
                f"- 本地 release 已写入且完整：`{str(release_verified).lower()}`",
                f"- GitHub 仓库：`https://github.com/{context.github_repository}`",
                f"- 摘要：{combined_summary}",
                "",
                "## 问题",
                *[f"- `{item.issue_id}`：{item.actual}" for item in errors],
                "",
                "## 输出和证据",
                "- `outputs/release-summary.yaml`",
                "- `evidence/publish-verification.yaml`",
                f"- `{release_artifact_relative}`",
                f"- `{release_checksum_relative}`",
                f"- `{release_metadata_relative}`",
                "",
                "## 下一步建议",
                *[f"- {item.suggested_action}" for item in errors],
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
            summary=combined_summary,
            outputs=[
                {
                    "path": "outputs/release-summary.yaml",
                    "sha256": sha256_file(summary_path),
                }
            ],
            evidence=[{"path": "evidence/publish-verification.yaml"}],
            issues=issues,
            project_fingerprint=context.project_fingerprint,
        )
    )


def _sha256_if_regular_file(path: Path) -> str | None:
    if not path.is_file() or path.is_symlink():
        return None
    try:
        return sha256_file(path)
    except OSError:
        return None


def _is_valid_zip(path: Path) -> bool:
    if not path.is_file() or path.is_symlink():
        return False
    try:
        with zipfile.ZipFile(path) as archive:
            return archive.testzip() is None
    except (OSError, zipfile.BadZipFile, zipfile.LargeZipFile):
        return False


def _github_payload(result: GitHubPublishResult) -> dict[str, object]:
    return {
        "repository_url": result.repository_url,
        "branch": result.branch,
        "commit_sha": result.commit_sha,
        "pull_request_url": result.pull_request_url,
        "repository_created": result.repository_created,
        "branch_created": result.branch_created,
        "pull_request_created": result.pull_request_created,
        "pending_approval": result.pending_approval,
        "no_changes": result.no_changes,
        "main_fingerprint": result.main_fingerprint,
        "visibility": result.visibility,
        "remote_state_verified": True,
    }


def _github_publish_error(error: GitHubPublishError) -> PublishContractError:
    if error.code == "source_project_changed":
        return PublishContractError(
            issue_id="PUBLISH-PROJECT-001",
            category="project_fingerprint",
            summary="GitHub 发布期间当前源码发生了变化。",
            actual=str(error),
            suggested_action="对当前 project/ 重新执行 E2E，成功后再运行 Publish。",
            status=ResultStatus.NEEDS_HUMAN,
        )

    classifications = {
        "authentication_failed": (
            "PUBLISH-GITHUB-AUTH-001",
            "github_auth",
            "GitHub 认证不可用。",
        ),
        "owner_mismatch": (
            "PUBLISH-GITHUB-AUTH-001",
            "github_auth",
            "当前 GitHub 身份不能发布到固定 owner。",
        ),
        "repository_probe_failed": (
            "PUBLISH-GITHUB-REPOSITORY-001",
            "github_repository_query",
            "无法可靠判断目标 GitHub 仓库是否存在。",
        ),
        "repository_identity_mismatch": (
            "PUBLISH-GITHUB-REPOSITORY-001",
            "github_repository_query",
            "目标 GitHub 仓库已重命名、转移或发生身份不一致。",
        ),
        "repository_create_failed": (
            "PUBLISH-GITHUB-REPOSITORY-002",
            "github_repository_create",
            "创建 GitHub 仓库或首次推送失败。",
        ),
        "repository_visibility_mismatch": (
            "PUBLISH-GITHUB-REPOSITORY-002",
            "github_repository_create",
            "新建 GitHub 仓库的实际 visibility 与请求不一致。",
        ),
        "repository_clone_failed": (
            "PUBLISH-GITHUB-REPOSITORY-003",
            "github_repository_clone",
            "无法读取 GitHub 仓库的 main 分支。",
        ),
        "remote_project_invalid": (
            "PUBLISH-GITHUB-VERIFY-001",
            "github_remote_verification",
            "无法验证 GitHub 仓库中的工程内容。",
        ),
        "remote_project_mismatch": (
            "PUBLISH-GITHUB-VERIFY-001",
            "github_remote_verification",
            "GitHub main 与已验证 Maven 工程不一致。",
        ),
        "branch_probe_failed": (
            "PUBLISH-GITHUB-BRANCH-001",
            "github_branch",
            "无法可靠读取 GitHub 发布分支状态。",
        ),
        "branch_content_conflict": (
            "PUBLISH-GITHUB-BRANCH-002",
            "github_branch",
            "同名 GitHub 发布分支包含不同内容。",
        ),
        "branch_push_failed": (
            "PUBLISH-GITHUB-PUSH-001",
            "github_push",
            "GitHub 发布分支推送失败。",
        ),
        "closed_pull_request": (
            "PUBLISH-GITHUB-PR-001",
            "github_pull_request",
            "同一发布分支已有关闭但未合并的 Pull Request。",
        ),
        "pull_request_history_conflict": (
            "PUBLISH-GITHUB-PR-002",
            "github_pull_request",
            "GitHub Pull Request 历史与当前发布冲突。",
        ),
        "pull_request_identity_mismatch": (
            "PUBLISH-GITHUB-PR-002",
            "github_pull_request",
            "GitHub Pull Request 的 head 或 base 身份与已验证分支不一致。",
        ),
        "pull_request_query_failed": (
            "PUBLISH-GITHUB-PR-003",
            "github_pull_request",
            "无法读取 GitHub Pull Request 状态。",
        ),
        "pull_request_create_failed": (
            "PUBLISH-GITHUB-PR-004",
            "github_pull_request",
            "创建 GitHub Pull Request 失败。",
        ),
        "unsafe_project": (
            "PUBLISH-GITHUB-PROJECT-001",
            "github_project_preflight",
            "Maven 工程不能安全、无损地表示为 Git 提交。",
        ),
        "project_fingerprint_mismatch": (
            "PUBLISH-GITHUB-PROJECT-001",
            "github_project_preflight",
            "Git 提交内容与 E2E 验证的工程不一致。",
        ),
        "invalid_input": (
            "PUBLISH-CONTRACT-001",
            "contract",
            "GitHub 发布输入不满足固定契约。",
        ),
    }
    issue_id, category, summary = classifications.get(
        error.code,
        (
            "PUBLISH-GITHUB-RUNTIME-001",
            "github_runtime",
            "GitHub 发布未能安全完成。",
        ),
    )
    local_contract_error = error.code in {
        "invalid_input",
        "project_fingerprint_mismatch",
        "unsafe_project",
    }
    return PublishContractError(
        issue_id=issue_id,
        category=category,
        summary=summary,
        actual=str(error),
        suggested_action=(
            "修复本地项目或发布输入后重新运行 Publish。"
            if local_contract_error
            else "人工检查 GitHub 远端状态、认证和权限；确认不会覆盖已有状态后再重试。"
        ),
        status=ResultStatus.FAILED if local_contract_error else ResultStatus.NEEDS_HUMAN,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-item", required=True)
    parser.add_argument("--work-root", type=Path, default=Path("work-items"))
    parser.add_argument("--trigger-mode", default="manual")
    parser.add_argument("--requested-by", default="user")
    parser.add_argument(
        "--github-visibility",
        choices=("private", "public"),
        default="private",
        help="Visibility used only when creating a missing GitHub repository.",
    )
    parser.add_argument(
        "--confirm-github-write",
        action="store_true",
        help="Confirm that this request authorizes repository, branch, and PR writes.",
    )
    args = parser.parse_args()

    try:
        core = HarnessCore(args.work_root)
        result = execute_publish(
            core,
            args.work_item,
            github_publisher=publish_project_to_github,
            github_visibility=args.github_visibility,
            github_write_authorized=args.confirm_github_write,
            trigger_mode=args.trigger_mode,
            requested_by=args.requested_by,
        )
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
        github = summary.get("github")
        if isinstance(github, dict):
            response["github_repository"] = github.get("repository_url")
            response["github_branch"] = github.get("branch")
            response["github_commit"] = github.get("commit_sha")
            response["pull_request_url"] = github.get("pull_request_url")
            response["pending_approval"] = github.get("pending_approval")
    print(json.dumps(response, ensure_ascii=False, indent=2, default=str))

    if result.status == ResultStatus.NEEDS_HUMAN:
        raise SystemExit(2)
    if result.status in {ResultStatus.FAILED, ResultStatus.UNSUPPORTED}:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
