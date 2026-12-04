"""Prepare, validate, and write one connector Publish release.

Publish is deterministic: it copies the exact ZIP recorded by the latest
successful E2E attempt after proving that the current project still has the
fingerprint tested by that attempt.
"""

from __future__ import annotations

import os
import re
import shutil
import sys
import tempfile
import zipfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
if str(PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.core import HarnessCore  # noqa: E402
from harness_core.errors import ContractError  # noqa: E402
from harness_core.fingerprinting import fingerprint_project  # noqa: E402
from harness_core.locking import exclusive_lock  # noqa: E402
from harness_core.models import Result, ResultStatus, Task  # noqa: E402
from harness_core.yamlio import (  # noqa: E402
    atomic_copy_file,
    atomic_write_text,
    atomic_write_yaml,
    load_model,
    read_yaml,
    sha256_file,
)


SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
GITHUB_OWNER = "allenzhu"
GITHUB_BASE_BRANCH = "main"
GITHUB_VISIBILITIES = {"private", "public"}


class PublishContractError(ValueError):
    """A Publish attempt cannot safely release its declared E2E artifact."""

    def __init__(
        self,
        *,
        issue_id: str,
        category: str,
        summary: str,
        actual: str,
        suggested_action: str,
        expected: str | None = None,
        status: ResultStatus = ResultStatus.FAILED,
    ) -> None:
        super().__init__(actual)
        self.issue_id = issue_id
        self.category = category
        self.summary = summary
        self.expected = expected
        self.actual = actual
        self.suggested_action = suggested_action
        self.status = status


@dataclass(frozen=True)
class PublishContext:
    work_item_id: str
    work_item_dir: Path
    connector_name: str
    version: str
    source_zip_sha256: str
    evaluate_attempt: str
    e2e_attempt: str
    e2e_result_path: Path
    project_root: Path
    project_relative: str
    project_fingerprint: str
    tested_artifact_path: Path
    tested_artifact_relative: str
    artifact_sha256: str
    artifact_size_bytes: int
    release_dir: Path
    release_relative: str
    artifact_name: str
    github_owner: str
    github_repository: str
    github_base_branch: str
    github_visibility: str
    github_write_authorized: bool


@dataclass(frozen=True)
class PublishedRelease:
    artifact_path: Path
    checksum_path: Path
    metadata_path: Path
    replaced_existing: bool


def prepare_publish_task(
    core: HarnessCore,
    work_item_id: str,
    *,
    github_visibility: str = "private",
    github_write_authorized: bool = False,
    trigger_mode: str = "manual",
    requested_by: str = "user",
) -> Task:
    """Freeze the latest successful E2E references into a Publish task."""

    if github_visibility not in GITHUB_VISIBILITIES:
        raise ContractError(
            "GitHub 仓库可见性必须是 private 或 public："
            f"{github_visibility!r}"
        )

    e2e_attempt = core.latest_successful_attempt(work_item_id, "e2e")
    if e2e_attempt is None:
        raise ContractError("Publish 必须先存在成功的 E2E attempt")

    work_item = core.load_work_item(work_item_id)
    work_item_dir = core.paths.work_item_dir(work_item_id)
    e2e_dir = core.paths.attempt_dir(work_item_id, "e2e", e2e_attempt)
    e2e_task_path = e2e_dir / "task.yaml"
    e2e_result_path = e2e_dir / "result.yaml"
    e2e_task = core.load_task(work_item_id, e2e_attempt, "e2e")
    e2e_result = load_model(e2e_result_path, Result)

    inputs: dict[str, Any] = {
        "connector_name": work_item.connector.normalized_name,
        "version": work_item.connector.version,
        "source_zip_sha256": work_item.source.sha256,
        "evaluate_attempt": e2e_task.inputs.get("evaluate_attempt"),
        "e2e_attempt": e2e_attempt,
        "e2e_task": e2e_task_path.relative_to(work_item_dir).as_posix(),
        "e2e_result": e2e_result_path.relative_to(work_item_dir).as_posix(),
        "tested_artifact": (e2e_dir / "outputs/tested-artifact.zip")
        .relative_to(work_item_dir)
        .as_posix(),
        "tested_artifact_checksum": (e2e_dir / "outputs/tested-artifact.zip.sha256")
        .relative_to(work_item_dir)
        .as_posix(),
        "project_root": e2e_task.inputs.get("project_root"),
        "e2e_project_fingerprint": e2e_result.project_fingerprint,
        "release_directory": core.paths.connector_release_dir(
            work_item_id, work_item.connector.normalized_name
        )
        .relative_to(work_item_dir)
        .as_posix(),
        "github_owner": GITHUB_OWNER,
        "github_repository": f"{GITHUB_OWNER}/{work_item.connector.normalized_name}",
        "github_base_branch": GITHUB_BASE_BRANCH,
        "github_visibility": github_visibility,
    }
    task = core.prepare_attempt(
        work_item_id,
        "publish",
        trigger={"mode": trigger_mode, "requested_by": requested_by},
        inputs=inputs,
        runtime={
            "project_writable": False,
            "rebuild_performed": False,
            "release_strategy": "replace_with_latest_e2e_artifact",
            "github_publish_requested": True,
            "github_write_authorized": github_write_authorized,
        },
    )
    prerequisite_ids = [
        prerequisite.attempt_id
        for prerequisite in task.prerequisites
        if prerequisite.stage == "e2e"
    ]
    if prerequisite_ids != [e2e_attempt]:
        raise ContractError("Publish task 的 E2E 前置引用与准备时选择的 attempt 不一致")
    return task


def validate_publish_task(core: HarnessCore, task: Task) -> PublishContext:
    """Validate the immutable task, E2E result, project, and tested ZIP."""

    if task.stage != "publish":
        raise ContractError(f"Publish 校验收到错误阶段：{task.stage}")

    work_item = core.load_work_item(task.work_item_id)
    work_item_dir = core.paths.work_item_dir(task.work_item_id)
    connector_name = _input_string(task.inputs, "connector_name")
    if connector_name != work_item.connector.normalized_name:
        _contract_failure("task.yaml 的 connector_name 与 work-item.yaml 不一致")

    version_value = task.inputs.get("version")
    if not isinstance(version_value, str) or not version_value.strip():
        raise PublishContractError(
            issue_id="PUBLISH-VERSION-001",
            category="version",
            summary="工作项缺少可用于发布文件名的连接器版本。",
            actual="task.yaml 或 work-item.yaml 中没有非空 connector version。",
            suggested_action="人工确认版本并重新完成 Init 后再次运行 Publish。",
            status=ResultStatus.NEEDS_HUMAN,
        )
    version = version_value.strip()
    _validate_version_component(version)
    if version != work_item.connector.version:
        _contract_failure("task.yaml 的 version 与 work-item.yaml 不一致")

    source_zip_sha256 = _input_sha256(task.inputs, "source_zip_sha256")
    if source_zip_sha256 != work_item.source.sha256:
        _contract_failure("task.yaml 的 source_zip_sha256 与 work-item.yaml 不一致")

    e2e_attempt = _input_string(task.inputs, "e2e_attempt")
    prerequisite_ids = [
        prerequisite.attempt_id
        for prerequisite in task.prerequisites
        if prerequisite.stage == "e2e"
    ]
    if prerequisite_ids != [e2e_attempt]:
        _contract_failure("Publish task 的 E2E attempt 与 prerequisites 不一致")
    e2e_dir = core.paths.attempt_dir(task.work_item_id, "e2e", e2e_attempt)

    e2e_task_path = _resolve_under(
        work_item_dir,
        _input_string(task.inputs, "e2e_task"),
        e2e_dir,
        "e2e_task",
    )
    e2e_result_path = _resolve_under(
        work_item_dir,
        _input_string(task.inputs, "e2e_result"),
        e2e_dir,
        "e2e_result",
    )
    if e2e_task_path != e2e_dir / "task.yaml" or e2e_result_path != e2e_dir / "result.yaml":
        _contract_failure("Publish task 必须引用所选 E2E attempt 的 task.yaml 和 result.yaml")

    e2e_task = load_model(e2e_task_path, Task)
    e2e_result = load_model(e2e_result_path, Result)
    if (
        e2e_task.work_item_id != task.work_item_id
        or e2e_task.attempt_id != e2e_attempt
        or e2e_task.stage != "e2e"
    ):
        _contract_failure("被引用的 E2E task 身份无效")
    if (
        e2e_result.work_item_id != task.work_item_id
        or e2e_result.attempt_id != e2e_attempt
        or e2e_result.stage != "e2e"
        or e2e_result.status != ResultStatus.SUCCEEDED
    ):
        _contract_failure("被引用的 E2E result 不是当前工作项的成功结果")

    evaluate_attempt = _input_string(task.inputs, "evaluate_attempt")
    if evaluate_attempt != _input_string(e2e_task.inputs, "evaluate_attempt"):
        _contract_failure("Publish task 的 Evaluate attempt 与 E2E task 不一致")

    project_relative = _input_string(task.inputs, "project_root")
    if project_relative != _input_string(e2e_task.inputs, "project_root"):
        _contract_failure("Publish task 的 project_root 与 E2E task 不一致")
    declared_project_root = work_item_dir / Path(project_relative)
    if declared_project_root.is_symlink():
        _contract_failure("Publish task 的 project_root 不能是符号链接")
    project_root = _resolve_under(
        work_item_dir,
        project_relative,
        work_item_dir / "project",
        "project_root",
    )
    if not project_root.is_dir():
        _contract_failure(f"E2E 引用的 project_root 不存在：{project_root}")
    expected_project_root = core.paths.connector_project_dir(
        task.work_item_id, connector_name
    ).resolve()
    if project_root != expected_project_root:
        _contract_failure(
            "Publish 只能发布 project/<normalized_name> 下的标准 Maven 工程"
        )
    root_pom = project_root / "pom.xml"
    if not root_pom.is_file() or root_pom.is_symlink():
        _contract_failure("待发布的 GitHub 工程缺少普通文件 pom.xml")

    project_fingerprint = _input_sha256(task.inputs, "e2e_project_fingerprint")
    if e2e_result.project_fingerprint != project_fingerprint:
        _contract_failure("E2E result 的 project_fingerprint 与 Publish task 不一致")
    e2e_fingerprint_path = e2e_dir / "outputs/project-fingerprint.txt"
    if _read_sha256_text(e2e_fingerprint_path, "E2E project-fingerprint.txt") != project_fingerprint:
        _contract_failure("E2E project-fingerprint.txt 与 E2E result 不一致")

    try:
        current_fingerprint = fingerprint_project(project_root)
    except (OSError, ValueError) as exc:
        _contract_failure(f"无法计算当前 project/ 指纹：{exc}")
    if current_fingerprint != project_fingerprint:
        raise PublishContractError(
            issue_id="PUBLISH-PROJECT-001",
            category="project_fingerprint",
            summary="当前源码不是最近一次成功 E2E 实际验证的源码。",
            expected=project_fingerprint,
            actual=current_fingerprint,
            suggested_action="对当前 project/ 重新执行 E2E，成功后再运行 Publish。",
        )

    tested_artifact_relative = _input_string(task.inputs, "tested_artifact")
    tested_artifact_path = _resolve_under(
        work_item_dir,
        tested_artifact_relative,
        e2e_dir / "outputs",
        "tested_artifact",
    )
    checksum_path = _resolve_under(
        work_item_dir,
        _input_string(task.inputs, "tested_artifact_checksum"),
        e2e_dir / "outputs",
        "tested_artifact_checksum",
    )
    if tested_artifact_path != e2e_dir / "outputs/tested-artifact.zip":
        _artifact_failure("Publish task 没有引用 E2E 的标准 tested-artifact.zip")
    if checksum_path != e2e_dir / "outputs/tested-artifact.zip.sha256":
        _artifact_failure("Publish task 没有引用 E2E 的标准 checksum 文件")
    _validate_zip(tested_artifact_path)
    artifact_sha256 = sha256_file(tested_artifact_path)
    declared_checksum = _read_sha256_text(checksum_path, "E2E tested-artifact checksum")
    if declared_checksum != artifact_sha256:
        _artifact_failure("E2E checksum 与 tested-artifact.zip 当前内容不一致")

    output_reference = next(
        (output for output in e2e_result.outputs if output.path == "outputs/tested-artifact.zip"),
        None,
    )
    if output_reference is None or output_reference.sha256 != artifact_sha256:
        _artifact_failure("E2E result.yaml 没有用匹配的 SHA-256 固定 tested-artifact.zip")

    release_relative = _input_string(task.inputs, "release_directory")
    release_dir = _resolve_under(
        work_item_dir,
        release_relative,
        work_item_dir / "releases",
        "release_directory",
        require_exists=False,
    )
    expected_release_dir = core.paths.connector_release_dir(task.work_item_id, connector_name)
    if release_dir != expected_release_dir:
        _contract_failure("Publish task 的 release_directory 不是当前连接器的标准发布目录")
    if release_dir.exists() and (not release_dir.is_dir() or release_dir.is_symlink()):
        _contract_failure(f"发布目录必须是普通目录且不能是符号链接：{release_dir}")

    artifact_name = f"{connector_name}_{version}.zip"
    if Path(artifact_name).name != artifact_name:
        _contract_failure(f"发布文件名无效：{artifact_name!r}")

    github_owner = _input_string(task.inputs, "github_owner")
    if github_owner != GITHUB_OWNER:
        _contract_failure(f"GitHub owner 必须固定为 {GITHUB_OWNER}")
    github_repository = _input_string(task.inputs, "github_repository")
    expected_github_repository = f"{GITHUB_OWNER}/{connector_name}"
    if github_repository != expected_github_repository:
        _contract_failure(
            "GitHub repository 必须与规范化连接器名称一致："
            f"{expected_github_repository}"
        )
    github_base_branch = _input_string(task.inputs, "github_base_branch")
    if github_base_branch != GITHUB_BASE_BRANCH:
        _contract_failure(f"GitHub base branch 必须固定为 {GITHUB_BASE_BRANCH}")
    github_visibility = _input_string(task.inputs, "github_visibility")
    if github_visibility not in GITHUB_VISIBILITIES:
        _contract_failure("GitHub visibility 必须是 private 或 public")
    github_write_authorized = task.runtime.get("github_write_authorized")
    if not isinstance(github_write_authorized, bool):
        _contract_failure("Publish task 的 github_write_authorized 必须是布尔值")

    return PublishContext(
        work_item_id=task.work_item_id,
        work_item_dir=work_item_dir,
        connector_name=connector_name,
        version=version,
        source_zip_sha256=source_zip_sha256,
        evaluate_attempt=evaluate_attempt,
        e2e_attempt=e2e_attempt,
        e2e_result_path=e2e_result_path,
        project_root=project_root,
        project_relative=project_relative,
        project_fingerprint=project_fingerprint,
        tested_artifact_path=tested_artifact_path,
        tested_artifact_relative=tested_artifact_relative,
        artifact_sha256=artifact_sha256,
        artifact_size_bytes=tested_artifact_path.stat().st_size,
        release_dir=release_dir,
        release_relative=release_relative,
        artifact_name=artifact_name,
        github_owner=github_owner,
        github_repository=github_repository,
        github_base_branch=github_base_branch,
        github_visibility=github_visibility,
        github_write_authorized=github_write_authorized,
    )


def write_release(
    context: PublishContext,
    publish_attempt: str,
    published_at: datetime,
) -> PublishedRelease:
    """Replace the connector release files with the validated E2E artifact."""

    lock_path = (
        context.work_item_dir.parent
        / ".locks"
        / f"{context.work_item_id}-publish-release.lock"
    )
    with exclusive_lock(lock_path):
        try:
            current_fingerprint = fingerprint_project(context.project_root)
        except (OSError, ValueError) as exc:
            _contract_failure(f"写入发布目录前无法重新计算 project/ 指纹：{exc}")
        if current_fingerprint != context.project_fingerprint:
            raise PublishContractError(
                issue_id="PUBLISH-PROJECT-001",
                category="project_fingerprint",
                summary="发布写入前 project/ 已发生变化。",
                expected=context.project_fingerprint,
                actual=current_fingerprint,
                suggested_action="对当前 project/ 重新执行 E2E，成功后再运行 Publish。",
            )
        return _replace_release_transaction(
            context,
            publish_attempt,
            published_at,
        )


def _replace_release_transaction(
    context: PublishContext,
    publish_attempt: str,
    published_at: datetime,
) -> PublishedRelease:
    release_parent = context.release_dir.parent
    release_parent.mkdir(parents=True, exist_ok=True)
    if context.release_dir.is_symlink():
        _contract_failure(f"发布目录不得是符号链接：{context.release_dir}")
    if context.release_dir.exists() and not context.release_dir.is_dir():
        _contract_failure(f"发布目录必须是普通目录：{context.release_dir}")

    replaced_existing = context.release_dir.exists() and any(
        context.release_dir.iterdir()
    )
    staging_dir = Path(
        tempfile.mkdtemp(
            prefix=f".{context.connector_name}.publish-",
            dir=release_parent,
        )
    )
    backup_dir = Path(
        tempfile.mkdtemp(
            prefix=f".{context.connector_name}.backup-",
            dir=release_parent,
        )
    )
    backup_dir.rmdir()
    old_release_moved = False
    new_release_installed = False
    transaction_committed = False
    try:
        staged_release = PublishedRelease(
            artifact_path=staging_dir / context.artifact_name,
            checksum_path=staging_dir / f"{context.artifact_name}.sha256",
            metadata_path=staging_dir / "release.yaml",
            replaced_existing=replaced_existing,
        )
        metadata = _release_metadata(context, publish_attempt, published_at)
        atomic_copy_file(context.tested_artifact_path, staged_release.artifact_path)
        atomic_write_text(
            staged_release.checksum_path,
            f"{context.artifact_sha256}\n",
        )
        atomic_write_yaml(staged_release.metadata_path, metadata)
        _validate_release_contents(context, staged_release, metadata)

        if context.release_dir.exists():
            os.replace(context.release_dir, backup_dir)
            old_release_moved = True
        os.replace(staging_dir, context.release_dir)
        new_release_installed = True

        release = PublishedRelease(
            artifact_path=context.release_dir / context.artifact_name,
            checksum_path=context.release_dir / f"{context.artifact_name}.sha256",
            metadata_path=context.release_dir / "release.yaml",
            replaced_existing=replaced_existing,
        )
        validate_written_release(context, release, publish_attempt, published_at)
        transaction_committed = True
        if old_release_moved:
            try:
                shutil.rmtree(backup_dir)
            except OSError:
                # The new release is already verified. A stale temporary backup is
                # safer than rolling back from a backup that may be partly deleted.
                pass
            else:
                old_release_moved = False
        return release
    except Exception:
        if not transaction_committed:
            if new_release_installed and context.release_dir.exists():
                shutil.rmtree(context.release_dir)
                new_release_installed = False
            if old_release_moved and backup_dir.exists():
                os.replace(backup_dir, context.release_dir)
                old_release_moved = False
        raise
    finally:
        if staging_dir.exists():
            shutil.rmtree(staging_dir)
        if backup_dir.exists() and not old_release_moved:
            shutil.rmtree(backup_dir)


def validate_written_release(
    context: PublishContext,
    release: PublishedRelease,
    publish_attempt: str,
    published_at: datetime,
) -> None:
    """Revalidate the complete release after any long-running remote work."""

    expected_paths = (
        context.release_dir / context.artifact_name,
        context.release_dir / f"{context.artifact_name}.sha256",
        context.release_dir / "release.yaml",
    )
    actual_paths = (
        release.artifact_path,
        release.checksum_path,
        release.metadata_path,
    )
    if actual_paths != expected_paths:
        _release_failure("发布结果引用了非标准 release 路径")
    _validate_release_contents(
        context,
        release,
        _release_metadata(context, publish_attempt, published_at),
    )


def _validate_release_contents(
    context: PublishContext,
    release: PublishedRelease,
    expected_metadata: dict[str, object],
) -> None:
    if not release.artifact_path.is_file() or release.artifact_path.is_symlink():
        _release_failure("发布 ZIP 不存在、不是普通文件或已变为符号链接")
    try:
        artifact_sha256 = sha256_file(release.artifact_path)
    except OSError as exc:
        _release_failure(f"无法重新读取发布 ZIP：{exc}")
    if artifact_sha256 != context.artifact_sha256:
        _release_failure("发布 ZIP 的 SHA-256 不再匹配 E2E 测试产物")
    if _read_release_sha256(release.checksum_path) != context.artifact_sha256:
        _release_failure("发布 checksum 不再匹配 E2E 测试产物")
    try:
        _validate_zip(release.artifact_path)
    except PublishContractError as exc:
        _release_failure(exc.actual)
    if not release.metadata_path.is_file() or release.metadata_path.is_symlink():
        _release_failure("release.yaml 不存在、不是普通文件或已变为符号链接")
    try:
        written_metadata = read_yaml(release.metadata_path)
    except (ContractError, OSError, ValueError, yaml.YAMLError) as exc:
        _release_failure(f"无法重新读取 release.yaml：{exc}")
    for key, value in expected_metadata.items():
        if written_metadata.get(key) != value:
            _release_failure(f"release.yaml 字段 {key} 不再匹配本次发布")


def _release_metadata(
    context: PublishContext,
    publish_attempt: str,
    published_at: datetime,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "connector_name": context.connector_name,
        "version": context.version,
        "published_at": published_at,
        "artifact": context.artifact_name,
        "artifact_sha256": context.artifact_sha256,
        "source_zip_sha256": context.source_zip_sha256,
        "project_fingerprint": context.project_fingerprint,
        "evaluate_attempt": context.evaluate_attempt,
        "e2e_attempt": context.e2e_attempt,
        "publish_attempt": publish_attempt,
    }


def _read_release_sha256(path: Path) -> str:
    try:
        return _read_sha256_text(path, "发布 checksum")
    except PublishContractError as exc:
        _release_failure(exc.actual)


def _validate_zip(path: Path) -> None:
    if not path.is_file() or path.is_symlink():
        _artifact_failure(f"E2E tested-artifact.zip 不是普通文件：{path}")
    try:
        with zipfile.ZipFile(path) as archive:
            bad_member = archive.testzip()
    except (OSError, zipfile.BadZipFile, zipfile.LargeZipFile) as exc:
        _artifact_failure(f"E2E tested-artifact.zip 无法读取：{exc}")
    if bad_member is not None:
        _artifact_failure(f"E2E tested-artifact.zip 包含损坏条目：{bad_member}")


def _validate_version_component(version: str) -> None:
    if version in {".", ".."} or any(character in version for character in ("/", "\\", "\0")):
        raise PublishContractError(
            issue_id="PUBLISH-VERSION-002",
            category="version",
            summary="连接器版本不能安全地用于发布文件名。",
            actual=f"无效版本：{version!r}",
            suggested_action="修正工作项版本后重新执行 Publish。",
            status=ResultStatus.NEEDS_HUMAN,
        )


def _read_sha256_text(path: Path, label: str) -> str:
    try:
        value = path.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError) as exc:
        _artifact_failure(f"无法读取 {label}：{exc}")
    if SHA256_PATTERN.fullmatch(value) is None:
        _artifact_failure(f"{label} 必须只包含一个 64 位小写 SHA-256")
    return value


def _input_string(mapping: object, key: str) -> str:
    if not isinstance(mapping, dict):
        _contract_failure(f"task.yaml 的 {key} 所在字段必须是映射")
    value = mapping.get(key)
    if not isinstance(value, str) or not value.strip():
        _contract_failure(f"task.yaml 缺少非空 {key}")
    return value.strip()


def _input_sha256(mapping: object, key: str) -> str:
    value = _input_string(mapping, key)
    if SHA256_PATTERN.fullmatch(value) is None:
        _contract_failure(f"task.yaml 的 {key} 不是 64 位小写 SHA-256")
    return value


def _resolve_under(
    root: Path,
    value: str,
    expected_root: Path,
    label: str,
    *,
    require_exists: bool = True,
) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        _contract_failure(f"{label} 必须是工作项内的安全相对路径：{value}")
    candidate = (root / relative).resolve()
    expected = expected_root.resolve()
    try:
        candidate.relative_to(expected)
    except ValueError:
        _contract_failure(f"{label} 必须位于 {expected} 内")
    if require_exists and not candidate.exists():
        _contract_failure(f"{label} 引用不存在：{candidate}")
    return candidate


def _artifact_failure(actual: str) -> None:
    raise PublishContractError(
        issue_id="PUBLISH-ARTIFACT-001",
        category="tested_artifact",
        summary="最近一次成功 E2E 的测试产物无法通过发布校验。",
        actual=actual,
        suggested_action="重新执行 E2E 生成并提交完整的 tested-artifact.zip 后再运行 Publish。",
    )


def _release_failure(actual: str) -> None:
    raise PublishContractError(
        issue_id="PUBLISH-RELEASE-001",
        category="release_integrity",
        summary="本地 release 在 Publish 完成前未通过完整性复核。",
        actual=actual,
        suggested_action=(
            "检查是否有并发 Publish 或人工修改 release，确认工作项状态后重新运行 Publish。"
        ),
    )


def _contract_failure(actual: str) -> None:
    raise PublishContractError(
        issue_id="PUBLISH-CONTRACT-001",
        category="contract",
        summary="Publish 输入违反阶段文件契约。",
        actual=actual,
        suggested_action="修复对应阶段的文件契约或重新执行产生该输入的阶段。",
    )
