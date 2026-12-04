from __future__ import annotations

import hashlib
import io
import sys
import zipfile
from collections.abc import Callable
from pathlib import Path

import yaml
import pytest


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
PUBLISH_SCRIPTS = REPOSITORY_ROOT / "skills/connector-publish/scripts"
sys.path.insert(0, str(PUBLISH_SCRIPTS))

from run_publish import execute_publish  # noqa: E402
import run_publish  # noqa: E402
import publish_contract  # noqa: E402
from github_publish import GitHubPublishError, GitHubPublishResult  # noqa: E402
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.downloader import DownloadResult  # noqa: E402
from harness_core.fingerprinting import fingerprint_project  # noqa: E402
from harness_core.models import Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402


class FakeGitHubPublisher:
    def __init__(
        self,
        *,
        pending_approval: bool = False,
        error: GitHubPublishError | None = None,
        no_changes: bool = False,
        on_publish: Callable[[], None] | None = None,
    ) -> None:
        self.pending_approval = pending_approval
        self.error = error
        self.no_changes = no_changes
        self.on_publish = on_publish
        self.calls: list[dict[str, str]] = []

    def __call__(
        self,
        project_root: Path,
        connector_name: str,
        version: str,
        project_fingerprint: str,
        *,
        owner: str,
        visibility: str,
    ) -> GitHubPublishResult:
        self.calls.append(
            {
                "project_root": str(project_root),
                "connector_name": connector_name,
                "version": version,
                "project_fingerprint": project_fingerprint,
                "owner": owner,
                "visibility": visibility,
            }
        )
        if self.on_publish is not None:
            self.on_publish()
        if self.error is not None:
            raise self.error
        return GitHubPublishResult(
            repository_url=f"https://github.com/{owner}/{connector_name}",
            branch=(
                f"publish/{version}-{project_fingerprint[:12]}"
                if self.pending_approval
                else "main"
            ),
            commit_sha="a" * 40,
            pull_request_url=(
                f"https://github.com/{owner}/{connector_name}/pull/17"
                if self.pending_approval
                else None
            ),
            repository_created=not self.pending_approval and not self.no_changes,
            branch_created=not self.no_changes,
            pull_request_created=self.pending_approval,
            pending_approval=self.pending_approval,
            no_changes=self.no_changes,
            main_fingerprint=project_fingerprint,
            visibility="private",
        )


def _execute_publish(
    core: HarnessCore,
    work_item_id: str,
    publisher: FakeGitHubPublisher | None = None,
):
    publisher = publisher or FakeGitHubPublisher()
    return execute_publish(
        core,
        work_item_id,
        github_publisher=publisher,
        github_write_authorized=True,
    )


def _zip_bytes(content: str) -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("lib/demo.jar", content)
    return output.getvalue()


def _commit_stage(
    core: HarnessCore,
    work_item_id: str,
    stage: str,
    *,
    inputs: dict | None = None,
) -> tuple[str, Path]:
    task = core.prepare_attempt(work_item_id, stage, inputs=inputs)
    attempt_dir = core.paths.attempt_dir(work_item_id, stage, task.attempt_id)
    output_path = attempt_dir / "outputs/fixture.txt"
    output_path.write_text("fixture\n", encoding="utf-8")
    (attempt_dir / "evidence/fixture.txt").write_text("evidence\n", encoding="utf-8")
    (attempt_dir / "report.md").write_text(f"# {stage}\n", encoding="utf-8")
    core.commit_result(
        Result(
            work_item_id=work_item_id,
            attempt_id=task.attempt_id,
            stage=stage,
            status=ResultStatus.SUCCEEDED,
            started_at=task.created_at,
            finished_at=utc_now(),
            summary=f"{stage} fixture",
            outputs=[
                {
                    "path": "outputs/fixture.txt",
                    "sha256": sha256_file(output_path),
                }
            ],
            evidence=[{"path": "evidence/fixture.txt"}],
        )
    )
    return task.attempt_id, attempt_dir


def _commit_e2e(
    core: HarnessCore,
    work_item_id: str,
    evaluate_attempt: str,
    project: Path,
    artifact_bytes: bytes,
) -> tuple[str, Path]:
    project_fingerprint = fingerprint_project(project)
    task = core.prepare_attempt(
        work_item_id,
        "e2e",
        inputs={
            "evaluate_attempt": evaluate_attempt,
            "project_root": "project/demo",
            "project_fingerprint_before": project_fingerprint,
        },
    )
    attempt_dir = core.paths.attempt_dir(work_item_id, "e2e", task.attempt_id)
    artifact_path = attempt_dir / "outputs/tested-artifact.zip"
    artifact_path.write_bytes(artifact_bytes)
    artifact_sha256 = hashlib.sha256(artifact_bytes).hexdigest()
    checksum_path = attempt_dir / "outputs/tested-artifact.zip.sha256"
    checksum_path.write_text(f"{artifact_sha256}\n", encoding="ascii")
    fingerprint_path = attempt_dir / "outputs/project-fingerprint.txt"
    fingerprint_path.write_text(f"{project_fingerprint}\n", encoding="ascii")
    (attempt_dir / "evidence/e2e.log").write_text("passed\n", encoding="utf-8")
    (attempt_dir / "report.md").write_text("# E2E\n", encoding="utf-8")
    core.commit_result(
        Result(
            work_item_id=work_item_id,
            attempt_id=task.attempt_id,
            stage="e2e",
            status=ResultStatus.SUCCEEDED,
            started_at=task.created_at,
            finished_at=utc_now(),
            summary="E2E fixture passed",
            outputs=[
                {
                    "path": "outputs/tested-artifact.zip",
                    "sha256": artifact_sha256,
                },
                {
                    "path": "outputs/tested-artifact.zip.sha256",
                    "sha256": sha256_file(checksum_path),
                },
                {
                    "path": "outputs/project-fingerprint.txt",
                    "sha256": sha256_file(fingerprint_path),
                },
            ],
            evidence=[{"path": "evidence/e2e.log"}],
            project_fingerprint=project_fingerprint,
        )
    )
    return task.attempt_id, attempt_dir


def _fixture(tmp_path: Path) -> tuple[HarnessCore, str, str, Path, bytes, Path]:
    core = HarnessCore(tmp_path / "work-items")
    source = tmp_path / "source.zip"
    source.write_bytes(b"source fixture")
    source_sha256 = hashlib.sha256(source.read_bytes()).hexdigest()
    item, _ = core.create_or_locate_work_item(
        "Demo",
        DownloadResult(
            requested_uri="https://example.test/demo.zip",
            resolved_uri="https://example.test/demo.zip",
            status_code=200,
            content_type="application/zip",
            etag=None,
            last_modified=None,
            size_bytes=source.stat().st_size,
            sha256=source_sha256,
            temporary_path=source,
        ),
    )
    core.update_connector_version(item.work_item_id, "1.2.3")
    _commit_stage(core, item.work_item_id, "init")
    evaluate_attempt, _ = _commit_stage(core, item.work_item_id, "evaluate")
    _commit_stage(core, item.work_item_id, "magic")

    project = core.paths.connector_project_dir(item.work_item_id, "demo")
    project.mkdir(parents=True)
    (project / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    artifact_bytes = _zip_bytes("first artifact")
    e2e_attempt, e2e_dir = _commit_e2e(
        core,
        item.work_item_id,
        evaluate_attempt,
        project,
        artifact_bytes,
    )
    return core, item.work_item_id, e2e_attempt, project, artifact_bytes, e2e_dir


def test_publish_copies_exact_successful_e2e_artifact(tmp_path: Path) -> None:
    core, work_item_id, e2e_attempt, project, artifact_bytes, _ = _fixture(tmp_path)

    publisher = FakeGitHubPublisher()
    result = execute_publish(
        core,
        work_item_id,
        github_publisher=publisher,
        github_write_authorized=True,
        trigger_mode="orchestrated",
        requested_by="connector-orchestrator:run-123",
    )

    assert result.status == ResultStatus.SUCCEEDED
    assert result.project_fingerprint == fingerprint_project(project)
    release_dir = core.paths.connector_release_dir(work_item_id, "demo")
    release_artifact = release_dir / "demo_1.2.3.zip"
    assert release_artifact.read_bytes() == artifact_bytes
    artifact_sha256 = hashlib.sha256(artifact_bytes).hexdigest()
    assert (release_dir / "demo_1.2.3.zip.sha256").read_text().strip() == artifact_sha256
    metadata = yaml.safe_load((release_dir / "release.yaml").read_text(encoding="utf-8"))
    assert metadata["artifact"] == "demo_1.2.3.zip"
    assert metadata["artifact_sha256"] == artifact_sha256
    assert metadata["e2e_attempt"] == e2e_attempt
    assert metadata["publish_attempt"] == "publish-0001"
    assert core.latest_successful_attempt(work_item_id, "publish") == "publish-0001"

    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    task = yaml.safe_load((attempt_dir / "task.yaml").read_text(encoding="utf-8"))
    assert task["trigger"]["mode"] == "orchestrated"
    assert task["trigger"]["requested_by"] == "connector-orchestrator:run-123"
    assert task["inputs"]["e2e_attempt"] == e2e_attempt
    assert task["inputs"]["github_repository"] == "allenzhu/demo"
    assert task["runtime"]["rebuild_performed"] is False
    assert task["runtime"]["github_publish_requested"] is True
    assert task["runtime"]["github_write_authorized"] is True
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["release"]["replaced_existing"] is False
    assert summary["release_written"] is True
    assert summary["github"]["repository_url"] == "https://github.com/allenzhu/demo"
    assert summary["github"]["branch"] == "main"
    assert publisher.calls[0]["owner"] == "allenzhu"
    assert publisher.calls[0]["visibility"] == "private"


def test_publish_requires_explicit_github_write_authorization(tmp_path: Path) -> None:
    core, work_item_id, _, _, artifact_bytes, _ = _fixture(tmp_path)
    publisher = FakeGitHubPublisher()

    result = execute_publish(core, work_item_id, github_publisher=publisher)

    assert result.status == ResultStatus.NEEDS_HUMAN
    assert [issue.id for issue in result.issues] == [
        "PUBLISH-GITHUB-AUTHORIZATION-001"
    ]
    assert publisher.calls == []
    release_dir = core.paths.connector_release_dir(work_item_id, "demo")
    assert (release_dir / "demo_1.2.3.zip").read_bytes() == artifact_bytes
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    task = yaml.safe_load((attempt_dir / "task.yaml").read_text(encoding="utf-8"))
    assert task["runtime"]["github_write_authorized"] is False
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["release_written"] is True
    assert summary["github"]["error_code"] == "authorization_required"


def test_publish_fails_when_project_changed_after_e2e(tmp_path: Path) -> None:
    core, work_item_id, _, project, _, _ = _fixture(tmp_path)
    (project / "pom.xml").write_text("<project><changed/></project>\n", encoding="utf-8")

    publisher = FakeGitHubPublisher()
    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.FAILED
    assert [issue.id for issue in result.issues] == ["PUBLISH-PROJECT-001"]
    assert not core.paths.connector_release_dir(work_item_id, "demo").exists()
    pipeline = core.load_pipeline(work_item_id)
    assert pipeline.stages["publish"].latest_attempt == "publish-0001"
    assert pipeline.stages["publish"].latest_successful_attempt is None
    assert publisher.calls == []


def test_publish_rejects_e2e_artifact_changed_after_commit(tmp_path: Path) -> None:
    core, work_item_id, _, _, _, e2e_dir = _fixture(tmp_path)
    (e2e_dir / "outputs/tested-artifact.zip").write_bytes(_zip_bytes("tampered"))

    publisher = FakeGitHubPublisher()
    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.FAILED
    assert [issue.id for issue in result.issues] == ["PUBLISH-ARTIFACT-001"]
    assert not core.paths.connector_release_dir(work_item_id, "demo").exists()
    assert publisher.calls == []


def test_publish_overwrites_same_version_with_latest_e2e_artifact(tmp_path: Path) -> None:
    core, work_item_id, _, project, first_artifact, _ = _fixture(tmp_path)
    first_result = _execute_publish(core, work_item_id)
    assert first_result.status == ResultStatus.SUCCEEDED

    (project / "pom.xml").write_text("<project><revision>2</revision></project>\n", encoding="utf-8")
    second_artifact = _zip_bytes("second artifact")
    second_e2e_attempt, _ = _commit_e2e(
        core,
        work_item_id,
        "evaluate-0001",
        project,
        second_artifact,
    )

    second_result = _execute_publish(core, work_item_id)

    assert second_result.status == ResultStatus.SUCCEEDED
    release_dir = core.paths.connector_release_dir(work_item_id, "demo")
    release_artifact = release_dir / "demo_1.2.3.zip"
    assert release_artifact.read_bytes() == second_artifact
    assert release_artifact.read_bytes() != first_artifact
    metadata = yaml.safe_load((release_dir / "release.yaml").read_text(encoding="utf-8"))
    assert metadata["e2e_attempt"] == second_e2e_attempt
    assert metadata["publish_attempt"] == "publish-0002"
    second_attempt_dir = core.paths.attempt_dir(work_item_id, "publish", "publish-0002")
    summary = yaml.safe_load(
        (second_attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["release"]["replaced_existing"] is True


def test_failed_release_update_restores_previous_complete_release(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    core, work_item_id, _, project, _, _ = _fixture(tmp_path)
    assert _execute_publish(core, work_item_id).status == ResultStatus.SUCCEEDED
    release_dir = core.paths.connector_release_dir(work_item_id, "demo")
    original_files = {
        path.name: path.read_bytes()
        for path in release_dir.iterdir()
        if path.is_file()
    }

    (project / "pom.xml").write_text(
        "<project><revision>2</revision></project>\n",
        encoding="utf-8",
    )
    _commit_e2e(
        core,
        work_item_id,
        "evaluate-0001",
        project,
        _zip_bytes("second artifact"),
    )

    def fail_checksum_write(path: Path, text: str) -> None:
        raise OSError("injected checksum write failure")

    monkeypatch.setattr(publish_contract, "atomic_write_text", fail_checksum_write)

    result = _execute_publish(core, work_item_id)

    assert result.status == ResultStatus.FAILED
    assert {
        path.name: path.read_bytes()
        for path in release_dir.iterdir()
        if path.is_file()
    } == original_files
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["release_written"] is False


def test_backup_cleanup_failure_keeps_verified_new_release(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    core, work_item_id, _, project, _, _ = _fixture(tmp_path)
    assert _execute_publish(core, work_item_id).status == ResultStatus.SUCCEEDED

    (project / "pom.xml").write_text(
        "<project><revision>2</revision></project>\n",
        encoding="utf-8",
    )
    second_artifact = _zip_bytes("second artifact")
    _commit_e2e(
        core,
        work_item_id,
        "evaluate-0001",
        project,
        second_artifact,
    )

    real_rmtree = publish_contract.shutil.rmtree

    def fail_backup_cleanup(path: Path) -> None:
        if Path(path).name.startswith(".demo.backup-"):
            raise OSError("injected backup cleanup failure")
        real_rmtree(path)

    monkeypatch.setattr(publish_contract.shutil, "rmtree", fail_backup_cleanup)

    result = _execute_publish(core, work_item_id)

    assert result.status == ResultStatus.SUCCEEDED
    release_dir = core.paths.connector_release_dir(work_item_id, "demo")
    assert (release_dir / "demo_1.2.3.zip").read_bytes() == second_artifact

    monkeypatch.setattr(publish_contract.shutil, "rmtree", real_rmtree)
    for stale_backup in release_dir.parent.glob(".demo.backup-*"):
        real_rmtree(stale_backup)


def test_existing_repository_pr_returns_needs_human_with_local_release(tmp_path: Path) -> None:
    core, work_item_id, _, _, artifact_bytes, _ = _fixture(tmp_path)
    publisher = FakeGitHubPublisher(pending_approval=True)

    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.NEEDS_HUMAN
    assert [issue.id for issue in result.issues] == ["PUBLISH-GITHUB-APPROVAL-001"]
    release_dir = core.paths.connector_release_dir(work_item_id, "demo")
    assert (release_dir / "demo_1.2.3.zip").read_bytes() == artifact_bytes
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["release_written"] is True
    assert summary["github"]["pending_approval"] is True
    assert summary["github"]["pull_request_url"].endswith("/pull/17")
    pipeline = core.load_pipeline(work_item_id)
    assert pipeline.stages["publish"].latest_successful_attempt is None


@pytest.mark.parametrize(
    ("error_code", "issue_id"),
    [
        ("repository_probe_failed", "PUBLISH-GITHUB-REPOSITORY-001"),
        ("repository_create_failed", "PUBLISH-GITHUB-REPOSITORY-002"),
        ("branch_push_failed", "PUBLISH-GITHUB-PUSH-001"),
        ("pull_request_create_failed", "PUBLISH-GITHUB-PR-004"),
    ],
)
def test_github_access_failure_preserves_local_release_and_needs_human(
    tmp_path: Path,
    error_code: str,
    issue_id: str,
) -> None:
    core, work_item_id, _, _, artifact_bytes, _ = _fixture(tmp_path)
    publisher = FakeGitHubPublisher(
        error=GitHubPublishError(error_code, "GitHub denied operation (HTTP 403)")
    )

    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.NEEDS_HUMAN
    assert [issue.id for issue in result.issues] == [issue_id]
    release_dir = core.paths.connector_release_dir(work_item_id, "demo")
    assert (release_dir / "demo_1.2.3.zip").read_bytes() == artifact_bytes
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["release_written"] is True
    assert summary["source_zip_sha256"] == core.load_work_item(work_item_id).source.sha256
    assert summary["evaluate_attempt"] == "evaluate-0001"
    assert summary["tested_artifact"]["sha256"] == sha256_file(
        release_dir / "demo_1.2.3.zip"
    )
    assert summary["github"]["error_code"] == error_code
    assert summary["github"]["remote_state_verified"] is False
    assert {
        "repository_url",
        "branch",
        "commit_sha",
        "pull_request_url",
        "repository_created",
        "branch_created",
        "pull_request_created",
        "pending_approval",
        "no_changes",
        "main_fingerprint",
        "visibility",
    } <= summary["github"].keys()
    assert summary["github"]["branch"] is None
    assert summary["github"]["visibility"] is None


def test_github_partial_write_state_is_preserved_in_evidence(tmp_path: Path) -> None:
    core, work_item_id, _, _, _, _ = _fixture(tmp_path)
    branch = "publish/1.2.3-abc123abc123"
    publisher = FakeGitHubPublisher(
        error=GitHubPublishError(
            "pull_request_create_failed",
            "PR creation failed after branch push",
            state={
                "branch": branch,
                "commit_sha": "c" * 40,
                "branch_created": True,
                "pull_request_created": None,
                "operation_phase": "pull_request_create",
                "remote_state_verified": True,
            },
        )
    )

    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.NEEDS_HUMAN
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["github"]["branch"] == branch
    assert summary["github"]["commit_sha"] == "c" * 40
    assert summary["github"]["branch_created"] is True
    assert summary["github"]["operation_phase"] == "pull_request_create"


def test_release_changed_during_github_publish_cannot_succeed(tmp_path: Path) -> None:
    core, work_item_id, _, _, _, _ = _fixture(tmp_path)
    release_dir = core.paths.connector_release_dir(work_item_id, "demo")
    artifact_path = release_dir / "demo_1.2.3.zip"
    publisher = FakeGitHubPublisher(
        on_publish=lambda: artifact_path.write_bytes(b"changed during publish")
    )

    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.FAILED
    assert [issue.id for issue in result.issues] == ["PUBLISH-RELEASE-001"]
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    evidence = yaml.safe_load(
        (attempt_dir / "evidence/publish-verification.yaml").read_text(
            encoding="utf-8"
        )
    )
    assert evidence["byte_identical"] is False
    assert evidence["zip_valid"] is False
    assert evidence["release_written"] is False


def test_corrupt_release_metadata_during_github_publish_is_structured_failure(
    tmp_path: Path,
) -> None:
    core, work_item_id, _, _, _, _ = _fixture(tmp_path)
    metadata_path = (
        core.paths.connector_release_dir(work_item_id, "demo") / "release.yaml"
    )
    publisher = FakeGitHubPublisher(
        on_publish=lambda: metadata_path.write_text("invalid: [\n", encoding="utf-8")
    )

    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.FAILED
    assert [issue.id for issue in result.issues] == ["PUBLISH-RELEASE-001"]
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    evidence = yaml.safe_load(
        (attempt_dir / "evidence/publish-verification.yaml").read_text(
            encoding="utf-8"
        )
    )
    assert evidence["release_written"] is False
    assert evidence["byte_identical"] is True
    assert evidence["zip_valid"] is True


def test_github_uncertainty_and_release_corruption_preserve_both_issues(
    tmp_path: Path,
) -> None:
    core, work_item_id, _, _, _, _ = _fixture(tmp_path)
    artifact_path = (
        core.paths.connector_release_dir(work_item_id, "demo")
        / "demo_1.2.3.zip"
    )
    publisher = FakeGitHubPublisher(
        error=GitHubPublishError(
            "repository_probe_failed",
            "GitHub repository state is unknown",
        ),
        on_publish=lambda: artifact_path.write_bytes(b"changed during publish"),
    )

    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.FAILED
    assert [issue.id for issue in result.issues] == [
        "PUBLISH-GITHUB-REPOSITORY-001",
        "PUBLISH-RELEASE-001",
    ]
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["issue_id"] == "PUBLISH-RELEASE-001"
    assert summary["release_written"] is False


def test_existing_matching_main_completes_without_pr(tmp_path: Path) -> None:
    core, work_item_id, _, _, _, _ = _fixture(tmp_path)
    publisher = FakeGitHubPublisher(no_changes=True)

    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.SUCCEEDED
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["github"]["branch"] == "main"
    assert summary["github"]["no_changes"] is True
    assert summary["github"]["pull_request_url"] is None


def test_post_publish_fingerprint_error_preserves_verified_github_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    core, work_item_id, _, _, _, _ = _fixture(tmp_path)
    publisher = FakeGitHubPublisher(pending_approval=True)

    def fail_fingerprint(_: Path) -> str:
        raise OSError("injected post-publish read failure")

    monkeypatch.setattr(run_publish, "fingerprint_project", fail_fingerprint)

    result = _execute_publish(core, work_item_id, publisher)

    assert result.status == ResultStatus.NEEDS_HUMAN
    assert [issue.id for issue in result.issues] == ["PUBLISH-PROJECT-001"]
    attempt_dir = core.paths.attempt_dir(work_item_id, "publish", result.attempt_id)
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["github"]["remote_state_verified"] is True
    assert summary["github"]["branch"].startswith("publish/")
    assert summary["github"]["commit_sha"] == "a" * 40
    assert summary["github"]["pull_request_url"].endswith("/pull/17")
