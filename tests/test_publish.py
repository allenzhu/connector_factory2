from __future__ import annotations

import hashlib
import io
import sys
import zipfile
from pathlib import Path

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
PUBLISH_SCRIPTS = REPOSITORY_ROOT / "skills/connector-publish/scripts"
sys.path.insert(0, str(PUBLISH_SCRIPTS))

from run_publish import execute_publish  # noqa: E402
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.downloader import DownloadResult  # noqa: E402
from harness_core.fingerprinting import fingerprint_project  # noqa: E402
from harness_core.models import Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402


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

    result = execute_publish(core, work_item_id)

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
    assert task["inputs"]["e2e_attempt"] == e2e_attempt
    assert task["runtime"]["rebuild_performed"] is False
    summary = yaml.safe_load(
        (attempt_dir / "outputs/release-summary.yaml").read_text(encoding="utf-8")
    )
    assert summary["release"]["replaced_existing"] is False


def test_publish_fails_when_project_changed_after_e2e(tmp_path: Path) -> None:
    core, work_item_id, _, project, _, _ = _fixture(tmp_path)
    (project / "pom.xml").write_text("<project><changed/></project>\n", encoding="utf-8")

    result = execute_publish(core, work_item_id)

    assert result.status == ResultStatus.FAILED
    assert [issue.id for issue in result.issues] == ["PUBLISH-PROJECT-001"]
    assert not core.paths.connector_release_dir(work_item_id, "demo").exists()
    pipeline = core.load_pipeline(work_item_id)
    assert pipeline.stages["publish"].latest_attempt == "publish-0001"
    assert pipeline.stages["publish"].latest_successful_attempt is None


def test_publish_rejects_e2e_artifact_changed_after_commit(tmp_path: Path) -> None:
    core, work_item_id, _, _, _, e2e_dir = _fixture(tmp_path)
    (e2e_dir / "outputs/tested-artifact.zip").write_bytes(_zip_bytes("tampered"))

    result = execute_publish(core, work_item_id)

    assert result.status == ResultStatus.FAILED
    assert [issue.id for issue in result.issues] == ["PUBLISH-ARTIFACT-001"]
    assert not core.paths.connector_release_dir(work_item_id, "demo").exists()


def test_publish_overwrites_same_version_with_latest_e2e_artifact(tmp_path: Path) -> None:
    core, work_item_id, _, project, first_artifact, _ = _fixture(tmp_path)
    first_result = execute_publish(core, work_item_id)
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

    second_result = execute_publish(core, work_item_id)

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
