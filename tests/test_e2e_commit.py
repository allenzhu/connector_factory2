from __future__ import annotations

import hashlib
import shutil
import sys
from dataclasses import asdict
from pathlib import Path

import yaml

from harness_core.core import HarnessCore
from harness_core.downloader import DownloadResult
from harness_core.fingerprinting import collect_project_files, fingerprint_project
from harness_core.models import ResultStatus


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
E2E_SCRIPTS = REPOSITORY_ROOT / "skills/connector-e2e/scripts"
sys.path.insert(0, str(E2E_SCRIPTS))

from commit_e2e import build_result  # noqa: E402
from test_e2e_contract import _attempt, _project  # noqa: E402


def _core(tmp_path: Path) -> tuple[HarnessCore, str]:
    core = HarnessCore(tmp_path / "work-items")
    source = tmp_path / "source.zip"
    source.write_bytes(b"fixture")
    source_sha = hashlib.sha256(source.read_bytes()).hexdigest()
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
            sha256=source_sha,
            temporary_path=source,
        ),
    )
    return core, item.work_item_id


def _stage_success(core: HarnessCore, work_item_id: str, stage: str, outputs: dict[str, str] | None = None) -> str:
    from harness_core.models import Result, utc_now
    from harness_core.yamlio import sha256_file

    task = core.prepare_attempt(work_item_id, stage)
    attempt_dir = core.paths.attempt_dir(work_item_id, stage, task.attempt_id)
    output_paths: list[Path] = []
    for relative, content in (outputs or {"outputs/fixture.txt": "fixture\n"}).items():
        path = attempt_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
        output_paths.append(path)
    (attempt_dir / "report.md").write_text(f"# {stage}\n", encoding="utf-8")
    (attempt_dir / "evidence/fixture.txt").write_text("evidence\n", encoding="utf-8")
    core.commit_result(
        Result(
            work_item_id=work_item_id,
            attempt_id=task.attempt_id,
            stage=stage,
            status=ResultStatus.SUCCEEDED,
            started_at=utc_now(),
            finished_at=utc_now(),
            summary="fixture",
            outputs=[
                {
                    "path": path.relative_to(attempt_dir).as_posix(),
                    "sha256": sha256_file(path),
                }
                for path in output_paths
            ],
            evidence=[{"path": "evidence/fixture.txt"}],
        )
    )
    return task.attempt_id


def test_commit_e2e_builds_and_registers_core_result(tmp_path: Path) -> None:
    core, work_item_id = _core(tmp_path)
    _stage_success(core, work_item_id, "init")
    source_sha = hashlib.sha256(b"fixture").hexdigest()
    evaluate_attempt = _stage_success(
        core,
        work_item_id,
        "evaluate",
        {
            "outputs/behavior-baseline.yaml": (
                "schema_version: 1\n"
                "source_zip_sha256: " + source_sha + "\n"
                "scenarios:\n- scenario_id: basic\n- scenario_id: restart\n"
            )
        },
    )
    project = core.paths.connector_project_dir(work_item_id, "demo")
    fixture_project = tmp_path / "fixture-project"
    _project(fixture_project)
    shutil.copytree(fixture_project, project, dirs_exist_ok=True)
    baseline_relative = (
        core.paths.attempt_dir(work_item_id, "evaluate", evaluate_attempt)
        / "outputs/behavior-baseline.yaml"
    ).relative_to(core.paths.work_item_dir(work_item_id)).as_posix()
    magic_attempt = _stage_success(
        core,
        work_item_id,
        "magic",
        {"outputs/magic.txt": "fixture\n"},
    )
    e2e_task = core.prepare_attempt(
        work_item_id,
        "e2e",
        inputs={
            "magic_attempt": magic_attempt,
            "evaluate_attempt": evaluate_attempt,
            "evaluate_baseline": baseline_relative,
            "baseline_source_zip_sha256": source_sha,
            "project_root": "project/demo",
            "project_fingerprint_before": fingerprint_project(project),
            "optimize_attempt": "optimize-0001",
            "e2e_tests_path": "e2e-tests",
            "distribution_path": "distribution",
        },
    )
    attempt_dir = core.paths.attempt_dir(work_item_id, "e2e", e2e_task.attempt_id)
    fixture_attempt, _, _ = _attempt(tmp_path / "fixture")
    shutil.copytree(fixture_attempt / "outputs", attempt_dir / "outputs", dirs_exist_ok=True)
    shutil.copytree(fixture_attempt / "evidence", attempt_dir / "evidence", dirs_exist_ok=True)
    shutil.copy2(fixture_attempt / "report.md", attempt_dir / "report.md")
    # The copied fixture uses the same project shape, so rewrite its fingerprint
    # and baseline source hash to the current work item values.
    current_fingerprint = fingerprint_project(project)
    (attempt_dir / "outputs/project-fingerprint.txt").write_text(
        f"{current_fingerprint}\n", encoding="ascii"
    )
    before = yaml.safe_load((attempt_dir / "evidence/project-before.yaml").read_text())
    before["fingerprint"] = current_fingerprint
    before["files"] = [asdict(entry) for entry in collect_project_files(project)]
    (attempt_dir / "evidence/project-before.yaml").write_text(
        yaml.safe_dump(before, sort_keys=False, allow_unicode=True),
        encoding="utf-8",
    )

    result = build_result(core, work_item_id, e2e_task.attempt_id)

    assert result.status == ResultStatus.SUCCEEDED
    assert result.project_fingerprint == current_fingerprint
    core.commit_result(result)
    assert core.latest_successful_attempt(work_item_id, "e2e") == e2e_task.attempt_id
