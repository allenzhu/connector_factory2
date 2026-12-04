from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
E2E_SCRIPTS = REPOSITORY_ROOT / "skills/connector-e2e/scripts"
sys.path.insert(0, str(E2E_SCRIPTS))

from prepare_e2e import prepare_e2e  # noqa: E402
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.downloader import DownloadResult  # noqa: E402
from harness_core.fingerprinting import fingerprint_project  # noqa: E402
from harness_core.models import Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402


def _write_yaml(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True), encoding="utf-8")


def _commit_result(
    core: HarnessCore,
    work_item_id: str,
    stage: str,
    outputs: dict[str, object],
    inputs=None,
    *,
    project_fingerprint: str | None = None,
):
    task = core.prepare_attempt(work_item_id, stage, inputs=inputs)
    attempt_dir = core.paths.attempt_dir(work_item_id, stage, task.attempt_id)
    output_paths: list[Path] = []
    for relative, value in outputs.items():
        path = attempt_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(value, dict):
            _write_yaml(path, value)
        else:
            path.write_text(str(value), encoding="utf-8")
        output_paths.append(path)
    (attempt_dir / "report.md").write_text(f"# {stage}\n", encoding="utf-8")
    (attempt_dir / "evidence/fixture.txt").parent.mkdir(parents=True, exist_ok=True)
    (attempt_dir / "evidence/fixture.txt").write_text("evidence\n", encoding="utf-8")
    core.commit_result(
        Result(
            work_item_id=work_item_id,
            attempt_id=task.attempt_id,
            stage=stage,
            status=ResultStatus.SUCCEEDED,
            started_at=utc_now(),
            finished_at=utc_now(),
            summary=f"{stage} fixture",
            outputs=[
                {
                    "path": path.relative_to(attempt_dir).as_posix(),
                    "sha256": sha256_file(path),
                }
                for path in output_paths
            ],
            evidence=[{"path": "evidence/fixture.txt"}],
            project_fingerprint=project_fingerprint,
        )
    )
    return task.attempt_id


def _project(project: Path) -> None:
    (project / "source/src/main/java/io/automq/demo").mkdir(parents=True)
    (project / "distribution").mkdir()
    (project / "e2e-tests/src/test/java/demo").mkdir(parents=True)
    (project / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "source/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "source/src/main/java/io/automq/demo/Demo.java").write_text(
        "package io.automq.demo;\nclass Demo {}\n", encoding="utf-8"
    )
    (project / "distribution/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/src/test/java/demo/DemoTest.java").write_text(
        "class DemoTest {}\n", encoding="utf-8"
    )
    _write_yaml(
        project / "e2e-tests/test-contract.yaml",
        {
            "schema_version": 1,
            "plugin_zip_property": "connector.plugin.zip",
            "runtime_profile_property": "connector.runtime.profile",
            "original_test_command": "mvn verify -Dconnector.runtime.profile=original",
            "rewritten_test_command": "mvn verify -Dconnector.runtime.profile=rewritten",
            "runtime_profiles": {
                "original": {
                    "package_origin": "open_source",
                    "connect_distribution": "apache",
                    "kafka_version": "3.9.1",
                    "kafka_connect_version": "3.9.1",
                },
                "rewritten": {
                    "connect_distribution": "apache",
                    "kafka_version": "3.9.1",
                    "kafka_connect_version": "3.9.1",
                },
            },
        },
    )


def _core_with_magic(tmp_path: Path) -> tuple[HarnessCore, str, str]:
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
    _commit_result(core, item.work_item_id, "init", {"outputs/init.txt": "init"})
    evaluate_attempt = _commit_result(
        core,
        item.work_item_id,
        "evaluate",
        {
            "outputs/behavior-baseline.yaml": {
                "schema_version": 1,
                "source_zip_sha256": source_sha,
                "scenarios": [{"scenario_id": "basic"}],
            }
        },
    )
    project = core.paths.connector_project_dir(item.work_item_id, "demo")
    _project(project)
    baseline_relative = (
        core.paths.attempt_dir(item.work_item_id, "evaluate", evaluate_attempt)
        / "outputs/behavior-baseline.yaml"
    ).relative_to(core.paths.work_item_dir(item.work_item_id)).as_posix()
    magic_attempt = _commit_result(
        core,
        item.work_item_id,
        "magic",
        {
            "outputs/project-manifest.yaml": {
                "schema_version": 1,
                "project_root": "project/demo",
                "connector_name": "demo",
                "version": "1.0.0",
                "modules": [
                    {"name": "source", "path": "source", "kind": "source"},
                    {"name": "distribution", "path": "distribution", "kind": "distribution"},
                    {"name": "e2e-tests", "path": "e2e-tests", "kind": "e2e-tests"},
                ],
                "distribution": {"path": "distribution", "zip_name": "demo-1.0.0.zip"},
                "e2e_tests": {"path": "e2e-tests"},
            },
            "outputs/e2e-migration.yaml": {"schema_version": 1},
            "outputs/build-summary.yaml": {"schema_version": 1},
            "outputs/project-fingerprint.txt": f"{fingerprint_project(project)}\n",
        },
        inputs={
            "evaluate_attempt": evaluate_attempt,
            "evaluate_outputs": {"behavior_baseline": baseline_relative},
            "project_root": "project/demo",
        },
    )
    return core, item.work_item_id, magic_attempt


def test_prepare_e2e_records_project_state_and_baseline(tmp_path: Path) -> None:
    core, work_item_id, magic_attempt = _core_with_magic(tmp_path)

    task = prepare_e2e(
        core,
        work_item_id,
        trigger_mode="orchestrated",
        requested_by="connector-orchestrator:run-123",
    )

    assert task.trigger.mode == "orchestrated"
    assert task.trigger.requested_by == "connector-orchestrator:run-123"
    assert task.attempt_id == "e2e-0001"
    assert task.inputs["magic_attempt"] == magic_attempt
    assert task.inputs["baseline_scenario_ids"] == ["basic"]
    assert task.inputs["optimize_attempt"] is None
    attempt_dir = core.paths.attempt_dir(work_item_id, "e2e", task.attempt_id)
    assert (attempt_dir / "outputs/project-fingerprint.txt").read_text().strip() == task.inputs[
        "project_fingerprint_before"
    ]
    assert (attempt_dir / "evidence/project-before.yaml").is_file()


def test_prepare_e2e_references_latest_successful_optimize(tmp_path: Path) -> None:
    core, work_item_id, magic_attempt = _core_with_magic(tmp_path)
    project = core.paths.connector_project_dir(work_item_id, "demo")
    evaluate_attempt = core.load_task(work_item_id, magic_attempt, "magic").inputs[
        "evaluate_attempt"
    ]
    _commit_result(
        core,
        work_item_id,
        "optimize",
        {"outputs/optimize.txt": "optimized"},
        inputs={
            "mode": "initial",
            "magic_attempt": magic_attempt,
            "evaluate_attempt": evaluate_attempt,
            "project_root": "project/demo",
            "project_fingerprint_before": fingerprint_project(project),
        },
        project_fingerprint=fingerprint_project(project),
    )

    task = prepare_e2e(core, work_item_id)

    assert task.inputs["optimize_attempt"] == "optimize-0001"
    assert task.inputs["optimize_result"].endswith("/result.yaml")
