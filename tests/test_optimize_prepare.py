from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import pytest
import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
OPTIMIZE_SCRIPTS = REPOSITORY_ROOT / "skills/connector-optimize/scripts"
sys.path.insert(0, str(OPTIMIZE_SCRIPTS))

from prepare_optimize import MAGIC_OUTPUTS, prepare_optimize  # noqa: E402
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.downloader import DownloadResult  # noqa: E402
from harness_core.errors import ContractError  # noqa: E402
from harness_core.fingerprinting import fingerprint_project  # noqa: E402
from harness_core.models import Issue, Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402


def _write_yaml(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True), encoding="utf-8")


def _commit_stage(
    core: HarnessCore,
    work_item_id: str,
    stage: str,
    inputs: dict | None = None,
    outputs: dict[str, dict | str] | None = None,
    project_fingerprint: str | None = None,
) -> tuple[str, Path]:
    task = core.prepare_attempt(work_item_id, stage, inputs=inputs)
    attempt_dir = core.paths.attempt_dir(work_item_id, stage, task.attempt_id)
    output_paths: list[Path] = []
    for relative, value in (outputs or {"outputs/fixture.yaml": {"schema_version": 1}}).items():
        path = attempt_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(value, dict):
            _write_yaml(path, value)
        else:
            path.write_text(value, encoding="utf-8")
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
            summary=f"{stage} fixture succeeded",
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
    return task.attempt_id, attempt_dir


def _core_with_magic(tmp_path: Path) -> tuple[HarnessCore, str, str, Path]:
    core = HarnessCore(tmp_path / "work-items")
    source = tmp_path / "source.zip"
    source.write_bytes(b"fixture")
    source_sha = hashlib.sha256(source.read_bytes()).hexdigest()
    item, _ = core.create_or_locate_work_item(
        "demo",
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
    _commit_stage(core, item.work_item_id, "init")
    evaluate_attempt, evaluate_dir = _commit_stage(
        core,
        item.work_item_id,
        "evaluate",
        outputs={
            "outputs/behavior-baseline.yaml": {
                "schema_version": 1,
                "source_zip_sha256": source_sha,
                "scenarios": [{"scenario_id": "basic"}],
            }
        },
    )

    project = core.paths.connector_project_dir(item.work_item_id, "demo")
    (project / "source/src/main/java/io/automq/demo").mkdir(parents=True)
    (project / "distribution").mkdir()
    (project / "e2e-tests/src/test/java/demo").mkdir(parents=True)
    (project / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "source/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "source/src/main/java/io/automq/demo/Demo.java").write_text(
        "package io.automq.demo; class Demo {}\n", encoding="utf-8"
    )
    (project / "distribution/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/src/test/java/demo/DemoTest.java").write_text(
        "class DemoTest {}\n", encoding="utf-8"
    )
    project_fingerprint = fingerprint_project(project)
    baseline_relative = (
        evaluate_dir / "outputs/behavior-baseline.yaml"
    ).relative_to(core.paths.work_item_dir(item.work_item_id)).as_posix()
    magic_attempt, _ = _commit_stage(
        core,
        item.work_item_id,
        "magic",
        inputs={
            "project_root": "project/demo",
            "evaluate_outputs": {"behavior_baseline": baseline_relative},
        },
        outputs={
            "outputs/project-manifest.yaml": {
                "schema_version": 1,
                "project_root": "project/demo",
                "e2e_tests": {"path": "e2e-tests"},
                "distribution": {"path": "distribution"},
            },
            "outputs/analysis/compatibility.yaml": {"schema_version": 1},
            "outputs/analysis/dependencies.yaml": {"schema_version": 1},
            "outputs/e2e-migration.yaml": {
                "schema_version": 1,
                "evaluate_attempt": evaluate_attempt,
                "baseline_scenario_ids": ["basic"],
            },
            "outputs/build-summary.yaml": {"schema_version": 1},
            "outputs/project-fingerprint.txt": f"{project_fingerprint}\n",
        },
        project_fingerprint=project_fingerprint,
    )
    return core, item.work_item_id, magic_attempt, project


def _commit_failed_e2e(core: HarnessCore, work_item_id: str, project: Path) -> str:
    pipeline = core.load_pipeline(work_item_id)
    task = core.prepare_attempt(
        work_item_id,
        "e2e",
        inputs={
            "magic_attempt": pipeline.stages["magic"].latest_successful_attempt,
            "evaluate_attempt": pipeline.stages["evaluate"].latest_successful_attempt,
            "project_root": "project/demo",
            "project_fingerprint_before": fingerprint_project(project),
        },
    )
    attempt_dir = core.paths.attempt_dir(work_item_id, "e2e", task.attempt_id)
    issues_path = attempt_dir / "outputs/issues.yaml"
    _write_yaml(
        issues_path,
        {
            "schema_version": 1,
            "issues": [
                {
                    "id": "E2E-BEHAVIOR-001",
                    "category": "behavior",
                    "severity": "high",
                    "summary": "改写插件输出与行为基线不一致。",
                }
            ],
        },
    )
    (attempt_dir / "report.md").write_text("# E2E\n", encoding="utf-8")
    (attempt_dir / "evidence/e2e.log").write_text("failed\n", encoding="utf-8")
    core.commit_result(
        Result(
            work_item_id=work_item_id,
            attempt_id=task.attempt_id,
            stage="e2e",
            status=ResultStatus.FAILED,
            started_at=utc_now(),
            finished_at=utc_now(),
            summary="E2E behavior mismatch",
            outputs=[
                {
                    "path": "outputs/issues.yaml",
                    "sha256": sha256_file(issues_path),
                }
            ],
            evidence=[{"path": "evidence/e2e.log"}],
            issues=[
                Issue(
                    id="E2E-BEHAVIOR-001",
                    category="behavior",
                    severity="high",
                    summary="改写插件输出与行为基线不一致。",
                )
            ],
            project_fingerprint=fingerprint_project(project),
        )
    )
    return task.attempt_id


def test_prepare_optimize_selects_initial_and_records_project_state(tmp_path: Path) -> None:
    core, work_item_id, magic_attempt, project = _core_with_magic(tmp_path)

    task = prepare_optimize(
        core,
        work_item_id,
        trigger_mode="orchestrated",
        requested_by="connector-orchestrator:run-123",
    )

    assert task.trigger.mode == "orchestrated"
    assert task.trigger.requested_by == "connector-orchestrator:run-123"
    assert task.inputs["mode"] == "initial"
    assert task.inputs["magic_attempt"] == magic_attempt
    assert task.inputs["project_fingerprint_before"] == fingerprint_project(project)
    attempt_dir = core.paths.attempt_dir(work_item_id, "optimize", task.attempt_id)
    before = yaml.safe_load(
        (attempt_dir / "evidence/project-before.yaml").read_text(encoding="utf-8")
    )
    assert before["fingerprint"] == task.inputs["project_fingerprint_before"]
    assert before["files"]


def test_prepare_optimize_selects_repair_for_latest_failed_e2e(tmp_path: Path) -> None:
    core, work_item_id, _, project = _core_with_magic(tmp_path)
    e2e_attempt = _commit_failed_e2e(core, work_item_id, project)

    task = prepare_optimize(core, work_item_id)

    assert task.inputs["mode"] == "repair"
    assert task.inputs["e2e_failure"]["attempt_id"] == e2e_attempt
    assert task.inputs["e2e_failure"]["issue_ids"] == ["E2E-BEHAVIOR-001"]


def test_prepare_rejects_stale_failed_e2e_issues(tmp_path: Path) -> None:
    core, work_item_id, _, project = _core_with_magic(tmp_path)
    _commit_failed_e2e(core, work_item_id, project)
    (project / "source/src/main/java/io/automq/demo/Demo.java").write_text(
        "package io.automq.demo; class Demo { int changed; }\n", encoding="utf-8"
    )

    with pytest.raises(ContractError, match="指纹.*不一致"):
        prepare_optimize(core, work_item_id)


def test_prepare_ignores_failed_e2e_from_replaced_magic_lineage(tmp_path: Path) -> None:
    core, work_item_id, old_magic_attempt, project = _core_with_magic(tmp_path)
    _commit_failed_e2e(core, work_item_id, project)
    old_magic_dir = core.paths.attempt_dir(work_item_id, "magic", old_magic_attempt)
    old_magic_task = core.load_task(work_item_id, old_magic_attempt, "magic")
    replacement_outputs: dict[str, dict | str] = {}
    for relative in MAGIC_OUTPUTS.values():
        path = old_magic_dir / relative
        if path.suffix == ".yaml":
            replacement_outputs[relative] = yaml.safe_load(path.read_text(encoding="utf-8"))
        else:
            replacement_outputs[relative] = path.read_text(encoding="utf-8")
    replacement_magic, _ = _commit_stage(
        core,
        work_item_id,
        "magic",
        inputs=dict(old_magic_task.inputs),
        outputs=replacement_outputs,
        project_fingerprint=fingerprint_project(project),
    )

    task = prepare_optimize(core, work_item_id)

    assert task.inputs["mode"] == "initial"
    assert task.inputs["magic_attempt"] == replacement_magic
    assert "e2e_failure" not in task.inputs
