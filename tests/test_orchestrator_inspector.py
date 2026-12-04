from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from harness_core.fingerprinting import fingerprint_project


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
INSPECT_SCRIPT = (
    REPOSITORY_ROOT / "skills/connector-orchestrator/scripts/inspect_pipeline.py"
)
STAGE_DIRS = {
    "init": "01-init",
    "evaluate": "02-evaluate",
    "magic": "03-magic",
    "optimize": "04-optimize",
    "e2e": "05-e2e",
    "publish": "06-publish",
}


def _write_yaml(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.safe_dump(payload, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )


def _fixture(tmp_path: Path) -> tuple[Path, Path, dict]:
    work_root = tmp_path / "work-items"
    work_item_dir = work_root / "demo-abc123"
    _write_yaml(
        work_item_dir / "work-item.yaml",
        {
            "schema_version": 1,
            "work_item_id": work_item_dir.name,
            "connector": {
                "name": "Demo Connector",
                "normalized_name": "demo",
                "version": "1.0.0",
            },
            "source": {"references": [], "sha256": "a" * 64},
        },
    )
    pipeline = {
        "schema_version": 1,
        "work_item_id": work_item_dir.name,
        "pipeline_version": 1,
        "stages": {
            stage: {
                "latest_attempt": None,
                "latest_successful_attempt": None,
                "attempts": [],
                "status": None,
            }
            for stage in STAGE_DIRS
        },
    }
    return work_root, work_item_dir, pipeline


def _prerequisite(stage: str, attempt_id: str) -> dict[str, str]:
    return {
        "stage": stage,
        "attempt_id": attempt_id,
        "result": (
            f"stages/{STAGE_DIRS[stage]}/attempts/{attempt_id}/result.yaml"
        ),
    }


def _add_success(
    work_item_dir: Path,
    pipeline: dict,
    stage: str,
    attempt_id: str,
    *,
    inputs: dict | None = None,
    prerequisites: list[dict] | None = None,
    outputs: list[dict] | None = None,
    evidence: list[dict] | None = None,
    project_fingerprint: str | None = None,
) -> Path:
    attempt_dir = (
        work_item_dir
        / "stages"
        / STAGE_DIRS[stage]
        / "attempts"
        / attempt_id
    )
    _write_yaml(
        attempt_dir / "task.yaml",
        {
            "schema_version": 1,
            "work_item_id": work_item_dir.name,
            "attempt_id": attempt_id,
            "stage": stage,
            "skill": {"name": f"connector-{stage}", "version": 1},
            "paths": {
                "work_item": ".",
                "attempt": attempt_dir.relative_to(work_item_dir).as_posix(),
            },
            "inputs": inputs or {},
            "prerequisites": prerequisites or [],
        },
    )
    (attempt_dir / "report.md").write_text(f"# {attempt_id}\n", encoding="utf-8")
    _write_yaml(
        attempt_dir / "result.yaml",
        {
            "schema_version": 1,
            "work_item_id": work_item_dir.name,
            "attempt_id": attempt_id,
            "stage": stage,
            "status": "SUCCEEDED",
            "started_at": "2026-10-01T00:00:00Z",
            "finished_at": "2026-10-01T00:01:00Z",
            "summary": f"{stage} succeeded",
            "outputs": outputs or [],
            "evidence": evidence or [],
            "issues": [],
            "project_fingerprint": project_fingerprint,
        },
    )
    summary = pipeline["stages"][stage]
    summary["attempts"].append(attempt_id)
    summary["latest_attempt"] = attempt_id
    summary["latest_successful_attempt"] = attempt_id
    summary["status"] = "SUCCEEDED"
    return attempt_dir


def _base_chain(
    work_item_dir: Path,
    pipeline: dict,
) -> tuple[Path, str]:
    project_root = work_item_dir / "project/demo"
    project_root.mkdir(parents=True)
    (project_root / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    fingerprint = fingerprint_project(project_root)
    _add_success(work_item_dir, pipeline, "init", "init-0001")
    _add_success(
        work_item_dir,
        pipeline,
        "evaluate",
        "evaluate-0001",
        prerequisites=[_prerequisite("init", "init-0001")],
    )
    _add_success(
        work_item_dir,
        pipeline,
        "magic",
        "magic-0001",
        inputs={
            "evaluate_attempt": "evaluate-0001",
            "project_root": "project/demo",
        },
        prerequisites=[_prerequisite("evaluate", "evaluate-0001")],
        project_fingerprint=fingerprint,
    )
    _add_success(
        work_item_dir,
        pipeline,
        "optimize",
        "optimize-0001",
        inputs={
            "mode": "initial",
            "magic_attempt": "magic-0001",
            "evaluate_attempt": "evaluate-0001",
            "project_root": "project/demo",
            "project_fingerprint_before": fingerprint,
        },
        prerequisites=[_prerequisite("magic", "magic-0001")],
        project_fingerprint=fingerprint,
    )
    return project_root, fingerprint


def _add_e2e_success(
    work_item_dir: Path,
    pipeline: dict,
    fingerprint: str,
    *,
    optimize_attempt: str = "optimize-0001",
    optimize_fingerprint: str | None = None,
) -> None:
    _add_success(
        work_item_dir,
        pipeline,
        "e2e",
        "e2e-0001",
        inputs={
            "magic_attempt": "magic-0001",
            "evaluate_attempt": "evaluate-0001",
            "optimize_attempt": optimize_attempt,
            "optimize_project_fingerprint": optimize_fingerprint or fingerprint,
            "project_fingerprint_before": fingerprint,
            "project_root": "project/demo",
        },
        prerequisites=[_prerequisite("magic", "magic-0001")],
        project_fingerprint=fingerprint,
    )


def _inspect(work_root: Path, work_item_dir: Path) -> tuple[int, dict]:
    completed = subprocess.run(
        [
            sys.executable,
            str(INSPECT_SCRIPT),
            "--work-root",
            str(work_root),
            "--work-item",
            work_item_dir.name,
        ],
        cwd=REPOSITORY_ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    assert completed.stdout, completed.stderr
    return completed.returncode, json.loads(completed.stdout)


@pytest.mark.parametrize(
    ("filename", "expected_code"),
    [("task.yaml", "SYMLINK_TASK"), ("result.yaml", "SYMLINK_RESULT")],
)
def test_rejects_symlinked_attempt_contract_files(
    tmp_path: Path,
    filename: str,
    expected_code: str,
) -> None:
    work_root, work_item_dir, pipeline = _fixture(tmp_path)
    attempt_dir = _add_success(work_item_dir, pipeline, "init", "init-0001")
    contract_path = attempt_dir / filename
    external_path = tmp_path / f"external-{filename}"
    external_path.write_text(contract_path.read_text(encoding="utf-8"), encoding="utf-8")
    contract_path.unlink()
    contract_path.symlink_to(external_path)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    returncode, payload = _inspect(work_root, work_item_dir)

    assert returncode == 2
    assert payload["healthy"] is False
    assert any(item["code"] == expected_code for item in payload["anomalies"])


@pytest.mark.parametrize(
    ("root_name", "reference_key", "expected_code"),
    [
        ("outputs", "outputs", "INVALID_OUTPUT_PATH"),
        ("evidence", "evidence", "INVALID_EVIDENCE_PATH"),
    ],
)
def test_rejects_intermediate_symlink_in_result_reference(
    tmp_path: Path,
    root_name: str,
    reference_key: str,
    expected_code: str,
) -> None:
    work_root, work_item_dir, pipeline = _fixture(tmp_path)
    reference = {"path": f"{root_name}/linked/artifact.txt"}
    attempt_dir = _add_success(
        work_item_dir,
        pipeline,
        "init",
        "init-0001",
        **{reference_key: [reference]},
    )
    external = tmp_path / f"external-{root_name}"
    external.mkdir()
    (external / "artifact.txt").write_text("evidence\n", encoding="utf-8")
    reference_root = attempt_dir / root_name
    reference_root.mkdir(exist_ok=True)
    (reference_root / "linked").symlink_to(external, target_is_directory=True)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    returncode, payload = _inspect(work_root, work_item_dir)

    assert returncode == 2
    assert any(item["code"] == expected_code for item in payload["anomalies"])


def test_rejects_symlink_in_project_root_path_components(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _fixture(tmp_path)
    actual_project = work_item_dir / "project/actual/demo"
    actual_project.mkdir(parents=True)
    (actual_project / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    (work_item_dir / "project/link").symlink_to("actual", target_is_directory=True)
    fingerprint = fingerprint_project(actual_project)
    _add_success(work_item_dir, pipeline, "init", "init-0001")
    _add_success(
        work_item_dir,
        pipeline,
        "evaluate",
        "evaluate-0001",
        prerequisites=[_prerequisite("init", "init-0001")],
    )
    _add_success(
        work_item_dir,
        pipeline,
        "magic",
        "magic-0001",
        inputs={
            "evaluate_attempt": "evaluate-0001",
            "project_root": "project/link/demo",
        },
        prerequisites=[_prerequisite("evaluate", "evaluate-0001")],
        project_fingerprint=fingerprint,
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    returncode, payload = _inspect(work_root, work_item_dir)

    assert returncode == 2
    assert any(
        item["code"] == "INVALID_PROJECT_ROOT" and "符号链接" in item["detail"]
        for item in payload["anomalies"]
    )


def test_rejects_dangling_e2e_optimize_attempt(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _fixture(tmp_path)
    _, fingerprint = _base_chain(work_item_dir, pipeline)
    _add_e2e_success(
        work_item_dir,
        pipeline,
        fingerprint,
        optimize_attempt="optimize-9999",
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    returncode, payload = _inspect(work_root, work_item_dir)

    assert returncode == 2
    assert payload["healthy"] is False
    assert any(
        item["code"] == "INVALID_UPSTREAM_REFERENCE"
        and item.get("attempt_id") == "e2e-0001"
        for item in payload["anomalies"]
    )


def test_rejects_task_input_result_path_from_another_attempt(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _fixture(tmp_path)
    _add_success(work_item_dir, pipeline, "init", "init-0001")
    _add_success(
        work_item_dir,
        pipeline,
        "evaluate",
        "evaluate-0001",
        inputs={
            "init_result": "stages/01-init/attempts/init-9999/result.yaml"
        },
        prerequisites=[_prerequisite("init", "init-0001")],
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    returncode, payload = _inspect(work_root, work_item_dir)

    assert returncode == 2
    assert any(
        item["code"] == "UPSTREAM_RESULT_PATH_MISMATCH"
        and item.get("attempt_id") == "evaluate-0001"
        for item in payload["anomalies"]
    )


def test_rejects_e2e_fingerprint_not_from_referenced_optimize(
    tmp_path: Path,
) -> None:
    work_root, work_item_dir, pipeline = _fixture(tmp_path)
    _, fingerprint = _base_chain(work_item_dir, pipeline)
    _add_e2e_success(
        work_item_dir,
        pipeline,
        fingerprint,
        optimize_fingerprint="c" * 64,
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    returncode, payload = _inspect(work_root, work_item_dir)

    assert returncode == 2
    assert any(
        item["code"] == "FINGERPRINT_REFERENCE_MISMATCH"
        and item.get("attempt_id") == "e2e-0001"
        for item in payload["anomalies"]
    )


def test_rejects_publish_fingerprint_not_from_referenced_e2e(
    tmp_path: Path,
) -> None:
    work_root, work_item_dir, pipeline = _fixture(tmp_path)
    _, fingerprint = _base_chain(work_item_dir, pipeline)
    _add_e2e_success(work_item_dir, pipeline, fingerprint)
    _add_success(
        work_item_dir,
        pipeline,
        "publish",
        "publish-0001",
        inputs={
            "evaluate_attempt": "evaluate-0001",
            "e2e_attempt": "e2e-0001",
            "project_root": "project/demo",
            "e2e_project_fingerprint": "d" * 64,
        },
        prerequisites=[_prerequisite("e2e", "e2e-0001")],
        project_fingerprint=fingerprint,
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    returncode, payload = _inspect(work_root, work_item_dir)

    assert returncode == 2
    assert any(
        item["code"] == "FINGERPRINT_REFERENCE_MISMATCH"
        and item.get("attempt_id") == "publish-0001"
        for item in payload["anomalies"]
    )


def test_accepts_internally_consistent_history_that_is_not_current(
    tmp_path: Path,
) -> None:
    work_root, work_item_dir, pipeline = _fixture(tmp_path)
    project_root = work_item_dir / "project/demo"
    project_root.mkdir(parents=True)
    (project_root / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    fingerprint = fingerprint_project(project_root)
    _add_success(work_item_dir, pipeline, "init", "init-0001")
    _add_success(
        work_item_dir,
        pipeline,
        "evaluate",
        "evaluate-0001",
        prerequisites=[_prerequisite("init", "init-0001")],
    )
    _add_success(
        work_item_dir,
        pipeline,
        "magic",
        "magic-0001",
        inputs={
            "evaluate_attempt": "evaluate-0001",
            "project_root": "project/demo",
        },
        prerequisites=[_prerequisite("evaluate", "evaluate-0001")],
        project_fingerprint=fingerprint,
    )
    _add_success(
        work_item_dir,
        pipeline,
        "evaluate",
        "evaluate-0002",
        prerequisites=[_prerequisite("init", "init-0001")],
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    returncode, payload = _inspect(work_root, work_item_dir)

    assert returncode == 0
    assert payload["healthy"] is True
    assert payload["lineage"]["current_attempts"]["magic"] is None
    assert payload["lineage"]["recommended_resume_stage"] == "magic"


def test_new_magic_drift_is_not_hidden_by_old_optimize_attempt(
    tmp_path: Path,
) -> None:
    work_root, work_item_dir, pipeline = _fixture(tmp_path)
    project_root, fingerprint = _base_chain(work_item_dir, pipeline)
    _add_success(
        work_item_dir,
        pipeline,
        "magic",
        "magic-0002",
        inputs={
            "evaluate_attempt": "evaluate-0001",
            "project_root": "project/demo",
        },
        prerequisites=[_prerequisite("evaluate", "evaluate-0001")],
        project_fingerprint=fingerprint,
    )
    (project_root / "pom.xml").write_text(
        "<project><changed-after-magic/></project>\n",
        encoding="utf-8",
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    returncode, payload = _inspect(work_root, work_item_dir)

    assert returncode == 0
    assert payload["healthy"] is True
    assert payload["lineage"]["current_attempts"]["magic"] is None
    assert payload["lineage"]["recommended_resume_stage"] == "magic"
    assert any("Magic" in reason for reason in payload["lineage"]["stale_reasons"])
