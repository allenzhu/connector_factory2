from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from harness_core.core import HarnessCore
from harness_core.fingerprinting import fingerprint_project


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
INSPECT_SCRIPT = REPOSITORY_ROOT / "skills/connector-orchestrator/scripts/inspect_pipeline.py"
SUMMARY_SCRIPT = REPOSITORY_ROOT / "skills/connector-orchestrator/scripts/write_pipeline_summary.py"
LOCK_SCRIPT = REPOSITORY_ROOT / "skills/connector-orchestrator/scripts/orchestration_lock.py"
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
    path.write_text(yaml.safe_dump(payload, allow_unicode=True, sort_keys=False), encoding="utf-8")


def _work_item(tmp_path: Path) -> tuple[Path, Path, dict]:
    work_root = tmp_path / "work-items"
    work_item_dir = work_root / "demo-abc123"
    _write_yaml(
        work_item_dir / "work-item.yaml",
        {
            "schema_version": 1,
            "work_item_id": "demo-abc123",
            "connector": {"name": "Demo Connector", "normalized_name": "demo", "version": "1.0.0"},
            "source": {"references": [], "sha256": "a" * 64},
        },
    )
    pipeline = {
        "schema_version": 1,
        "work_item_id": "demo-abc123",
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


def _add_attempt(
    work_item_dir: Path,
    pipeline: dict,
    stage: str,
    attempt_id: str,
    status: str | None,
    *,
    issues: list[dict] | None = None,
    inputs: dict | None = None,
    prerequisites: list[dict] | None = None,
    run_id: str | None = None,
    project_fingerprint: str | None = None,
) -> None:
    attempt_dir = work_item_dir / "stages" / STAGE_DIRS[stage] / "attempts" / attempt_id
    task = {
        "schema_version": 1,
        "work_item_id": work_item_dir.name,
        "attempt_id": attempt_id,
        "stage": stage,
        "skill": {"name": f"connector-{stage}", "version": 1},
        "paths": {"work_item": ".", "attempt": str(attempt_dir.relative_to(work_item_dir))},
        "inputs": inputs or {},
        "prerequisites": prerequisites or [],
    }
    if run_id is not None:
        task["trigger"] = {
            "mode": "orchestrated",
            "requested_by": f"connector-orchestrator:{run_id}",
        }
    _write_yaml(attempt_dir / "task.yaml", task)
    if status is None:
        return
    (attempt_dir / "report.md").write_text(f"# {attempt_id}\n", encoding="utf-8")
    if stage == "e2e" and status == "FAILED" and issues:
        _write_yaml(
            attempt_dir / "outputs/issues.yaml",
            {"schema_version": 1, "issues": issues},
        )
    _write_yaml(
        attempt_dir / "result.yaml",
        {
            "schema_version": 1,
            "work_item_id": work_item_dir.name,
            "attempt_id": attempt_id,
            "stage": stage,
            "status": status,
            "started_at": "2026-09-30T00:00:00Z",
            "finished_at": "2026-09-30T00:01:00Z",
            "summary": f"{stage} fixture {status}",
            "outputs": [],
            "evidence": [],
            "issues": issues or [],
            "project_fingerprint": project_fingerprint
            or ("b" * 64 if stage in {"magic", "optimize", "e2e", "publish"} else None),
        },
    )
    summary = pipeline["stages"][stage]
    summary["attempts"].append(attempt_id)
    summary["latest_attempt"] = attempt_id
    summary["status"] = status
    if status == "SUCCEEDED":
        summary["latest_successful_attempt"] = attempt_id


def _run(script: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(script), *arguments],
        cwd=REPOSITORY_ROOT,
        text=True,
        capture_output=True,
        check=False,
    )


def _prerequisite(stage: str, attempt_id: str) -> dict[str, str]:
    return {
        "stage": stage,
        "attempt_id": attempt_id,
        "result": f"stages/{STAGE_DIRS[stage]}/attempts/{attempt_id}/result.yaml",
    }


def _base_project_chain(
    work_item_dir: Path,
    pipeline: dict,
) -> tuple[Path, str]:
    project_root = work_item_dir / "project/demo"
    project_root.mkdir(parents=True)
    (project_root / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    project_fingerprint = fingerprint_project(project_root)
    _add_attempt(work_item_dir, pipeline, "init", "init-0001", "SUCCEEDED")
    _add_attempt(
        work_item_dir,
        pipeline,
        "evaluate",
        "evaluate-0001",
        "SUCCEEDED",
        prerequisites=[_prerequisite("init", "init-0001")],
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "magic",
        "magic-0001",
        "SUCCEEDED",
        inputs={"evaluate_attempt": "evaluate-0001", "project_root": "project/demo"},
        prerequisites=[_prerequisite("evaluate", "evaluate-0001")],
        project_fingerprint=project_fingerprint,
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "optimize",
        "optimize-0001",
        "SUCCEEDED",
        inputs={
            "mode": "initial",
            "magic_attempt": "magic-0001",
            "evaluate_attempt": "evaluate-0001",
            "project_root": "project/demo",
            "project_fingerprint_before": project_fingerprint,
        },
        prerequisites=[_prerequisite("magic", "magic-0001")],
        project_fingerprint=project_fingerprint,
    )
    return project_root, project_fingerprint


def _add_failed_e2e(
    work_item_dir: Path,
    pipeline: dict,
    project_fingerprint: str,
) -> None:
    _add_attempt(
        work_item_dir,
        pipeline,
        "e2e",
        "e2e-0001",
        "FAILED",
        issues=[
            {
                "id": "E2E-DEMO-FAIL",
                "category": "behavior",
                "summary": "行为不一致。",
            }
        ],
        inputs={
            "magic_attempt": "magic-0001",
            "evaluate_attempt": "evaluate-0001",
            "optimize_attempt": "optimize-0001",
            "optimize_project_fingerprint": project_fingerprint,
            "project_fingerprint_before": project_fingerprint,
            "project_root": "project/demo",
        },
        prerequisites=[_prerequisite("magic", "magic-0001")],
        project_fingerprint=project_fingerprint,
    )


def _add_successful_repair_chain(
    work_item_dir: Path,
    pipeline: dict,
    run_id: str,
    issue: dict,
) -> str:
    _, project_fingerprint = _base_project_chain(work_item_dir, pipeline)
    _add_attempt(
        work_item_dir,
        pipeline,
        "e2e",
        "e2e-0001",
        "FAILED",
        issues=[issue],
        inputs={
            "magic_attempt": "magic-0001",
            "evaluate_attempt": "evaluate-0001",
            "optimize_attempt": "optimize-0001",
            "optimize_project_fingerprint": project_fingerprint,
            "project_fingerprint_before": project_fingerprint,
            "project_root": "project/demo",
        },
        prerequisites=[_prerequisite("magic", "magic-0001")],
        run_id=run_id,
        project_fingerprint=project_fingerprint,
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "optimize",
        "optimize-0002",
        "SUCCEEDED",
        inputs={
            "mode": "repair",
            "magic_attempt": "magic-0001",
            "evaluate_attempt": "evaluate-0001",
            "project_root": "project/demo",
            "project_fingerprint_before": project_fingerprint,
            "e2e_failure": {
                "attempt_id": "e2e-0001",
                "result": "stages/05-e2e/attempts/e2e-0001/result.yaml",
                "issues": "stages/05-e2e/attempts/e2e-0001/outputs/issues.yaml",
                "issue_ids": [issue["id"]],
                "project_fingerprint": project_fingerprint,
            },
        },
        prerequisites=[_prerequisite("magic", "magic-0001")],
        run_id=run_id,
        project_fingerprint=project_fingerprint,
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "e2e",
        "e2e-0002",
        "SUCCEEDED",
        inputs={
            "magic_attempt": "magic-0001",
            "evaluate_attempt": "evaluate-0001",
            "optimize_attempt": "optimize-0002",
            "optimize_project_fingerprint": project_fingerprint,
            "project_fingerprint_before": project_fingerprint,
            "project_root": "project/demo",
        },
        prerequisites=[_prerequisite("magic", "magic-0001")],
        run_id=run_id,
        project_fingerprint=project_fingerprint,
    )
    return project_fingerprint


def test_inspect_pipeline_accepts_consistent_committed_state(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _add_attempt(work_item_dir, pipeline, "init", "init-0001", "SUCCEEDED")
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        INSPECT_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    payload = json.loads(completed.stdout)
    assert payload["healthy"] is True
    assert payload["stages"]["init"]["latest_attempt"] == "init-0001"
    assert payload["anomalies"] == []


def test_inspect_pipeline_rejects_incomplete_attempt(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _add_attempt(work_item_dir, pipeline, "e2e", "e2e-0001", None)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        INSPECT_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )

    assert completed.returncode == 2
    payload = json.loads(completed.stdout)
    assert payload["healthy"] is False
    assert any(
        anomaly["code"] == "INCOMPLETE_ATTEMPT" and anomaly["attempt_id"] == "e2e-0001"
        for anomaly in payload["anomalies"]
    )


def test_inspect_pipeline_rejects_dangling_optimize_reference(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _, project_fingerprint = _base_project_chain(work_item_dir, pipeline)
    _add_attempt(
        work_item_dir,
        pipeline,
        "e2e",
        "e2e-0001",
        "SUCCEEDED",
        inputs={
            "magic_attempt": "magic-0001",
            "evaluate_attempt": "evaluate-0001",
            "optimize_attempt": "optimize-9999",
            "optimize_project_fingerprint": project_fingerprint,
            "project_fingerprint_before": project_fingerprint,
            "project_root": "project/demo",
        },
        prerequisites=[_prerequisite("magic", "magic-0001")],
        project_fingerprint=project_fingerprint,
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        INSPECT_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )

    assert completed.returncode == 2
    payload = json.loads(completed.stdout)
    assert any(
        anomaly["code"] == "INVALID_UPSTREAM_REFERENCE"
        and anomaly.get("attempt_id") == "e2e-0001"
        for anomaly in payload["anomalies"]
    )


def test_failed_e2e_recommends_repair_optimize(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _, project_fingerprint = _base_project_chain(work_item_dir, pipeline)
    _add_failed_e2e(work_item_dir, pipeline, project_fingerprint)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        INSPECT_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    payload = json.loads(completed.stdout)
    assert payload["lineage"]["recommended_resume_stage"] == "optimize"


def test_consumed_failed_e2e_recommends_e2e(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    project_root, failed_fingerprint = _base_project_chain(work_item_dir, pipeline)
    _add_failed_e2e(work_item_dir, pipeline, failed_fingerprint)
    (project_root / "pom.xml").write_text("<project><version>2</version></project>\n", encoding="utf-8")
    repaired_fingerprint = fingerprint_project(project_root)
    _add_attempt(
        work_item_dir,
        pipeline,
        "optimize",
        "optimize-0002",
        "SUCCEEDED",
        inputs={
            "mode": "repair",
            "magic_attempt": "magic-0001",
            "evaluate_attempt": "evaluate-0001",
            "project_root": "project/demo",
            "project_fingerprint_before": failed_fingerprint,
            "e2e_failure": {
                "attempt_id": "e2e-0001",
                "result": "stages/05-e2e/attempts/e2e-0001/result.yaml",
                "issues": "stages/05-e2e/attempts/e2e-0001/outputs/issues.yaml",
                "issue_ids": ["E2E-DEMO-FAIL"],
                "project_fingerprint": failed_fingerprint,
            },
        },
        prerequisites=[_prerequisite("magic", "magic-0001")],
        project_fingerprint=repaired_fingerprint,
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        INSPECT_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    payload = json.loads(completed.stdout)
    assert payload["lineage"]["recommended_resume_stage"] == "e2e"


def test_inspect_pipeline_rejects_failed_e2e_issue_mismatch(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _, project_fingerprint = _base_project_chain(work_item_dir, pipeline)
    _add_failed_e2e(work_item_dir, pipeline, project_fingerprint)
    _write_yaml(
        work_item_dir / "stages/05-e2e/attempts/e2e-0001/outputs/issues.yaml",
        {
            "schema_version": 1,
            "issues": [
                {"id": "DIFFERENT", "category": "behavior", "summary": "不一致。"}
            ],
        },
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        INSPECT_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )

    assert completed.returncode == 2
    payload = json.loads(completed.stdout)
    assert any(
        anomaly["code"] == "E2E_ISSUE_SET_MISMATCH"
        for anomaly in payload["anomalies"]
    )


def test_inspect_pipeline_accepts_out_of_order_commit_history(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _add_attempt(work_item_dir, pipeline, "init", "init-0002", "SUCCEEDED")
    _add_attempt(work_item_dir, pipeline, "init", "init-0001", "SUCCEEDED")
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        INSPECT_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    payload = json.loads(completed.stdout)
    assert payload["stages"]["init"]["registered_attempts"] == [
        "init-0002",
        "init-0001",
    ]
    assert payload["stages"]["init"]["latest_attempt"] == "init-0001"


def test_inspect_pipeline_marks_magic_project_drift_stale(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    project_root = work_item_dir / "project/demo"
    project_root.mkdir(parents=True)
    (project_root / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    magic_fingerprint = fingerprint_project(project_root)
    _add_attempt(work_item_dir, pipeline, "init", "init-0001", "SUCCEEDED")
    _add_attempt(
        work_item_dir,
        pipeline,
        "evaluate",
        "evaluate-0001",
        "SUCCEEDED",
        prerequisites=[_prerequisite("init", "init-0001")],
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "magic",
        "magic-0001",
        "SUCCEEDED",
        inputs={"evaluate_attempt": "evaluate-0001", "project_root": "project/demo"},
        prerequisites=[_prerequisite("evaluate", "evaluate-0001")],
        project_fingerprint=magic_fingerprint,
    )
    (project_root / "pom.xml").write_text("<project><changed/></project>\n", encoding="utf-8")
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        INSPECT_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    lineage = json.loads(completed.stdout)["lineage"]
    assert lineage["current_attempts"]["magic"] is None
    assert lineage["recommended_resume_stage"] == "magic"
    assert any("Magic" in reason for reason in lineage["stale_reasons"])


def test_inspect_pipeline_rejects_symlinked_attempts_root(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    external_attempts = tmp_path / "external-attempts"
    external_attempts.mkdir()
    stage_dir = work_item_dir / "stages/01-init"
    stage_dir.mkdir(parents=True)
    (stage_dir / "attempts").symlink_to(external_attempts, target_is_directory=True)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        INSPECT_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )

    assert completed.returncode == 2
    payload = json.loads(completed.stdout)
    assert any(
        anomaly["code"] == "SYMLINK_ATTEMPTS_ROOT"
        for anomaly in payload["anomalies"]
    )


def test_summary_records_limit_and_refuses_overwrite(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "test-run"
    issue = {
        "id": "E2E-DEMO-001",
        "category": "behavior",
        "summary": "改写插件行为与基线不一致。",
    }
    attempt_arguments: list[str] = []
    for index in range(1, 11):
        attempt_id = f"optimize-{index:04d}"
        _add_attempt(
            work_item_dir,
            pipeline,
            "optimize",
            attempt_id,
            "SUCCEEDED",
            inputs={"mode": "repair"},
            run_id=run_id,
        )
        attempt_arguments.extend(("--attempt", f"optimize:{attempt_id}"))
    _add_attempt(
        work_item_dir,
        pipeline,
        "e2e",
        "e2e-0011",
        "FAILED",
        issues=[issue],
        run_id=run_id,
    )
    attempt_arguments.extend(("--attempt", "e2e:e2e-0011"))
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)
    arguments = (
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "publish",
        "--stop-reason",
        "REPAIR_LIMIT_REACHED",
        "--repair-rounds",
        "10",
        "--max-repair-rounds",
        "10",
        *attempt_arguments,
        "--next-action",
        "人工检查重复失败的行为差异。",
        "--run-id",
        run_id,
    )

    completed = _run(SUMMARY_SCRIPT, *arguments)

    assert completed.returncode == 0, completed.stderr or completed.stdout
    summary_path = work_item_dir / "pipeline-summary-test-run.md"
    content = summary_path.read_text(encoding="utf-8")
    assert "`REPAIR_LIMIT_REACHED`" in content
    assert "`10 / 10`" in content
    assert "Run ID：`test-run`" in content
    assert "`E2E-DEMO-001`" in content
    assert "人工检查重复失败的行为差异。" in content

    repeated = _run(SUMMARY_SCRIPT, *arguments)
    assert repeated.returncode == 1
    assert "拒绝覆盖" in repeated.stdout
    assert summary_path.read_text(encoding="utf-8") == content


def test_summary_rejects_repair_limit_above_ten(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "e2e",
        "--stop-reason",
        "REPAIR_LIMIT_REACHED",
        "--repair-rounds",
        "11",
        "--max-repair-rounds",
        "11",
        "--run-id",
        "too-many-repairs",
    )

    assert completed.returncode == 1
    assert "0..10" in completed.stdout
    assert not (work_item_dir / "pipeline-summary-too-many-repairs.md").exists()


@pytest.mark.parametrize(
    ("mode", "requested_by"),
    [
        ("orchestrated", "user"),
        ("orchestrated", "connector-orchestrator:../bad"),
        ("manual", "connector-orchestrator:run-123"),
    ],
)
def test_core_rejects_invalid_orchestration_trigger_before_attempt_creation(
    tmp_path: Path,
    mode: str,
    requested_by: str,
) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)
    core = HarnessCore(work_root)

    with pytest.raises(ValueError):
        core.prepare_attempt(
            work_item_dir.name,
            "init",
            trigger={"mode": mode, "requested_by": requested_by},
        )

    attempts_dir = work_item_dir / "stages" / STAGE_DIRS["init"] / "attempts"
    assert not attempts_dir.exists() or list(attempts_dir.iterdir()) == []


def test_core_preserves_legacy_trigger_modes(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    task = HarnessCore(work_root).prepare_attempt(
        work_item_dir.name,
        "init",
        trigger={"mode": "legacy-batch", "requested_by": "legacy-runner"},
    )

    assert task.trigger.mode == "legacy-batch"
    assert task.trigger.requested_by == "legacy-runner"


def test_orchestration_lock_is_exclusive_and_requires_owner_token(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "_CONNECTOR_ORCHESTRATOR_TEST_LOCK_ROOT",
        str(tmp_path / "repository-locks"),
    )
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    first = _run(
        LOCK_SCRIPT,
        "acquire",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--run-id",
        "run-one",
    )
    assert first.returncode == 0, first.stderr or first.stdout
    first_payload = json.loads(first.stdout)
    assert first_payload["status"] == "ACQUIRED"

    second = _run(
        LOCK_SCRIPT,
        "acquire",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--run-id",
        "run-two",
    )
    assert second.returncode == 2
    second_payload = json.loads(second.stdout)
    assert second_payload["status"] == "LOCKED"
    assert second_payload["owner"]["run_id"] == "run-one"
    assert "token" not in second_payload["owner"]

    wrong_owner = _run(
        LOCK_SCRIPT,
        "release",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--run-id",
        "run-one",
        "--token",
        "wrong-token",
    )
    assert wrong_owner.returncode == 2
    assert json.loads(wrong_owner.stdout)["status"] == "NOT_OWNER"

    released = _run(
        LOCK_SCRIPT,
        "release",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--run-id",
        "run-one",
        "--token",
        first_payload["token"],
    )
    assert released.returncode == 0, released.stderr or released.stdout

    reacquired = _run(
        LOCK_SCRIPT,
        "acquire",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--run-id",
        "run-two",
    )
    assert reacquired.returncode == 0, reacquired.stderr or reacquired.stdout
    reacquired_payload = json.loads(reacquired.stdout)
    cleanup = _run(
        LOCK_SCRIPT,
        "release",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--run-id",
        "run-two",
        "--token",
        reacquired_payload["token"],
    )
    assert cleanup.returncode == 0


def test_stale_lock_break_requires_explicit_matching_owner(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)
    acquired = _run(
        LOCK_SCRIPT,
        "acquire",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--run-id",
        "stale-run",
    )
    assert acquired.returncode == 0

    inspected = _run(
        LOCK_SCRIPT,
        "inspect",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )
    assert inspected.returncode == 0
    inspected_payload = json.loads(inspected.stdout)
    assert inspected_payload["status"] == "LOCKED"
    assert inspected_payload["owner"]["run_id"] == "stale-run"
    assert "token" not in inspected_payload["owner"]

    unconfirmed = _run(
        LOCK_SCRIPT,
        "break",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--expected-run-id",
        "stale-run",
    )
    assert unconfirmed.returncode == 1
    assert json.loads(unconfirmed.stdout)["status"] == "CONFIRMATION_REQUIRED"

    wrong_owner = _run(
        LOCK_SCRIPT,
        "break",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--expected-run-id",
        "different-run",
        "--confirm-stale",
    )
    assert wrong_owner.returncode == 2
    assert json.loads(wrong_owner.stdout)["status"] == "OWNER_CHANGED"

    broken = _run(
        LOCK_SCRIPT,
        "break",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--expected-run-id",
        "stale-run",
        "--confirm-stale",
    )
    assert broken.returncode == 0
    assert json.loads(broken.stdout)["status"] == "BROKEN"

    final_state = _run(
        LOCK_SCRIPT,
        "inspect",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
    )
    assert json.loads(final_state.stdout)["status"] == "UNLOCKED"


def test_summary_rejects_work_item_path_escape(tmp_path: Path) -> None:
    work_root, _, _ = _work_item(tmp_path)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        "..",
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "init",
        "--stop-reason",
        "STATE_INCONSISTENT",
        "--repair-rounds",
        "0",
        "--run-id",
        "escape-attempt",
    )

    assert completed.returncode == 1
    assert "工作项 ID 无效" in completed.stdout
    assert not (tmp_path / "pipeline-summary-escape-attempt.md").exists()


def test_summary_records_corrupt_attempt_for_state_inconsistency(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    attempt_dir = work_item_dir / "stages/01-init/attempts/init-0001"
    attempt_dir.mkdir(parents=True)
    (attempt_dir / "task.yaml").write_text("[invalid", encoding="utf-8")
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "init",
        "--stop-reason",
        "STATE_INCONSISTENT",
        "--repair-rounds",
        "0",
        "--attempt",
        "init:init-0001",
        "--run-id",
        "corrupt-attempt",
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / "pipeline-summary-corrupt-attempt.md").read_text(
        encoding="utf-8"
    )
    assert "CORRUPT" in content
    assert "STATE_INCONSISTENT" in content


def test_summary_handles_malformed_pipeline_stages_as_state_inconsistency(
    tmp_path: Path,
) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "malformed-pipeline"
    _add_attempt(
        work_item_dir,
        pipeline,
        "init",
        "init-0001",
        "SUCCEEDED",
        run_id=run_id,
    )
    malformed = dict(pipeline)
    malformed["stages"] = []
    _write_yaml(work_item_dir / "pipeline.yaml", malformed)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "init",
        "--stop-reason",
        "STATE_INCONSISTENT",
        "--repair-rounds",
        "0",
        "--attempt",
        "init:init-0001",
        "--run-id",
        run_id,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / f"pipeline-summary-{run_id}.md").read_text(encoding="utf-8")
    assert "STATE_INCONSISTENT" in content


def test_summary_preserves_failed_e2e_issue_when_repair_is_incomplete(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "incomplete-repair"
    issue = {
        "id": "E2E-DEMO-002",
        "category": "behavior",
        "summary": "失败问题仍需处理。",
    }
    _add_attempt(
        work_item_dir,
        pipeline,
        "e2e",
        "e2e-0001",
        "FAILED",
        issues=[issue],
        run_id=run_id,
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "optimize",
        "optimize-0001",
        None,
        inputs={"mode": "repair"},
        run_id=run_id,
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "e2e",
        "--stop-reason",
        "INCOMPLETE_ATTEMPT",
        "--repair-rounds",
        "1",
        "--attempt",
        "e2e:e2e-0001",
        "--attempt",
        "optimize:optimize-0001",
        "--run-id",
        run_id,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / f"pipeline-summary-{run_id}.md").read_text(encoding="utf-8")
    assert "INCOMPLETE" in content
    assert "E2E-DEMO-002" in content


def test_summary_does_not_report_resolved_issue_after_success(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "successful-repair"
    issue = {"id": "E2E-OLD-001", "category": "behavior", "summary": "已修复。"}
    _add_successful_repair_chain(work_item_dir, pipeline, run_id, issue)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "e2e",
        "--stop-reason",
        "TARGET_REACHED",
        "--repair-rounds",
        "1",
        "--attempt",
        "e2e:e2e-0001",
        "--attempt",
        "optimize:optimize-0002",
        "--attempt",
        "e2e:e2e-0002",
        "--run-id",
        run_id,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / f"pipeline-summary-{run_id}.md").read_text(encoding="utf-8")
    assert "E2E-OLD-001" not in content
    assert "## 停止问题" not in content


def test_summary_rejects_target_reached_after_later_magic_rerun(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "stale-target"
    issue = {"id": "E2E-OLD-002", "category": "behavior", "summary": "已修复。"}
    project_fingerprint = _add_successful_repair_chain(
        work_item_dir,
        pipeline,
        run_id,
        issue,
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "magic",
        "magic-0002",
        "SUCCEEDED",
        inputs={"evaluate_attempt": "evaluate-0001", "project_root": "project/demo"},
        prerequisites=[_prerequisite("evaluate", "evaluate-0001")],
        project_fingerprint=project_fingerprint,
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "e2e",
        "--stop-reason",
        "TARGET_REACHED",
        "--repair-rounds",
        "1",
        "--attempt",
        "e2e:e2e-0001",
        "--attempt",
        "optimize:optimize-0002",
        "--attempt",
        "e2e:e2e-0002",
        "--run-id",
        run_id,
    )

    assert completed.returncode == 1
    assert "不在当前可复用成功链中" in completed.stdout
    assert not (work_item_dir / f"pipeline-summary-{run_id}.md").exists()


def test_summary_rejects_omitted_attempt_from_same_run(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "missing-attempt"
    _add_attempt(
        work_item_dir,
        pipeline,
        "init",
        "init-0001",
        "SUCCEEDED",
        run_id=run_id,
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "evaluate",
        "evaluate-0001",
        "SUCCEEDED",
        run_id=run_id,
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "evaluate",
        "--stop-reason",
        "TARGET_REACHED",
        "--repair-rounds",
        "0",
        "--attempt",
        "evaluate:evaluate-0001",
        "--run-id",
        run_id,
    )

    assert completed.returncode == 1
    assert "遗漏本次编排创建的 attempt" in completed.stdout
    assert "init:init-0001" in completed.stdout


def test_summary_counts_repair_task_when_result_is_corrupt(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "corrupt-repair"
    _add_attempt(
        work_item_dir,
        pipeline,
        "optimize",
        "optimize-0001",
        None,
        inputs={"mode": "repair"},
        run_id=run_id,
    )
    result_path = work_item_dir / "stages/04-optimize/attempts/optimize-0001/result.yaml"
    result_path.write_text("[invalid", encoding="utf-8")
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "optimize",
        "--stop-reason",
        "STATE_INCONSISTENT",
        "--repair-rounds",
        "1",
        "--attempt",
        "optimize:optimize-0001",
        "--run-id",
        run_id,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / f"pipeline-summary-{run_id}.md").read_text(encoding="utf-8")
    assert "CORRUPT" in content
    assert "`1 / 10`" in content


def test_summary_reads_source_issue_for_cross_run_incomplete_repair(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    issue = {
        "id": "E2E-PRIOR-RUN",
        "category": "behavior",
        "summary": "上一轮留下的失败。",
    }
    _add_attempt(
        work_item_dir,
        pipeline,
        "e2e",
        "e2e-0001",
        "FAILED",
        issues=[issue],
        run_id="prior-run",
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "optimize",
        "optimize-0001",
        None,
        inputs={
            "mode": "repair",
            "e2e_failure": {
                "attempt_id": "e2e-0001",
                "result": "stages/05-e2e/attempts/e2e-0001/result.yaml",
                "issues": "stages/05-e2e/attempts/e2e-0001/outputs/issues.yaml",
                "issue_ids": ["E2E-PRIOR-RUN"],
                "project_fingerprint": "b" * 64,
            },
        },
        run_id="current-run",
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "e2e",
        "--stop-reason",
        "INCOMPLETE_ATTEMPT",
        "--repair-rounds",
        "1",
        "--attempt",
        "optimize:optimize-0001",
        "--run-id",
        "current-run",
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / "pipeline-summary-current-run.md").read_text(encoding="utf-8")
    assert "E2E-PRIOR-RUN" in content
    assert "上一轮留下的失败。" in content


def test_summary_rejects_empty_needs_human_run(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "init",
        "--stop-reason",
        "NEEDS_HUMAN",
        "--repair-rounds",
        "0",
        "--run-id",
        "empty-needs-human",
    )

    assert completed.returncode == 1
    assert "必须包含本次阶段 attempt" in completed.stdout
    assert not (work_item_dir / "pipeline-summary-empty-needs-human.md").exists()


@pytest.mark.parametrize(
    ("authorized", "visibility", "summary_args"),
    [
        (False, "private", ["--github-write-authorized"]),
        (
            True,
            "public",
            ["--github-write-authorized", "--github-visibility", "private"],
        ),
    ],
)
def test_summary_rejects_publish_metadata_mismatch(
    tmp_path: Path,
    authorized: bool,
    visibility: str,
    summary_args: list[str],
) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "publish-metadata-mismatch"
    _add_attempt(
        work_item_dir,
        pipeline,
        "publish",
        "publish-0001",
        "SUCCEEDED",
        run_id=run_id,
    )
    task_path = work_item_dir / "stages/06-publish/attempts/publish-0001/task.yaml"
    task = yaml.safe_load(task_path.read_text(encoding="utf-8"))
    task["inputs"] = {"github_visibility": visibility}
    task["runtime"] = {"github_write_authorized": authorized}
    _write_yaml(task_path, task)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "publish",
        "--stop-reason",
        "TARGET_REACHED",
        "--repair-rounds",
        "0",
        "--attempt",
        "publish:publish-0001",
        "--run-id",
        run_id,
        *summary_args,
    )

    assert completed.returncode == 1
    assert "与 Publish task 不一致" in completed.stdout
    assert not (work_item_dir / f"pipeline-summary-{run_id}.md").exists()


def test_summary_accepts_empty_run_when_target_is_already_current(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _add_attempt(work_item_dir, pipeline, "init", "init-0001", "SUCCEEDED")
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "init",
        "--stop-reason",
        "TARGET_REACHED",
        "--repair-rounds",
        "0",
        "--run-id",
        "already-complete",
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / "pipeline-summary-already-complete.md").read_text(
        encoding="utf-8"
    )
    assert "本次编排未创建阶段 attempt" in content
    assert "`TARGET_REACHED`" in content


def test_summary_uses_historical_failed_e2e_at_zero_repair_limit(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _, project_fingerprint = _base_project_chain(work_item_dir, pipeline)
    _add_failed_e2e(work_item_dir, pipeline, project_fingerprint)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "publish",
        "--stop-reason",
        "REPAIR_LIMIT_REACHED",
        "--repair-rounds",
        "0",
        "--max-repair-rounds",
        "0",
        "--run-id",
        "zero-repair-limit",
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / "pipeline-summary-zero-repair-limit.md").read_text(
        encoding="utf-8"
    )
    assert "`0 / 0`" in content
    assert "`E2E-DEMO-FAIL`" in content
    assert "行为不一致。" in content


def test_summary_rejects_old_lineage_failure_at_zero_repair_limit(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _, project_fingerprint = _base_project_chain(work_item_dir, pipeline)
    _add_failed_e2e(work_item_dir, pipeline, project_fingerprint)
    _add_attempt(
        work_item_dir,
        pipeline,
        "magic",
        "magic-0002",
        "SUCCEEDED",
        inputs={"evaluate_attempt": "evaluate-0001", "project_root": "project/demo"},
        prerequisites=[_prerequisite("evaluate", "evaluate-0001")],
        project_fingerprint=project_fingerprint,
    )
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "publish",
        "--stop-reason",
        "REPAIR_LIMIT_REACHED",
        "--repair-rounds",
        "0",
        "--max-repair-rounds",
        "0",
        "--run-id",
        "old-lineage-zero-limit",
    )

    assert completed.returncode == 1
    assert "不属于当前可修复项目链" in completed.stdout
    assert not (work_item_dir / "pipeline-summary-old-lineage-zero-limit.md").exists()


def test_summary_rejects_empty_repair_limit_before_configured_limit(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    _, project_fingerprint = _base_project_chain(work_item_dir, pipeline)
    _add_failed_e2e(work_item_dir, pipeline, project_fingerprint)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "publish",
        "--stop-reason",
        "REPAIR_LIMIT_REACHED",
        "--repair-rounds",
        "0",
        "--max-repair-rounds",
        "10",
        "--run-id",
        "premature-repair-limit",
    )

    assert completed.returncode == 1
    assert "仅适用于 max-repair-rounds=0" in completed.stdout


def test_summary_accepts_uncertain_repair_count_for_corrupt_optimize_task(
    tmp_path: Path,
) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    attempt_dir = work_item_dir / "stages/04-optimize/attempts/optimize-0001"
    attempt_dir.mkdir(parents=True)
    (attempt_dir / "task.yaml").write_text("[invalid", encoding="utf-8")
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "optimize",
        "--stop-reason",
        "STATE_INCONSISTENT",
        "--repair-rounds",
        "1",
        "--attempt",
        "optimize:optimize-0001",
        "--run-id",
        "unknown-repair-task",
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / "pipeline-summary-unknown-repair-task.md").read_text(
        encoding="utf-8"
    )
    assert "`1 / 10`" in content
    assert "CORRUPT" in content


@pytest.mark.parametrize("inputs_payload", ["invalid", {"mode": "unexpected"}])
def test_summary_accepts_uncertain_repair_count_for_unrecognized_optimize_inputs(
    tmp_path: Path,
    inputs_payload: object,
) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "unknown-optimize-inputs"
    _add_attempt(
        work_item_dir,
        pipeline,
        "optimize",
        "optimize-0001",
        None,
        inputs={"mode": "initial"},
        run_id=run_id,
    )
    task_path = work_item_dir / "stages/04-optimize/attempts/optimize-0001/task.yaml"
    task = yaml.safe_load(task_path.read_text(encoding="utf-8"))
    task["inputs"] = inputs_payload
    _write_yaml(task_path, task)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "optimize",
        "--stop-reason",
        "STATE_INCONSISTENT",
        "--repair-rounds",
        "1",
        "--attempt",
        "optimize:optimize-0001",
        "--run-id",
        run_id,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / f"pipeline-summary-{run_id}.md").read_text(encoding="utf-8")
    assert "`1 / 10`" in content
    assert "INCOMPLETE" in content


def test_summary_does_not_follow_symlinked_attempt_directory(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "symlink-attempt"
    external_attempt = tmp_path / "external/e2e-0001"
    _write_yaml(
        external_attempt / "task.yaml",
        {
            "schema_version": 1,
            "work_item_id": work_item_dir.name,
            "attempt_id": "e2e-0001",
            "stage": "e2e",
            "skill": {"name": "connector-e2e", "version": 1},
            "paths": {"work_item": ".", "attempt": "external"},
            "inputs": {},
            "prerequisites": [],
            "trigger": {
                "mode": "orchestrated",
                "requested_by": f"connector-orchestrator:{run_id}",
            },
        },
    )
    _write_yaml(
        external_attempt / "result.yaml",
        {
            "schema_version": 1,
            "work_item_id": work_item_dir.name,
            "attempt_id": "e2e-0001",
            "stage": "e2e",
            "status": "FAILED",
            "started_at": "2026-09-30T00:00:00Z",
            "finished_at": "2026-09-30T00:01:00Z",
            "summary": "EXTERNAL-SUMMARY-MUST-NOT-BE-READ",
            "outputs": [],
            "evidence": [],
            "issues": [
                {
                    "id": "EXTERNAL-ISSUE-MUST-NOT-BE-READ",
                    "category": "behavior",
                    "summary": "外部内容不得进入汇总。",
                }
            ],
        },
    )
    attempt_link = work_item_dir / "stages/05-e2e/attempts/e2e-0001"
    attempt_link.parent.mkdir(parents=True)
    attempt_link.symlink_to(external_attempt, target_is_directory=True)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "e2e",
        "--stop-reason",
        "STATE_INCONSISTENT",
        "--repair-rounds",
        "0",
        "--attempt",
        "e2e:e2e-0001",
        "--run-id",
        run_id,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / f"pipeline-summary-{run_id}.md").read_text(encoding="utf-8")
    assert "CORRUPT" in content
    assert "EXTERNAL-SUMMARY-MUST-NOT-BE-READ" not in content
    assert "EXTERNAL-ISSUE-MUST-NOT-BE-READ" not in content


def test_summary_backtracks_issue_after_corrupt_result_without_issues(tmp_path: Path) -> None:
    work_root, work_item_dir, pipeline = _work_item(tmp_path)
    run_id = "corrupt-result-backtrack"
    issue = {
        "id": "E2E-BACKTRACK-001",
        "category": "behavior",
        "summary": "应从前一失败结果保留的问题。",
    }
    _add_attempt(
        work_item_dir,
        pipeline,
        "e2e",
        "e2e-0001",
        "FAILED",
        issues=[issue],
        run_id=run_id,
    )
    _add_attempt(
        work_item_dir,
        pipeline,
        "optimize",
        "optimize-0001",
        "FAILED",
        inputs={"mode": "repair"},
        run_id=run_id,
    )
    task_path = work_item_dir / "stages/04-optimize/attempts/optimize-0001/task.yaml"
    corrupt_task = yaml.safe_load(task_path.read_text(encoding="utf-8"))
    corrupt_task["work_item_id"] = "different-work-item"
    _write_yaml(task_path, corrupt_task)
    _write_yaml(work_item_dir / "pipeline.yaml", pipeline)

    completed = _run(
        SUMMARY_SCRIPT,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_dir.name,
        "--started-at",
        "2026-09-30T08:00:00+08:00",
        "--target-stage",
        "optimize",
        "--stop-reason",
        "STATE_INCONSISTENT",
        "--repair-rounds",
        "1",
        "--attempt",
        "e2e:e2e-0001",
        "--attempt",
        "optimize:optimize-0001",
        "--run-id",
        run_id,
    )

    assert completed.returncode == 0, completed.stderr or completed.stdout
    content = (work_item_dir / f"pipeline-summary-{run_id}.md").read_text(encoding="utf-8")
    assert "`E2E-BACKTRACK-001`" in content
    assert "应从前一失败结果保留的问题。" in content
