from __future__ import annotations

import shutil
import sys
from pathlib import Path

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
OPTIMIZE_SCRIPTS = REPOSITORY_ROOT / "skills/connector-optimize/scripts"
sys.path.insert(0, str(OPTIMIZE_SCRIPTS))

from commit_optimize import build_result  # noqa: E402
from test_optimize_contract import _fixture  # noqa: E402
from test_optimize_prepare import _core_with_magic  # noqa: E402
from harness_core.fingerprinting import fingerprint_project  # noqa: E402
from harness_core.models import ResultStatus  # noqa: E402


def test_commit_optimize_builds_and_registers_core_result(tmp_path: Path) -> None:
    fixture_attempt, fixture_project, fixture_baseline, fixture_args = _fixture(
        tmp_path / "contract-fixture", "initial"
    )
    core, work_item_id, magic_attempt, project = _core_with_magic(tmp_path / "core-fixture")
    work_item_dir = core.paths.work_item_dir(work_item_id)
    magic_task = core.load_task(work_item_id, magic_attempt, "magic")
    baseline_relative = magic_task.inputs["evaluate_outputs"]["behavior_baseline"]
    baseline_path = work_item_dir / baseline_relative
    shutil.copy2(fixture_baseline, baseline_path)

    shutil.rmtree(project)
    shutil.copytree(fixture_project, project)
    optimize_task = core.prepare_attempt(
        work_item_id,
        "optimize",
        inputs={
            "mode": "initial",
            "magic_attempt": magic_attempt,
            "magic_result": (
                f"stages/03-magic/attempts/{magic_attempt}/result.yaml"
            ),
            "evaluate_attempt": "evaluate-0001",
            "evaluate_baseline": baseline_relative,
            "baseline_scenario_ids": ["basic", "restart"],
            "project_root": "project/demo",
            "project_fingerprint_before": fixture_args[
                "expected_before_fingerprint"
            ],
            "e2e_tests_path": "e2e-tests",
            "distribution_path": "distribution",
        },
    )
    optimize_dir = core.paths.attempt_dir(
        work_item_id, "optimize", optimize_task.attempt_id
    )
    shutil.copytree(
        fixture_attempt / "outputs", optimize_dir / "outputs", dirs_exist_ok=True
    )
    shutil.copytree(
        fixture_attempt / "evidence", optimize_dir / "evidence", dirs_exist_ok=True
    )
    shutil.copy2(fixture_attempt / "report.md", optimize_dir / "report.md")

    result = build_result(core, work_item_id, optimize_task.attempt_id)

    assert result.status == ResultStatus.SUCCEEDED
    assert result.project_fingerprint == fingerprint_project(project)
    core.commit_result(result)
    assert core.latest_successful_attempt(work_item_id, "optimize") == optimize_task.attempt_id
    pipeline = yaml.safe_load(
        core.paths.pipeline_file(work_item_id).read_text(encoding="utf-8")
    )
    assert pipeline["stages"]["optimize"]["status"] == "SUCCEEDED"
