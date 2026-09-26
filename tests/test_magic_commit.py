from __future__ import annotations

import shutil
import sys
from pathlib import Path

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
MAGIC_SCRIPTS = REPOSITORY_ROOT / "skills/connector-magic/scripts"
sys.path.insert(0, str(MAGIC_SCRIPTS))

from commit_magic import build_result  # noqa: E402
from test_magic_contract import SOURCE_SHA256, _fixture  # noqa: E402
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.downloader import DownloadResult  # noqa: E402
from harness_core.models import Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402


def _write_yaml(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True), encoding="utf-8")


def test_commit_magic_builds_and_registers_core_result(tmp_path: Path) -> None:
    fixture_attempt, fixture_project, _ = _fixture(tmp_path / "contract-fixture")
    core = HarnessCore(tmp_path / "work-items")
    source_path = tmp_path / "source.zip"
    source_path.write_bytes(b"fixture")
    download = DownloadResult(
        requested_uri="https://example.test/demo.zip",
        resolved_uri="https://example.test/demo.zip",
        status_code=200,
        content_type="application/zip",
        etag=None,
        last_modified=None,
        size_bytes=source_path.stat().st_size,
        sha256=SOURCE_SHA256,
        temporary_path=source_path,
    )
    item, _ = core.create_or_locate_work_item("demo", download)

    init_task = core.prepare_attempt(item.work_item_id, "init")
    init_dir = core.paths.attempt_dir(item.work_item_id, "init", init_task.attempt_id)
    init_output = init_dir / "outputs/init.txt"
    init_output.write_text("init\n", encoding="utf-8")
    (init_dir / "report.md").write_text("# Init\n", encoding="utf-8")
    (init_dir / "evidence/init.txt").write_text("evidence\n", encoding="utf-8")
    core.commit_result(
        Result(
            work_item_id=item.work_item_id,
            attempt_id=init_task.attempt_id,
            stage="init",
            status=ResultStatus.SUCCEEDED,
            started_at=utc_now(),
            finished_at=utc_now(),
            summary="init fixture",
            outputs=[{"path": "outputs/init.txt", "sha256": sha256_file(init_output)}],
            evidence=[{"path": "evidence/init.txt"}],
        )
    )

    evaluate_task = core.prepare_attempt(item.work_item_id, "evaluate")
    evaluate_dir = core.paths.attempt_dir(
        item.work_item_id, "evaluate", evaluate_task.attempt_id
    )
    evaluate_files = {
        "outputs/analysis/connectors.yaml": {
            "schema_version": 1,
            "package_origin": {"type": "open_source"},
        },
        "outputs/analysis/configuration.yaml": {"schema_version": 1},
        "outputs/analysis/dependencies.yaml": {"schema_version": 1},
        "outputs/analysis/dynamic-loading.yaml": {"schema_version": 1},
        "outputs/analysis/behavior-analysis.md": None,
        "outputs/dimension-assessment.yaml": {"schema_version": 1},
        "outputs/behavior-baseline.yaml": {
            "schema_version": 1,
            "source_zip_sha256": SOURCE_SHA256,
            "scenarios": [{"scenario_id": "basic"}],
        },
        "outputs/normalization-rules.yaml": {"schema_version": 1},
        "outputs/scenario-catalog.yaml": {"schema_version": 1},
        "outputs/original-test-summary.yaml": {"schema_version": 1},
        "outputs/e2e-tests/pom.xml": None,
    }
    evaluate_outputs: list[Path] = []
    for relative, value in evaluate_files.items():
        path = evaluate_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if value is None:
            path.write_text("fixture\n", encoding="utf-8")
        else:
            _write_yaml(path, value)
        evaluate_outputs.append(path)
    test_source = evaluate_dir / "outputs/e2e-tests/src/test/java/demo/DemoTest.java"
    test_source.parent.mkdir(parents=True, exist_ok=True)
    test_source.write_text("class DemoTest {}\n", encoding="utf-8")
    evaluate_outputs.append(test_source)
    (evaluate_dir / "report.md").write_text("# Evaluate\n", encoding="utf-8")
    (evaluate_dir / "evidence/evaluate.txt").parent.mkdir(parents=True, exist_ok=True)
    (evaluate_dir / "evidence/evaluate.txt").write_text("evidence\n", encoding="utf-8")
    core.commit_result(
        Result(
            work_item_id=item.work_item_id,
            attempt_id=evaluate_task.attempt_id,
            stage="evaluate",
            status=ResultStatus.SUCCEEDED,
            started_at=utc_now(),
            finished_at=utc_now(),
            summary="evaluate fixture",
            outputs=[
                {
                    "path": path.relative_to(evaluate_dir).as_posix(),
                    "sha256": sha256_file(path),
                }
                for path in evaluate_outputs
            ],
            evidence=[{"path": "evidence/evaluate.txt"}],
        )
    )

    project_relative = "project/demo"
    magic_task = core.prepare_attempt(
        item.work_item_id,
        "magic",
        inputs={
            "evaluate_attempt": evaluate_task.attempt_id,
            "evaluate_outputs": {
                "behavior_baseline": (
                    f"stages/02-evaluate/attempts/{evaluate_task.attempt_id}/"
                    "outputs/behavior-baseline.yaml"
                )
            },
            "project_root": project_relative,
        },
    )
    magic_dir = core.paths.attempt_dir(item.work_item_id, "magic", magic_task.attempt_id)
    shutil.copytree(fixture_attempt / "outputs", magic_dir / "outputs", dirs_exist_ok=True)
    shutil.copytree(fixture_attempt / "evidence", magic_dir / "evidence", dirs_exist_ok=True)
    shutil.copy2(fixture_attempt / "report.md", magic_dir / "report.md")
    shutil.copytree(
        fixture_project,
        core.paths.work_item_dir(item.work_item_id) / project_relative,
        dirs_exist_ok=True,
    )

    result = build_result(core, item.work_item_id, magic_task.attempt_id)
    assert result.status == ResultStatus.SUCCEEDED
    assert result.project_fingerprint

    core.commit_result(result)
    assert core.latest_successful_attempt(item.work_item_id, "magic") == magic_task.attempt_id
