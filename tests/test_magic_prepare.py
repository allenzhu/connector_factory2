from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
MAGIC_SCRIPTS = REPOSITORY_ROOT / "skills/connector-magic/scripts"
sys.path.insert(0, str(MAGIC_SCRIPTS))

from cleanup_runtime import cleanup_runtime  # noqa: E402
from prepare_magic import prepare_magic  # noqa: E402
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.downloader import DownloadResult  # noqa: E402
from harness_core.models import Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402


def _write_yaml(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True), encoding="utf-8")


def _commit_fixture_stage(core: HarnessCore, work_item_id: str, stage: str, files: list[str]) -> str:
    task = core.prepare_attempt(work_item_id, stage)
    attempt_dir = core.paths.attempt_dir(work_item_id, stage, task.attempt_id)
    output_paths: list[Path] = []
    for relative in files:
        path = attempt_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.suffix == ".yaml":
            _write_yaml(path, {"schema_version": 1})
        else:
            path.write_text("fixture\n", encoding="utf-8")
        output_paths.append(path)
    report = attempt_dir / "report.md"
    report.write_text(f"# {stage}\n", encoding="utf-8")
    evidence = attempt_dir / "evidence/fixture.txt"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    evidence.write_text("fixture evidence\n", encoding="utf-8")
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
        )
    )
    return task.attempt_id


def test_prepare_magic_references_latest_evaluate_and_uses_temp_source(tmp_path: Path) -> None:
    work_root = tmp_path / "work-items"
    core = HarnessCore(work_root)
    source_path = tmp_path / "source.zip"
    source_path.write_bytes(b"source fixture")
    source_sha = hashlib.sha256(source_path.read_bytes()).hexdigest()
    initial_download = DownloadResult(
        requested_uri="https://example.test/demo.zip",
        resolved_uri="https://cdn.example.test/demo.zip",
        status_code=200,
        content_type="application/zip",
        etag=None,
        last_modified=None,
        size_bytes=source_path.stat().st_size,
        sha256=source_sha,
        temporary_path=source_path,
    )
    item, _ = core.create_or_locate_work_item("Demo", initial_download)

    init_attempt = _commit_fixture_stage(
        core,
        item.work_item_id,
        "init",
        [
            "outputs/archive-manifest.yaml",
            "outputs/inventories/source-components.yaml",
            "outputs/source-resolution.yaml",
            "outputs/version-detection.yaml",
        ],
    )
    component_inventory = (
        f"stages/01-init/attempts/{init_attempt}/"
        "outputs/inventories/source-components.yaml"
    )
    evaluate_attempt = core.prepare_attempt(
        item.work_item_id,
        "evaluate",
        inputs={"component_inventory": component_inventory},
    )
    evaluate_dir = core.paths.attempt_dir(
        item.work_item_id, "evaluate", evaluate_attempt.attempt_id
    )
    evaluate_files = [
        "outputs/analysis/connectors.yaml",
        "outputs/analysis/configuration.yaml",
        "outputs/analysis/dependencies.yaml",
        "outputs/analysis/dynamic-loading.yaml",
        "outputs/analysis/behavior-analysis.md",
        "outputs/dimension-assessment.yaml",
        "outputs/behavior-baseline.yaml",
        "outputs/normalization-rules.yaml",
        "outputs/scenario-catalog.yaml",
        "outputs/original-test-summary.yaml",
        "outputs/e2e-tests/pom.xml",
    ]
    output_paths: list[Path] = []
    for relative in evaluate_files:
        path = evaluate_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        _write_yaml(path, {"schema_version": 1})
        output_paths.append(path)
    (evaluate_dir / "outputs/e2e-tests/src/test/java/demo").mkdir(parents=True)
    (evaluate_dir / "outputs/e2e-tests/src/test/java/demo/DemoTest.java").write_text(
        "class DemoTest {}\n", encoding="utf-8"
    )
    (evaluate_dir / "report.md").write_text("# Evaluate\n", encoding="utf-8")
    (evaluate_dir / "evidence/fixture.txt").parent.mkdir(parents=True, exist_ok=True)
    (evaluate_dir / "evidence/fixture.txt").write_text("evidence\n", encoding="utf-8")
    core.commit_result(
        Result(
            work_item_id=item.work_item_id,
            attempt_id=evaluate_attempt.attempt_id,
            stage="evaluate",
            status=ResultStatus.SUCCEEDED,
            started_at=utc_now(),
            finished_at=utc_now(),
            summary="evaluate fixture succeeded",
            outputs=[
                {
                    "path": path.relative_to(evaluate_dir).as_posix(),
                    "sha256": sha256_file(path),
                }
                for path in output_paths
            ],
            evidence=[{"path": "evidence/fixture.txt"}],
        )
    )

    magic_source = tmp_path / "magic-source.zip"
    magic_source.write_bytes(b"source fixture")

    def acquire_source(_: str) -> DownloadResult:
        return DownloadResult(
            requested_uri="https://example.test/demo.zip",
            resolved_uri="https://cdn.example.test/demo.zip",
            status_code=200,
            content_type="application/zip",
            etag=None,
            last_modified=None,
            size_bytes=magic_source.stat().st_size,
            sha256=source_sha,
            temporary_path=magic_source,
        )

    core.acquire_source = acquire_source  # type: ignore[method-assign]
    task_or_result, runtime_dir = prepare_magic(
        core,
        item.work_item_id,
        trigger_mode="orchestrated",
        requested_by="connector-orchestrator:run-123",
    )

    assert isinstance(task_or_result, type(evaluate_attempt))
    assert runtime_dir is not None
    task = task_or_result
    assert task.trigger.mode == "orchestrated"
    assert task.trigger.requested_by == "connector-orchestrator:run-123"
    task_payload = yaml.safe_load(
        (core.paths.attempt_dir(item.work_item_id, "magic", task.attempt_id) / "task.yaml").read_text(
            encoding="utf-8"
        )
    )
    assert task_payload["inputs"]["evaluate_attempt"] == evaluate_attempt.attempt_id
    assert task_payload["inputs"]["component_inventory"] == component_inventory
    assert task_payload["inputs"]["project_root"] == "project/demo"
    assert (work_root / item.work_item_id / "project/demo").is_dir()
    runtime_payload = json.loads((runtime_dir / "runtime.json").read_text(encoding="utf-8"))
    assert Path(runtime_payload["source_zip"]).is_file()
    assert not list(work_root.rglob("*.zip"))

    cleanup_runtime(runtime_dir)
    assert not runtime_dir.exists()
