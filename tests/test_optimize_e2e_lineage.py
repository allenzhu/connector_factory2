from __future__ import annotations

import hashlib
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest
import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
E2E_SCRIPTS = REPOSITORY_ROOT / "skills/connector-e2e/scripts"
OPTIMIZE_SCRIPTS = REPOSITORY_ROOT / "skills/connector-optimize/scripts"
sys.path.insert(0, str(E2E_SCRIPTS))
sys.path.insert(0, str(OPTIMIZE_SCRIPTS))

from prepare_e2e import prepare_e2e  # noqa: E402
from prepare_optimize import prepare_optimize  # noqa: E402
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.downloader import DownloadResult  # noqa: E402
from harness_core.errors import ContractError  # noqa: E402
from harness_core.fingerprinting import fingerprint_project  # noqa: E402
from harness_core.models import Issue, Result, ResultStatus, utc_now  # noqa: E402
from harness_core.yamlio import sha256_file  # noqa: E402


@dataclass(frozen=True)
class Fixture:
    core: HarnessCore
    work_item_id: str
    evaluate_attempt: str
    magic_attempt: str
    project: Path


def _write_yaml(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        yaml.safe_dump(value, sort_keys=False, allow_unicode=True),
        encoding="utf-8",
    )


def _commit_success(
    core: HarnessCore,
    work_item_id: str,
    stage: str,
    *,
    inputs: dict[str, object] | None = None,
    outputs: dict[str, object] | None = None,
    project_fingerprint: str | None = None,
) -> tuple[str, Path]:
    task = core.prepare_attempt(work_item_id, stage, inputs=inputs)
    attempt_dir = core.paths.attempt_dir(work_item_id, stage, task.attempt_id)
    output_paths: list[Path] = []
    for relative, value in (outputs or {"outputs/fixture.txt": "fixture\n"}).items():
        path = attempt_dir / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(value, dict):
            _write_yaml(path, value)
        else:
            path.write_text(str(value), encoding="utf-8")
        output_paths.append(path)
    (attempt_dir / "report.md").write_text(f"# {stage}\n", encoding="utf-8")
    evidence = attempt_dir / "evidence/fixture.txt"
    evidence.write_text("fixture\n", encoding="utf-8")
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
    return task.attempt_id, attempt_dir


def _create_project(project: Path) -> None:
    (project / "source/src/main/java/io/automq/demo").mkdir(parents=True)
    (project / "distribution").mkdir()
    (project / "e2e-tests/src/test/java/demo").mkdir(parents=True)
    (project / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "source/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "source/src/main/java/io/automq/demo/Demo.java").write_text(
        "package io.automq.demo; class Demo {}\n",
        encoding="utf-8",
    )
    (project / "distribution/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "e2e-tests/src/test/java/demo/DemoTest.java").write_text(
        "class DemoTest {}\n",
        encoding="utf-8",
    )


def _commit_magic(
    fixture: Fixture,
    *,
    evaluate_attempt: str | None = None,
) -> str:
    current_evaluate = evaluate_attempt or fixture.evaluate_attempt
    work_item_dir = fixture.core.paths.work_item_dir(fixture.work_item_id)
    baseline_relative = (
        fixture.core.paths.attempt_dir(
            fixture.work_item_id,
            "evaluate",
            current_evaluate,
        )
        / "outputs/behavior-baseline.yaml"
    ).relative_to(work_item_dir).as_posix()
    project_fingerprint = fingerprint_project(fixture.project)
    attempt, _ = _commit_success(
        fixture.core,
        fixture.work_item_id,
        "magic",
        inputs={
            "evaluate_attempt": current_evaluate,
            "evaluate_outputs": {"behavior_baseline": baseline_relative},
            "project_root": "project/demo",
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
                "evaluate_attempt": current_evaluate,
                "baseline_scenario_ids": ["basic"],
            },
            "outputs/build-summary.yaml": {"schema_version": 1},
            "outputs/project-fingerprint.txt": f"{project_fingerprint}\n",
        },
        project_fingerprint=project_fingerprint,
    )
    return attempt


def _fixture(tmp_path: Path) -> Fixture:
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
    _commit_success(core, item.work_item_id, "init")
    evaluate_attempt, _ = _commit_success(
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
    _create_project(project)
    partial = Fixture(core, item.work_item_id, evaluate_attempt, "", project)
    magic_attempt = _commit_magic(partial)
    return Fixture(core, item.work_item_id, evaluate_attempt, magic_attempt, project)


def _commit_optimize(
    fixture: Fixture,
    *,
    magic_attempt: str | None = None,
    evaluate_attempt: str | None = None,
    project_fingerprint: str | None = None,
) -> tuple[str, Path]:
    fingerprint = project_fingerprint or fingerprint_project(fixture.project)
    return _commit_success(
        fixture.core,
        fixture.work_item_id,
        "optimize",
        inputs={
            "mode": "initial",
            "magic_attempt": magic_attempt or fixture.magic_attempt,
            "evaluate_attempt": evaluate_attempt or fixture.evaluate_attempt,
            "project_root": "project/demo",
            "project_fingerprint_before": fingerprint_project(fixture.project),
        },
        project_fingerprint=fingerprint,
    )


def _commit_failed_e2e(
    fixture: Fixture,
    *,
    magic_attempt: str | None = None,
    optimize_attempt: str | None = None,
    optimize_result: str | None = None,
    optimize_project_fingerprint: str | None = None,
    project_fingerprint_before: str | None = None,
) -> str:
    project_fingerprint = fingerprint_project(fixture.project)
    inputs: dict[str, object] = {
        "magic_attempt": magic_attempt or fixture.magic_attempt,
        "evaluate_attempt": fixture.evaluate_attempt,
        "project_root": "project/demo",
        "project_fingerprint_before": project_fingerprint_before or project_fingerprint,
        "optimize_attempt": optimize_attempt,
        "optimize_result": optimize_result,
        "optimize_project_fingerprint": optimize_project_fingerprint,
    }
    task = fixture.core.prepare_attempt(fixture.work_item_id, "e2e", inputs=inputs)
    attempt_dir = fixture.core.paths.attempt_dir(
        fixture.work_item_id,
        "e2e",
        task.attempt_id,
    )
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
                    "summary": "behavior mismatch",
                }
            ],
        },
    )
    (attempt_dir / "report.md").write_text("# E2E\n", encoding="utf-8")
    (attempt_dir / "evidence/e2e.log").write_text("failed\n", encoding="utf-8")
    fixture.core.commit_result(
        Result(
            work_item_id=fixture.work_item_id,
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
                    summary="behavior mismatch",
                )
            ],
            project_fingerprint=project_fingerprint,
        )
    )
    return task.attempt_id


def test_prepare_e2e_accepts_current_magic_without_optimize(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path)

    task = prepare_e2e(fixture.core, fixture.work_item_id)

    assert task.inputs["optimize_attempt"] is None
    assert task.inputs["optimize_result"] is None
    assert task.inputs["optimize_project_fingerprint"] is None


def test_prepare_e2e_accepts_matching_optimize_lineage(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path)
    optimize_attempt, optimize_dir = _commit_optimize(fixture)
    fingerprint = fingerprint_project(fixture.project)

    task = prepare_e2e(fixture.core, fixture.work_item_id)

    assert task.inputs["optimize_attempt"] == optimize_attempt
    assert task.inputs["optimize_result"] == (
        optimize_dir / "result.yaml"
    ).relative_to(fixture.core.paths.work_item_dir(fixture.work_item_id)).as_posix()
    assert task.inputs["optimize_project_fingerprint"] == fingerprint
    assert task.inputs["project_fingerprint_before"] == fingerprint


def test_prepare_e2e_rejects_latest_optimize_from_old_magic_lineage(
    tmp_path: Path,
) -> None:
    fixture = _fixture(tmp_path)
    old_optimize, _ = _commit_optimize(fixture)
    current_magic = _commit_magic(fixture)
    assert old_optimize == "optimize-0001"
    assert current_magic == "magic-0002"

    with pytest.raises(ContractError, match="Optimize.*Magic"):
        prepare_e2e(fixture.core, fixture.work_item_id)


def test_prepare_e2e_rejects_optimize_fingerprint_not_matching_project(
    tmp_path: Path,
) -> None:
    fixture = _fixture(tmp_path)
    _commit_optimize(fixture, project_fingerprint="f" * 64)

    with pytest.raises(ContractError, match="Optimize.*指纹"):
        prepare_e2e(fixture.core, fixture.work_item_id)


@pytest.mark.parametrize("field", ["attempt_id", "status"])
def test_prepare_e2e_rejects_invalid_latest_optimize_result(
    tmp_path: Path,
    field: str,
) -> None:
    fixture = _fixture(tmp_path)
    optimize_attempt, optimize_dir = _commit_optimize(fixture)
    result_path = optimize_dir / "result.yaml"
    result = yaml.safe_load(result_path.read_text(encoding="utf-8"))
    result[field] = "optimize-9999" if field == "attempt_id" else "FAILED"
    _write_yaml(result_path, result)

    with pytest.raises(ContractError, match="Optimize result"):
        prepare_e2e(fixture.core, fixture.work_item_id)

    assert optimize_attempt == "optimize-0001"


def test_prepare_optimize_accepts_failed_e2e_without_optimize(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path)
    failed_e2e = _commit_failed_e2e(fixture)

    task = prepare_optimize(fixture.core, fixture.work_item_id)

    assert task.inputs["mode"] == "repair"
    assert task.inputs["e2e_failure"]["attempt_id"] == failed_e2e


def test_prepare_optimize_rejects_failed_e2e_with_stale_project_input(
    tmp_path: Path,
) -> None:
    fixture = _fixture(tmp_path)
    _commit_failed_e2e(fixture, project_fingerprint_before="f" * 64)

    with pytest.raises(ContractError, match="测试前项目指纹.*当前 project"):
        prepare_optimize(fixture.core, fixture.work_item_id)


@pytest.mark.parametrize(
    ("filename", "field", "value"),
    [
        ("task.yaml", "attempt_id", "e2e-9999"),
        ("result.yaml", "stage", "optimize"),
    ],
)
def test_prepare_optimize_rejects_invalid_latest_e2e_identity(
    tmp_path: Path,
    filename: str,
    field: str,
    value: str,
) -> None:
    fixture = _fixture(tmp_path)
    e2e_attempt = _commit_failed_e2e(fixture)
    path = fixture.core.paths.attempt_dir(
        fixture.work_item_id,
        "e2e",
        e2e_attempt,
    ) / filename
    payload = yaml.safe_load(path.read_text(encoding="utf-8"))
    payload[field] = value
    _write_yaml(path, payload)

    with pytest.raises(ContractError, match="最新 E2E .*身份"):
        prepare_optimize(fixture.core, fixture.work_item_id)


def test_prepare_optimize_accepts_failed_e2e_with_matching_optimize(
    tmp_path: Path,
) -> None:
    fixture = _fixture(tmp_path)
    optimize_attempt, optimize_dir = _commit_optimize(fixture)
    work_item_dir = fixture.core.paths.work_item_dir(fixture.work_item_id)
    fingerprint = fingerprint_project(fixture.project)
    failed_e2e = _commit_failed_e2e(
        fixture,
        optimize_attempt=optimize_attempt,
        optimize_result=(optimize_dir / "result.yaml").relative_to(work_item_dir).as_posix(),
        optimize_project_fingerprint=fingerprint,
    )

    task = prepare_optimize(fixture.core, fixture.work_item_id)

    assert task.inputs["mode"] == "repair"
    assert task.inputs["e2e_failure"]["attempt_id"] == failed_e2e


def test_prepare_optimize_rejects_mixed_optimize_lineage(tmp_path: Path) -> None:
    fixture = _fixture(tmp_path)
    optimize_attempt, optimize_dir = _commit_optimize(fixture)
    current_magic = _commit_magic(fixture)
    work_item_dir = fixture.core.paths.work_item_dir(fixture.work_item_id)
    _commit_failed_e2e(
        fixture,
        magic_attempt=current_magic,
        optimize_attempt=optimize_attempt,
        optimize_result=(optimize_dir / "result.yaml").relative_to(work_item_dir).as_posix(),
        optimize_project_fingerprint=fingerprint_project(fixture.project),
    )

    with pytest.raises(ContractError, match="Optimize.*Magic"):
        prepare_optimize(fixture.core, fixture.work_item_id)


@pytest.mark.parametrize(
    ("optimize_result", "optimize_fingerprint", "project_fingerprint"),
    [
        ("stages/04-optimize/attempts/optimize-9999/result.yaml", None, None),
        (None, "f" * 64, None),
        (None, None, "f" * 64),
    ],
)
def test_prepare_optimize_rejects_inconsistent_optimize_references(
    tmp_path: Path,
    optimize_result: str | None,
    optimize_fingerprint: str | None,
    project_fingerprint: str | None,
) -> None:
    fixture = _fixture(tmp_path)
    optimize_attempt, optimize_dir = _commit_optimize(fixture)
    work_item_dir = fixture.core.paths.work_item_dir(fixture.work_item_id)
    fingerprint = fingerprint_project(fixture.project)
    _commit_failed_e2e(
        fixture,
        optimize_attempt=optimize_attempt,
        optimize_result=optimize_result
        or (optimize_dir / "result.yaml").relative_to(work_item_dir).as_posix(),
        optimize_project_fingerprint=optimize_fingerprint or fingerprint,
        project_fingerprint_before=project_fingerprint or fingerprint,
    )

    with pytest.raises(ContractError):
        prepare_optimize(fixture.core, fixture.work_item_id)


@pytest.mark.parametrize(("field", "value"), [("attempt_id", "optimize-9999"), ("status", "FAILED")])
def test_prepare_optimize_rejects_invalid_referenced_optimize_result(
    tmp_path: Path,
    field: str,
    value: str,
) -> None:
    fixture = _fixture(tmp_path)
    optimize_attempt, optimize_dir = _commit_optimize(fixture)
    work_item_dir = fixture.core.paths.work_item_dir(fixture.work_item_id)
    _commit_failed_e2e(
        fixture,
        optimize_attempt=optimize_attempt,
        optimize_result=(optimize_dir / "result.yaml").relative_to(work_item_dir).as_posix(),
        optimize_project_fingerprint=fingerprint_project(fixture.project),
    )
    result_path = optimize_dir / "result.yaml"
    result = yaml.safe_load(result_path.read_text(encoding="utf-8"))
    result[field] = value
    _write_yaml(result_path, result)

    with pytest.raises(ContractError, match="Optimize result"):
        prepare_optimize(fixture.core, fixture.work_item_id)


@pytest.mark.parametrize(
    ("optimize_result", "optimize_fingerprint"),
    [
        ("stages/04-optimize/attempts/optimize-0001/result.yaml", None),
        (None, "f" * 64),
    ],
)
def test_prepare_optimize_rejects_residual_optimize_inputs_without_attempt(
    tmp_path: Path,
    optimize_result: str | None,
    optimize_fingerprint: str | None,
) -> None:
    fixture = _fixture(tmp_path)
    _commit_failed_e2e(
        fixture,
        optimize_result=optimize_result,
        optimize_project_fingerprint=optimize_fingerprint,
    )

    with pytest.raises(ContractError, match="optimize_attempt.*为空"):
        prepare_optimize(fixture.core, fixture.work_item_id)
