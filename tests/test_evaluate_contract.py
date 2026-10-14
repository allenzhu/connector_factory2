from __future__ import annotations

import shutil
import sys
from pathlib import Path

import pytest
import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
EVALUATE_SCRIPTS = REPOSITORY_ROOT / "skills/connector-evaluate/scripts"
sys.path.insert(0, str(EVALUATE_SCRIPTS))

from evaluate_contract import (  # noqa: E402
    DIMENSION_IDS,
    EvaluateContractError,
    validate_evaluate_attempt,
)
from commit_evaluate import build_result  # noqa: E402
from harness_core.core import HarnessCore  # noqa: E402
from harness_core.downloader import DownloadResult  # noqa: E402
from harness_core.models import Result, ResultStatus, utc_now  # noqa: E402


SOURCE_SHA256 = "a" * 64


def _write_yaml(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True), encoding="utf-8")


def _original_runtime(package_origin: str) -> dict:
    if package_origin == "confluent":
        return {
            "package_origin": "confluent",
            "connect_distribution": "confluent",
            "image": "confluentinc/cp-kafka-connect:7.9.6",
            "kafka_version": "3.9.1",
        }
    if package_origin == "open_source":
        return {
            "package_origin": "open_source",
            "connect_distribution": "apache",
            "kafka_version": "3.9.1",
            "kafka_connect_version": "3.9.1",
        }
    return {
        "package_origin": "unknown",
        "connect_distribution": "unresolved",
        "kafka_version": "3.9.1",
    }


def _valid_attempt(tmp_path: Path, package_origin: str = "open_source") -> Path:
    attempt = tmp_path / "evaluate-0001"
    (attempt / "outputs/analysis").mkdir(parents=True)
    (attempt / "outputs/e2e-tests/src/test/java/example").mkdir(parents=True)
    (attempt / "evidence/static").mkdir(parents=True)
    (attempt / "evidence/scenarios/basic").mkdir(parents=True)
    (attempt / "report.md").write_text("# Evaluate\n", encoding="utf-8")
    (attempt / "outputs/analysis/behavior-analysis.md").write_text(
        "# 行为分析\n", encoding="utf-8"
    )
    (attempt / "outputs/analysis/metrics-analysis.md").write_text(
        "# 指标分析\n\n"
        "## 结论与范围\n未发现自定义指标；已完成静态和动态探测。\n\n"
        "## 指标清单\n无。\n\n"
        "## 暴露方式\n未发现。\n\n"
        "## 场景变化与问题诊断\n未验证。\n\n"
        "## 证据与限制\n见 evidence/static/assessment.txt。\n",
        encoding="utf-8",
    )
    (attempt / "outputs/e2e-tests/pom.xml").write_text("<project/>\n", encoding="utf-8")
    (attempt / "outputs/e2e-tests/src/test/java/example/BasicTest.java").write_text(
        "class BasicTest {}\n", encoding="utf-8"
    )
    (attempt / "evidence/static/assessment.txt").write_text("static evidence\n", encoding="utf-8")
    (attempt / "evidence/static/package-origin.txt").write_text(
        f"package_origin={package_origin}\n", encoding="utf-8"
    )
    (attempt / "evidence/environment").mkdir(parents=True)
    (attempt / "evidence/environment/runtime.yaml").write_text(
        f"package_origin: {package_origin}\n", encoding="utf-8"
    )
    (attempt / "evidence/scenarios/basic/result.json").write_text("{}\n", encoding="utf-8")

    original_runtime = _original_runtime(package_origin)
    _write_yaml(
        attempt / "outputs/analysis/connectors.yaml",
        {
            "schema_version": 1,
            "package_origin": {
                "type": package_origin,
                "rationale": "发行元数据已确认包来源。",
                "evidence": ["evidence/static/package-origin.txt"],
            },
            "connectors": [
                {
                    "class": "example.DemoConnector",
                    "type": "source",
                    "task_class": "example.DemoTask",
                }
            ],
        },
    )
    for name, body in (
        ("configuration.yaml", {"configurations": []}),
        ("dependencies.yaml", {"dependencies": []}),
        ("dynamic-loading.yaml", {"service_loaders": []}),
    ):
        _write_yaml(attempt / f"outputs/analysis/{name}", {"schema_version": 1, **body})

    dimensions = []
    scenarios = []
    for index, dimension_id in enumerate(DIMENSION_IDS):
        scenario_id = "basic" if index == 0 else f"{dimension_id}-not-applicable"
        dimensions.append(
            {
                "id": dimension_id,
                "assessment": f"{dimension_id} 已完成评估。",
                "scenario_ids": [scenario_id],
            }
        )
        if index == 0:
            scenarios.append(
                {
                    "id": scenario_id,
                    "dimension": dimension_id,
                    "status": "BASELINE_PASSED",
                    "connector_class": "example.DemoConnector",
                    "rationale": "原插件测试通过。",
                    "test_source": "outputs/e2e-tests/src/test/java/example/BasicTest.java",
                    "expected": "输出一条记录。",
                    "actual": "输出一条记录。",
                    "evidence": ["evidence/scenarios/basic/result.json"],
                }
            )
        else:
            scenarios.append(
                {
                    "id": scenario_id,
                    "dimension": dimension_id,
                    "status": "NOT_APPLICABLE",
                    "connector_class": "example.DemoConnector",
                    "rationale": "该测试夹具不具备此能力。",
                    "evidence": ["evidence/static/assessment.txt"],
                }
            )

    _write_yaml(
        attempt / "outputs/dimension-assessment.yaml",
        {"schema_version": 1, "dimensions": dimensions},
    )
    _write_yaml(
        attempt / "outputs/scenario-catalog.yaml",
        {"schema_version": 1, "scenarios": scenarios},
    )
    _write_yaml(
        attempt / "outputs/behavior-baseline.yaml",
        {
            "schema_version": 1,
            "source_zip_sha256": SOURCE_SHA256,
            "scenarios": [
                {
                    "scenario_id": "basic",
                    "connector_class": "example.DemoConnector",
                    "fixed_configuration": {"tasks.max": "1"},
                    "environment": {"runtime_profile": "original", **original_runtime},
                    "initial_data": "fixtures/basic.json",
                    "operations": ["启动 Connector", "等待一条记录"],
                    "fault_injection": [],
                    "expected": "输出一条记录。",
                    "normalization_rules": [],
                    "tolerance": "不允许差异。",
                    "actual": "输出一条记录。",
                    "evidence": ["evidence/scenarios/basic/result.json"],
                }
            ],
        },
    )
    _write_yaml(
        attempt / "outputs/normalization-rules.yaml",
        {"schema_version": 1, "rules": []},
    )
    _write_yaml(
        attempt / "outputs/e2e-tests/test-contract.yaml",
        {
            "schema_version": 1,
            "plugin_zip_property": "connector.plugin.zip",
            "runtime_profile_property": "connector.runtime.profile",
            "original_test_command": (
                "mvn verify -Dconnector.plugin.zip=/tmp/source.zip "
                "-Dconnector.runtime.profile=original"
            ),
            "rewritten_test_command": (
                "mvn verify -Dconnector.plugin.zip=/tmp/rewritten.zip "
                "-Dconnector.runtime.profile=rewritten"
            ),
            "runtime_profiles": {
                "original": original_runtime,
                "rewritten": {
                    "connect_distribution": "apache",
                    "kafka_version": "3.9.1",
                    "kafka_connect_version": "3.9.1",
                },
            },
        },
    )
    _write_yaml(
        attempt / "outputs/original-test-summary.yaml",
        {
            "schema_version": 1,
            "status": "SUCCEEDED",
            "summary": "原插件测试成功。",
            "source_zip_sha256": SOURCE_SHA256,
            "test_command": (
                "mvn verify -Dconnector.plugin.zip=/tmp/source.zip "
                "-Dconnector.runtime.profile=original"
            ),
            "runtime": {
                "profile": "original",
                **original_runtime,
                "evidence": ["evidence/environment/runtime.yaml"],
            },
            "plugin": {
                "discovered": True,
                "connector_started": True,
                "task_started": True,
            },
            "scenario_counts": {
                "BASELINE_PASSED": 1,
                "NOT_APPLICABLE": len(DIMENSION_IDS) - 1,
                "ORIGINAL_FAILED": 0,
                "BLOCKED": 0,
            },
            "issues": [],
        },
    )
    return attempt


def test_valid_evaluate_attempt_passes_contract(tmp_path: Path) -> None:
    outcome = validate_evaluate_attempt(_valid_attempt(tmp_path), SOURCE_SHA256)

    assert outcome.status == "SUCCEEDED"
    assert outcome.issues == []


def test_metrics_analysis_is_required(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path)
    (attempt / "outputs/analysis/metrics-analysis.md").unlink()

    with pytest.raises(EvaluateContractError, match="metrics-analysis.md"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_metrics_analysis_cannot_be_blank(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path)
    (attempt / "outputs/analysis/metrics-analysis.md").write_text("\n", encoding="utf-8")

    with pytest.raises(EvaluateContractError, match="不得为空"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_metrics_analysis_requires_scenario_section(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path)
    metrics_path = attempt / "outputs/analysis/metrics-analysis.md"
    metrics_path.write_text("# 指标分析\n## 指标清单\n", encoding="utf-8")

    with pytest.raises(EvaluateContractError, match="场景变化与问题诊断"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_metrics_analysis_requires_evidence_reference(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path)
    metrics_path = attempt / "outputs/analysis/metrics-analysis.md"
    metrics_path.write_text(
        "# 指标分析\n"
        "## 指标清单\n无。\n"
        "## 暴露方式\n未发现。\n"
        "## 场景变化与问题诊断\n未验证。\n"
        "## 证据与限制\n暂无。\n",
        encoding="utf-8",
    )

    with pytest.raises(EvaluateContractError, match="evidence/"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_confluent_original_uses_cp_kafka_connect_796(tmp_path: Path) -> None:
    outcome = validate_evaluate_attempt(
        _valid_attempt(tmp_path, package_origin="confluent"), SOURCE_SHA256
    )

    assert outcome.status == "SUCCEEDED"


def test_confluent_original_rejects_wrong_connect_image(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path, package_origin="confluent")
    contract_path = attempt / "outputs/e2e-tests/test-contract.yaml"
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    contract["runtime_profiles"]["original"]["image"] = "apache/kafka:3.9.1"
    _write_yaml(contract_path, contract)

    with pytest.raises(EvaluateContractError, match="cp-kafka-connect:7.9.6"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_rewritten_runtime_must_remain_kafka_connect_391(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path, package_origin="confluent")
    contract_path = attempt / "outputs/e2e-tests/test-contract.yaml"
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    contract["runtime_profiles"]["rewritten"]["kafka_connect_version"] = "4.0.0"
    _write_yaml(contract_path, contract)

    with pytest.raises(EvaluateContractError, match="rewritten runtime kafka_connect_version"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_unknown_origin_can_commit_needs_human(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path, package_origin="unknown")
    catalog_path = attempt / "outputs/scenario-catalog.yaml"
    catalog = yaml.safe_load(catalog_path.read_text(encoding="utf-8"))
    catalog["scenarios"][0].update(
        {
            "status": "BLOCKED",
            "evidence": [],
            "blocker": {
                "reason": "发行元数据冲突，无法确定原包运行时。",
                "disposition": "NEEDS_HUMAN",
            },
        }
    )
    _write_yaml(catalog_path, catalog)
    _write_yaml(
        attempt / "outputs/behavior-baseline.yaml",
        {"schema_version": 1, "source_zip_sha256": SOURCE_SHA256, "scenarios": []},
    )
    summary_path = attempt / "outputs/original-test-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary.update(
        {
            "status": "NEEDS_HUMAN",
            "summary": "原始 ZIP 的发行来源需要人工确认。",
            "plugin": {
                "discovered": False,
                "connector_started": False,
                "task_started": False,
            },
            "scenario_counts": {
                "BASELINE_PASSED": 0,
                "NOT_APPLICABLE": len(DIMENSION_IDS) - 1,
                "ORIGINAL_FAILED": 0,
                "BLOCKED": 1,
            },
            "issues": [
                {
                    "id": "EVALUATE-ORIGIN-001",
                    "category": "package_origin",
                    "summary": "无法确定原始 ZIP 的发行来源。",
                }
            ],
        }
    )
    _write_yaml(summary_path, summary)

    outcome = validate_evaluate_attempt(attempt, SOURCE_SHA256)

    assert outcome.status == "NEEDS_HUMAN"


def test_blocked_scenario_cannot_be_committed_as_success(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path)
    catalog_path = attempt / "outputs/scenario-catalog.yaml"
    catalog = yaml.safe_load(catalog_path.read_text(encoding="utf-8"))
    catalog["scenarios"][1].update(
        {
            "status": "BLOCKED",
            "evidence": [],
            "blocker": {"reason": "缺少凭据。", "disposition": "NEEDS_HUMAN"},
        }
    )
    _write_yaml(catalog_path, catalog)
    summary_path = attempt / "outputs/original-test-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary["scenario_counts"]["NOT_APPLICABLE"] -= 1
    summary["scenario_counts"]["BLOCKED"] = 1
    _write_yaml(summary_path, summary)

    with pytest.raises(EvaluateContractError, match="BLOCKED"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_baseline_rejects_non_passing_scenario(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path)
    baseline_path = attempt / "outputs/behavior-baseline.yaml"
    baseline = yaml.safe_load(baseline_path.read_text(encoding="utf-8"))
    non_passing = dict(baseline["scenarios"][0])
    non_passing["scenario_id"] = "task_assignment-not-applicable"
    baseline["scenarios"].append(non_passing)
    _write_yaml(baseline_path, baseline)

    with pytest.raises(EvaluateContractError, match="BASELINE_PASSED"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_success_requires_original_task_to_start(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path)
    summary_path = attempt / "outputs/original-test-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary["plugin"]["task_started"] = False
    _write_yaml(summary_path, summary)

    with pytest.raises(EvaluateContractError, match="成功启动"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_evaluate_attempt_rejects_persisted_zip(tmp_path: Path) -> None:
    attempt = _valid_attempt(tmp_path)
    (attempt / "evidence/source.zip").write_bytes(b"source")

    with pytest.raises(EvaluateContractError, match="不得持久化原始二进制"):
        validate_evaluate_attempt(attempt, SOURCE_SHA256)


def test_build_result_commits_valid_attempt(tmp_path: Path) -> None:
    work_root = tmp_path / "work-items"
    core = HarnessCore(work_root)
    source_path = tmp_path / "source.zip"
    source_path.write_bytes(b"source")
    item, _ = core.create_or_locate_work_item(
        "demo",
        DownloadResult(
            requested_uri="https://example.test/demo.zip",
            resolved_uri="https://example.test/demo.zip",
            status_code=200,
            content_type="application/zip",
            etag=None,
            last_modified=None,
            size_bytes=source_path.stat().st_size,
            sha256=SOURCE_SHA256,
            temporary_path=source_path,
        ),
    )
    init_task = core.prepare_attempt(item.work_item_id, "init")
    init_dir = core.paths.attempt_dir(item.work_item_id, "init", init_task.attempt_id)
    (init_dir / "report.md").write_text("# Init\n", encoding="utf-8")
    core.commit_result(
        Result(
            work_item_id=item.work_item_id,
            attempt_id=init_task.attempt_id,
            stage="init",
            status=ResultStatus.SUCCEEDED,
            started_at=utc_now(),
            finished_at=utc_now(),
            summary="初始化成功。",
        )
    )
    evaluate_task = core.prepare_attempt(item.work_item_id, "evaluate")
    evaluate_dir = core.paths.attempt_dir(
        item.work_item_id, "evaluate", evaluate_task.attempt_id
    )
    fixture_attempt = _valid_attempt(tmp_path / "fixture")
    shutil.copytree(fixture_attempt / "outputs", evaluate_dir / "outputs", dirs_exist_ok=True)
    shutil.copytree(fixture_attempt / "evidence", evaluate_dir / "evidence", dirs_exist_ok=True)
    shutil.copy2(fixture_attempt / "report.md", evaluate_dir / "report.md")

    result = core.commit_result(build_result(core, item.work_item_id, evaluate_task.attempt_id))

    assert result.status == ResultStatus.SUCCEEDED
    pipeline = core.load_pipeline(item.work_item_id)
    assert pipeline.stages["evaluate"].latest_successful_attempt == evaluate_task.attempt_id
