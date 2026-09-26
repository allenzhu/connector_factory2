from __future__ import annotations

import hashlib
import sys
from pathlib import Path

import pytest
import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
MAGIC_SCRIPTS = REPOSITORY_ROOT / "skills/connector-magic/scripts"
sys.path.insert(0, str(MAGIC_SCRIPTS))

from magic_contract import (  # noqa: E402
    MagicContractError,
    validate_magic_attempt,
)
from harness_core.fingerprinting import fingerprint_project  # noqa: E402


SOURCE_SHA256 = "a" * 64


def _write_yaml(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(value, sort_keys=False, allow_unicode=True), encoding="utf-8")


def _fixture(tmp_path: Path) -> tuple[Path, Path, Path]:
    attempt = tmp_path / "magic-0001"
    project = tmp_path / "project" / "demo"
    baseline = tmp_path / "evaluate-0001" / "outputs" / "behavior-baseline.yaml"

    (attempt / "outputs/analysis").mkdir(parents=True)
    (attempt / "evidence/static").mkdir(parents=True)
    (attempt / "evidence/decompilation").mkdir(parents=True)
    (attempt / "evidence/dependencies").mkdir(parents=True)
    (attempt / "evidence/compatibility").mkdir(parents=True)
    (attempt / "evidence/build").mkdir(parents=True)
    (attempt / "evidence/e2e").mkdir(parents=True)
    (project / "source/src/main/java/io/automq/demo").mkdir(parents=True)
    (project / "distribution").mkdir()
    (project / "e2e-tests/src/test/java/demo").mkdir(parents=True)

    (attempt / "report.md").write_text("# Magic\n", encoding="utf-8")
    for relative in (
        "static/components.txt",
        "decompilation/demo.txt",
        "dependencies/demo.txt",
        "compatibility/entries.txt",
        "build/maven.log",
        "e2e/migration.txt",
    ):
        (attempt / "evidence" / relative).write_text("evidence\n", encoding="utf-8")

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
    (project / "e2e-tests/test-contract.yaml").write_text(
        yaml.safe_dump(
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
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    _write_yaml(
        baseline,
        {
            "schema_version": 1,
            "source_zip_sha256": SOURCE_SHA256,
            "scenarios": [{"scenario_id": "basic"}],
        },
    )
    _write_yaml(
        baseline.parent / "analysis/connectors.yaml",
        {
            "schema_version": 1,
            "package_origin": {"type": "open_source"},
        },
    )
    _write_yaml(
        attempt / "outputs/analysis/component-map.yaml",
        {
            "schema_version": 1,
            "components": [
                {
                    "archive_path": "lib/demo-plugin.jar",
                    "classification": "plugin_owned",
                    "source_module": "source",
                    "rationale": "插件入口和 ServiceLoader 均指向该组件。",
                    "evidence": ["evidence/static/components.txt"],
                },
                {
                    "archive_path": "lib/kafka-clients.jar",
                    "classification": "connect_provided",
                    "action": "provided",
                    "rationale": "由 Kafka Connect worker 提供。",
                    "evidence": ["evidence/static/components.txt"],
                },
            ],
        },
    )
    _write_yaml(
        attempt / "outputs/analysis/decompilation.yaml",
        {
            "schema_version": 1,
            "tool": {"name": "fixture-decompiler", "command": "fixture-decompiler"},
            "classes": [
                {
                    "original_class": "io.confluent.demo.Demo",
                    "source_path": "source/src/main/java/io/automq/demo/Demo.java",
                    "status": "recovered",
                    "evidence": ["evidence/decompilation/demo.txt"],
                }
            ],
            "source_recovery_complete": True,
            "unresolved_classes": [],
        },
    )
    _write_yaml(
        attempt / "outputs/analysis/dependencies.yaml",
        {
            "schema_version": 1,
            "dependencies": [
                {
                    "archive_path": "lib/kafka-clients.jar",
                    "classification": "connect_provided",
                    "action": "provided",
                    "rationale": "worker runtime dependency",
                    "evidence": ["evidence/dependencies/demo.txt"],
                }
            ],
            "unresolved": [],
        },
    )
    _write_yaml(
        attempt / "outputs/analysis/compatibility.yaml",
        {
            "schema_version": 1,
            "entrypoints": [
                {
                    "original_class": "io.confluent.demo.Demo",
                    "implementation_class": "io.automq.demo.Demo",
                    "type": "source",
                    "verified": True,
                }
            ],
            "package_migration": {
                "original_prefix": "io.confluent.demo",
                "rewritten_prefix": "io.automq.demo",
                "mappings": [
                    {"from": "io.confluent.demo", "to": "io.automq.demo"}
                ],
            },
            "dynamic_references": [],
            "breaking_changes": [],
            "unresolved": [],
        },
    )
    _write_yaml(
        attempt / "outputs/project-manifest.yaml",
        {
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
    )
    _write_yaml(
        attempt / "outputs/e2e-migration.yaml",
        {
            "schema_version": 1,
            "status": "COMPLETE",
            "evaluate_attempt": "evaluate-0001",
            "source_zip_sha256": SOURCE_SHA256,
            "baseline_scenario_ids": ["basic"],
            "copied_paths": [
                "e2e-tests/pom.xml",
                "e2e-tests/src/test/java/demo/DemoTest.java",
            ],
            "test_contract": "e2e-tests/test-contract.yaml",
            "evidence": ["evidence/e2e/migration.txt"],
        },
    )
    _write_yaml(
        attempt / "outputs/build-summary.yaml",
        {
            "schema_version": 1,
            "status": "SUCCEEDED",
            "command": "mvn -B clean package -DskipTests",
            "exit_code": 0,
            "cleaned": True,
            "distribution_zip": {
                "path": "distribution/target/demo-1.0.0.zip",
                "retained": False,
            },
            "evidence": ["evidence/build/maven.log"],
        },
    )

    fingerprint = fingerprint_project(project)
    _write_yaml(
        attempt / "outputs/magic-summary.yaml",
        {
            "schema_version": 1,
            "status": "SUCCEEDED",
            "summary": "源码恢复、依赖收敛和工程构建均已完成。",
            "source_zip_sha256": SOURCE_SHA256,
            "evaluate_attempt": "evaluate-0001",
            "project_root": "project/demo",
            "project_fingerprint": fingerprint,
            "key_findings": ["实现已迁移到 io.automq.demo。"],
            "issues": [],
        },
    )
    (attempt / "outputs/project-fingerprint.txt").write_text(f"{fingerprint}\n", encoding="ascii")
    return attempt, project, baseline


def _validate(attempt: Path, project: Path, baseline: Path):
    return validate_magic_attempt(
        attempt_dir=attempt,
        expected_sha256=SOURCE_SHA256,
        project_root=project,
        expected_evaluate_attempt="evaluate-0001",
        evaluate_baseline_path=baseline,
        expected_project_relative="project/demo",
    )


def test_valid_magic_attempt_passes_contract(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)

    outcome = _validate(attempt, project, baseline)

    assert outcome.status == "SUCCEEDED"
    assert outcome.issues == []
    assert len(outcome.project_fingerprint) == 64


def test_unresolved_dependency_must_not_be_marked_success(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    dependency_path = attempt / "outputs/analysis/dependencies.yaml"
    dependency = yaml.safe_load(dependency_path.read_text(encoding="utf-8"))
    dependency["unresolved"] = ["lib/private.jar"]
    _write_yaml(dependency_path, dependency)

    with pytest.raises(MagicContractError, match="不得存在未解析依赖"):
        _validate(attempt, project, baseline)


def test_unknown_component_must_not_be_marked_success(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component["components"].append(
        {
            "archive_path": "lib/unidentified.jar",
            "classification": "unknown",
            "blocker": "无法确认来源",
            "rationale": "没有足够元数据。",
            "evidence": ["evidence/static/components.txt"],
        }
    )
    _write_yaml(component_path, component)

    with pytest.raises(MagicContractError, match="未知或未处置组件"):
        _validate(attempt, project, baseline)


def test_unresolved_class_list_must_match_class_records(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][0]["status"] = "unresolved"
    decompilation["classes"][0].pop("source_path")
    _write_yaml(decompilation_path, decompilation)

    with pytest.raises(MagicContractError, match="unresolved 项"):
        _validate(attempt, project, baseline)


def test_needs_human_with_structured_issue_is_accepted(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    summary_path = attempt / "outputs/magic-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary.update(
        {
            "status": "NEEDS_HUMAN",
            "summary": "一个私有依赖需要人工确认。",
            "issues": [
                {
                    "id": "MAGIC-DEPENDENCY-001",
                    "category": "dependency_resolution",
                    "summary": "无法确认私有依赖的公开坐标。",
                    "evidence": ["evidence/dependencies/demo.txt"],
                }
            ],
        }
    )
    _write_yaml(summary_path, summary)
    dependency_path = attempt / "outputs/analysis/dependencies.yaml"
    dependency = yaml.safe_load(dependency_path.read_text(encoding="utf-8"))
    dependency["unresolved"] = ["lib/private.jar"]
    _write_yaml(dependency_path, dependency)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["status"] = "NEEDS_HUMAN"
    build["exit_code"] = 1
    _write_yaml(build_path, build)

    outcome = _validate(attempt, project, baseline)

    assert outcome.status == "NEEDS_HUMAN"
    assert outcome.issues[0]["id"] == "MAGIC-DEPENDENCY-001"


def test_baseline_scenario_loss_is_rejected(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    migration_path = attempt / "outputs/e2e-migration.yaml"
    migration = yaml.safe_load(migration_path.read_text(encoding="utf-8"))
    migration["baseline_scenario_ids"] = []
    _write_yaml(migration_path, migration)

    with pytest.raises(MagicContractError, match="baseline_scenario_ids"):
        _validate(attempt, project, baseline)


def test_project_fingerprint_detects_source_changes(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "source/src/main/java/io/automq/demo/Demo.java"
    source.write_text("package io.automq.demo;\nclass Demo { int changed; }\n", encoding="utf-8")

    with pytest.raises(MagicContractError, match="project-fingerprint.txt"):
        _validate(attempt, project, baseline)


def test_project_target_and_binaries_are_rejected(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    (project / "source/target/classes").mkdir(parents=True)

    with pytest.raises(MagicContractError, match="target"):
        _validate(attempt, project, baseline)
