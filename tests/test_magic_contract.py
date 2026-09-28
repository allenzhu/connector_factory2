from __future__ import annotations

import hashlib
import shutil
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
    (project / "demo-plugin/src/main/java/io/automq/demo").mkdir(parents=True)
    (project / "private-tools/src/main/java/io/automq/common").mkdir(parents=True)
    (project / "distribution").mkdir()
    (project / "e2e-tests/src/test/java/demo").mkdir(parents=True)

    (attempt / "report.md").write_text("# Magic\n", encoding="utf-8")
    for relative in (
        "static/components.txt",
        "decompilation/demo.txt",
        "decompilation/private-tools.txt",
        "dependencies/demo.txt",
        "dependencies/private-tools.txt",
        "dependencies/private-tools-usage.txt",
        "dependencies/private-tools-resolution.txt",
        "compatibility/entries.txt",
        "build/maven.log",
        "build/distribution-contents.txt",
        "e2e/migration.txt",
    ):
        (attempt / "evidence" / relative).write_text("evidence\n", encoding="utf-8")

    (project / "pom.xml").write_text(
        """<project>
  <groupId>io.automq.connectors</groupId>
  <artifactId>demo-parent</artifactId>
  <version>1.0.0</version>
  <packaging>pom</packaging>
  <modules>
    <module>demo-plugin</module>
    <module>private-tools</module>
    <module>distribution</module>
    <module>e2e-tests</module>
  </modules>
</project>
""",
        encoding="utf-8",
    )
    (project / "demo-plugin/pom.xml").write_text(
        (
            "<project><groupId>io.automq.connectors</groupId>"
            "<artifactId>demo-plugin</artifactId><version>1.0.0</version></project>\n"
        ),
        encoding="utf-8",
    )
    (project / "demo-plugin/src/main/java/io/automq/demo/Demo.java").write_text(
        "package io.automq.demo;\nclass Demo {}\n", encoding="utf-8"
    )
    (project / "private-tools/pom.xml").write_text(
        (
            "<project><groupId>io.automq.connectors</groupId>"
            "<artifactId>private-tools</artifactId><version>1.0.0</version></project>\n"
        ),
        encoding="utf-8",
    )
    (project / "private-tools/src/main/java/io/automq/common/PrivateTool.java").write_text(
        "package io.automq.common;\nclass PrivateTool {}\n", encoding="utf-8"
    )
    (project / "distribution/pom.xml").write_text(
        """<project>
  <groupId>io.automq.connectors</groupId>
  <artifactId>distribution</artifactId>
  <version>1.0.0</version>
  <dependencies>
    <dependency>
      <groupId>io.automq.connectors</groupId><artifactId>demo-plugin</artifactId>
      <version>1.0.0</version>
    </dependency>
    <dependency>
      <groupId>io.automq.connectors</groupId><artifactId>private-tools</artifactId>
      <version>1.0.0</version>
    </dependency>
  </dependencies>
</project>
""",
        encoding="utf-8",
    )
    (project / "e2e-tests/pom.xml").write_text(
        (
            "<project><groupId>io.automq.connectors</groupId>"
            "<artifactId>e2e-tests</artifactId><version>1.0.0</version></project>\n"
        ),
        encoding="utf-8",
    )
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
        baseline.parent / "component-inventory.yaml",
        {
            "schema_version": 1,
            "archive_sha256": SOURCE_SHA256,
            "components": [
                {
                    "path": "lib/demo-plugin-1.0.0.jar",
                    "kind": "nested-jar",
                    "pom_properties": [
                        {"artifactId": "demo-plugin", "version": "1.0.0"}
                    ],
                },
                {
                    "path": "lib/private-tools-1.0.0.jar",
                    "kind": "nested-jar",
                    "pom_properties": [
                        {"artifactId": "private-tools", "version": "1.0.0"}
                    ],
                },
                {
                    "path": "lib/kafka-clients.jar",
                    "kind": "nested-jar",
                    "pom_properties": [{"artifactId": "kafka-clients"}],
                },
                {
                    "path": "lib/public-lib-1.0.0.jar",
                    "kind": "nested-jar",
                    "pom_properties": [
                        {"artifactId": "public-lib", "version": "1.0.0"}
                    ],
                },
            ],
        },
    )
    _write_yaml(
        baseline.parent / "analysis/connectors.yaml",
        {
            "schema_version": 1,
            "package_origin": {"type": "open_source"},
            "connectors": [
                {
                    "class": "io.confluent.demo.Demo",
                    "type": "source",
                }
            ],
        },
    )
    _write_yaml(
        baseline.parent / "analysis/dependencies.yaml",
        {
            "schema_version": 1,
            "dependencies": [
                {
                    "archive_path": "lib/demo-plugin-1.0.0.jar",
                    "classification": "plugin_owned",
                },
                {
                    "archive_path": "lib/private-tools-1.0.0.jar",
                    "classification": "non_public_dependency",
                },
            ],
        },
    )
    _write_yaml(
        baseline.parent / "analysis/dynamic-loading.yaml",
        {
            "schema_version": 1,
            "service_loaders": [],
            "reflection_sites": [],
            "class_name_configs": [],
            "manifest_entries": [],
            "resource_files": [],
        },
    )
    _write_yaml(
        baseline.parent / "scenario-catalog.yaml",
        {
            "schema_version": 1,
            "scenarios": [
                {
                    "id": "basic",
                    "status": "BASELINE_PASSED",
                    "test_source": (
                        "outputs/e2e-tests/src/test/java/demo/DemoTest.java"
                    ),
                }
            ],
        },
    )
    _write_yaml(
        attempt / "outputs/analysis/component-map.yaml",
        {
            "schema_version": 1,
            "components": [
                {
                    "archive_path": "lib/demo-plugin-1.0.0.jar",
                    "classification": "plugin_owned",
                    "source_module": "demo-plugin",
                    "rationale": "插件入口和 ServiceLoader 均指向该组件。",
                    "evidence": ["evidence/static/components.txt"],
                },
                {
                    "archive_path": "lib/private-tools-1.0.0.jar",
                    "classification": "private_rewritten",
                    "source_module": "private-tools",
                    "rationale": "保留的插件代码仍使用该通用私有工具。",
                    "evidence": ["evidence/static/components.txt"],
                },
                {
                    "archive_path": "lib/kafka-clients.jar",
                    "classification": "connect_provided",
                    "rationale": "由 Kafka Connect worker 提供。",
                    "evidence": ["evidence/static/components.txt"],
                },
                {
                    "archive_path": "lib/public-lib-1.0.0.jar",
                    "classification": "public_dependency",
                    "coordinates": "org.example:public-lib:1.0.0",
                    "public_resolution": {
                        "status": "available",
                        "repository": "maven_central",
                        "evidence": ["evidence/dependencies/demo.txt"],
                    },
                    "rationale": "已从 Maven Central 解析。",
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
                    "archive_path": "lib/demo-plugin-1.0.0.jar",
                    "original_class": "io.confluent.demo.Demo",
                    "source_module": "demo-plugin",
                    "source_path": "demo-plugin/src/main/java/io/automq/demo/Demo.java",
                    "status": "recovered",
                    "evidence": ["evidence/decompilation/demo.txt"],
                },
                {
                    "archive_path": "lib/private-tools-1.0.0.jar",
                    "original_class": "io.confluent.common.PrivateTool",
                    "source_module": "private-tools",
                    "source_path": (
                        "private-tools/src/main/java/io/automq/common/PrivateTool.java"
                    ),
                    "status": "recovered",
                    "evidence": ["evidence/decompilation/private-tools.txt"],
                },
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
                    "rationale": "worker runtime dependency",
                    "evidence": ["evidence/dependencies/demo.txt"],
                },
                {
                    "archive_path": "lib/private-tools-1.0.0.jar",
                    "classification": "private_rewritten",
                    "source_module": "private-tools",
                    "usage": {
                        "evidence": ["evidence/dependencies/private-tools-usage.txt"],
                    },
                    "public_resolution": {
                        "status": "unavailable",
                        "repositories": ["maven_central", "confluent_public"],
                        "evidence": [
                            "evidence/dependencies/private-tools-resolution.txt"
                        ],
                    },
                    "rationale": "保留代码仍使用，且公共仓库均无法解析。",
                    "evidence": ["evidence/dependencies/private-tools.txt"],
                },
                {
                    "archive_path": "lib/public-lib-1.0.0.jar",
                    "classification": "public_dependency",
                    "coordinates": "org.example:public-lib:1.0.0",
                    "public_resolution": {
                        "status": "available",
                        "repository": "maven_central",
                        "evidence": ["evidence/dependencies/demo.txt"],
                    },
                    "rationale": "已从 Maven Central 解析。",
                    "evidence": ["evidence/dependencies/demo.txt"],
                },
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
                    {
                        "from": "io.confluent.demo",
                        "to": "io.automq.demo",
                        "source_module": "demo-plugin",
                        "classification": "plugin_owned",
                        "verified": True,
                    },
                    {
                        "from": "io.confluent.common",
                        "to": "io.automq.common",
                        "source_module": "private-tools",
                        "classification": "private_rewritten",
                        "verified": True,
                    },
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
                {
                    "name": "demo-plugin",
                    "path": "demo-plugin",
                    "kind": "source",
                    "source_jar": "lib/demo-plugin-1.0.0.jar",
                },
                {
                    "name": "private-tools",
                    "path": "private-tools",
                    "kind": "source",
                    "source_jar": "lib/private-tools-1.0.0.jar",
                },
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
            "scenario_migrations": [
                {
                    "scenario_id": "basic",
                    "evaluate_test_source": (
                        "outputs/e2e-tests/src/test/java/demo/DemoTest.java"
                    ),
                    "migrated_test_source": (
                        "e2e-tests/src/test/java/demo/DemoTest.java"
                    ),
                    "adaptations": ["将测试入口更新为迁移后的实现类。"],
                    "evidence": ["evidence/e2e/migration.txt"],
                }
            ],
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
                "included_source_modules": ["demo-plugin", "private-tools"],
                "contents_evidence": ["evidence/build/distribution-contents.txt"],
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
        evaluate_connectors_path=baseline.parent / "analysis/connectors.yaml",
        evaluate_dependencies_path=baseline.parent / "analysis/dependencies.yaml",
        evaluate_dynamic_loading_path=(
            baseline.parent / "analysis/dynamic-loading.yaml"
        ),
        evaluate_scenario_catalog_path=baseline.parent / "scenario-catalog.yaml",
        component_inventory_path=baseline.parent / "component-inventory.yaml",
        expected_project_relative="project/demo",
    )


def _refresh_fingerprint(attempt: Path, project: Path) -> None:
    fingerprint = fingerprint_project(project)
    summary_path = attempt / "outputs/magic-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary["project_fingerprint"] = fingerprint
    _write_yaml(summary_path, summary)
    (attempt / "outputs/project-fingerprint.txt").write_text(
        f"{fingerprint}\n", encoding="ascii"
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
    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["components"].append(
        {
            "path": "lib/unidentified.jar",
            "kind": "nested-jar",
            "pom_properties": [],
        }
    )
    _write_yaml(inventory_path, inventory)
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


def test_missing_scenario_migrations_is_rejected(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    migration_path = attempt / "outputs/e2e-migration.yaml"
    migration = yaml.safe_load(migration_path.read_text(encoding="utf-8"))
    migration.pop("scenario_migrations")
    _write_yaml(migration_path, migration)

    with pytest.raises(MagicContractError, match="scenario_migrations"):
        _validate(attempt, project, baseline)


def test_migrated_test_source_must_belong_to_e2e_module(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    migration_path = attempt / "outputs/e2e-migration.yaml"
    migration = yaml.safe_load(migration_path.read_text(encoding="utf-8"))
    migration["scenario_migrations"][0]["migrated_test_source"] = (
        "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    )
    _write_yaml(migration_path, migration)

    with pytest.raises(MagicContractError, match="必须位于 e2e-tests module"):
        _validate(attempt, project, baseline)


def test_project_fingerprint_detects_source_changes(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text("package io.automq.demo;\nclass Demo { int changed; }\n", encoding="utf-8")

    with pytest.raises(MagicContractError, match="project-fingerprint.txt"):
        _validate(attempt, project, baseline)


def test_project_target_and_binaries_are_rejected(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    (project / "demo-plugin/target/classes").mkdir(parents=True)

    with pytest.raises(MagicContractError, match="target"):
        _validate(attempt, project, baseline)


def test_plugin_owned_jars_cannot_share_a_source_module(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["components"][1]["path"] = "other/demo-plugin-1.0.0.jar"
    inventory["components"][1]["pom_properties"] = [
        {"artifactId": "demo-plugin", "version": "1.0.0"}
    ]
    _write_yaml(inventory_path, inventory)
    evaluate_dependencies_path = baseline.parent / "analysis/dependencies.yaml"
    evaluate_dependencies = yaml.safe_load(
        evaluate_dependencies_path.read_text(encoding="utf-8")
    )
    evaluate_dependencies["dependencies"][1]["archive_path"] = (
        "other/demo-plugin-1.0.0.jar"
    )
    _write_yaml(evaluate_dependencies_path, evaluate_dependencies)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][1].update(
        {
            "archive_path": "other/demo-plugin-1.0.0.jar",
            "classification": "plugin_owned",
            "source_module": "demo-plugin",
        }
    )
    _write_yaml(component_path, component_map)

    with pytest.raises(MagicContractError, match="plugin_owned.*不得共用 source module"):
        _validate(attempt, project, baseline)


def test_small_private_rewrite_may_share_plugin_source_module(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    private_source = (
        project / "private-tools/src/main/java/io/automq/common/PrivateTool.java"
    )
    integrated_source = (
        project / "demo-plugin/src/main/java/io/automq/common/PrivateTool.java"
    )
    integrated_source.parent.mkdir(parents=True)
    integrated_source.write_text(
        private_source.read_text(encoding="utf-8"), encoding="utf-8"
    )
    shutil.rmtree(project / "private-tools")

    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "    <module>private-tools</module>\n", ""
        ),
        encoding="utf-8",
    )
    distribution_pom = project / "distribution/pom.xml"
    distribution_pom.write_text(
        distribution_pom.read_text(encoding="utf-8").replace(
            """    <dependency>
      <groupId>io.automq.connectors</groupId><artifactId>private-tools</artifactId>
      <version>1.0.0</version>
    </dependency>
""",
            "",
        ),
        encoding="utf-8",
    )

    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][1]["source_module"] = "demo-plugin"
    _write_yaml(component_path, component_map)

    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][1].update(
        {
            "source_module": "demo-plugin",
            "source_path": (
                "demo-plugin/src/main/java/io/automq/common/PrivateTool.java"
            ),
        }
    )
    _write_yaml(decompilation_path, decompilation)

    dependencies_path = attempt / "outputs/analysis/dependencies.yaml"
    dependencies = yaml.safe_load(dependencies_path.read_text(encoding="utf-8"))
    dependencies["dependencies"][1]["source_module"] = "demo-plugin"
    _write_yaml(dependencies_path, dependencies)

    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["package_migration"]["mappings"][1]["source_module"] = "demo-plugin"
    _write_yaml(compatibility_path, compatibility)

    manifest_path = attempt / "outputs/project-manifest.yaml"
    manifest = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    manifest["modules"] = [
        module for module in manifest["modules"] if module["name"] != "private-tools"
    ]
    _write_yaml(manifest_path, manifest)

    build_summary_path = attempt / "outputs/build-summary.yaml"
    build_summary = yaml.safe_load(build_summary_path.read_text(encoding="utf-8"))
    build_summary["distribution_zip"]["included_source_modules"] = ["demo-plugin"]
    _write_yaml(build_summary_path, build_summary)

    _refresh_fingerprint(attempt, project)
    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_shared_module_requires_a_recovery_record_for_each_source_jar(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][1]["source_module"] = "demo-plugin"
    _write_yaml(component_path, component_map)

    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"] = decompilation["classes"][:1]
    _write_yaml(decompilation_path, decompilation)

    with pytest.raises(MagicContractError, match="源码组件缺少 class 恢复记录"):
        _validate(attempt, project, baseline)


def test_source_module_name_must_follow_original_jar_identity(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][0]["source_module"] = "source"
    _write_yaml(component_path, component_map)

    with pytest.raises(MagicContractError, match="可靠 pom artifactId|JAR basename"):
        _validate(attempt, project, baseline)


def test_source_module_name_may_add_traceable_qualifier(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    qualified_name = "private-tools-secondary"
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][1]["source_module"] = qualified_name
    _write_yaml(component_path, component_map)
    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][1]["source_module"] = qualified_name
    _write_yaml(decompilation_path, decompilation)
    dependencies_path = attempt / "outputs/analysis/dependencies.yaml"
    dependencies = yaml.safe_load(dependencies_path.read_text(encoding="utf-8"))
    dependencies["dependencies"][1]["source_module"] = qualified_name
    _write_yaml(dependencies_path, dependencies)
    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["package_migration"]["mappings"][1]["source_module"] = qualified_name
    _write_yaml(compatibility_path, compatibility)
    manifest_path = attempt / "outputs/project-manifest.yaml"
    manifest = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    manifest["modules"][1]["name"] = qualified_name
    _write_yaml(manifest_path, manifest)
    build_summary_path = attempt / "outputs/build-summary.yaml"
    build_summary = yaml.safe_load(build_summary_path.read_text(encoding="utf-8"))
    build_summary["distribution_zip"]["included_source_modules"][1] = qualified_name
    _write_yaml(build_summary_path, build_summary)
    pom_path = project / "private-tools/pom.xml"
    pom_path.write_text(
        pom_path.read_text(encoding="utf-8").replace(
            "<artifactId>private-tools</artifactId>",
            f"<artifactId>{qualified_name}</artifactId>",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_source_module_must_reference_matching_original_jar(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    manifest_path = attempt / "outputs/project-manifest.yaml"
    manifest = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    manifest["modules"][0]["source_jar"] = "lib/another-plugin-1.0.0.jar"
    _write_yaml(manifest_path, manifest)

    with pytest.raises(MagicContractError, match="source_jar 未对应源码组件"):
        _validate(attempt, project, baseline)


def test_recovered_source_must_belong_to_declared_module(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    foreign_source = project / "demo-plugin/generated/PrivateTool.java"
    foreign_source.parent.mkdir(parents=True)
    foreign_source.write_text(
        "package io.automq.common;\nclass PrivateTool {}\n",
        encoding="utf-8",
    )
    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][1]["source_path"] = (
        "demo-plugin/generated/PrivateTool.java"
    )
    _write_yaml(decompilation_path, decompilation)
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="对应 source module 内"):
        _validate(attempt, project, baseline)


def test_private_rewrite_requires_public_resolution_evidence(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    dependency_path = attempt / "outputs/analysis/dependencies.yaml"
    dependencies = yaml.safe_load(dependency_path.read_text(encoding="utf-8"))
    dependencies["dependencies"][1].pop("public_resolution")
    _write_yaml(dependency_path, dependencies)

    with pytest.raises(MagicContractError, match="public_resolution 必须是映射"):
        _validate(attempt, project, baseline)


def test_public_dependency_requires_public_resolution_evidence(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][-1].pop("public_resolution")
    _write_yaml(component_path, component_map)

    with pytest.raises(MagicContractError, match="public_resolution 必须是映射"):
        _validate(attempt, project, baseline)


def test_confluent_private_rewrite_requires_automq_mapping(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["package_migration"]["mappings"] = compatibility[
        "package_migration"
    ]["mappings"][:1]
    _write_yaml(compatibility_path, compatibility)

    with pytest.raises(MagicContractError, match="io.confluent 源码缺少"):
        _validate(attempt, project, baseline)


def test_component_map_must_cover_evaluate_private_candidate(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"] = [
        component
        for component in component_map["components"]
        if component["archive_path"] != "lib/private-tools-1.0.0.jar"
    ]
    _write_yaml(component_path, component_map)

    with pytest.raises(MagicContractError, match="源码/私有候选 JAR"):
        _validate(attempt, project, baseline)


def test_component_map_may_omit_unconstrained_inventory_jars(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"] = component_map["components"][:2]
    _write_yaml(component_path, component_map)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_confluent_private_source_must_use_rewritten_java_package(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    private_source = (
        project / "private-tools/src/main/java/io/automq/common/PrivateTool.java"
    )
    private_source.write_text(
        "package io.confluent.common;\nclass PrivateTool {}\n",
        encoding="utf-8",
    )

    with pytest.raises(MagicContractError, match="Java package 未按 mapping 迁移"):
        _validate(attempt, project, baseline)


def test_non_confluent_private_source_may_be_repackaged(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][1]["original_class"] = "com.vendor.common.PrivateTool"
    _write_yaml(decompilation_path, decompilation)
    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["package_migration"]["mappings"][1]["from"] = "com.vendor.common"
    _write_yaml(compatibility_path, compatibility)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_source_modules_need_not_follow_a_fixed_reactor_layout(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    (project / "pom.xml").write_text(
        """<project>
  <groupId>io.automq.connectors</groupId>
  <artifactId>demo-parent</artifactId>
  <version>1.0.0</version>
  <packaging>pom</packaging>
  <modules>
    <module>demo-plugin</module>
    <module>distribution</module>
    <module>e2e-tests</module>
  </modules>
</project>
""",
        encoding="utf-8",
    )

    _refresh_fingerprint(attempt, project)
    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_source_module_may_include_handwritten_sources(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    extra_source = project / "private-tools/src/main/java/io/automq/common/Extra.java"
    extra_source.write_text(
        "package io.automq.common;\nclass Extra {}\n", encoding="utf-8"
    )

    _refresh_fingerprint(attempt, project)
    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_unlisted_production_source_must_not_keep_confluent_package(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    extra_source = (
        project
        / "private-tools/src/main/java/io/confluent/hidden/Extra.java"
    )
    extra_source.parent.mkdir(parents=True)
    extra_source.write_text(
        "package io.confluent.hidden;\nclass Extra {}\n", encoding="utf-8"
    )

    with pytest.raises(MagicContractError, match="必须迁移到 io.automq"):
        _validate(attempt, project, baseline)


def test_different_source_modules_may_recover_same_class_name(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    for module in ("demo-plugin", "private-tools"):
        source_path = project / module / "generated/com/example/Shared.java"
        source_path.parent.mkdir(parents=True, exist_ok=True)
        source_path.write_text(
            "package com.example;\nclass Shared {}\n",
            encoding="utf-8",
        )
        decompilation["classes"].append(
            {
                "archive_path": (
                    "lib/demo-plugin-1.0.0.jar"
                    if module == "demo-plugin"
                    else "lib/private-tools-1.0.0.jar"
                ),
                "original_class": "com.example.Shared",
                "source_module": module,
                "source_path": source_path.relative_to(project).as_posix(),
                "status": "recovered",
                "evidence": ["evidence/decompilation/demo.txt"],
            }
        )
    _write_yaml(decompilation_path, decompilation)
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_java_package_parser_ignores_comment_decoys(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    private_source = (
        project / "private-tools/src/main/java/io/automq/common/PrivateTool.java"
    )
    private_source.write_text(
        """/* package io.automq.common; */
package io.confluent.common;
class PrivateTool {}
""",
        encoding="utf-8",
    )

    with pytest.raises(MagicContractError, match="Java package 未按 mapping 迁移"):
        _validate(attempt, project, baseline)


def test_private_resources_must_not_reference_pre_migration_class(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    service_file = (
        project
        / "private-tools/src/main/resources/META-INF/services/com.example.PrivateTool"
    )
    service_file.parent.mkdir(parents=True)
    service_file.write_text("io.confluent.common.PrivateTool\n", encoding="utf-8")

    with pytest.raises(MagicContractError, match="迁移前的私有 package"):
        _validate(attempt, project, baseline)


def test_compatibility_may_record_unaffected_dynamic_reference(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["dynamic_references"] = [
        {
            "kind": "service_loader",
            "original": "META-INF/services/com.example.Provider",
            "rewritten": "META-INF/services/com.example.Provider",
            "verified": True,
        }
    ]
    _write_yaml(compatibility_path, compatibility)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_affected_evaluate_dynamic_item_requires_evaluate_reference(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    dynamic_loading_path = baseline.parent / "analysis/dynamic-loading.yaml"
    dynamic_loading = yaml.safe_load(
        dynamic_loading_path.read_text(encoding="utf-8")
    )
    dynamic_loading["service_loaders"] = [
        {
            "service": "org.apache.kafka.connect.connector.Connector",
            "providers": ["io.confluent.demo.Demo"],
        }
    ]
    _write_yaml(dynamic_loading_path, dynamic_loading)

    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["dynamic_references"] = [
        {
            "kind": "service_loader",
            "original": "io.confluent.demo.Demo",
            "rewritten": "io.automq.demo.Demo",
            "verified": True,
        }
    ]
    _write_yaml(compatibility_path, compatibility)

    with pytest.raises(
        MagicContractError,
        match=r"未覆盖受包迁移影响.*service_loaders\[0\]",
    ):
        _validate(attempt, project, baseline)


def test_dynamic_analysis_metadata_does_not_require_a_migration_record(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    dynamic_loading_path = baseline.parent / "analysis/dynamic-loading.yaml"
    dynamic_loading = yaml.safe_load(
        dynamic_loading_path.read_text(encoding="utf-8")
    )
    dynamic_loading["reflection_sites"] = [
        {
            "class": "io.confluent.demo.Demo",
            "mechanism": "Class.forName",
            "configuration_key": "provider.class",
            "evidence": ["evidence/static/io.confluent.demo.Demo.txt"],
        }
    ]
    _write_yaml(dynamic_loading_path, dynamic_loading)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_affected_evaluate_dynamic_item_may_be_referenced_and_migrated(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    dynamic_loading_path = baseline.parent / "analysis/dynamic-loading.yaml"
    dynamic_loading = yaml.safe_load(
        dynamic_loading_path.read_text(encoding="utf-8")
    )
    dynamic_loading["service_loaders"] = [
        {
            "service": "org.apache.kafka.connect.connector.Connector",
            "providers": ["io.confluent.demo.Demo"],
        }
    ]
    _write_yaml(dynamic_loading_path, dynamic_loading)

    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["dynamic_references"] = [
        {
            "kind": "service_loader",
            "original": "io.confluent.demo.Demo",
            "rewritten": "io.automq.demo.Demo",
            "evaluate_reference": "service_loaders[0]",
            "verified": True,
        }
    ]
    _write_yaml(compatibility_path, compatibility)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_compatibility_wrapper_status_is_rejected(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][0]["status"] = "compatibility_wrapper"
    _write_yaml(decompilation_path, decompilation)

    with pytest.raises(MagicContractError, match="decompilation status 无效"):
        _validate(attempt, project, baseline)


def test_entrypoint_must_use_rewritten_implementation_class(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["entrypoints"][0]["implementation_class"] = (
        "io.confluent.demo.Demo"
    )
    _write_yaml(compatibility_path, compatibility)

    with pytest.raises(MagicContractError, match="直接使用迁移后的实现类"):
        _validate(attempt, project, baseline)


def test_all_evaluated_entrypoints_must_be_migrated(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    connectors_path = baseline.parent / "analysis/connectors.yaml"
    connectors = yaml.safe_load(connectors_path.read_text(encoding="utf-8"))
    connectors["connectors"][0]["task_class"] = "io.confluent.demo.DemoTask"
    _write_yaml(connectors_path, connectors)

    with pytest.raises(MagicContractError, match="未覆盖全部 Evaluate Connector/Task"):
        _validate(attempt, project, baseline)


def test_entrypoint_implementation_must_have_recovered_source(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["entrypoints"][0]["implementation_class"] = (
        "io.automq.demo.DoesNotExist"
    )
    _write_yaml(compatibility_path, compatibility)

    with pytest.raises(MagicContractError, match="没有对应的恢复源码"):
        _validate(attempt, project, baseline)


def test_dynamic_reference_must_not_keep_migrated_package(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["dynamic_references"] = [
        {
            "kind": "reflection",
            "original": "io.confluent.common.PrivateTool",
            "rewritten": "io.confluent.common.PrivateTool",
            "verified": True,
        }
    ]
    _write_yaml(compatibility_path, compatibility)

    with pytest.raises(MagicContractError, match="仍引用旧 package"):
        _validate(attempt, project, baseline)


def test_dynamic_reference_must_use_corresponding_migrated_package(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["dynamic_references"] = [
        {
            "kind": "reflection",
            "original": "io.confluent.common.PrivateTool",
            "rewritten": "com.example.PrivateTool",
            "verified": True,
        }
    ]
    _write_yaml(compatibility_path, compatibility)

    with pytest.raises(MagicContractError, match="对应 package"):
        _validate(attempt, project, baseline)


def test_distribution_must_include_every_source_module(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_summary_path = attempt / "outputs/build-summary.yaml"
    build_summary = yaml.safe_load(build_summary_path.read_text(encoding="utf-8"))
    build_summary["distribution_zip"]["included_source_modules"] = ["demo-plugin"]
    _write_yaml(build_summary_path, build_summary)

    with pytest.raises(MagicContractError, match="包含全部 source module"):
        _validate(attempt, project, baseline)


def test_failed_build_may_omit_distribution_result(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_summary_path = attempt / "outputs/build-summary.yaml"
    build_summary = yaml.safe_load(build_summary_path.read_text(encoding="utf-8"))
    build_summary.update({"status": "FAILED", "exit_code": 1})
    build_summary.pop("distribution_zip")
    _write_yaml(build_summary_path, build_summary)
    summary_path = attempt / "outputs/magic-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary["status"] = "FAILED"
    summary["issues"] = [
        {"id": "MAGIC-BUILD-001", "category": "build", "summary": "构建失败。"}
    ]
    _write_yaml(summary_path, summary)

    assert _validate(attempt, project, baseline).status == "FAILED"


def test_source_component_system_path_dependency_is_rejected(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    (project / "demo-plugin/pom.xml").write_text(
        """<project>
  <groupId>io.automq.connectors</groupId>
  <artifactId>demo-plugin</artifactId>
  <version>1.0.0</version>
  <dependencies>
    <dependency>
      <artifactId>private-tools</artifactId>
      <scope>system</scope>
      <systemPath>/tmp/private-tools-1.0.0.jar</systemPath>
    </dependency>
  </dependencies>
</project>
""",
        encoding="utf-8",
    )

    with pytest.raises(MagicContractError, match="已源码化的原始 JAR"):
        _validate(attempt, project, baseline)


def test_unrelated_system_dependency_is_not_rejected(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    (project / "demo-plugin/pom.xml").write_text(
        """<project>
  <groupId>io.automq.connectors</groupId>
  <artifactId>demo-plugin</artifactId>
  <version>1.0.0</version>
  <dependencies>
    <dependency>
      <artifactId>local-runtime-library</artifactId>
      <scope>system</scope>
      <systemPath>/opt/runtime/local-runtime-library.jar</systemPath>
    </dependency>
  </dependencies>
</project>
""",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_inactive_profile_does_not_constrain_actual_build(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    (project / "demo-plugin/pom.xml").write_text(
        """<project>
  <groupId>io.automq.connectors</groupId>
  <artifactId>demo-plugin</artifactId>
  <version>1.0.0</version>
  <profiles>
    <profile>
      <id>private-binary</id>
      <dependencies>
        <dependency>
          <artifactId>private-tools</artifactId>
          <scope>system</scope>
          <systemPath>/tmp/private-tools-1.0.0.jar</systemPath>
        </dependency>
      </dependencies>
    </profile>
  </profiles>
</project>
""",
        encoding="utf-8",
    )

    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_e2e_system_dependency_does_not_constrain_production_modules(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    e2e_pom = project / "e2e-tests/pom.xml"
    e2e_pom.write_text(
        """<project>
  <artifactId>e2e-tests</artifactId>
  <dependencies>
    <dependency>
      <artifactId>local-test-fixture</artifactId>
      <scope>system</scope>
      <systemPath>/tmp/local-test-fixture.jar</systemPath>
    </dependency>
  </dependencies>
</project>
""",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_evaluate_private_candidate_may_be_reclassified_from_evidence(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][1]["classification"] = "plugin_owned"
    _write_yaml(component_path, component_map)
    dependencies_path = attempt / "outputs/analysis/dependencies.yaml"
    dependencies = yaml.safe_load(dependencies_path.read_text(encoding="utf-8"))
    dependencies["dependencies"] = []
    _write_yaml(dependencies_path, dependencies)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_component_map_may_use_unique_inventory_suffix(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][-1]["archive_path"] = "public-lib-1.0.0.jar"
    _write_yaml(component_path, component_map)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_embedded_dependency_pom_cannot_name_the_original_jar_module(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["components"][1]["pom_properties"].append(
        {"artifactId": "embedded-helper", "version": "9.0.0"}
    )
    _write_yaml(inventory_path, inventory)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][1].update(
        {"source_module": "embedded-helper", "artifact_id": "embedded-helper"}
    )
    _write_yaml(component_path, component_map)

    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][1]["source_module"] = "embedded-helper"
    _write_yaml(decompilation_path, decompilation)

    dependencies_path = attempt / "outputs/analysis/dependencies.yaml"
    dependencies = yaml.safe_load(dependencies_path.read_text(encoding="utf-8"))
    dependencies["dependencies"][1]["source_module"] = "embedded-helper"
    _write_yaml(dependencies_path, dependencies)

    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["package_migration"]["mappings"][1]["source_module"] = (
        "embedded-helper"
    )
    _write_yaml(compatibility_path, compatibility)

    manifest_path = attempt / "outputs/project-manifest.yaml"
    manifest = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    manifest["modules"][1]["name"] = "embedded-helper"
    _write_yaml(manifest_path, manifest)

    build_summary_path = attempt / "outputs/build-summary.yaml"
    build_summary = yaml.safe_load(build_summary_path.read_text(encoding="utf-8"))
    build_summary["distribution_zip"]["included_source_modules"][1] = "embedded-helper"
    _write_yaml(build_summary_path, build_summary)

    private_pom = project / "private-tools/pom.xml"
    private_pom.write_text(
        private_pom.read_text(encoding="utf-8").replace(
            "<artifactId>private-tools</artifactId>",
            "<artifactId>embedded-helper</artifactId>",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="必须按其原始 JAR 命名"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "consumer_source",
    [
        "package io.automq.demo;\nimport io.confluent.common.PrivateTool;\nclass Demo {}\n",
        (
            "package io.automq.demo;\nimport io.confluent.common.*;\n"
            "class Demo { PrivateTool tool; }\n"
        ),
    ],
    ids=["class-import", "wildcard-import"],
)
def test_private_rewrite_consumers_cannot_reference_old_package(
    tmp_path: Path, consumer_source: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(consumer_source, encoding="utf-8")

    with pytest.raises(MagicContractError, match="迁移前的私有 package"):
        _validate(attempt, project, baseline)


def test_private_rewrite_consumer_resources_cannot_reference_old_package(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    service_file = (
        project
        / "demo-plugin/src/main/resources/META-INF/services/com.example.PrivateTool"
    )
    service_file.parent.mkdir(parents=True)
    service_file.write_text("io.confluent.common.PrivateTool\n", encoding="utf-8")

    with pytest.raises(MagicContractError, match="迁移前的私有 package"):
        _validate(attempt, project, baseline)


def test_plugin_owned_consumer_resources_cannot_reference_old_package(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    service_file = (
        project
        / "private-tools/src/main/resources/META-INF/services/com.example.Plugin"
    )
    service_file.parent.mkdir(parents=True)
    service_file.write_text("io.confluent.demo.Demo\n", encoding="utf-8")

    with pytest.raises(MagicContractError, match="迁移前的私有 package"):
        _validate(attempt, project, baseline)


def test_distribution_resources_cannot_reference_old_entrypoint(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    service_file = (
        project
        / "distribution/src/main/resources/META-INF/services/"
        "org.apache.kafka.connect.connector.Connector"
    )
    service_file.parent.mkdir(parents=True)
    service_file.write_text("io.confluent.demo.Demo\n", encoding="utf-8")

    with pytest.raises(MagicContractError, match="迁移前的私有 package"):
        _validate(attempt, project, baseline)


def test_private_reference_scanner_ignores_java_comments(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        """package io.automq.demo;
// PublicApi remains supplied by io.confluent.common.
/* The runtime contract mentions io.confluent.common.PublicApi. */
class Demo {}
""",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_private_reference_scanner_keeps_reflection_strings(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        """package io.automq.demo;
class Demo {
  String url = "http://example.test";
  String className = "io.confluent.common.PrivateTool";
}
""",
        encoding="utf-8",
    )

    with pytest.raises(MagicContractError, match="迁移前的私有 package"):
        _validate(attempt, project, baseline)


def test_public_class_in_same_original_package_is_not_rewritten(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        """package io.automq.demo;
import io.confluent.common.PublicApi;
class Demo { PublicApi api; }
""",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_uncompiled_java_file_does_not_constrain_package_migration(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    note = project / "demo-plugin/notes/LegacyExample.java"
    note.parent.mkdir(parents=True)
    note.write_text(
        "package io.confluent.examples;\nclass LegacyExample {}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_custom_production_source_root_is_scanned(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    original_source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    custom_source = project / "demo-plugin/test/io/automq/demo/Demo.java"
    custom_source.parent.mkdir(parents=True)
    original_source.rename(custom_source)
    legacy_source = project / "demo-plugin/test/io/confluent/demo/Legacy.java"
    legacy_source.parent.mkdir(parents=True)
    legacy_source.write_text(
        "package io.confluent.demo;\nclass Legacy {}\n", encoding="utf-8"
    )
    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][0]["source_path"] = (
        "demo-plugin/test/io/automq/demo/Demo.java"
    )
    _write_yaml(decompilation_path, decompilation)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            "<build><sourceDirectory>test</sourceDirectory></build></project>",
        ),
        encoding="utf-8",
    )

    with pytest.raises(MagicContractError, match="必须迁移到 io.automq"):
        _validate(attempt, project, baseline)


def test_custom_production_resource_root_is_scanned(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    service_file = (
        project
        / "demo-plugin/runtime-config/META-INF/services/com.example.PrivateTool"
    )
    service_file.parent.mkdir(parents=True)
    service_file.write_text("io.confluent.common.PrivateTool\n", encoding="utf-8")
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            (
                "<build><resources><resource><directory>runtime-config</directory>"
                "</resource></resources></build></project>"
            ),
        ),
        encoding="utf-8",
    )

    with pytest.raises(MagicContractError, match="迁移前的私有 package"):
        _validate(attempt, project, baseline)


def test_source_module_may_use_custom_source_root(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    original_source = (
        project / "private-tools/src/main/java/io/automq/common/PrivateTool.java"
    )
    custom_source = (
        project / "private-tools/generated/main/io/automq/common/PrivateTool.java"
    )
    custom_source.parent.mkdir(parents=True)
    original_source.rename(custom_source)
    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][1]["source_path"] = (
        "private-tools/generated/main/io/automq/common/PrivateTool.java"
    )
    _write_yaml(decompilation_path, decompilation)
    source_pom = project / "private-tools/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            "<build><sourceDirectory>generated/main</sourceDirectory></build></project>",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)
    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_component_inventory_must_match_source_archive(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["archive_sha256"] = "b" * 64
    _write_yaml(inventory_path, inventory)

    with pytest.raises(MagicContractError, match="archive_sha256"):
        _validate(attempt, project, baseline)
