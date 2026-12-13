from __future__ import annotations

import hashlib
import shutil
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
MAGIC_SCRIPTS = REPOSITORY_ROOT / "skills/connector-magic/scripts"
sys.path.insert(0, str(MAGIC_SCRIPTS))

from magic_contract import (  # noqa: E402
    MagicContractError,
    _read_component_inventory,
    _maven_profile_property_is_active,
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
    shutil.copyfile(MAGIC_SCRIPTS.parent / "assets/LICENSE", project / "LICENSE")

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
        "build/openrewrite.log",
        "build/distribution-contents.txt",
        "e2e/migration.txt",
    ):
        (attempt / "evidence" / relative).write_text("evidence\n", encoding="utf-8")
    (attempt / "evidence/build/rewrite.yml").write_text(
        """type: specs.openrewrite.org/v1beta/style
name: io.automq.magic.MagicFormatting
displayName: Magic formatting
description: Conservative Java source normalization.
styleConfigs:
  - org.openrewrite.java.style.TabsAndIndentsStyle:
      useTabCharacter: false
      tabSize: 4
      indentSize: 4
      continuationIndent: 4
  - org.openrewrite.java.style.WrappingAndBracesStyle:
      hardWrapAt: 120
      extendsImplementsPermitsList:
        wrap: ChopIfTooLong
        alignWhenMultiline: false
      extendsImplementsPermitsKeyword:
        wrap: DoNotWrap
      chainedMethodCalls:
        wrap: ChopIfTooLong
        wrapFirstCall: false
        alignWhenMultiline: true
""",
        encoding="utf-8",
    )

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
            "source_normalization": {
                "status": "SUCCEEDED",
                "tool": "openrewrite",
                "version": "6.46.1",
                "recipes": [
                    "org.openrewrite.java.RemoveUnusedImports",
                    "org.openrewrite.java.format.AutoFormat",
                ],
                "styles": ["io.automq.magic.MagicFormatting"],
                "command": (
                    "mvn -B org.openrewrite.maven:rewrite-maven-plugin:6.46.1:runNoFork "
                    "-Drewrite.configLocation=rewrite.yml "
                    "-Drewrite.activeRecipes=org.openrewrite.java.RemoveUnusedImports,"
                    "org.openrewrite.java.format.AutoFormat "
                    "-Drewrite.activeStyles=io.automq.magic.MagicFormatting "
                    "-Drewrite.checkstyleDetectionEnabled=false "
                    "-Drewrite.failOnInvalidActiveRecipes=true "
                    "-Drewrite.skip=false"
                ),
                "exit_code": 0,
                "parse_failures": 0,
                "configuration_evidence": "evidence/build/rewrite.yml",
                "evidence": ["evidence/build/openrewrite.log"],
            },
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
        expected_project_version="1.0.0",
        project_dir=project.parent,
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


@pytest.mark.parametrize("license_name", [None, "license"])
def test_successful_magic_requires_root_license(
    tmp_path: Path, license_name: str | None
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    license_path = project / "LICENSE"
    original = license_path.read_bytes()
    license_path.unlink()
    if license_name is not None:
        (project / license_name).write_bytes(original)
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="工程根目录缺少 LICENSE"):
        _validate(attempt, project, baseline)


def test_successful_magic_requires_exact_license_content(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    license_path = project / "LICENSE"
    license_path.write_bytes(license_path.read_bytes() + b"\n")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="LICENSE.*逐字节一致"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize("residue", ["legacy/pom.xml", ".DS_Store"])
def test_project_workspace_must_only_contain_current_connector(
    tmp_path: Path,
    residue: str,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    residue_path = project.parent / residue
    residue_path.parent.mkdir(parents=True, exist_ok=True)
    residue_path.write_text("residue\n", encoding="utf-8")

    with pytest.raises(MagicContractError, match="不得保留其他内容"):
        _validate(attempt, project, baseline)


def test_project_workspace_rejects_symlink_residue(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    (project.parent / "legacy-link").symlink_to(project, target_is_directory=True)

    with pytest.raises(MagicContractError, match="不得保留其他内容"):
        _validate(attempt, project, baseline)


def test_project_manifest_version_must_match_work_item_version(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    manifest_path = attempt / "outputs/project-manifest.yaml"
    manifest = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    manifest["version"] = "2.0.0"
    _write_yaml(manifest_path, manifest)

    with pytest.raises(MagicContractError, match="Connector 版本不一致"):
        _validate(attempt, project, baseline)


def test_root_pom_version_must_match_project_manifest(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "<version>1.0.0</version>",
            "<version>9.9.9</version>",
            1,
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="根 POM version"):
        _validate(attempt, project, baseline)


def test_successful_magic_requires_openrewrite_normalization_record(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build.pop("source_normalization")
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="source_normalization"):
        _validate(attempt, project, baseline)


def test_non_success_magic_may_omit_normalization_record(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build.pop("source_normalization")
    _write_yaml(build_path, build)
    summary_path = attempt / "outputs/magic-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary["status"] = "NEEDS_HUMAN"
    summary["issues"] = [
        {
            "id": "MAGIC-FORMAT-001",
            "category": "source_normalization",
            "summary": "等待人工确认源码格式化边界。",
        }
    ]
    _write_yaml(summary_path, summary)

    assert _validate(attempt, project, baseline).status == "NEEDS_HUMAN"


def test_normalization_record_must_use_openrewrite(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["tool"] = "google-java-format"
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="tool 必须是 OpenRewrite"):
        _validate(attempt, project, baseline)


def test_normalization_record_must_not_enable_semantic_recipe(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["recipes"].append(
        "org.openrewrite.java.ChangeType"
    )
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="只能使用允许的 OpenRewrite"):
        _validate(attempt, project, baseline)


def test_normalization_rejects_custom_recipe_with_format_namespace(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["recipes"] = [
        "org.openrewrite.java.format.CustomSemanticRecipe"
    ]
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="只能使用允许的 OpenRewrite"):
        _validate(attempt, project, baseline)


def test_normalization_requires_autoformat_recipe(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    replacement = "org.openrewrite.java.format.RemoveTrailingWhitespace"
    build["source_normalization"]["recipes"] = [replacement]
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace("org.openrewrite.java.format.AutoFormat", replacement)
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="必须包含 OpenRewrite AutoFormat"):
        _validate(attempt, project, baseline)


def test_normalization_requires_remove_unused_imports_recipe(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["recipes"] = [
        "org.openrewrite.java.format.AutoFormat"
    ]
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace(
        "org.openrewrite.java.RemoveUnusedImports,",
        "",
    )
    _write_yaml(build_path, build)

    with pytest.raises(
        MagicContractError,
        match="必须包含 OpenRewrite RemoveUnusedImports",
    ):
        _validate(attempt, project, baseline)


def test_explicit_normalization_command_recipe_must_match_record(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace(
        (
            "-Drewrite.activeRecipes=org.openrewrite.java.RemoveUnusedImports,"
            "org.openrewrite.java.format.AutoFormat"
        ),
        "-Drewrite.activeRecipes=org.openrewrite.java.ChangeType",
    )
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="activeRecipes 必须与记录一致"):
        _validate(attempt, project, baseline)


def test_normalization_removes_unused_imports_before_autoformat(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["recipes"] = [
        "org.openrewrite.java.format.AutoFormat",
        "org.openrewrite.java.RemoveUnusedImports",
    ]
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace(
        (
            "org.openrewrite.java.RemoveUnusedImports,"
            "org.openrewrite.java.format.AutoFormat"
        ),
        (
            "org.openrewrite.java.format.AutoFormat,"
            "org.openrewrite.java.RemoveUnusedImports"
        ),
    )
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="先执行 RemoveUnusedImports"):
        _validate(attempt, project, baseline)


def test_normalization_rejects_duplicate_recipes(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["recipes"].append(
        "org.openrewrite.java.RemoveUnusedImports"
    )
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace(
        "org.openrewrite.java.format.AutoFormat",
        (
            "org.openrewrite.java.format.AutoFormat,"
            "org.openrewrite.java.RemoveUnusedImports"
        ),
    )
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="不得包含重复 recipe"):
        _validate(attempt, project, baseline)


def test_normalization_rejects_non_maven_openrewrite_cli(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] = "mod run ."
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="OpenRewrite Maven run goal"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize("command", ["true", "echo rewrite"])
def test_normalization_command_must_execute_openrewrite(
    tmp_path: Path, command: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] = command
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="OpenRewrite Maven run goal"):
        _validate(attempt, project, baseline)


def test_normalization_command_allows_separate_profile_option(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] += " -P optional"
    _write_yaml(build_path, build)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_normalization_command_plugin_version_must_match_record(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace("rewrite-maven-plugin:6.46.1", "rewrite-maven-plugin:6.45.0")
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="记录版本"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "version",
    ["latest.release", "RELEASE", "6.46.2-SNAPSHOT", "${rewrite.version}", "[6,7)"],
)
def test_normalization_requires_fixed_plugin_version(
    tmp_path: Path, version: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["version"] = version
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace("rewrite-maven-plugin:6.46.1", f"rewrite-maven-plugin:{version}")
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="固定版本"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "option",
    [
        "-Drewrite.configLocation=rewrite.yml",
        (
            "-Drewrite.activeRecipes=org.openrewrite.java.RemoveUnusedImports,"
            "org.openrewrite.java.format.AutoFormat"
        ),
        "-Drewrite.activeStyles=io.automq.magic.MagicFormatting",
        "-Drewrite.checkstyleDetectionEnabled=false",
        "-Drewrite.failOnInvalidActiveRecipes=true",
        "-Drewrite.skip=false",
    ],
)
def test_normalization_command_requires_explicit_options(
    tmp_path: Path, option: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace(f" {option}", "")
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match=option.split("=", 1)[0][2:]):
        _validate(attempt, project, baseline)


def test_normalization_command_requires_invalid_recipe_failures(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace(
        "-Drewrite.failOnInvalidActiveRecipes=true",
        "-Drewrite.failOnInvalidActiveRecipes=false",
    )
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="failOnInvalidActiveRecipes"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    ("original", "replacement", "message"),
    [
        (
            "-Drewrite.checkstyleDetectionEnabled=false",
            "-Drewrite.checkstyleDetectionEnabled=true",
            "checkstyleDetectionEnabled",
        ),
        ("-Drewrite.skip=false", "-Drewrite.skip=true", "不得跳过 OpenRewrite"),
    ],
)
def test_normalization_command_rejects_noop_overrides(
    tmp_path: Path, original: str, replacement: str, message: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace(original, replacement)
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match=message):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "argument",
    ["-Drewrite.exclusions=**/*.java", "-Drewrite.runPerSubmodule=false"],
)
def test_normalization_command_rejects_unapproved_rewrite_options(
    tmp_path: Path, argument: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] += f" {argument}"
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="不允许的 OpenRewrite 参数"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "argument", ["-Drewrite.skip", "--define=rewrite.skip=true"]
)
def test_normalization_command_counts_all_rewrite_property_forms(
    tmp_path: Path, argument: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] += f" {argument}"
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="rewrite.skip"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "argument",
    [
        "-N",
        "--non-recursive",
        "-pl=demo-plugin",
        "-f=demo-plugin/pom.xml",
        "-fdemo-plugin/pom.xml",
        "--file=demo-plugin/pom.xml",
    ],
)
def test_normalization_command_must_cover_full_reactor(
    tmp_path: Path, argument: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] += f" {argument}"
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="reactor module"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "suffix",
    [
        " && sed -i s/old/new/ Demo.java",
        " > rewrite.log",
        " | tee rewrite.log",
        " `touch unexpected`",
        " $(touch unexpected)",
    ],
)
def test_normalization_command_must_not_use_shell_composition(
    tmp_path: Path, suffix: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] += suffix
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="不得包含 shell"):
        _validate(attempt, project, baseline)


def test_normalization_command_must_not_add_another_maven_goal(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] += " clean"
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="只能包含一个 OpenRewrite Maven goal"):
        _validate(attempt, project, baseline)


def test_normalization_command_must_not_hide_goal_in_shell_comment(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    valid_command = build["source_normalization"]["command"]
    build["source_normalization"]["command"] = f"mvn help:help # {valid_command[4:]}"
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="不得包含 shell"):
        _validate(attempt, project, baseline)


def test_normalization_requires_configuration_evidence(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"].pop("configuration_evidence")
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="configuration_evidence"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    ("config_location", "message"),
    [
        ("/tmp/semantic.yml", "project 内相对路径"),
        ("other.yml", "必须对应命令中的 configLocation"),
    ],
)
def test_normalization_configuration_evidence_must_match_command(
    tmp_path: Path, config_location: str, message: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] = build["source_normalization"][
        "command"
    ].replace(
        "-Drewrite.configLocation=rewrite.yml",
        f"-Drewrite.configLocation={config_location}",
    )
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match=message):
        _validate(attempt, project, baseline)


def test_normalization_configuration_must_contain_only_styles(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    config_path = attempt / "evidence/build/rewrite.yml"
    config_path.write_text(
        """type: specs.openrewrite.org/v1beta/recipe
name: org.openrewrite.java.format.AutoFormat
displayName: Hidden semantic rewrite
recipeList:
  - org.openrewrite.java.ChangeType:
      oldFullyQualifiedTypeName: example.Old
      newFullyQualifiedTypeName: example.New
""",
        encoding="utf-8",
    )

    with pytest.raises(MagicContractError, match="只能包含 OpenRewrite style"):
        _validate(attempt, project, baseline)


def test_normalization_configuration_style_must_match_record(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    config_path = attempt / "evidence/build/rewrite.yml"
    config_path.write_text(
        config_path.read_text(encoding="utf-8").replace(
            "io.automq.magic.MagicFormatting", "io.automq.magic.OtherFormatting"
        ),
        encoding="utf-8",
    )

    with pytest.raises(MagicContractError, match="style 必须与记录一致"):
        _validate(attempt, project, baseline)


def test_normalization_configuration_must_keep_core_style_values(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    config_path = attempt / "evidence/build/rewrite.yml"
    config_path.write_text(
        config_path.read_text(encoding="utf-8").replace(
            "continuationIndent: 4", "continuationIndent: 8"
        ),
        encoding="utf-8",
    )

    with pytest.raises(MagicContractError, match="核心格式参数"):
        _validate(attempt, project, baseline)


def test_generated_pom_must_not_override_openrewrite_configuration(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
<build>
  <plugins>
    <plugin>
      <groupId>org.openrewrite.maven</groupId>
      <artifactId>rewrite-maven-plugin</artifactId>
      <configuration>
        <exclusions><exclusion>**/*.java</exclusion></exclusions>
      </configuration>
    </plugin>
  </plugins>
</build>
</project>""",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="不得保留 rewrite-maven-plugin"):
        _validate(attempt, project, baseline)


def test_generated_pom_must_resolve_openrewrite_plugin_artifact_id(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
<properties>
  <formatter.plugin>rewrite-maven-plugin</formatter.plugin>
</properties>
<build>
  <pluginManagement>
    <plugins>
      <plugin>
        <groupId>org.openrewrite.maven</groupId>
        <artifactId>${formatter.plugin}</artifactId>
        <configuration><rewriteSkip>true</rewriteSkip></configuration>
      </plugin>
    </plugins>
  </pluginManagement>
</build>
</project>""",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="不得保留 rewrite-maven-plugin"):
        _validate(attempt, project, baseline)


def test_generated_pom_must_resolve_builtin_project_artifact_id(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8")
        .replace(
            "<artifactId>demo-parent</artifactId>",
            "<artifactId>rewrite-maven-plugin</artifactId>",
            1,
        )
        .replace(
            "</project>",
            """
<build>
  <pluginManagement>
    <plugins>
      <plugin>
        <groupId>org.openrewrite.maven</groupId>
        <artifactId>${project.artifactId}</artifactId>
        <configuration><rewriteSkip>true</rewriteSkip></configuration>
      </plugin>
    </plugins>
  </pluginManagement>
</build>
</project>""",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="不得保留 rewrite-maven-plugin"):
        _validate(attempt, project, baseline)


def test_generated_pom_must_not_declare_openrewrite_properties(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
<properties>
  <rewrite.exclusions>**/*.java</rewrite.exclusions>
</properties>
</project>""",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match=r"不得声明 rewrite\.\* 属性"):
        _validate(attempt, project, baseline)


def test_unrelated_non_reactor_maven_project_is_rejected(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    example_pom = project / "examples/pom.xml"
    example_pom.parent.mkdir()
    example_pom.write_text(
        """<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>example</groupId>
  <artifactId>unrelated-example</artifactId>
  <version>1</version>
  <properties><rewrite.skip>true</rewrite.skip></properties>
</project>
""",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="未声明的其他 Maven 项目"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize("config_name", ["maven.config", "jvm.config"])
def test_implicit_maven_config_must_not_override_openrewrite(
    tmp_path: Path, config_name: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    config_dir = project / ".mvn"
    config_dir.mkdir()
    (config_dir / config_name).write_text(
        "-Drewrite.exclusions=**/*.java\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="不得隐式声明 OpenRewrite 参数"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "argument",
    ["-N", "--projects demo-plugin", "-fdemo-plugin/pom.xml"],
)
def test_maven_config_must_not_narrow_normalization_reactor(
    tmp_path: Path, argument: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    config_dir = project / ".mvn"
    config_dir.mkdir()
    (config_dir / "maven.config").write_text(f"{argument}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="reactor module"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize("config_name", ["maven.config", "jvm.config"])
def test_implicit_maven_property_activated_source_root_is_format_scanned(
    tmp_path: Path, config_name: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>generated-sources</id>
      <activation>
        <property><name>include.generated</name><value>true</value></property>
      </activation>
      <build><sourceDirectory>generated-src</sourceDirectory></build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    generated_source = project / "demo-plugin/generated-src/demo/Generated.java"
    generated_source.parent.mkdir(parents=True)
    generated_source.write_text("  class Generated {}\n", encoding="utf-8")
    config_dir = project / ".mvn"
    config_dir.mkdir()
    (config_dir / config_name).write_text(
        "-Dinclude.generated=true\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize("evidence_kind", ["empty", "directory"])
def test_normalization_log_evidence_must_be_non_empty_file(
    tmp_path: Path, evidence_kind: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    log_path = attempt / "evidence/build/openrewrite.log"
    if evidence_kind == "empty":
        log_path.write_text("", encoding="utf-8")
    else:
        log_path.unlink()
        log_path.mkdir()

    with pytest.raises(MagicContractError, match="非空普通文件"):
        _validate(attempt, project, baseline)


def test_normalization_record_requires_successful_exit_code(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["exit_code"] = 1
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="exit_code 必须为 0"):
        _validate(attempt, project, baseline)


def test_normalization_record_requires_zero_parse_failures(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["parse_failures"] = 1
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="parse_failures 必须为 0"):
        _validate(attempt, project, baseline)


def test_normalization_exit_code_must_not_be_boolean(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["exit_code"] = False
    _write_yaml(build_path, build)

    with pytest.raises(MagicContractError, match="exit_code 必须是整数"):
        _validate(attempt, project, baseline)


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


def test_source_module_name_must_not_include_known_jar_version(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][0]["source_module"] = "demo-plugin-1.0.0"
    _write_yaml(component_path, component_map)

    with pytest.raises(MagicContractError, match="不得包含原始 JAR 版本号"):
        _validate(attempt, project, baseline)


def test_source_module_name_may_strip_matching_manifest_version(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["components"][0]["pom_properties"] = []
    inventory["components"][0]["manifest"] = {
        "Implementation-Version": "1.0.0"
    }
    _write_yaml(inventory_path, inventory)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_source_module_name_may_strip_matching_project_version(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["components"][0]["pom_properties"] = []
    _write_yaml(inventory_path, inventory)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_exact_artifact_id_is_not_guessed_to_contain_project_version(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    stable_name = "demo-plugin-1.0.0"

    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["components"][0]["pom_properties"] = [
        {"artifactId": stable_name}
    ]
    _write_yaml(inventory_path, inventory)

    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][0]["source_module"] = stable_name
    _write_yaml(component_path, component_map)

    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][0]["source_module"] = stable_name
    _write_yaml(decompilation_path, decompilation)

    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["package_migration"]["mappings"][0]["source_module"] = stable_name
    _write_yaml(compatibility_path, compatibility)

    manifest_path = attempt / "outputs/project-manifest.yaml"
    manifest = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    manifest["modules"][0]["name"] = stable_name
    _write_yaml(manifest_path, manifest)

    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["distribution_zip"]["included_source_modules"][0] = stable_name
    _write_yaml(build_path, build)

    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "<artifactId>demo-plugin</artifactId>",
            f"<artifactId>{stable_name}</artifactId>",
        ),
        encoding="utf-8",
    )
    distribution_pom = project / "distribution/pom.xml"
    distribution_pom.write_text(
        distribution_pom.read_text(encoding="utf-8").replace(
            "<artifactId>demo-plugin</artifactId>",
            f"<artifactId>{stable_name}</artifactId>",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_exact_jar_basename_does_not_confirm_pom_version_fragment(
    tmp_path: Path,
) -> None:
    inventory_path = tmp_path / "component-inventory.yaml"
    _write_yaml(
        inventory_path,
        {
            "schema_version": 1,
            "archive_sha256": SOURCE_SHA256,
            "components": [
                {
                    "path": "lib/demo-plugin.jar",
                    "kind": "nested-jar",
                    "pom_properties": [
                        {"artifactId": "demo-plugin", "version": "2.0.0"}
                    ],
                }
            ],
        },
    )

    inventory = _read_component_inventory(
        inventory_path,
        SOURCE_SHA256,
        project_version="1.0.0",
    )

    assert inventory["lib/demo-plugin.jar"].artifact_ids == frozenset({"demo-plugin"})
    assert inventory["lib/demo-plugin.jar"].versions == frozenset()


def test_source_module_name_must_not_add_connector_version_as_qualifier(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    archive_path = "lib/demo-plugin-2.0.jar"
    bad_module_name = "demo-plugin-1.0.0"

    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["components"][0].update(
        {
            "path": archive_path,
            "pom_properties": [{"artifactId": "demo-plugin", "version": "2.0"}],
        }
    )
    _write_yaml(inventory_path, inventory)

    evaluate_dependencies_path = baseline.parent / "analysis/dependencies.yaml"
    evaluate_dependencies = yaml.safe_load(
        evaluate_dependencies_path.read_text(encoding="utf-8")
    )
    evaluate_dependencies["dependencies"][0]["archive_path"] = archive_path
    _write_yaml(evaluate_dependencies_path, evaluate_dependencies)

    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][0].update(
        {"archive_path": archive_path, "source_module": bad_module_name}
    )
    _write_yaml(component_path, component_map)

    decompilation_path = attempt / "outputs/analysis/decompilation.yaml"
    decompilation = yaml.safe_load(decompilation_path.read_text(encoding="utf-8"))
    decompilation["classes"][0].update(
        {"archive_path": archive_path, "source_module": bad_module_name}
    )
    _write_yaml(decompilation_path, decompilation)

    compatibility_path = attempt / "outputs/analysis/compatibility.yaml"
    compatibility = yaml.safe_load(compatibility_path.read_text(encoding="utf-8"))
    compatibility["package_migration"]["mappings"][0]["source_module"] = (
        bad_module_name
    )
    _write_yaml(compatibility_path, compatibility)

    manifest_path = attempt / "outputs/project-manifest.yaml"
    manifest = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    manifest["modules"][0].update(
        {"name": bad_module_name, "source_jar": archive_path}
    )
    _write_yaml(manifest_path, manifest)

    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "<artifactId>demo-plugin</artifactId>",
            f"<artifactId>{bad_module_name}</artifactId>",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="Connector 版本号"):
        _validate(attempt, project, baseline)


def test_source_module_name_must_not_include_v_prefixed_known_jar_version(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["components"][0]["path"] = "lib/demo-plugin-v1.0.0.jar"
    _write_yaml(inventory_path, inventory)

    evaluate_dependencies_path = baseline.parent / "analysis/dependencies.yaml"
    evaluate_dependencies = yaml.safe_load(
        evaluate_dependencies_path.read_text(encoding="utf-8")
    )
    evaluate_dependencies["dependencies"][0]["archive_path"] = (
        "lib/demo-plugin-v1.0.0.jar"
    )
    _write_yaml(evaluate_dependencies_path, evaluate_dependencies)

    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][0].update(
        {
            "archive_path": "lib/demo-plugin-v1.0.0.jar",
            "source_module": "demo-plugin-v1.0.0",
        }
    )
    _write_yaml(component_path, component_map)

    with pytest.raises(MagicContractError, match="不得包含原始 JAR 版本号"):
        _validate(attempt, project, baseline)


def test_source_module_name_must_not_drop_v_from_known_version(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    inventory_path = baseline.parent / "component-inventory.yaml"
    inventory = yaml.safe_load(inventory_path.read_text(encoding="utf-8"))
    inventory["components"][0].update(
        {
            "path": "lib/demo-plugin-1.0.0.jar",
            "pom_properties": [
                {"artifactId": "demo-plugin", "version": "v1.0.0"}
            ],
        }
    )
    _write_yaml(inventory_path, inventory)

    component_path = attempt / "outputs/analysis/component-map.yaml"
    component_map = yaml.safe_load(component_path.read_text(encoding="utf-8"))
    component_map["components"][0]["source_module"] = "demo-plugin-1.0.0"
    _write_yaml(component_path, component_map)

    with pytest.raises(MagicContractError, match="不得包含原始 JAR 版本号"):
        _validate(attempt, project, baseline)


def test_project_module_name_must_not_include_project_version(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    manifest_path = attempt / "outputs/project-manifest.yaml"
    manifest = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    manifest["modules"][2]["name"] = "distribution-1.0.0"
    _write_yaml(manifest_path, manifest)

    with pytest.raises(MagicContractError, match="名称不得包含已确认的版本号"):
        _validate(attempt, project, baseline)


def test_non_source_maven_artifact_id_must_not_include_project_version(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    distribution_pom = project / "distribution/pom.xml"
    distribution_pom.write_text(
        distribution_pom.read_text(encoding="utf-8").replace(
            "<artifactId>distribution</artifactId>",
            "<artifactId>distribution-1.0.0</artifactId>",
            1,
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="Maven artifactId"):
        _validate(attempt, project, baseline)


def test_reactor_module_must_be_declared_in_project_manifest(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</modules>",
            "  <module>hidden-1.0.0</module>\n  </modules>",
        ),
        encoding="utf-8",
    )
    hidden = project / "hidden-1.0.0"
    hidden.mkdir()
    (hidden / "pom.xml").write_text(
        "<project><artifactId>hidden-1.0.0</artifactId>"
        "<version>1.0.0</version></project>\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="reactor module 未在"):
        _validate(attempt, project, baseline)


def test_active_by_default_profile_reactor_module_must_be_declared(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>default-modules</id>
      <activation><activeByDefault>true</activeByDefault></activation>
      <modules><module>hidden-default</module></modules>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    hidden = project / "hidden-default"
    hidden.mkdir()
    (hidden / "pom.xml").write_text(
        "<project><artifactId>hidden-default</artifactId>"
        "<version>1.0.0</version></project>\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="reactor module 未在"):
        _validate(attempt, project, baseline)


def test_explicitly_activated_profile_reactor_module_must_be_declared(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>optional-modules</id>
      <modules><module>hidden-explicit</module></modules>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    hidden = project / "hidden-explicit"
    hidden.mkdir()
    (hidden / "pom.xml").write_text(
        "<project><artifactId>hidden-explicit</artifactId>"
        "<version>1.0.0</version></project>\n",
        encoding="utf-8",
    )
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["command"] += " -Poptional-modules"
    _write_yaml(build_path, build)
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="reactor module 未在"):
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
  <version>1.0.0</version>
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


def test_default_package_e2e_source_is_allowed(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    e2e_source = project / "e2e-tests/src/test/java/demo/DemoTest.java"
    assert "package" not in e2e_source.read_text(encoding="utf-8")

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


@pytest.mark.parametrize(
    "header",
    [
        "// Copyright 2020 Confluent Inc.\n",
        "/* Confluent CCL */\n",
        "/** Licensed under the Confluent Community License. */\n",
        r"/* Confl\u0075ent Community License. */" "\n",
        r"\u002f\u002a Copyright Confluent Inc. \u002a\u002f" "\n",
        (
            "/* Licensed under Apache-2.0.\n"
            " * Copyright 2020 Confluent Inc.\n"
            " */\n"
        ),
        (
            "/* Licensed under Apache-2.0. */\n"
            "/* See https://www.confluent.io/confluent-community-license. */\n"
        ),
    ],
)
def test_java_source_header_must_not_retain_confluent_comment(
    tmp_path: Path, header: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        f"{header}package io.automq.demo;\nclass Demo {{}}\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(
        MagicContractError, match="文件头不得保留包含 Confluent"
    ):
        _validate(attempt, project, baseline)


def test_header_gate_only_applies_to_successful_magic_attempts(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "// Copyright Confluent Inc.\npackage io.automq.demo;\nclass Demo {}\n",
        encoding="utf-8",
    )
    summary_path = attempt / "outputs/magic-summary.yaml"
    summary = yaml.safe_load(summary_path.read_text(encoding="utf-8"))
    summary["status"] = "NEEDS_HUMAN"
    summary["issues"] = [
        {"id": "MAGIC-HEADER-001", "category": "header", "summary": "待处理"}
    ]
    _write_yaml(summary_path, summary)
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "NEEDS_HUMAN"


def test_xml_header_after_declaration_must_not_retain_confluent_comment(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    pom = project / "pom.xml"
    pom.write_text(
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        "<!-- Licensed under Apache-2.0; Copyright Confluent Inc. -->\n"
        + pom.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(
        MagicContractError, match="文件头不得保留包含 Confluent"
    ):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    ("relative", "content"),
    [
        (
            "demo-plugin/src/main/resources/version.properties",
            "# Copyright Confluent Inc.\nversion=1.0.0\n",
        ),
        (
            "demo-plugin/src/main/resources/alternate.properties",
            "! confluent community license\nversion=1.0.0\n",
        ),
        (
            "demo-plugin/src/main/resources/config.yaml",
            "# Confluent CCL\nname: demo\n",
        ),
        (
            "demo-plugin/src/main/resources/config.yml",
            "# confluent community license\nname: demo\n",
        ),
        (
            "demo-plugin/src/main/resources/META-INF/services/com.example.Service",
            "# Confluent CCL\ncom.example.Provider\n",
        ),
    ],
)
def test_config_header_must_not_retain_confluent_comment(
    tmp_path: Path, relative: str, content: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    config = project / relative
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(content, encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(
        MagicContractError, match="文件头不得保留包含 Confluent"
    ):
        _validate(attempt, project, baseline)


def test_service_loader_properties_suffix_uses_service_comment_syntax(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    service_file = (
        project / "demo-plugin/src/main/resources/META-INF/services/provider.properties"
    )
    service_file.parent.mkdir(parents=True, exist_ok=True)
    service_file.write_text(
        "! Confluent CCL\ncom.example.Provider\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_header_gate_scans_assembly_xml(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    descriptor = project / "distribution/src/assembly/distribution.xml"
    descriptor.parent.mkdir(parents=True)
    descriptor.write_text(
        "<!-- Confluent Community License -->\n<assembly/>\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="文件头不得保留包含 Confluent"):
        _validate(attempt, project, baseline)


def test_header_gate_ignores_root_pom_default_resource_directory(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    config = project / "src/main/resources/unrelated.properties"
    config.parent.mkdir(parents=True)
    config.write_text("# Confluent CCL\nname=demo\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_header_gate_ignores_default_roots_of_pom_packaging_module(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    distribution_pom = project / "distribution/pom.xml"
    distribution_pom.write_text(
        distribution_pom.read_text(encoding="utf-8").replace(
            "<version>1.0.0</version>",
            "<version>1.0.0</version><packaging>pom</packaging>",
            1,
        ),
        encoding="utf-8",
    )
    for relative, content in (
        (
            "distribution/src/main/resources/default.properties",
            "# Confluent CCL\nname=demo\n",
        ),
        (
            "distribution/src/test/resources/default.yaml",
            "# Confluent Community License\nname: demo\n",
        ),
    ):
        path = project / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_header_gate_scans_explicit_roots_of_pom_packaging_module(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    distribution_pom = project / "distribution/pom.xml"
    distribution_pom.write_text(
        distribution_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <packaging>pom</packaging>
  <build>
    <sourceDirectory>generated-source</sourceDirectory>
    <resources><resource><directory>runtime-resources</directory></resource></resources>
    <testSourceDirectory>generated-test-source</testSourceDirectory>
    <testResources><testResource><directory>runtime-test-resources</directory></testResource></testResources>
  </build>
</project>""",
            1,
        ),
        encoding="utf-8",
    )
    resource = project / "distribution/runtime-resources/settings.properties"
    resource.parent.mkdir(parents=True, exist_ok=True)
    resource.write_text("# Copyright Confluent Inc.\nname=demo\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(
        MagicContractError,
        match="distribution/runtime-resources/settings.properties",
    ):
        _validate(attempt, project, baseline)

    resource.write_text("name=demo\n", encoding="utf-8")
    source = project / "distribution/generated-source/demo/Explicit.java"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text(
        "// Confluent CCL\npackage demo;\nclass Explicit {}\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(
        MagicContractError,
        match="distribution/generated-source/demo/Explicit.java",
    ):
        _validate(attempt, project, baseline)


def test_header_gate_scans_custom_maven_resource_root(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    module = project / "demo-plugin"
    pom = module / "pom.xml"
    pom.write_text(
        pom.read_text(encoding="utf-8").replace(
            "</project>",
            "<build><resources><resource><directory>runtime-config</directory>"
            "</resource></resources></build></project>",
        ),
        encoding="utf-8",
    )
    config = module / "runtime-config/settings.properties"
    config.parent.mkdir(parents=True)
    config.write_text("# Copyright Confluent Inc.\nname=demo\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="文件头不得保留包含 Confluent"):
        _validate(attempt, project, baseline)


def test_header_gate_scans_active_profile_resource_root(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    module = project / "demo-plugin"
    pom = module / "pom.xml"
    pom.write_text(
        pom.read_text(encoding="utf-8").replace(
            "</project>",
            "<profiles><profile><id>header-resources</id><build><resources>"
            "<resource><directory>profile-resources</directory></resource>"
            "</resources></build></profile></profiles></project>",
        ),
        encoding="utf-8",
    )
    config = module / "profile-resources/settings.yaml"
    config.parent.mkdir(parents=True)
    config.write_text("# Confluent CCL\nname: demo\n", encoding="utf-8")
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["command"] += " -P header-resources"
    build["source_normalization"]["command"] += " -P header-resources"
    _write_yaml(build_path, build)
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="文件头不得保留包含 Confluent"):
        _validate(attempt, project, baseline)


def test_header_gate_ignores_inactive_profile_resource_root(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    module = project / "demo-plugin"
    pom = module / "pom.xml"
    pom.write_text(
        pom.read_text(encoding="utf-8").replace(
            "</project>",
            "<profiles><profile><id>header-resources</id><build><resources>"
            "<resource><directory>profile-resources</directory></resource>"
            "</resources></build></profile></profiles></project>",
        ),
        encoding="utf-8",
    )
    config = module / "profile-resources/settings.yaml"
    config.parent.mkdir(parents=True)
    config.write_text("# Confluent CCL\nname: demo\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_header_gate_uses_custom_e2e_contract_path(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    original = project / "e2e-tests/test-contract.yaml"
    custom = project / "e2e-tests/config/test-contract.yaml"
    custom.parent.mkdir(parents=True)
    original.rename(custom)
    migration_path = attempt / "outputs/e2e-migration.yaml"
    migration = yaml.safe_load(migration_path.read_text(encoding="utf-8"))
    migration["test_contract"] = "e2e-tests/config/test-contract.yaml"
    _write_yaml(migration_path, migration)
    custom.write_text(
        "# Confluent Community License\n" + custom.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="文件头不得保留包含 Confluent"):
        _validate(attempt, project, baseline)


def test_header_gate_does_not_scan_unconfigured_or_documentation_files(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    for relative, content in (
        (
            "demo-plugin/notes/Legacy.java",
            "// Copyright Confluent Inc.\nclass Legacy {}\n",
        ),
        (
            "demo-plugin/notes/descriptor.xml",
            "<!-- Confluent CCL --><notes/>\n",
        ),
        (
            "demo-plugin/docs/README.md",
            "# Confluent Community License\n",
        ),
        (
            "demo-plugin/src/main/resources/manifest.json",
            '{"vendor":"Confluent"}\n',
        ),
    ):
        path = project / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_xml_processing_instruction_ends_header_before_later_comment(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    pom = project / "pom.xml"
    pom.write_text(
        "<?xml-stylesheet type=\"text/xsl\" href=\"style.xsl\"?>\n"
        "<!-- Confluent CCL -->\n"
        + pom.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_header_gate_handles_utf8_bom_and_utf16_resources(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    resources = project / "demo-plugin/src/main/resources"
    resources.mkdir(parents=True, exist_ok=True)
    (resources / "utf8.properties").write_bytes(
        b"\xef\xbb\xbf# Confluent CCL\nname=demo\n"
    )
    (resources / "utf16.xml").write_bytes(
        "<!-- Copyright Confluent Inc. -->\n<config/>\n".encode("utf-16")
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="文件头不得保留包含 Confluent"):
        _validate(attempt, project, baseline)


def test_yaml_header_comments_after_document_marker_are_checked(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    config = project / "demo-plugin/src/main/resources/config.yaml"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(
        "%YAML 1.2\n---\n# Confluent CCL\nname: demo\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="文件头不得保留包含 Confluent"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize("marker", ["--- # Confluent CCL", "%YAML 1.2 # Confluent CCL"])
def test_yaml_header_comments_on_directive_lines_are_checked(
    tmp_path: Path, marker: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    config = project / "demo-plugin/src/main/resources/config.yaml"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text(f"{marker}\nname: demo\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="文件头不得保留包含 Confluent"):
        _validate(attempt, project, baseline)


def test_e2e_yaml_header_comments_after_document_marker_are_checked(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    contract = project / "e2e-tests/test-contract.yaml"
    contract.write_text(
        "---\n# Confluent Community License\n"
        + contract.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="文件头不得保留包含 Confluent"):
        _validate(attempt, project, baseline)


def test_header_gate_skips_binary_files_with_known_text_suffix(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    binary = project / "demo-plugin/src/main/resources/opaque.properties"
    binary.parent.mkdir(parents=True, exist_ok=True)
    binary.write_bytes(b"\x00\x01Confluent\xff\xfe")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_confluent_text_after_first_java_token_is_outside_header_gate(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "/* Licensed under Apache-2.0. */\n"
        "package io.automq.demo;\n"
        "// Confluent is part of this runtime note.\n"
        'class Demo { String vendor = "Confluent"; }\n',
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_confluent_text_outside_supported_header_comments_is_allowed(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    resources = project / "demo-plugin/src/main/resources"
    resources.mkdir(parents=True, exist_ok=True)
    (resources / "runtime.properties").write_text(
        "name=demo\n# confluent.optional.setting=true\n",
        encoding="utf-8",
    )
    (resources / "runtime.yaml").write_text(
        "image: confluentinc/cp-kafka-connect:7.9.6\n"
        "# Confluent original runtime metadata.\n",
        encoding="utf-8",
    )
    (resources / "manifest.json").write_text(
        '{"vendor": "Confluent"}\n', encoding="utf-8"
    )
    (project / "README.md").write_text(
        "# Confluent-compatible connector\n", encoding="utf-8"
    )
    idea_file = project / ".idea/header.xml"
    idea_file.parent.mkdir()
    idea_file.write_text(
        "<!-- Copyright Confluent Inc. -->\n<project/>\n", encoding="utf-8"
    )
    pom = project / "pom.xml"
    pom.write_text(
        pom.read_text(encoding="utf-8").replace(
            "</project>",
            "<!-- Confluent dependency context. --></project>",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_pom_confluent_coordinates_are_not_header_comments(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    pom = project / "pom.xml"
    pom.write_text(
        pom.read_text(encoding="utf-8").replace(
            "<groupId>io.automq.connectors</groupId>",
            "<groupId>io.confluent.connectors</groupId>",
            1,
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_java_source_line_must_not_exceed_120_columns(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo {\n"
        f'    String value = "{"x" * 121}";\n'
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="行长度超过 120"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize("clause", ["extends Base", "implements Runnable"])
def test_short_extends_or_implements_declaration_must_be_one_line(
    tmp_path: Path,
    clause: str,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo\n"
        f"    {clause} {{\n"
        "}\n"
        "class Base {\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="必须合并为单行"):
        _validate(attempt, project, baseline)


def test_type_annotation_comparison_does_not_hide_short_extends_clause(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo\n"
        "    extends @Flag(value = 1 < 2) Base {\n"
        "}\n"
        "@interface Flag {\n"
        "    boolean value();\n"
        "}\n"
        "class Base {\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="必须合并为单行"):
        _validate(attempt, project, baseline)


def test_extra_code_spaces_do_not_hide_short_extends_clause(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        f"class{' ' * 100}Demo\n"
        "    extends Base {\n"
        "}\n"
        "class Base {\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="必须合并为单行"):
        _validate(attempt, project, baseline)


def test_generic_punctuation_spaces_do_not_hide_short_implements_clause(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    interfaces = " , ".join(f"I{index} < T{index} >" for index in range(10))
    canonical = "class Demo implements " + ", ".join(
        f"I{index}<T{index}>" for index in range(10)
    ) + " {"
    assert len(canonical) < 120
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo\n"
        f"    implements {interfaces} {{\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="必须合并为单行"):
        _validate(attempt, project, baseline)


def test_annotation_array_spaces_do_not_hide_short_extends_clause(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    spaced_literals = [
        "A00000000 . class",
        *(f"A{index} . class" for index in range(1, 8)),
    ]
    canonical_literals = ", ".join(
        ["A00000000.class", *(f"A{index}.class" for index in range(1, 8))]
    )
    canonical = f"class Demo extends @Flag({{{canonical_literals}}}) Base {{"
    assert len(canonical) <= 120
    declaration_lines = [
        "class Demo",
        "    extends @Flag( {",
        f"        {' , '.join(spaced_literals[:4])} ,",
        f"        {' , '.join(spaced_literals[4:])}",
        "    } ) Base {",
    ]
    assert max(map(len, declaration_lines)) <= 120
    source.write_text(
        "package io.automq.demo;\n"
        + "\n".join(declaration_lines)
        + "\n}\n"
        + "@interface Flag {\n"
        + "    Class<?>[] value();\n"
        + "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="必须合并为单行"):
        _validate(attempt, project, baseline)


def test_record_component_generic_spaces_do_not_hide_short_implements_clause(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    prefix = "record Demo(java.util.List<String> value) implements "
    suffix = " {"
    interface_name = "I" * (120 - len(prefix) - len(suffix))
    assert len(prefix + interface_name + suffix) == 120
    declaration_lines = [
        "record Demo(java.util.List < String > value)",
        f"    implements {interface_name} {{",
    ]
    assert max(map(len, declaration_lines)) <= 120
    source.write_text(
        "package io.automq.demo;\n"
        + "\n".join(declaration_lines)
        + "\n}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="必须合并为单行"):
        _validate(attempt, project, baseline)


def test_annotation_grouping_space_counts_toward_merged_length(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    prefix = "class Demo extends @Flag(value = (true)) "
    suffix = " {"
    base_name = "B" * (121 - len(prefix) - len(suffix))
    assert len(prefix + base_name + suffix) == 121
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo\n"
        f"    extends @Flag(value = (true)) {base_name} {{\n"
        "}\n"
        "@interface Flag {\n"
        "    boolean value();\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_literal_spaces_count_toward_merged_declaration_length(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    literal = " " * 82
    declaration_lines = [
        "class Demo",
        f'    extends @Flag(value = "{literal}") Base {{',
    ]
    assert max(map(len, declaration_lines)) <= 120
    assert len(" ".join(line.strip() for line in declaration_lines)) > 120
    source.write_text(
        "package io.automq.demo;\n"
        + "\n".join(declaration_lines)
        + "\n}\n"
        + "@interface Flag {\n"
        + "    String value();\n"
        + "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_unicode_type_name_follows_short_extends_rule(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class 示例\n"
        "    extends Base {\n"
        "}\n"
        "class Base {\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="必须合并为单行"):
        _validate(attempt, project, baseline)


def test_unicode_escape_extends_follows_short_declaration_rule(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo\n"
        "    \\u0065xtends Base {\n"
        "}\n"
        "class Base {\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="必须合并为单行"):
        _validate(attempt, project, baseline)


def test_unicode_escape_length_uses_raw_java_source(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    encoded_base_name = "\\u0041" * 17
    merged = f"class Demo extends {encoded_base_name} {{"
    assert len(merged) > 120
    assert len(f"    extends {encoded_base_name} {{") <= 120
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo\n"
        f"    extends {encoded_base_name} {{\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_commented_class_literal_is_not_a_type_declaration(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "@Flag(Base./* keep */class)\n"
        "class Demo extends Base {\n"
        "}\n"
        "@interface Flag {\n"
        "    Class<?> value();\n"
        "}\n"
        "class Base {\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


@pytest.mark.parametrize("merged_length", [120, 121])
def test_extends_declaration_wrap_boundary(
    tmp_path: Path,
    merged_length: int,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    prefix = "class Demo extends "
    suffix = " {"
    base_name = "B" * (merged_length - len(prefix) - len(suffix))
    assert len(prefix + base_name + suffix) == merged_length
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo\n"
        f"    extends {base_name} {{\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    if merged_length == 120:
        with pytest.raises(MagicContractError, match="必须合并为单行"):
            _validate(attempt, project, baseline)
    else:
        assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_generic_bound_is_not_treated_as_type_extends_clause(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo<\n"
        "    T extends Comparable<T>> {\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


@pytest.mark.parametrize(
    "image",
    [
        "confluentinc/cp-kafka-connect:7.9.6",
        "registry.example/cp-kafka-connect:8.0.0",
    ],
)
def test_migrated_e2e_java_must_not_reference_cp_kafka_connect(
    tmp_path: Path,
    image: str,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "e2e-tests/src/test/java/demo/DemoTest.java"
    source.write_text(
        "class DemoTest {\n"
        f'    String unusedImage = "{image}";\n'
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="cp-kafka-connect"):
        _validate(attempt, project, baseline)


def test_cp_kafka_connect_is_rejected_outside_active_e2e_source_roots(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "e2e-tests/legacy/OldTest.java"
    source.parent.mkdir()
    source.write_text(
        '// obsolete image: registry.example/cp-kafka-connect:8.0.0\n',
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="cp-kafka-connect"):
        _validate(attempt, project, baseline)


def test_concatenated_cp_kafka_connect_is_rejected_in_e2e_java(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "e2e-tests/src/test/java/demo/DemoTest.java"
    source.write_text(
        "class DemoTest {\n"
        '    String unusedImage = "confluentinc/cp-kafka-" + "connect:7.9.6";\n'
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="cp-kafka-connect"):
        _validate(attempt, project, baseline)


def test_cp_kafka_connect_is_rejected_in_e2e_pom(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    pom = project / "e2e-tests/pom.xml"
    pom.write_text(
        pom.read_text(encoding="utf-8").replace(
            "</project>",
            (
                "<properties><test.image>confluentinc/cp-kafka-connect:7.9.6"
                "</test.image></properties></project>"
            ),
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="cp-kafka-connect"):
        _validate(attempt, project, baseline)


def test_cp_kafka_connect_is_rejected_in_rewritten_runtime_metadata(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    contract_path = project / "e2e-tests/test-contract.yaml"
    contract = yaml.safe_load(contract_path.read_text(encoding="utf-8"))
    contract["runtime_profiles"]["rewritten"]["image"] = (
        "confluentinc/cp-kafka-connect:7.9.6"
    )
    _write_yaml(contract_path, contract)
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="original runtime 审计元数据"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "relative",
    [
        "demo-plugin/src/main/java/io/automq/unused",
        "e2e-tests/src/test/java/demo/unused",
    ],
)
def test_java_package_directory_must_have_file_descendant(
    tmp_path: Path,
    relative: str,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    (project / relative).mkdir(parents=True)

    with pytest.raises(MagicContractError, match="不得没有任何文件后代"):
        _validate(attempt, project, baseline)


def test_empty_java_source_root_itself_is_allowed(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    (project / "distribution/src/test/java").mkdir(parents=True)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_java_source_indentation_must_not_use_tabs(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n\tclass Demo {}\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="缩进不得使用 tab"):
        _validate(attempt, project, baseline)


def test_java_source_indentation_must_use_four_space_units(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n  class Demo {}\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    ("comment", "message"),
    [("\t// comment", "缩进不得使用 tab"), ("  // comment", "4 个空格的倍数")],
)
def test_comment_only_lines_follow_indentation_rules(
    tmp_path: Path, comment: str, message: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        f"package io.automq.demo;\nclass Demo {{\n{comment}\n}}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match=message):
        _validate(attempt, project, baseline)


def test_javadoc_asterisk_alignment_is_allowed(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo {\n"
        "    /**\n"
        "     * Stable API documentation.\n"
        "     */\n"
        "    void run() {}\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_chain_alignment_may_follow_expression_start(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo {\n"
        "    String value() {\n"
        "        return new StringBuilder().append(\"one\")\n"
        "                                  .append(\"two\");\n"
        "    }\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_chain_continuation_must_be_indented_from_its_expression(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo {\n"
        "    String value() {\n"
        "        return new StringBuilder().append(\"one\")\n"
        "  .append(\"two\");\n"
        "    }\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="相对于起始表达式缩进"):
        _validate(attempt, project, baseline)


def test_chain_alignment_allows_multiline_arguments(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo {\n"
        "    String value() {\n"
        "        return new StringBuilder()\n"
        "            .append(\n"
        "                \"one\",\n"
        "                0,\n"
        "                1)\n"
        "            .toString();\n"
        "    }\n"
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_text_block_delimiter_keeps_semantic_indentation(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    source.write_text(
        "package io.automq.demo;\n"
        "class Demo {\n"
        '    String value = """\n'
        "\ttext block content\n"
        '          """;\n'
        "}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_e2e_documentation_java_is_outside_format_scope(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    example = project / "e2e-tests/docs/Example.java"
    example.parent.mkdir(parents=True)
    example.write_text("  class Example {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_custom_e2e_test_source_root_is_scanned(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    e2e_pom = project / "e2e-tests/pom.xml"
    e2e_pom.write_text(
        e2e_pom.read_text(encoding="utf-8").replace(
            "</project>",
            "<build><testSourceDirectory>checks</testSourceDirectory></build></project>",
        ),
        encoding="utf-8",
    )
    source = project / "e2e-tests/checks/demo/BadIndent.java"
    source.parent.mkdir(parents=True)
    source.write_text("  class BadIndent {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


def test_inherited_test_source_directory_is_format_scanned(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <properties><inherited.tests>parent-tests</inherited.tests></properties>
  <build><testSourceDirectory>${inherited.tests}</testSourceDirectory></build>
</project>""",
        ),
        encoding="utf-8",
    )
    e2e_pom = project / "e2e-tests/pom.xml"
    e2e_pom.write_text(
        e2e_pom.read_text(encoding="utf-8").replace(
            "<project>",
            """<project>
  <parent>
    <groupId>io.automq.connectors</groupId>
    <artifactId>demo-parent</artifactId>
    <version>1.0.0</version>
  </parent>""",
            1,
        ),
        encoding="utf-8",
    )
    inherited_test = project / "e2e-tests/parent-tests/demo/InheritedTest.java"
    inherited_test.parent.mkdir(parents=True)
    inherited_test.write_text("  class InheritedTest {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


def test_active_by_default_profile_test_source_directory_is_format_scanned(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    e2e_pom = project / "e2e-tests/pom.xml"
    e2e_pom.write_text(
        e2e_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>default-tests</id>
      <activation><activeByDefault>true</activeByDefault></activation>
      <build><testSourceDirectory>default-tests</testSourceDirectory></build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    default_test = project / "e2e-tests/default-tests/demo/DefaultTest.java"
    default_test.parent.mkdir(parents=True)
    default_test.write_text("  class DefaultTest {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


def test_production_java_source_must_not_have_empty_package(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    empty_package = (
        project / "demo-plugin/src/main/java/io/automq/demo/EmptyPackage.java"
    )
    empty_package.write_text("package ;\nclass EmptyPackage {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="不得存在空 package"):
        _validate(attempt, project, baseline)


def test_production_java_source_must_not_have_commented_multiline_empty_package(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    empty_package = (
        project / "demo-plugin/src/main/java/io/automq/demo/EmptyPackage.java"
    )
    empty_package.write_text(
        "package\n/* generated */\n  ;\nclass EmptyPackage {}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="不得存在空 package"):
        _validate(attempt, project, baseline)


def test_uncompiled_java_file_must_not_have_empty_package(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    example = project / "docs/EmptyPackage.java"
    example.parent.mkdir()
    example.write_text("package ;\nclass EmptyPackage {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="不得存在空 package"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "declaration",
    [
        "@Deprecated package ;",
        "\fpackage ;",
        "\\u0070ackage ;",
    ],
    ids=["annotated", "form-feed", "unicode-escape"],
)
def test_empty_package_variants_are_rejected(
    tmp_path: Path,
    declaration: str,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    example = project / "docs/EmptyPackage.java"
    example.parent.mkdir()
    example.write_text(f"{declaration}\nclass EmptyPackage {{}}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="不得存在空 package"):
        _validate(attempt, project, baseline)


def test_dollar_prefixed_package_identifier_is_not_a_package_declaration(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    example = project / "docs/DollarIdentifier.java"
    example.parent.mkdir()
    example.write_text("class Demo { int $package; }\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


@pytest.mark.parametrize("prefix", ["€", "£", "¥"])
def test_currency_prefixed_package_identifier_is_not_a_package_declaration(
    tmp_path: Path,
    prefix: str,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    example = project / "docs/CurrencyIdentifier.java"
    example.parent.mkdir()
    example.write_text(
        f"class Demo {{ int {prefix}package; }}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_ineligible_unicode_escape_does_not_end_java_comment(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    example = project / "docs/IneligibleEscape.java"
    example.parent.mkdir()
    example.write_text(
        "// \\\\u000a package ;\nclass Demo {}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_unicode_escape_backslash_participates_in_escape_eligibility(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    example = project / "docs/TranslatedBackslash.java"
    example.parent.mkdir()
    example.write_text(
        "/* \\u005c\\\\u002a/ package ; */\nclass Demo {}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="不得存在空 package"):
        _validate(attempt, project, baseline)


def test_custom_production_source_root_is_scanned(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    original_source = project / "demo-plugin/src/main/java/io/automq/demo/Demo.java"
    custom_source = project / "demo-plugin/test/io/automq/demo/Demo.java"
    custom_source.parent.mkdir(parents=True)
    original_source.rename(custom_source)
    shutil.rmtree(project / "demo-plugin/src/main/java/io")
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


def test_inherited_production_source_directory_is_format_scanned(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <properties><inherited.sources>parent-src</inherited.sources></properties>
  <build><sourceDirectory>${inherited.sources}</sourceDirectory></build>
</project>""",
        ),
        encoding="utf-8",
    )
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "<project>",
            """<project>
  <parent>
    <groupId>io.automq.connectors</groupId>
    <artifactId>demo-parent</artifactId>
    <version>1.0.0</version>
  </parent>""",
            1,
        ),
        encoding="utf-8",
    )
    inherited_source = project / "demo-plugin/parent-src/demo/Inherited.java"
    inherited_source.parent.mkdir(parents=True)
    inherited_source.write_text("  class Inherited {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


def test_active_profile_source_directory_overrides_inherited_parent(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            "<build><sourceDirectory>parent-src</sourceDirectory></build></project>",
        ),
        encoding="utf-8",
    )
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8")
        .replace(
            "<project>",
            """<project>
  <parent>
    <groupId>io.automq.connectors</groupId>
    <artifactId>demo-parent</artifactId>
    <version>1.0.0</version>
  </parent>""",
            1,
        )
        .replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>default-sources</id>
      <activation><activeByDefault>true</activeByDefault></activation>
      <build><sourceDirectory>src/main/java</sourceDirectory></build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    parent_source = project / "demo-plugin/parent-src/demo/Parent.java"
    parent_source.parent.mkdir(parents=True)
    parent_source.write_text("  class Parent {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_child_source_directory_overrides_active_by_default_profile(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <build><sourceDirectory>src/main/java</sourceDirectory></build>
  <profiles>
    <profile>
      <id>default-sources</id>
      <activation><activeByDefault>true</activeByDefault></activation>
      <build><sourceDirectory>profile-src</sourceDirectory></build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    profile_source = project / "demo-plugin/profile-src/demo/Profile.java"
    profile_source.parent.mkdir(parents=True)
    profile_source.write_text("  class Profile {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_explicitly_activated_profile_source_directory_is_format_scanned(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>optional-source-directory</id>
      <build><sourceDirectory>optional-directory</sourceDirectory></build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    optional_source = project / "demo-plugin/optional-directory/demo/Optional.java"
    optional_source.parent.mkdir(parents=True)
    optional_source.write_text("  class Optional {}\n", encoding="utf-8")
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["command"] += " --activate-profiles=optional-source-directory"
    _write_yaml(build_path, build)
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    ("properties", "message"),
    [
        ("", "无法解析的 Maven 属性"),
        (
            "<properties><generated.root>${other.root}</generated.root>"
            "<other.root>${generated.root}</other.root></properties>",
            "循环 Maven 属性",
        ),
    ],
)
def test_successful_source_root_must_not_use_unresolved_or_cyclic_property(
    tmp_path: Path, properties: str, message: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            f"{properties}<build><sourceDirectory>${{generated.root}}"
            "</sourceDirectory></build></project>",
        ),
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match=message):
        _validate(attempt, project, baseline)


def test_build_helper_production_source_root_is_format_scanned(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
<build>
  <plugins>
    <plugin>
      <groupId>org.codehaus.mojo</groupId>
      <artifactId>build-helper-maven-plugin</artifactId>
      <executions>
        <execution>
          <goals><goal>add-source</goal></goals>
          <configuration><sources><source>extra-src</source></sources></configuration>
        </execution>
      </executions>
    </plugin>
  </plugins>
</build>
</project>""",
        ),
        encoding="utf-8",
    )
    extra_source = project / "demo-plugin/extra-src/io/automq/demo/Extra.java"
    extra_source.parent.mkdir(parents=True)
    extra_source.write_text(
        "package io.automq.demo;\n  class Extra {}\n",
        encoding="utf-8",
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


def test_inherited_build_helper_production_source_root_is_format_scanned(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <properties><generated.sources>extra-src</generated.sources></properties>
  <build>
    <plugins>
      <plugin>
        <artifactId>build-helper-maven-plugin</artifactId>
        <executions>
          <execution>
            <goals><goal>add-source</goal></goals>
            <configuration>
              <sources><source>${project.basedir}/${generated.sources}</source></sources>
            </configuration>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>""",
        ),
        encoding="utf-8",
    )
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "<project>",
            """<project>
  <parent>
    <groupId>io.automq.connectors</groupId>
    <artifactId>demo-parent</artifactId>
    <version>1.0.0</version>
  </parent>""",
            1,
        ),
        encoding="utf-8",
    )
    extra_source = project / "demo-plugin/extra-src/io/automq/demo/Extra.java"
    extra_source.parent.mkdir(parents=True)
    extra_source.write_text(
        "package io.automq.demo;\n  class Extra {}\n", encoding="utf-8"
    )
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


def test_inherited_build_helper_test_source_root_is_format_scanned(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <build>
    <plugins>
      <plugin>
        <artifactId>build-helper-maven-plugin</artifactId>
        <executions>
          <execution>
            <goals><goal>add-test-source</goal></goals>
            <configuration><sources><source>extra-tests</source></sources></configuration>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>""",
        ),
        encoding="utf-8",
    )
    e2e_pom = project / "e2e-tests/pom.xml"
    e2e_pom.write_text(
        e2e_pom.read_text(encoding="utf-8").replace(
            "<project>",
            """<project>
  <parent>
    <groupId>io.automq.connectors</groupId>
    <artifactId>demo-parent</artifactId>
    <version>1.0.0</version>
  </parent>""",
            1,
        ),
        encoding="utf-8",
    )
    extra_test = project / "e2e-tests/extra-tests/demo/ExtraTest.java"
    extra_test.parent.mkdir(parents=True)
    extra_test.write_text("  class ExtraTest {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


def test_active_by_default_profile_build_helper_root_is_format_scanned(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>default-sources</id>
      <activation><activeByDefault>true</activeByDefault></activation>
      <properties><default.sources>default-src</default.sources></properties>
      <build>
        <plugins>
          <plugin>
            <artifactId>build-helper-maven-plugin</artifactId>
            <executions>
              <execution>
                <goals><goal>add-source</goal></goals>
                <configuration>
                  <sources><source>${default.sources}</source></sources>
                </configuration>
              </execution>
            </executions>
          </plugin>
        </plugins>
      </build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    default_source = project / "demo-plugin/default-src/demo/DefaultSource.java"
    default_source.parent.mkdir(parents=True)
    default_source.write_text("  class DefaultSource {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize("activation_context", ["normalization", "build_only"])
def test_profile_active_in_any_recorded_command_is_format_scanned(
    tmp_path: Path, activation_context: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>normalized-sources</id>
      <build>
        <plugins>
          <plugin>
            <artifactId>build-helper-maven-plugin</artifactId>
            <executions>
              <execution>
                <goals><goal>add-source</goal></goals>
                <configuration><sources><source>normalized-src</source></sources></configuration>
              </execution>
            </executions>
          </plugin>
        </plugins>
      </build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    normalized_source = project / "demo-plugin/normalized-src/demo/Normalized.java"
    normalized_source.parent.mkdir(parents=True)
    normalized_source.write_text("  class Normalized {}\n", encoding="utf-8")
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    if activation_context == "normalization":
        build["source_normalization"]["command"] += " -Pnormalized-sources"
    else:
        build["command"] += " -Pnormalized-sources"
        build["source_normalization"]["command"] += " -P!normalized-sources"
    _write_yaml(build_path, build)
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize("both_commands_activate_other", [False, True])
def test_active_by_default_profile_is_evaluated_per_recorded_command(
    tmp_path: Path, both_commands_activate_other: bool
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>default-sources</id>
      <activation><activeByDefault>true</activeByDefault></activation>
      <build>
        <plugins>
          <plugin>
            <artifactId>build-helper-maven-plugin</artifactId>
            <executions>
              <execution>
                <goals><goal>add-source</goal></goals>
                <configuration><sources><source>default-src</source></sources></configuration>
              </execution>
            </executions>
          </plugin>
        </plugins>
      </build>
    </profile>
    <profile><id>explicit-other</id></profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    inactive_source = project / "demo-plugin/default-src/demo/Inactive.java"
    inactive_source.parent.mkdir(parents=True)
    inactive_source.write_text("  class Inactive {}\n", encoding="utf-8")
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["source_normalization"]["command"] += " -Pexplicit-other"
    if both_commands_activate_other:
        build["command"] += " -Pexplicit-other"
    _write_yaml(build_path, build)
    _refresh_fingerprint(attempt, project)

    if both_commands_activate_other:
        assert _validate(attempt, project, baseline).status == "SUCCEEDED"
    else:
        with pytest.raises(MagicContractError, match="4 个空格的倍数"):
            _validate(attempt, project, baseline)


def test_property_activated_build_helper_profile_is_format_scanned(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <profiles>
    <profile>
      <id>property-sources</id>
      <activation>
        <property><name>include.generated</name><value>true</value></property>
      </activation>
      <build>
        <plugins>
          <plugin>
            <artifactId>build-helper-maven-plugin</artifactId>
            <executions>
              <execution>
                <goals><goal>add-source</goal></goals>
                <configuration><sources><source>generated-src</source></sources></configuration>
              </execution>
            </executions>
          </plugin>
        </plugins>
      </build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    generated_source = project / "demo-plugin/generated-src/demo/Generated.java"
    generated_source.parent.mkdir(parents=True)
    generated_source.write_text("  class Generated {}\n", encoding="utf-8")
    build_path = attempt / "outputs/build-summary.yaml"
    build = yaml.safe_load(build_path.read_text(encoding="utf-8"))
    build["command"] += " -Dinclude.generated=true"
    build["source_normalization"]["command"] += " -Dinclude.generated=true"
    _write_yaml(build_path, build)
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


@pytest.mark.parametrize(
    "activation",
    [
        "<jdk>[17,)</jdk>",
        "<os><family>mac</family></os>",
        "<file><exists>marker.txt</exists></file>",
    ],
)
def test_environment_activated_profile_source_root_is_format_scanned(
    tmp_path: Path, activation: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            f"""
  <profiles>
    <profile>
      <id>environment-sources</id>
      <activation>{activation}</activation>
      <build>
        <plugins>
          <plugin>
            <artifactId>build-helper-maven-plugin</artifactId>
            <executions>
              <execution>
                <goals><goal>add-source</goal></goals>
                <configuration><sources><source>environment-src</source></sources></configuration>
              </execution>
            </executions>
          </plugin>
        </plugins>
      </build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    (project / "demo-plugin/marker.txt").write_text("active\n", encoding="utf-8")
    environment_source = project / "demo-plugin/environment-src/demo/Environment.java"
    environment_source.parent.mkdir(parents=True)
    environment_source.write_text("  class Environment {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(MagicContractError, match="4 个空格的倍数"):
        _validate(attempt, project, baseline)


def test_negated_profile_property_value_matches_missing_or_different_value() -> None:
    profile = ET.fromstring(
        """<profile>
  <activation><property><name>debug</name><value>!true</value></property></activation>
</profile>"""
    )

    assert _maven_profile_property_is_active(profile, {})
    assert _maven_profile_property_is_active(profile, {"debug": "false"})
    assert not _maven_profile_property_is_active(profile, {"debug": "true"})


def test_build_helper_plugin_management_root_is_not_scanned(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
  <build>
    <pluginManagement>
      <plugins>
        <plugin>
          <artifactId>build-helper-maven-plugin</artifactId>
          <executions>
            <execution>
              <goals><goal>add-source</goal></goals>
              <configuration><sources><source>managed-src</source></sources></configuration>
            </execution>
          </executions>
        </plugin>
      </plugins>
    </pluginManagement>
  </build>
</project>""",
        ),
        encoding="utf-8",
    )
    managed_source = project / "demo-plugin/managed-src/demo/Managed.java"
    managed_source.parent.mkdir(parents=True)
    managed_source.write_text("  class Managed {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


@pytest.mark.parametrize("inheritance_scope", ["plugin", "execution"])
def test_non_inherited_parent_build_helper_root_is_not_scanned(
    tmp_path: Path, inheritance_scope: str
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    plugin_inherited = (
        "<inherited>false</inherited>" if inheritance_scope == "plugin" else ""
    )
    execution_inherited = (
        "<inherited>false</inherited>" if inheritance_scope == "execution" else ""
    )
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            f"""
  <build>
    <plugins>
      <plugin>
        <artifactId>build-helper-maven-plugin</artifactId>
        {plugin_inherited}
        <executions>
          <execution>
            {execution_inherited}
            <goals><goal>add-source</goal></goals>
            <configuration><sources><source>parent-only-src</source></sources></configuration>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>""",
        ),
        encoding="utf-8",
    )
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "<project>",
            """<project>
  <parent>
    <groupId>io.automq.connectors</groupId>
    <artifactId>demo-parent</artifactId>
    <version>1.0.0</version>
  </parent>""",
            1,
        ),
        encoding="utf-8",
    )
    parent_only_source = project / "demo-plugin/parent-only-src/demo/ParentOnly.java"
    parent_only_source.parent.mkdir(parents=True)
    parent_only_source.write_text("  class ParentOnly {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


def test_inactive_profile_source_roots_are_not_scanned(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    root_pom = project / "pom.xml"
    root_pom.write_text(
        root_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
      <profiles>
        <profile>
          <id>optional-sources</id>
          <build>
        <sourceDirectory>optional-direct-src</sourceDirectory>
        <testSourceDirectory>optional-direct-tests</testSourceDirectory>
        <plugins>
          <plugin>
            <artifactId>build-helper-maven-plugin</artifactId>
            <executions>
              <execution>
                <goals><goal>add-source</goal></goals>
                <configuration><sources><source>optional-src</source></sources></configuration>
              </execution>
            </executions>
          </plugin>
        </plugins>
      </build>
    </profile>
  </profiles>
</project>""",
        ),
        encoding="utf-8",
    )
    optional_source = project / "optional-src/demo/Optional.java"
    optional_source.parent.mkdir(parents=True)
    optional_source.write_text("  class Optional {}\n", encoding="utf-8")
    optional_direct_source = project / "optional-direct-src/demo/Optional.java"
    optional_direct_source.parent.mkdir(parents=True)
    optional_direct_source.write_text("  class Optional {}\n", encoding="utf-8")
    optional_direct_test = project / "optional-direct-tests/demo/OptionalTest.java"
    optional_direct_test.parent.mkdir(parents=True)
    optional_direct_test.write_text("  class OptionalTest {}\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    assert _validate(attempt, project, baseline).status == "SUCCEEDED"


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


def test_build_helper_production_resource_root_is_header_scanned(
    tmp_path: Path,
) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    source_pom = project / "demo-plugin/pom.xml"
    source_pom.write_text(
        source_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
<build><plugins><plugin>
  <artifactId>build-helper-maven-plugin</artifactId>
  <executions><execution><goals><goal>add-resource</goal></goals>
    <configuration><resources><resource><directory>generated-resources</directory>
    </resource></resources></configuration>
  </execution></executions>
</plugin></plugins></build>
</project>""",
        ),
        encoding="utf-8",
    )
    resource = project / "demo-plugin/generated-resources/settings.properties"
    resource.parent.mkdir(parents=True)
    resource.write_text("# Confluent CCL\nname=demo\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(
        MagicContractError,
        match="demo-plugin/generated-resources/settings.properties",
    ):
        _validate(attempt, project, baseline)


def test_build_helper_test_resource_root_is_header_scanned(tmp_path: Path) -> None:
    attempt, project, baseline = _fixture(tmp_path)
    e2e_pom = project / "e2e-tests/pom.xml"
    e2e_pom.write_text(
        e2e_pom.read_text(encoding="utf-8").replace(
            "</project>",
            """
<build><plugins><plugin>
  <artifactId>build-helper-maven-plugin</artifactId>
  <executions><execution><goals><goal>add-test-resource</goal></goals>
    <configuration><resources><resource><directory>generated-test-resources</directory>
    </resource></resources></configuration>
  </execution></executions>
</plugin></plugins></build>
</project>""",
        ),
        encoding="utf-8",
    )
    resource = project / "e2e-tests/generated-test-resources/config.yaml"
    resource.parent.mkdir(parents=True)
    resource.write_text("# Confluent Community License\nname: demo\n", encoding="utf-8")
    _refresh_fingerprint(attempt, project)

    with pytest.raises(
        MagicContractError,
        match="e2e-tests/generated-test-resources/config.yaml",
    ):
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
    shutil.rmtree(project / "private-tools/src/main/java/io")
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
