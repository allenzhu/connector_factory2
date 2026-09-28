"""Validate the file contract produced by one connector-magic attempt."""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

REQUIRED_OUTPUTS = (
    "outputs/magic-summary.yaml",
    "outputs/analysis/component-map.yaml",
    "outputs/analysis/decompilation.yaml",
    "outputs/analysis/dependencies.yaml",
    "outputs/analysis/compatibility.yaml",
    "outputs/project-manifest.yaml",
    "outputs/e2e-migration.yaml",
    "outputs/build-summary.yaml",
    "outputs/project-fingerprint.txt",
)

COMPONENT_CLASSIFICATIONS = {
    "plugin_owned",
    "public_dependency",
    "connect_provided",
    "license",
    "private_rewritten",
    "removed_unused",
    "unknown",
}
DECOMPILATION_STATUSES = {"recovered", "unresolved"}
TERMINAL_STATUSES = {"SUCCEEDED", "FAILED", "NEEDS_HUMAN", "UNSUPPORTED"}
PROJECT_FINGERPRINT_PATTERN = re.compile(r"^[0-9a-f]{64}$")
MAVEN_PROPERTY_PATTERN = re.compile(r"\$\{([^{}]+)\}")
JAVA_PACKAGE_PATTERN = re.compile(
    r"\bpackage\s+([A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*)\s*;"
)
DYNAMIC_RUNTIME_VALUE_FIELDS = {
    "service_loaders": frozenset(
        {
            "descriptor",
            "service",
            "provider",
            "providers",
            "provider_class",
            "provider_classes",
            "implementation",
            "implementations",
        }
    ),
    "reflection_sites": frozenset(
        {
            "target",
            "targets",
            "target_class",
            "target_classes",
            "class_name",
            "class_names",
            "default_class",
            "default_classes",
        }
    ),
    "class_name_configs": frozenset(
        {
            "default",
            "default_value",
            "value",
            "values",
            "class_name",
            "class_names",
            "target_class",
            "target_classes",
        }
    ),
    "manifest_entries": frozenset({"entries", "value", "values", "class_name"}),
    "resource_files": frozenset(
        {"references", "class_names", "providers", "contents", "value", "values"}
    ),
}
CONFLUENT_CONNECT_IMAGE = "confluentinc/cp-kafka-connect:7.9.6"


class MagicContractError(ValueError):
    """A Magic attempt is incomplete or internally inconsistent."""


@dataclass(frozen=True)
class MagicOutcome:
    status: str
    summary: str
    project_fingerprint: str
    issues: list[dict[str, Any]]


@dataclass(frozen=True)
class SourceComponent:
    archive_path: str
    classification: str
    source_module: str
    identity_names: frozenset[str]


@dataclass(frozen=True)
class InventoryJar:
    archive_path: str
    artifact_ids: frozenset[str]


@dataclass(frozen=True)
class RecoveredClass:
    archive_path: str
    original_class: str
    source_module: str
    status: str
    source_path: str | None
    source_package: str | None


@dataclass(frozen=True)
class PackageMapping:
    original_package: str
    rewritten_package: str
    source_module: str


def validate_magic_attempt(
    attempt_dir: Path,
    expected_sha256: str,
    project_root: Path,
    expected_evaluate_attempt: str,
    evaluate_baseline_path: Path,
    evaluate_connectors_path: Path,
    evaluate_dependencies_path: Path,
    evaluate_dynamic_loading_path: Path,
    evaluate_scenario_catalog_path: Path,
    component_inventory_path: Path,
    expected_project_relative: str,
) -> MagicOutcome:
    """Validate Magic outputs and the editable project they describe."""

    attempt_dir = attempt_dir.expanduser().resolve()
    project_root = project_root.expanduser().resolve()
    component_inventory_path = component_inventory_path.expanduser().resolve()
    evaluate_connectors_path = evaluate_connectors_path.expanduser().resolve()
    evaluate_dependencies_path = evaluate_dependencies_path.expanduser().resolve()
    evaluate_dynamic_loading_path = evaluate_dynamic_loading_path.expanduser().resolve()
    evaluate_scenario_catalog_path = evaluate_scenario_catalog_path.expanduser().resolve()
    _require_file(attempt_dir / "report.md", "缺少 report.md")
    for relative in REQUIRED_OUTPUTS:
        _require_file(attempt_dir / relative, f"缺少必需输出 {relative}")

    _reject_attempt_binaries(attempt_dir)
    _validate_project_tree(project_root)

    summary = _load_contract(attempt_dir / "outputs/magic-summary.yaml")
    component_map = _load_contract(attempt_dir / "outputs/analysis/component-map.yaml")
    decompilation = _load_contract(attempt_dir / "outputs/analysis/decompilation.yaml")
    dependencies = _load_contract(attempt_dir / "outputs/analysis/dependencies.yaml")
    compatibility = _load_contract(attempt_dir / "outputs/analysis/compatibility.yaml")
    project_manifest = _load_contract(attempt_dir / "outputs/project-manifest.yaml")
    e2e_migration = _load_contract(attempt_dir / "outputs/e2e-migration.yaml")
    build_summary = _load_contract(attempt_dir / "outputs/build-summary.yaml")

    status = _validate_summary(
        summary,
        expected_sha256,
        expected_evaluate_attempt,
        expected_project_relative,
    )
    inventory_jars = _read_component_inventory(
        component_inventory_path, expected_sha256
    )
    evaluate_relevant_jars = _read_evaluate_relevant_jars(
        evaluate_dependencies_path, inventory_jars
    )
    package_origin, evaluate_entrypoint_classes = _read_evaluate_connectors(
        evaluate_connectors_path
    )
    evaluate_dynamic_loading = _load_contract(evaluate_dynamic_loading_path)
    unresolved_components, source_components = _validate_component_map(
        attempt_dir,
        component_map,
        inventory_jars,
        evaluate_relevant_jars,
    )
    source_recovery_complete, recovered_classes = _validate_decompilation(
        attempt_dir, decompilation, project_root, source_components
    )
    unresolved_dependencies = _validate_dependencies(
        attempt_dir, dependencies, source_components
    )
    unresolved_compatibility = _validate_compatibility(
        compatibility,
        source_components,
        recovered_classes,
        evaluate_entrypoint_classes,
        evaluate_dynamic_loading,
    )
    source_module_roots, production_module_roots, e2e_root = _validate_project_manifest(
        project_root,
        project_manifest,
        expected_project_relative,
        source_components,
    )
    _validate_migrated_source_references(
        project_root,
        source_module_roots,
        production_module_roots,
        recovered_classes,
    )
    baseline_ids = _read_baseline_ids(evaluate_baseline_path, expected_sha256)
    baseline_test_sources = _read_baseline_test_sources(
        evaluate_scenario_catalog_path, baseline_ids
    )
    _validate_e2e_migration(
        attempt_dir,
        e2e_migration,
        expected_sha256,
        expected_evaluate_attempt,
        project_root,
        e2e_root,
        baseline_ids,
        baseline_test_sources,
    )
    _validate_e2e_test_contract(project_root, e2e_migration, package_origin)
    build_status = _validate_build_summary(
        attempt_dir,
        build_summary,
        project_root,
        set(source_module_roots),
    )

    fingerprint = _read_fingerprint(attempt_dir / "outputs/project-fingerprint.txt")
    if fingerprint != _fingerprint_project(project_root):
        raise MagicContractError("project-fingerprint.txt 与当前 project/ 内容不一致")
    if summary["project_fingerprint"] != fingerprint:
        raise MagicContractError("magic-summary.project_fingerprint 与指纹文件不一致")

    issues = _validate_issues(summary.get("issues"), attempt_dir)
    if status == "SUCCEEDED":
        if build_status != "SUCCEEDED":
            raise MagicContractError("Magic 成功时 build-summary.status 必须是 SUCCEEDED")
        if not source_recovery_complete:
            raise MagicContractError("Magic 成功时 source_recovery_complete 必须为 true")
        if unresolved_dependencies:
            raise MagicContractError("Magic 成功时不得存在未解析依赖")
        if unresolved_components:
            raise MagicContractError("Magic 成功时不得存在未知或未处置组件")
        if unresolved_compatibility:
            raise MagicContractError("Magic 成功时不得存在未解决的运行契约引用")
        if issues:
            raise MagicContractError("SUCCEEDED 的 magic-summary 不得包含 issues")
    elif not issues:
        raise MagicContractError(f"{status} 的 magic-summary 至少需要一个 issue")

    return MagicOutcome(
        status=status,
        summary=_non_empty_string(summary.get("summary"), "magic summary"),
        project_fingerprint=fingerprint,
        issues=issues,
    )


def iter_result_files(root: Path) -> list[Path]:
    """Return regular result files while rejecting symlinks."""

    if not root.is_dir():
        return []
    files: list[Path] = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise MagicContractError(f"结果目录不得包含符号链接：{path}")
        if path.is_file():
            files.append(path)
    return files


def _validate_summary(
    payload: dict[str, Any],
    expected_sha256: str,
    expected_evaluate_attempt: str,
    expected_project_relative: str,
) -> str:
    status = _non_empty_string(payload.get("status"), "magic status")
    if status not in TERMINAL_STATUSES:
        raise MagicContractError(f"magic-summary.status 无效：{status}")
    _non_empty_string(payload.get("summary"), "magic summary")
    if payload.get("source_zip_sha256") != expected_sha256:
        raise MagicContractError("magic-summary.source_zip_sha256 与工作项不一致")
    if payload.get("evaluate_attempt") != expected_evaluate_attempt:
        raise MagicContractError("magic-summary.evaluate_attempt 不是最新成功的 Evaluate attempt")
    if payload.get("project_root") != expected_project_relative:
        raise MagicContractError("magic-summary.project_root 与 task.yaml 不一致")
    fingerprint = _non_empty_string(
        payload.get("project_fingerprint"), "magic-summary.project_fingerprint"
    )
    if not PROJECT_FINGERPRINT_PATTERN.fullmatch(fingerprint):
        raise MagicContractError("magic-summary.project_fingerprint 必须是 64 位小写 SHA-256")
    if not isinstance(payload.get("key_findings"), list):
        raise MagicContractError("magic-summary.key_findings 必须是列表")
    return status


def _read_component_inventory(
    path: Path, expected_sha256: str
) -> dict[str, InventoryJar]:
    payload = _load_contract(path)
    if payload.get("archive_sha256") != expected_sha256:
        raise MagicContractError(
            "Init component inventory 的 archive_sha256 与工作项不一致"
        )
    components = _as_list(payload.get("components"), "component inventory components")
    inventory_jars: dict[str, InventoryJar] = {}
    for entry in components:
        component = _as_mapping(entry, "component inventory entry")
        if component.get("kind") != "nested-jar":
            continue
        archive_path = _non_empty_string(
            component.get("path"), "component inventory nested JAR path"
        )
        if archive_path in inventory_jars:
            raise MagicContractError(f"component inventory JAR 重复：{archive_path}")
        artifact_ids: set[str] = set()
        jar_name = PurePosixPath(archive_path).name
        jar_stem = jar_name[:-4] if jar_name.casefold().endswith(".jar") else jar_name
        for pom_entry in _as_list(
            component.get("pom_properties"),
            f"component inventory {archive_path} pom_properties",
        ):
            pom_properties = _as_mapping(
                pom_entry, f"component inventory {archive_path} pom_properties entry"
            )
            artifact_id = pom_properties.get("artifactId")
            if artifact_id is not None:
                artifact_id = _non_empty_string(
                    artifact_id,
                    f"component inventory {archive_path} pom artifactId",
                )
                version = pom_properties.get("version")
                version = (
                    _non_empty_string(
                        version,
                        f"component inventory {archive_path} pom version",
                    )
                    if version is not None
                    else None
                )
                if jar_stem == artifact_id or (
                    version is not None
                    and (
                        jar_stem == f"{artifact_id}-{version}"
                        or jar_stem.startswith(f"{artifact_id}-{version}-")
                    )
                ):
                    artifact_ids.add(artifact_id)
        inventory_jars[archive_path] = InventoryJar(
            archive_path=archive_path,
            artifact_ids=frozenset(artifact_ids),
        )
    if not inventory_jars:
        raise MagicContractError("Init component inventory 不包含 nested JAR")
    return inventory_jars


def _read_evaluate_relevant_jars(
    path: Path, inventory_jars: dict[str, InventoryJar]
) -> set[str]:
    payload = _load_contract(path)
    dependencies = _as_list(payload.get("dependencies"), "Evaluate dependencies")
    relevant_jars: set[str] = set()
    for entry in dependencies:
        dependency = _as_mapping(entry, "Evaluate dependency")
        classification = dependency.get("classification")
        if classification not in {
            "plugin_owned",
            "non_public_dependency",
            "confluent_shared_dependency",
        }:
            continue
        archive_path = _non_empty_string(
            dependency.get("archive_path"), "Evaluate plugin_owned archive_path"
        )
        inventory_jar = _match_inventory_jar(archive_path, inventory_jars)
        if inventory_jar.archive_path in relevant_jars:
            raise MagicContractError(
                f"Evaluate {classification} JAR 重复：{inventory_jar.archive_path}"
            )
        relevant_jars.add(inventory_jar.archive_path)
    return relevant_jars


def _match_inventory_jar(
    archive_path: str, inventory_jars: dict[str, InventoryJar]
) -> InventoryJar:
    normalized = archive_path.lstrip("/")
    matches = [
        inventory_jar
        for inventory_path, inventory_jar in inventory_jars.items()
        if inventory_path == normalized or inventory_path.endswith(f"/{normalized}")
    ]
    if not matches:
        raise MagicContractError(
            f"component-map 组件不在 Init component inventory 中：{archive_path}"
        )
    if len(matches) > 1:
        raise MagicContractError(
            f"component-map 组件无法唯一匹配原始 JAR：{archive_path}"
        )
    return matches[0]


def _validate_component_map(
    attempt_dir: Path,
    payload: dict[str, Any],
    inventory_jars: dict[str, InventoryJar],
    evaluate_relevant_jars: set[str],
) -> tuple[bool, dict[str, SourceComponent]]:
    components = _as_list(payload.get("components"), "component-map components")
    if not components:
        raise MagicContractError("component-map.yaml 至少需要一个组件")
    seen: set[str] = set()
    plugin_source_modules: set[str] = set()
    source_components: dict[str, SourceComponent] = {}
    matched_inventory_paths: set[str] = set()
    unresolved = False
    for entry in components:
        component = _as_mapping(entry, "component")
        archive_path = _non_empty_string(
            component.get("archive_path"), "component archive_path"
        )
        if archive_path in seen:
            raise MagicContractError(f"组件重复：{archive_path}")
        seen.add(archive_path)
        inventory_jar = _match_inventory_jar(archive_path, inventory_jars)
        if inventory_jar.archive_path in matched_inventory_paths:
            raise MagicContractError(
                f"多个 component-map 条目指向同一原始 JAR：{inventory_jar.archive_path}"
            )
        matched_inventory_paths.add(inventory_jar.archive_path)
        classification = _non_empty_string(
            component.get("classification"), f"组件 {archive_path} classification"
        )
        if classification not in COMPONENT_CLASSIFICATIONS:
            raise MagicContractError(
                f"组件 {archive_path} classification 无效：{classification}"
            )
        _non_empty_string(component.get("rationale"), f"组件 {archive_path} rationale")
        _validate_evidence(
            attempt_dir,
            component.get("evidence"),
            f"组件 {archive_path} evidence",
            required=True,
        )
        if classification in {"plugin_owned", "private_rewritten"}:
            source_module = _non_empty_string(
                component.get("source_module"), f"组件 {archive_path} source_module"
            )
            jar_name = PurePosixPath(inventory_jar.archive_path).name
            if not jar_name.casefold().endswith(".jar"):
                raise MagicContractError(
                    f"组件 {archive_path} 的 inventory path 必须是 JAR"
                )
            allowed_module_names = {jar_name[:-4]}
            if len(inventory_jar.artifact_ids) == 1:
                allowed_module_names.update(inventory_jar.artifact_ids)
            if classification == "plugin_owned":
                if not _matches_original_jar_name(source_module, allowed_module_names):
                    raise MagicContractError(
                        f"组件 {archive_path} 的 source_module 必须使用可靠 pom artifactId "
                        "或原 JAR basename（可增加不破坏对应关系的可追溯限定）："
                        f"允许 {sorted(allowed_module_names)}，实际 {source_module}"
                    )
                if source_module in plugin_source_modules:
                    raise MagicContractError(
                        f"多个 plugin_owned 原始 JAR 不得共用 source module：{source_module}"
                    )
                plugin_source_modules.add(source_module)
            source_components[inventory_jar.archive_path] = SourceComponent(
                archive_path=inventory_jar.archive_path,
                classification=classification,
                source_module=source_module,
                identity_names=frozenset(allowed_module_names),
            )
        if classification == "public_dependency":
            _non_empty_string(
                component.get("coordinates"), f"组件 {archive_path} coordinates"
            )
            _validate_available_public_resolution(
                attempt_dir,
                component.get("public_resolution"),
                archive_path,
            )
        if classification == "unknown":
            _non_empty_string(component.get("blocker"), f"组件 {archive_path} blocker")
            unresolved = True
    missing_inventory_paths = sorted(evaluate_relevant_jars - matched_inventory_paths)
    if missing_inventory_paths:
        raise MagicContractError(
            "component-map 未覆盖 Evaluate 标出的源码/私有候选 JAR："
            + ", ".join(missing_inventory_paths)
        )
    return unresolved, source_components


def _matches_original_jar_name(module_name: str, candidates: set[str]) -> bool:
    return any(
        module_name == candidate
        or module_name.startswith(f"{candidate}-")
        or module_name.endswith(f"-{candidate}")
        for candidate in candidates
    )


def _validate_decompilation(
    attempt_dir: Path,
    payload: dict[str, Any],
    project_root: Path,
    source_components: dict[str, SourceComponent],
) -> tuple[bool, list[RecoveredClass]]:
    tool = _as_mapping(payload.get("tool"), "decompilation tool")
    _non_empty_string(tool.get("name"), "decompilation tool.name")
    _non_empty_string(tool.get("command"), "decompilation tool.command")
    classes = _as_list(payload.get("classes"), "decompilation classes")
    if not classes:
        raise MagicContractError("decompilation.yaml 至少需要一个 class 记录")
    components_by_module: dict[str, list[SourceComponent]] = {}
    for component in source_components.values():
        components_by_module.setdefault(component.source_module, []).append(component)
    source_modules = set(components_by_module)
    recovered_classes: list[RecoveredClass] = []
    components_with_classes: set[str] = set()
    seen_original_classes: set[tuple[str, str]] = set()
    unresolved_from_classes: set[str] = set()
    for entry in classes:
        mapping = _as_mapping(entry, "decompilation class")
        original_class = _non_empty_string(mapping.get("original_class"), "original_class")
        source_module = _non_empty_string(
            mapping.get("source_module"), f"{original_class} source_module"
        )
        class_key = (source_module, original_class)
        if class_key in seen_original_classes:
            raise MagicContractError(
                f"decompilation class 重复：{source_module}:{original_class}"
            )
        seen_original_classes.add(class_key)
        if source_module not in source_modules:
            raise MagicContractError(
                f"{original_class} source_module 未对应源码组件：{source_module}"
            )
        archive_path_value = mapping.get("archive_path")
        if archive_path_value is None:
            module_components = components_by_module[source_module]
            if len(module_components) != 1:
                raise MagicContractError(
                    f"{original_class} 所在 module 汇入多个原始 JAR，"
                    "decompilation 记录必须声明 archive_path"
                )
            source_component = module_components[0]
        else:
            archive_path = _non_empty_string(
                archive_path_value, f"{original_class} archive_path"
            )
            source_component = _match_source_component(
                archive_path, source_components
            )
            if source_component is None:
                raise MagicContractError(
                    f"{original_class} archive_path 未对应源码组件：{archive_path}"
                )
            if source_component.source_module != source_module:
                raise MagicContractError(
                    f"{original_class} archive_path 与 source_module 不一致"
                )
        status = _non_empty_string(mapping.get("status"), f"{original_class} status")
        if status not in DECOMPILATION_STATUSES:
            raise MagicContractError(f"{original_class} decompilation status 无效：{status}")
        if status == "unresolved":
            unresolved_from_classes.add(original_class)
        source_path = mapping.get("source_path")
        if status == "unresolved":
            source_path_value: str | None = None
            source_package: str | None = None
            if source_path is not None:
                source_path_value = _non_empty_string(
                    source_path, f"{original_class} source_path"
                )
                _validate_project_relative_file(
                    project_root,
                    source_path_value,
                    f"{original_class} source_path",
                    required=False,
                )
        else:
            source_path_value = _non_empty_string(
                source_path, f"{original_class} source_path"
            )
            source_file = _validate_project_relative_file(
                project_root,
                source_path_value,
                f"{original_class} source_path",
                required=True,
            )
            if source_file.suffix != ".java":
                raise MagicContractError(
                    f"已恢复 class 的 source_path 必须是 Java 源码：{source_path_value}"
                )
            source_package = _read_java_package(source_file)
        _validate_evidence(
            attempt_dir,
            mapping.get("evidence"),
            f"{original_class} evidence",
            required=True,
        )
        recovered_classes.append(
            RecoveredClass(
                archive_path=source_component.archive_path,
                original_class=original_class,
                source_module=source_module,
                status=status,
                source_path=source_path_value,
                source_package=source_package,
            )
        )
        components_with_classes.add(source_component.archive_path)
    complete = payload.get("source_recovery_complete")
    if not isinstance(complete, bool):
        raise MagicContractError("decompilation.source_recovery_complete 必须是布尔值")
    unresolved = _as_list(payload.get("unresolved_classes"), "unresolved_classes")
    unresolved_names: set[str] = set()
    for entry in unresolved:
        unresolved_names.add(_non_empty_string(entry, "unresolved class"))
    if unresolved_from_classes != unresolved_names:
        raise MagicContractError(
            "decompilation classes 中的 unresolved 项必须与 unresolved_classes 完全一致"
        )
    if complete and unresolved_names:
        raise MagicContractError("source_recovery_complete 为 true 时不得存在 unresolved_classes")
    missing_components = sorted(set(source_components) - components_with_classes)
    if missing_components:
        raise MagicContractError(
            "源码组件缺少 class 恢复记录：" + ", ".join(missing_components)
        )
    return complete, recovered_classes


def _validate_dependencies(
    attempt_dir: Path,
    payload: dict[str, Any],
    source_components: dict[str, SourceComponent],
) -> bool:
    dependencies = _as_list(payload.get("dependencies"), "dependencies")
    unresolved = _as_list(payload.get("unresolved"), "dependencies unresolved")
    private_components = {
        archive_path: component
        for archive_path, component in source_components.items()
        if component.classification == "private_rewritten"
    }
    seen_private: set[str] = set()
    for entry in unresolved:
        _non_empty_string(entry, "unresolved dependency")
    for entry in dependencies:
        dependency = _as_mapping(entry, "dependency")
        archive_path = _non_empty_string(
            dependency.get("archive_path"), "dependency archive_path"
        )
        classification = _non_empty_string(
            dependency.get("classification"), f"dependency {archive_path} classification"
        )
        if classification not in COMPONENT_CLASSIFICATIONS:
            raise MagicContractError(
                f"dependency {archive_path} classification 无效：{classification}"
            )
        if classification == "private_rewritten":
            source_component = _match_source_component(archive_path, private_components)
            if source_component is None:
                raise MagicContractError(
                    f"private_rewritten dependency 未对应组件：{archive_path}"
                )
            source_module = _non_empty_string(
                dependency.get("source_module"),
                f"dependency {archive_path} source_module",
            )
            if source_module != source_component.source_module:
                raise MagicContractError(
                    f"dependency {archive_path} source_module 与 component-map 不一致"
                )
            usage = _as_mapping(dependency.get("usage"), f"dependency {archive_path} usage")
            _validate_evidence(
                attempt_dir,
                usage.get("evidence"),
                f"dependency {archive_path} usage.evidence",
                required=True,
            )

            resolution = _as_mapping(
                dependency.get("public_resolution"),
                f"dependency {archive_path} public_resolution",
            )
            if resolution.get("status") != "unavailable":
                raise MagicContractError(
                    f"private_rewritten dependency {archive_path} 必须记录"
                    " public_resolution.status: unavailable"
                )
            repositories = set(
                _as_string_list(
                    resolution.get("repositories"),
                    f"dependency {archive_path} public_resolution.repositories",
                    require_non_empty=True,
                )
            )
            required_repositories = {"maven_central", "confluent_public"}
            if not required_repositories.issubset(repositories):
                raise MagicContractError(
                    f"private_rewritten dependency {archive_path} 必须验证 Maven Central"
                    " 和 Confluent 公共仓库"
                )
            _validate_evidence(
                attempt_dir,
                resolution.get("evidence"),
                f"dependency {archive_path} public_resolution.evidence",
                required=True,
            )
            if source_component.archive_path in seen_private:
                raise MagicContractError(
                    f"private_rewritten dependency 重复：{source_component.archive_path}"
                )
            seen_private.add(source_component.archive_path)
        if classification == "unknown":
            unresolved.append(archive_path)
    missing_private = sorted(set(private_components) - seen_private)
    if missing_private:
        raise MagicContractError(
            "private_rewritten 组件缺少依赖改写记录：" + ", ".join(missing_private)
        )
    return bool(unresolved)


def _match_source_component(
    archive_path: str, components: dict[str, SourceComponent]
) -> SourceComponent | None:
    normalized = archive_path.lstrip("/")
    matches = [
        component
        for component_path, component in components.items()
        if component_path == normalized or component_path.endswith(f"/{normalized}")
    ]
    if len(matches) > 1:
        raise MagicContractError(
            f"dependency archive_path 无法唯一匹配原始 JAR：{archive_path}"
        )
    return matches[0] if matches else None


def _validate_available_public_resolution(
    attempt_dir: Path,
    value: Any,
    archive_path: str,
) -> None:
    resolution = _as_mapping(
        value, f"public_dependency {archive_path} public_resolution"
    )
    if resolution.get("status") != "available":
        raise MagicContractError(
            f"public_dependency {archive_path} 必须记录 public_resolution.status: available"
        )
    repository = _non_empty_string(
        resolution.get("repository"),
        f"public_dependency {archive_path} public_resolution.repository",
    )
    if repository not in {"maven_central", "confluent_public"}:
        raise MagicContractError(
            f"public_dependency {archive_path} 必须由 Maven Central 或 Confluent 公共仓库解析"
        )
    _validate_evidence(
        attempt_dir,
        resolution.get("evidence"),
        f"public_dependency {archive_path} public_resolution.evidence",
        required=True,
    )


def _validate_compatibility(
    payload: dict[str, Any],
    source_components: dict[str, SourceComponent],
    recovered_classes: list[RecoveredClass],
    evaluate_entrypoint_classes: set[str],
    evaluate_dynamic_loading: dict[str, Any],
) -> bool:
    entrypoints = _as_list(payload.get("entrypoints"), "compatibility entrypoints")
    if not entrypoints:
        raise MagicContractError("compatibility.yaml 至少需要一个 entrypoint")
    validated_entrypoints: list[tuple[str, str]] = []
    seen_entrypoints: set[str] = set()
    for entry in entrypoints:
        mapping = _as_mapping(entry, "compatibility entrypoint")
        original = _non_empty_string(
            mapping.get("original_class"), "entrypoint original_class"
        )
        implementation = _non_empty_string(
            mapping.get("implementation_class"), f"{original} implementation_class"
        )
        _non_empty_string(mapping.get("type"), f"{original} type")
        if not isinstance(mapping.get("verified"), bool) or not mapping["verified"]:
            raise MagicContractError(f"entrypoint {original} 必须标记 verified: true")
        if original not in evaluate_entrypoint_classes:
            raise MagicContractError(
                f"compatibility entrypoint 不在 Evaluate Connector/Task 集合中：{original}"
            )
        if original in seen_entrypoints:
            raise MagicContractError(f"compatibility entrypoint 重复：{original}")
        seen_entrypoints.add(original)
        validated_entrypoints.append((original, implementation))
    missing_entrypoints = sorted(evaluate_entrypoint_classes - seen_entrypoints)
    if missing_entrypoints:
        raise MagicContractError(
            "compatibility.yaml 未覆盖全部 Evaluate Connector/Task 入口："
            + ", ".join(missing_entrypoints)
        )

    migration = _as_mapping(payload.get("package_migration"), "package_migration")
    original_prefix_value = migration.get("original_prefix")
    rewritten_prefix_value = migration.get("rewritten_prefix")
    if (original_prefix_value is None) != (rewritten_prefix_value is None):
        raise MagicContractError(
            "package_migration.original_prefix 和 rewritten_prefix 必须同时提供"
        )
    if original_prefix_value is not None:
        original_prefix = _non_empty_string(original_prefix_value, "original_prefix")
        rewritten_prefix = _non_empty_string(
            rewritten_prefix_value, "rewritten_prefix"
        )
        if original_prefix == rewritten_prefix:
            raise MagicContractError(
                "package_migration 必须记录原始和迁移后的不同前缀"
            )
        if _is_package_or_child(original_prefix, "io.confluent"):
            expected_prefix = "io.automq" + original_prefix[len("io.confluent") :]
            if rewritten_prefix != expected_prefix:
                raise MagicContractError(
                    "io.confluent package_migration 必须保留后缀迁移到 io.automq"
                )
    mappings = _as_list(migration.get("mappings"), "package_migration mappings")
    source_modules = {
        component.source_module for component in source_components.values()
    }
    validated_mappings: list[PackageMapping] = []
    seen_mappings: set[tuple[str, str]] = set()
    for entry in mappings:
        mapping = _as_mapping(entry, "package mapping")
        original_package = _non_empty_string(mapping.get("from"), "package mapping from")
        rewritten_package = _non_empty_string(mapping.get("to"), "package mapping to")
        source_module = _non_empty_string(
            mapping.get("source_module"), "package mapping source_module"
        )
        if source_module not in source_modules:
            raise MagicContractError(
                f"package mapping source_module 未对应源码组件：{source_module}"
            )
        if _is_package_or_child(original_package, "io.confluent"):
            expected_package = "io.automq" + original_package[len("io.confluent") :]
            if rewritten_package != expected_package:
                raise MagicContractError(
                    f"io.confluent 包必须保留后缀迁移到 io.automq：{original_package}"
                )
        mapping_key = (source_module, original_package)
        if mapping_key in seen_mappings:
            raise MagicContractError(
                f"package mapping 重复：{source_module}:{original_package}"
            )
        seen_mappings.add(mapping_key)
        validated_mappings.append(
            PackageMapping(
                original_package=original_package,
                rewritten_package=rewritten_package,
                source_module=source_module,
            )
        )

    recovered_implementation_classes = {
        f"{recovered.source_package}.{Path(recovered.source_path).stem}"
        for recovered in recovered_classes
        if recovered.status == "recovered"
        and recovered.source_package is not None
        and recovered.source_path is not None
    }
    for original_class, implementation_class in validated_entrypoints:
        original_package = _class_package(original_class)
        if _is_package_or_child(implementation_class, "io.confluent"):
            raise MagicContractError(
                f"entrypoint 必须直接使用迁移后的实现类：{implementation_class}"
            )
        matching_mappings = sorted(
            (
                mapping
                for mapping in validated_mappings
                if _is_package_or_child(
                    original_package, mapping.original_package
                )
            ),
            key=lambda mapping: len(mapping.original_package),
            reverse=True,
        )
        if _is_package_or_child(original_package, "io.confluent"):
            if not matching_mappings:
                raise MagicContractError(
                    "io.confluent entrypoint 缺少 io.automq package mapping："
                    f"{original_class}"
                )
            package_mapping = matching_mappings[0]
            expected_package = (
                package_mapping.rewritten_package
                + original_package[len(package_mapping.original_package) :]
            )
            if not _is_package_or_child(implementation_class, expected_package):
                raise MagicContractError(
                    "entrypoint 未迁移到对应的 io.automq package："
                    f"{original_class} -> {implementation_class}"
                )
        if implementation_class not in recovered_implementation_classes:
            raise MagicContractError(
                f"entrypoint implementation_class 没有对应的恢复源码："
                f"{implementation_class}"
            )

    for recovered in recovered_classes:
        if recovered.status == "unresolved":
            continue
        if recovered.source_package is None:
            raise MagicContractError(
                f"已恢复 class 缺少源码 package：{recovered.original_class}"
            )
        original_package = _class_package(recovered.original_class)
        matching_mappings = sorted(
            (
                mapping
                for mapping in validated_mappings
                if mapping.source_module == recovered.source_module
                and _is_package_or_child(
                    original_package, mapping.original_package
                )
            ),
            key=lambda mapping: len(mapping.original_package),
            reverse=True,
        )

        if not matching_mappings:
            if _is_package_or_child(original_package, "io.confluent"):
                raise MagicContractError(
                    "io.confluent 源码缺少所属 module 的 io.automq package mapping："
                    f"{recovered.original_class}"
                )
            continue
        package_mapping = matching_mappings[0]
        expected_package = (
            package_mapping.rewritten_package
            + original_package[len(package_mapping.original_package) :]
        )
        if recovered.source_package != expected_package:
            raise MagicContractError(
                f"Java package 未按 mapping 迁移：{recovered.original_class}；"
                f"期望 {expected_package}，实际 {recovered.source_package}"
            )

    dynamic_references = _as_list(payload.get("dynamic_references"), "dynamic_references")
    migrated_packages = {
        mapping.original_package
        for mapping in validated_mappings
        if mapping.original_package != mapping.rewritten_package
    }
    evaluate_references, affected_evaluate_references = (
        _read_evaluate_dynamic_references(
            evaluate_dynamic_loading, migrated_packages
        )
    )
    required_evaluate_references = set(affected_evaluate_references)
    covered_evaluate_references: set[str] = set()
    for entry in dynamic_references:
        mapping = _as_mapping(entry, "dynamic reference")
        _non_empty_string(mapping.get("kind"), "dynamic reference kind")
        original = _non_empty_string(
            mapping.get("original"), "dynamic reference original"
        )
        rewritten = _non_empty_string(
            mapping.get("rewritten"), "dynamic reference rewritten"
        )
        if not isinstance(mapping.get("verified"), bool) or not mapping["verified"]:
            raise MagicContractError("每个 dynamic reference 都必须标记 verified: true")
        evaluate_reference_value = mapping.get("evaluate_reference")
        evaluate_reference: str | None = None
        if evaluate_reference_value is not None:
            evaluate_reference = _non_empty_string(
                evaluate_reference_value, "dynamic reference evaluate_reference"
            )
            if evaluate_reference not in evaluate_references:
                raise MagicContractError(
                    "dynamic reference evaluate_reference 不在 Evaluate 动态加载结果中："
                    f"{evaluate_reference}"
                )
            if evaluate_reference in covered_evaluate_references:
                raise MagicContractError(
                    f"dynamic reference evaluate_reference 重复：{evaluate_reference}"
                )
        matching_migrations = sorted(
            (
                package_mapping
                for package_mapping in validated_mappings
                if package_mapping.original_package
                != package_mapping.rewritten_package
                and _references_any_package(
                    original, {package_mapping.original_package}
                )
            ),
            key=lambda package_mapping: len(package_mapping.original_package),
            reverse=True,
        )
        if matching_migrations and _references_any_package(
            rewritten, migrated_packages
        ):
            raise MagicContractError(
                "受 package 迁移影响的 dynamic reference 仍引用旧 package："
                f"{original} -> {rewritten}"
            )
        if matching_migrations and not _references_any_package(
            rewritten, {matching_migrations[0].rewritten_package}
        ):
            raise MagicContractError(
                "受 package 迁移影响的 dynamic reference 未迁移到对应 package："
                f"{original} -> {rewritten}"
            )
        if evaluate_reference is not None:
            expected_packages = affected_evaluate_references.get(
                evaluate_reference, frozenset()
            )
            matched_packages = {
                package_mapping.original_package
                for package_mapping in matching_migrations
            }
            if expected_packages and expected_packages.isdisjoint(matched_packages):
                raise MagicContractError(
                    "dynamic reference original 与 Evaluate 动态加载项的迁移 package "
                    f"不一致：{evaluate_reference}"
                )
            covered_evaluate_references.add(evaluate_reference)

    missing_evaluate_references = sorted(
        required_evaluate_references - covered_evaluate_references
    )
    if missing_evaluate_references:
        raise MagicContractError(
            "compatibility.dynamic_references 未覆盖受包迁移影响的 Evaluate 动态加载项："
            + ", ".join(missing_evaluate_references)
        )

    _as_list(payload.get("breaking_changes"), "breaking_changes")
    unresolved = _as_list(payload.get("unresolved"), "compatibility unresolved")
    for entry in unresolved:
        _non_empty_string(entry, "unresolved compatibility reference")
    return bool(unresolved)


def _references_any_package(value: str, packages: set[str]) -> bool:
    normalized = value.replace("/", ".")
    return any(
        _contains_qualified_name(normalized, package_name)
        for package_name in packages
    )


def _read_evaluate_dynamic_references(
    payload: dict[str, Any], migrated_packages: set[str]
) -> tuple[set[str], dict[str, frozenset[str]]]:
    references: set[str] = set()
    affected: dict[str, frozenset[str]] = {}
    for field, runtime_value_fields in DYNAMIC_RUNTIME_VALUE_FIELDS.items():
        entries = _as_list(
            payload.get(field, []), f"Evaluate dynamic-loading {field}"
        )
        for index, entry in enumerate(entries):
            reference = f"{field}[{index}]"
            references.add(reference)
            string_values = tuple(
                _iter_dynamic_runtime_values(entry, runtime_value_fields)
            )
            affected_packages = frozenset(
                package_name
                for package_name in migrated_packages
                if any(
                    _references_any_package(value, {package_name})
                    for value in string_values
                )
            )
            if affected_packages:
                affected[reference] = affected_packages
    return references, affected


def _iter_dynamic_runtime_values(
    entry: Any, runtime_value_fields: frozenset[str]
) -> Iterator[str]:
    if not isinstance(entry, dict):
        yield from _iter_string_values(entry)
        return
    for field in runtime_value_fields:
        if field in entry:
            yield from _iter_string_values(entry[field])


def _iter_string_values(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for nested in value.values():
            yield from _iter_string_values(nested)
    elif isinstance(value, list):
        for nested in value:
            yield from _iter_string_values(nested)


def _validate_project_manifest(
    project_root: Path,
    payload: dict[str, Any],
    expected_project_relative: str,
    source_components: dict[str, SourceComponent],
) -> tuple[dict[str, Path], set[Path], Path]:
    if payload.get("project_root") != expected_project_relative:
        raise MagicContractError("project-manifest.project_root 与 task.yaml 不一致")
    _non_empty_string(payload.get("connector_name"), "project connector_name")
    _non_empty_string(payload.get("version"), "project version")
    modules = _as_list(payload.get("modules"), "project modules")
    if not modules:
        raise MagicContractError("project-manifest.modules 至少需要一个模块")
    kinds: set[str] = set()
    names: set[str] = set()
    paths: set[str] = set()
    source_jars: dict[str, str] = {}
    source_module_roots: dict[str, Path] = {}
    production_module_roots: set[Path] = set()
    production_poms: set[Path] = set()
    for entry in modules:
        module = _as_mapping(entry, "project module")
        name = _non_empty_string(module.get("name"), "module name")
        path = _non_empty_string(module.get("path"), f"module {name} path")
        kind = _non_empty_string(module.get("kind"), f"module {name} kind")
        if kind not in {"source", "distribution", "e2e-tests", "auxiliary"}:
            raise MagicContractError(f"module {name} kind 无效：{kind}")
        if name in names:
            raise MagicContractError(f"模块名称重复：{name}")
        names.add(name)
        if path in paths:
            raise MagicContractError(f"模块路径重复：{path}")
        paths.add(path)
        kinds.add(kind)
        module_root = _validate_project_relative_path(project_root, path, f"module {name} path")
        module_pom = module_root / "pom.xml"
        _require_file(module_pom, f"模块 {name} 缺少 pom.xml")
        if kind in {"source", "distribution", "auxiliary"}:
            production_poms.add(module_pom)
            production_module_roots.add(module_root)
        if kind == "source":
            source_jar = _non_empty_string(
                module.get("source_jar"), f"module {name} source_jar"
            )
            source_component = _match_source_component(source_jar, source_components)
            if source_component is None:
                raise MagicContractError(
                    f"source module {name} 的 source_jar 未对应源码组件：{source_jar}"
                )
            if source_component.archive_path in source_jars:
                raise MagicContractError(
                    "多个 source module 指向同一原始 JAR："
                    f"{source_component.archive_path}"
                )
            if name != source_component.source_module:
                raise MagicContractError(
                    f"source module {name} 与原始 JAR 的 component-map 名称不一致"
                )
            if not _matches_original_jar_name(
                name, set(source_component.identity_names)
            ):
                raise MagicContractError(
                    f"source module {name} 必须按其原始 JAR 命名："
                    f"允许 {sorted(source_component.identity_names)}"
                )
            artifact_id = _read_maven_artifact_id(module_pom, project_root)
            if artifact_id != name:
                raise MagicContractError(
                    f"source module {name} 的 Maven artifactId 必须与 module 名称相同"
                )
            source_jars[source_component.archive_path] = name
            source_module_roots[name] = module_root
        elif module.get("source_jar") is not None:
            raise MagicContractError(f"非 source module {name} 不得声明 source_jar")
    if not {"source", "distribution", "e2e-tests"}.issubset(kinds):
        raise MagicContractError("project-manifest 必须包含 source、distribution 和 e2e-tests 模块")
    expected_plugin_jars = {
        archive_path
        for archive_path, component in source_components.items()
        if component.classification == "plugin_owned"
    }
    missing_plugin_jars = sorted(expected_plugin_jars - set(source_jars))
    if missing_plugin_jars:
        raise MagicContractError(
            "plugin_owned 原始 JAR 必须各自对应 source module："
            + ", ".join(missing_plugin_jars)
        )
    missing_source_modules = sorted(
        {
            component.source_module
            for component in source_components.values()
        }
        - set(source_module_roots)
    )
    if missing_source_modules:
        raise MagicContractError(
            "component-map 的 source_module 未在 project-manifest 中声明："
            + ", ".join(missing_source_modules)
        )
    root_pom = project_root / "pom.xml"
    _require_file(root_pom, "项目根目录缺少 pom.xml")
    _read_maven_pom(root_pom)
    _reject_maven_system_dependencies(
        {root_pom, *production_poms}, source_components
    )

    distribution = _as_mapping(payload.get("distribution"), "project distribution")
    distribution_path = _non_empty_string(distribution.get("path"), "distribution.path")
    _validate_project_relative_path(
        project_root, distribution_path, "distribution.path"
    )
    zip_name = _non_empty_string(distribution.get("zip_name"), "distribution.zip_name")
    if _non_empty_string(payload.get("version"), "project version") not in zip_name:
        raise MagicContractError("distribution.zip_name 必须包含 Connector 版本")
    e2e_tests = _as_mapping(payload.get("e2e_tests"), "project e2e_tests")
    e2e_path = _non_empty_string(e2e_tests.get("path"), "e2e_tests.path")
    e2e_root = _validate_project_relative_path(project_root, e2e_path, "e2e_tests.path")
    _require_file(e2e_root / "pom.xml", "e2e-tests 模块缺少 pom.xml")
    if not any(path.is_file() for path in e2e_root.rglob("*.java")):
        raise MagicContractError("生成的 e2e-tests 模块必须包含 Java 测试源码")
    return source_module_roots, production_module_roots, e2e_root


def _read_maven_artifact_id(pom_path: Path, project_root: Path) -> str:
    root = _read_maven_pom(pom_path)
    for child in root:
        if _xml_local_name(child.tag) == "artifactId":
            expression = _non_empty_string(child.text, f"{pom_path} artifactId")
            properties = _read_maven_properties_with_parents(
                pom_path, project_root.resolve(), set()
            )
            return _resolve_maven_value(
                expression, properties, f"{pom_path} artifactId"
            )
    raise MagicContractError(f"source module POM 缺少 artifactId：{pom_path}")


def _read_maven_properties(root: ET.Element, pom_path: Path) -> dict[str, str]:
    properties: dict[str, str] = {}
    properties_element = next(
        (child for child in root if _xml_local_name(child.tag) == "properties"),
        None,
    )
    if properties_element is None:
        return properties
    for property_element in properties_element:
        name = _xml_local_name(property_element.tag)
        properties[name] = _non_empty_string(
            property_element.text, f"{pom_path} property {name}"
        )
    return properties


def _read_maven_properties_with_parents(
    pom_path: Path, project_root: Path, visited: set[Path]
) -> dict[str, str]:
    pom_path = pom_path.resolve()
    if pom_path in visited:
        return {}
    visited.add(pom_path)
    root = _read_maven_pom(pom_path)
    properties: dict[str, str] = {}
    parent_element = next(
        (child for child in root if _xml_local_name(child.tag) == "parent"),
        None,
    )
    if parent_element is not None:
        relative_element = next(
            (
                child
                for child in parent_element
                if _xml_local_name(child.tag) == "relativePath"
            ),
            None,
        )
        parent_relative = (
            "../pom.xml"
            if relative_element is None
            else (relative_element.text or "").strip()
        )
        if parent_relative:
            candidate_parent = (pom_path.parent / parent_relative).resolve()
            try:
                candidate_parent.relative_to(project_root)
            except ValueError:
                candidate_parent = None
            if candidate_parent is not None and candidate_parent.is_file():
                properties.update(
                    _read_maven_properties_with_parents(
                        candidate_parent, project_root, visited
                    )
                )
    properties.update(_read_maven_properties(root, pom_path))
    return properties


def _reject_maven_system_dependencies(
    pom_paths: set[Path], source_components: dict[str, SourceComponent]
) -> None:
    protected_components = [
        (
            component.source_module,
            PurePosixPath(component.archive_path).name,
            component.identity_names,
        )
        for component in source_components.values()
    ]
    for pom_path in sorted(pom_paths):
        root = _read_maven_pom(pom_path)
        dependencies = next(
            (
                child
                for child in root
                if _xml_local_name(child.tag) == "dependencies"
            ),
            None,
        )
        if dependencies is None:
            continue
        dependency_elements = [
            element
            for element in dependencies
            if _xml_local_name(element.tag) == "dependency"
        ]
        for dependency in dependency_elements:
            fields = {
                _xml_local_name(field.tag): (field.text or "").strip()
                for field in dependency
            }
            system_path = fields.get("systemPath")
            if not system_path and fields.get("scope") != "system":
                continue
            artifact_id = fields.get("artifactId", "")
            system_name = PurePosixPath(system_path or "").name
            brings_back_source_binary = any(
                (
                    artifact_id
                    and artifact_id in {source_module, *identity_names}
                )
                or (system_name and system_name == archive_name)
                for source_module, archive_name, identity_names in protected_components
            )
            if brings_back_source_binary:
                raise MagicContractError(
                    "生成工程不得通过 Maven systemPath 或 system scope "
                    f"带回已源码化的原始 JAR：{pom_path}"
                )


def _resolve_maven_value(value: str, properties: dict[str, str], label: str) -> str:
    resolved = value
    for _ in range(20):
        matches = MAVEN_PROPERTY_PATTERN.findall(resolved)
        if not matches:
            return _non_empty_string(resolved, label)
        changed = False
        for property_name in matches:
            replacement = properties.get(property_name)
            if replacement is None:
                raise MagicContractError(
                    f"{label} 包含无法解析的 Maven 属性：{property_name}"
                )
            token = "${" + property_name + "}"
            next_value = resolved.replace(token, replacement)
            changed = changed or next_value != resolved
            resolved = next_value
        if not changed:
            break
    raise MagicContractError(f"{label} 包含循环 Maven 属性：{value}")


def _read_maven_pom(pom_path: Path) -> ET.Element:
    try:
        return ET.parse(pom_path).getroot()
    except (OSError, ET.ParseError) as exc:
        raise MagicContractError(f"无法读取 Maven POM：{pom_path}") from exc


def _xml_local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _read_maven_production_roots(
    module_root: Path, project_root: Path
) -> list[tuple[Path, bool]]:
    pom_path = module_root / "pom.xml"
    pom = _read_maven_pom(pom_path)
    properties = _read_maven_properties_with_parents(
        pom_path, project_root.resolve(), set()
    )
    properties.update(
        {
            "basedir": str(module_root),
            "project.basedir": str(module_root),
        }
    )
    build = next(
        (child for child in pom if _xml_local_name(child.tag) == "build"), None
    )
    source_directories = ["src/main/java"]
    resource_directories = ["src/main/resources"]
    if build is not None:
        source_directory = next(
            (
                child
                for child in build
                if _xml_local_name(child.tag) == "sourceDirectory"
            ),
            None,
        )
        if source_directory is not None and (source_directory.text or "").strip():
            source_directories = [(source_directory.text or "").strip()]
        resources = next(
            (
                child
                for child in build
                if _xml_local_name(child.tag) == "resources"
            ),
            None,
        )
        if resources is not None:
            configured_resources = [
                (directory.text or "").strip()
                for resource in resources
                if _xml_local_name(resource.tag) == "resource"
                for directory in resource
                if _xml_local_name(directory.tag) == "directory"
                and (directory.text or "").strip()
            ]
            if configured_resources:
                resource_directories = configured_resources

    root_specs = [(value, True) for value in source_directories]
    root_specs.extend((value, False) for value in resource_directories)
    roots: list[tuple[Path, bool]] = []
    for value, java_sources in root_specs:
        try:
            resolved_value = _resolve_maven_value(
                value, properties, f"{pom_path} production root"
            )
        except MagicContractError:
            continue
        configured_path = Path(resolved_value)
        candidate = (
            configured_path
            if configured_path.is_absolute()
            else module_root / configured_path
        ).resolve()
        try:
            candidate.relative_to(project_root.resolve())
        except ValueError:
            continue
        if candidate.is_dir():
            roots.append((candidate, java_sources))
    return roots


def _read_java_package(source_path: Path) -> str:
    try:
        source = source_path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        raise MagicContractError(f"无法读取 Java 源码：{source_path}") from exc
    match = JAVA_PACKAGE_PATTERN.search(
        _strip_java_comments(source, preserve_literals=False)
    )
    if match is None:
        raise MagicContractError(f"Java 源码缺少可识别的 package 声明：{source_path}")
    return match.group(1)


def _strip_java_comments(source: str, preserve_literals: bool = True) -> str:
    """Remove Java comments and optionally mask literals, preserving line structure."""

    output: list[str] = []
    index = 0
    state = "code"
    while index < len(source):
        if state == "code":
            if source.startswith("//", index):
                output.extend((" ", " "))
                index += 2
                state = "line_comment"
                continue
            if source.startswith("/*", index):
                output.extend((" ", " "))
                index += 2
                state = "block_comment"
                continue
            if source.startswith('"""', index):
                output.append('"""' if preserve_literals else "   ")
                index += 3
                state = "text_block"
                continue
            if source[index] == '"':
                output.append(source[index] if preserve_literals else " ")
                index += 1
                state = "string"
                continue
            if source[index] == "'":
                output.append(source[index] if preserve_literals else " ")
                index += 1
                state = "character"
                continue
            output.append(source[index])
            index += 1
            continue

        if state == "line_comment":
            if source[index] in "\r\n":
                output.append(source[index])
                state = "code"
            else:
                output.append(" ")
            index += 1
            continue

        if state == "block_comment":
            if source.startswith("*/", index):
                output.extend((" ", " "))
                index += 2
                state = "code"
            else:
                output.append(source[index] if source[index] in "\r\n" else " ")
                index += 1
            continue

        if state == "text_block" and source.startswith('"""', index):
            output.append('"""' if preserve_literals else "   ")
            index += 3
            state = "code"
            continue

        character = source[index]
        output.append(
            character
            if preserve_literals or character in "\r\n"
            else " "
        )
        index += 1
        if character == "\\" and index < len(source):
            escaped = source[index]
            output.append(
                escaped
                if preserve_literals or escaped in "\r\n"
                else " "
            )
            index += 1
        elif (state == "string" and character == '"') or (
            state == "character" and character == "'"
        ):
            state = "code"

    return "".join(output)


def _validate_migrated_source_references(
    project_root: Path,
    source_module_roots: dict[str, Path],
    production_module_roots: set[Path],
    recovered_classes: list[RecoveredClass],
) -> None:
    for recovered in recovered_classes:
        if recovered.status == "unresolved" or recovered.source_path is None:
            continue
        module_root = source_module_roots.get(recovered.source_module)
        if module_root is None:
            raise MagicContractError(
                f"恢复记录引用了未知 source module：{recovered.source_module}"
            )
        source_path = (project_root / recovered.source_path).resolve()
        try:
            source_path.relative_to(module_root.resolve())
        except ValueError as exc:
            raise MagicContractError(
                "恢复源码必须位于对应 source module 内："
                f"{recovered.original_class} -> {recovered.source_path}"
            ) from exc

    original_classes = {
        recovered.original_class
        for recovered in recovered_classes
        if recovered.status != "unresolved"
        and _is_package_or_child(recovered.original_class, "io.confluent")
    }

    production_files: set[Path] = set()
    for module_root in production_module_roots:
        for production_root, java_sources in _read_maven_production_roots(
            module_root, project_root
        ):
            candidates = (
                production_root.rglob("*.java")
                if java_sources
                else production_root.rglob("*")
            )
            production_files.update(path for path in candidates if path.is_file())

    for path in sorted(production_files):
        try:
            content = path.read_text(encoding="utf-8")
        except UnicodeError:
            continue
        except OSError as exc:
            raise MagicContractError(
                f"无法读取 source module 生产源码或资源：{path}"
            ) from exc
        if path.suffix == ".java":
            package_match = JAVA_PACKAGE_PATTERN.search(
                _strip_java_comments(content, preserve_literals=False)
            )
            if (
                package_match is not None
                and _is_package_or_child(package_match.group(1), "io.confluent")
            ):
                raise MagicContractError(
                    "生产源码中的 io.confluent package 必须迁移到 io.automq："
                    f"{path.relative_to(project_root)}"
                )
            searchable = _strip_java_comments(content)
        else:
            searchable = content
        stale_class = next(
            (
                class_name
                for class_name in sorted(original_classes)
                if _references_migrated_class(searchable, class_name, path.suffix)
            ),
            None,
        )
        if stale_class is not None:
            raise MagicContractError(
                "source module 仍引用迁移前的私有 package："
                f"{path.relative_to(project_root)}:{stale_class}"
            )


def _references_migrated_class(
    content: str, class_name: str, suffix: str
) -> bool:
    if _contains_qualified_name(content, class_name):
        return True
    if suffix != ".java":
        return False
    package_name, _, simple_name = class_name.rpartition(".")
    wildcard_import = re.compile(
        rf"\bimport\s+(?:static\s+)?{re.escape(package_name)}\.\*\s*;"
    )
    if wildcard_import.search(content) is None:
        return False
    without_import = wildcard_import.sub("", content)
    return _contains_qualified_name(without_import, simple_name)


def _contains_qualified_name(content: str, qualified_name: str) -> bool:
    boundary = rf"(?<![A-Za-z0-9_$]){re.escape(qualified_name)}(?![A-Za-z0-9_$])"
    return re.search(boundary, content) is not None


def _class_package(class_name: str) -> str:
    package, separator, _ = class_name.rpartition(".")
    if not separator or not package:
        raise MagicContractError(f"class 必须使用限定包名：{class_name}")
    return package


def _is_package_or_child(value: str, prefix: str) -> bool:
    return value == prefix or value.startswith(f"{prefix}.")


def _validate_e2e_migration(
    attempt_dir: Path,
    payload: dict[str, Any],
    expected_sha256: str,
    expected_evaluate_attempt: str,
    project_root: Path,
    e2e_root: Path,
    baseline_ids: set[str],
    baseline_test_sources: dict[str, str],
) -> None:
    if payload.get("status") != "COMPLETE":
        raise MagicContractError("e2e-migration.status 必须是 COMPLETE")
    if payload.get("evaluate_attempt") != expected_evaluate_attempt:
        raise MagicContractError("e2e-migration.evaluate_attempt 与最新 Evaluate 不一致")
    if payload.get("source_zip_sha256") != expected_sha256:
        raise MagicContractError("e2e-migration.source_zip_sha256 与工作项不一致")
    migrated_list = _as_string_list(
        payload.get("baseline_scenario_ids"), "baseline_scenario_ids", True
    )
    if len(migrated_list) != len(set(migrated_list)):
        raise MagicContractError("baseline_scenario_ids 不得重复")
    migrated_ids = set(migrated_list)
    if migrated_ids != baseline_ids:
        raise MagicContractError("e2e-migration.baseline_scenario_ids 必须完整匹配 Evaluate 行为基线")
    scenario_migrations = _as_list(
        payload.get("scenario_migrations"), "e2e scenario_migrations"
    )
    migrated_scenarios: set[str] = set()
    for entry in scenario_migrations:
        migration = _as_mapping(entry, "e2e scenario migration")
        scenario_id = _non_empty_string(
            migration.get("scenario_id"), "e2e scenario migration scenario_id"
        )
        if scenario_id not in baseline_test_sources:
            raise MagicContractError(
                f"e2e scenario migration 引用了非基线场景：{scenario_id}"
            )
        if scenario_id in migrated_scenarios:
            raise MagicContractError(
                f"e2e scenario migration 场景重复：{scenario_id}"
            )
        migrated_scenarios.add(scenario_id)
        evaluate_test_source = _non_empty_string(
            migration.get("evaluate_test_source"),
            f"e2e 场景 {scenario_id} evaluate_test_source",
        )
        if evaluate_test_source != baseline_test_sources[scenario_id]:
            raise MagicContractError(
                f"e2e 场景 {scenario_id} evaluate_test_source 与 Evaluate 不一致"
            )
        migrated_test_source = _non_empty_string(
            migration.get("migrated_test_source"),
            f"e2e 场景 {scenario_id} migrated_test_source",
        )
        migrated_test = _validate_project_relative_file(
            project_root,
            migrated_test_source,
            f"e2e 场景 {scenario_id} migrated_test_source",
            required=True,
        )
        try:
            migrated_test.relative_to(e2e_root)
        except ValueError as exc:
            raise MagicContractError(
                f"e2e 场景 {scenario_id} migrated_test_source 必须位于 e2e-tests module"
            ) from exc
        if migrated_test.suffix != ".java":
            raise MagicContractError(
                f"e2e 场景 {scenario_id} migrated_test_source 必须是 Java 测试源码"
            )
        _as_string_list(
            migration.get("adaptations"),
            f"e2e 场景 {scenario_id} adaptations",
            require_non_empty=True,
        )
        _validate_evidence(
            attempt_dir,
            migration.get("evidence"),
            f"e2e 场景 {scenario_id} migration evidence",
            required=True,
        )
    if migrated_scenarios != baseline_ids:
        missing = sorted(baseline_ids - migrated_scenarios)
        extra = sorted(migrated_scenarios - baseline_ids)
        raise MagicContractError(
            "e2e scenario_migrations 必须逐项覆盖行为基线"
            f"；缺少={missing}；多余={extra}"
        )
    copied_paths = _as_string_list(payload.get("copied_paths"), "e2e copied_paths", True)
    for relative in copied_paths:
        candidate = _validate_project_relative_path(project_root, relative, "e2e copied path")
        if not candidate.exists():
            raise MagicContractError(f"e2e copied path 不存在：{relative}")
    contract_path = _non_empty_string(payload.get("test_contract"), "e2e test_contract")
    contract = _validate_project_relative_path(project_root, contract_path, "e2e test_contract")
    _require_file(contract, "迁移后的 e2e-tests/test-contract.yaml 不存在")
    _validate_evidence(
        attempt_dir,
        payload.get("evidence"),
        "e2e-migration evidence",
        required=True,
    )


def _validate_e2e_test_contract(
    project_root: Path, migration: dict[str, Any], package_origin: str
) -> None:
    contract_path = _non_empty_string(migration.get("test_contract"), "e2e test_contract")
    contract = _load_contract(_validate_project_relative_path(project_root, contract_path, "e2e test_contract"))
    if contract.get("plugin_zip_property") != "connector.plugin.zip":
        raise MagicContractError("迁移后的 test-contract 必须使用 connector.plugin.zip")
    if contract.get("runtime_profile_property") != "connector.runtime.profile":
        raise MagicContractError(
            "迁移后的 test-contract 必须使用 connector.runtime.profile"
        )
    original_command = _non_empty_string(
        contract.get("original_test_command"), "migrated original_test_command"
    )
    rewritten_command = _non_empty_string(
        contract.get("rewritten_test_command"), "migrated rewritten_test_command"
    )
    if "-Dconnector.runtime.profile=original" not in original_command:
        raise MagicContractError("迁移后的 original_test_command 必须使用 original profile")
    if "-Dconnector.runtime.profile=rewritten" not in rewritten_command:
        raise MagicContractError("迁移后的 rewritten_test_command 必须使用 rewritten profile")
    profiles = _as_mapping(contract.get("runtime_profiles"), "migrated runtime_profiles")
    original = _as_mapping(profiles.get("original"), "migrated original runtime")
    rewritten = _as_mapping(profiles.get("rewritten"), "migrated rewritten runtime")
    _validate_runtime_profile(original, package_origin, "migrated original runtime")
    if rewritten.get("connect_distribution") != "apache":
        raise MagicContractError("迁移后的 rewritten runtime 必须使用 Apache Kafka Connect")
    for field in ("kafka_version", "kafka_connect_version"):
        if str(rewritten.get(field)) != "3.9.1":
            raise MagicContractError(f"迁移后的 rewritten runtime {field} 必须是 3.9.1")


def _read_evaluate_connectors(connectors_path: Path) -> tuple[str, set[str]]:
    connectors = _load_contract(connectors_path)
    package_origin = _as_mapping(connectors.get("package_origin"), "Evaluate package_origin")
    origin_type = _non_empty_string(package_origin.get("type"), "Evaluate package_origin.type")
    if origin_type not in {"confluent", "open_source"}:
        raise MagicContractError("成功的 Evaluate 必须声明 confluent 或 open_source 包来源")
    entrypoint_classes: set[str] = set()
    for entry in _as_list(connectors.get("connectors"), "Evaluate connectors"):
        connector = _as_mapping(entry, "Evaluate connector")
        entrypoint_classes.add(
            _non_empty_string(connector.get("class"), "Evaluate connector class")
        )
        task_class = connector.get("task_class")
        if task_class is not None:
            entrypoint_classes.add(
                _non_empty_string(task_class, "Evaluate connector task_class")
            )
    if not entrypoint_classes:
        raise MagicContractError("成功的 Evaluate 必须至少识别一个 Connector 入口")
    return origin_type, entrypoint_classes


def _read_baseline_test_sources(
    scenario_catalog_path: Path, baseline_ids: set[str]
) -> dict[str, str]:
    catalog = _load_contract(scenario_catalog_path)
    test_sources: dict[str, str] = {}
    for entry in _as_list(catalog.get("scenarios"), "Evaluate scenario catalog"):
        scenario = _as_mapping(entry, "Evaluate scenario")
        scenario_id = _non_empty_string(scenario.get("id"), "Evaluate scenario id")
        if scenario_id not in baseline_ids:
            continue
        if scenario.get("status") != "BASELINE_PASSED":
            raise MagicContractError(
                f"Evaluate 基线场景状态不是 BASELINE_PASSED：{scenario_id}"
            )
        if scenario_id in test_sources:
            raise MagicContractError(f"Evaluate 场景重复：{scenario_id}")
        test_sources[scenario_id] = _non_empty_string(
            scenario.get("test_source"), f"Evaluate 场景 {scenario_id} test_source"
        )
    if set(test_sources) != baseline_ids:
        missing = sorted(baseline_ids - set(test_sources))
        raise MagicContractError(
            "Evaluate scenario catalog 缺少基线测试来源：" + ", ".join(missing)
        )
    return test_sources


def _validate_runtime_profile(runtime: dict[str, Any], package_origin: str, label: str) -> None:
    if runtime.get("package_origin") != package_origin:
        raise MagicContractError(f"{label}.package_origin 与 Evaluate 不一致")
    if str(runtime.get("kafka_version")) != "3.9.1":
        raise MagicContractError(f"{label}.kafka_version 必须是 3.9.1")
    if package_origin == "confluent":
        if runtime.get("connect_distribution") != "confluent":
            raise MagicContractError(f"{label} 必须使用 Confluent Kafka Connect")
        if runtime.get("image") != CONFLUENT_CONNECT_IMAGE:
            raise MagicContractError(f"{label}.image 必须是 {CONFLUENT_CONNECT_IMAGE}")
    else:
        if runtime.get("connect_distribution") != "apache":
            raise MagicContractError(f"{label} 必须使用 Apache Kafka Connect")
        if str(runtime.get("kafka_connect_version")) != "3.9.1":
            raise MagicContractError(f"{label}.kafka_connect_version 必须是 3.9.1")


def _validate_build_summary(
    attempt_dir: Path,
    payload: dict[str, Any],
    project_root: Path,
    expected_source_modules: set[str],
) -> str:
    status = _non_empty_string(payload.get("status"), "build status")
    if status not in TERMINAL_STATUSES:
        raise MagicContractError(f"build-summary.status 无效：{status}")
    _non_empty_string(payload.get("command"), "build command")
    exit_code = payload.get("exit_code")
    if not isinstance(exit_code, int):
        raise MagicContractError("build-summary.exit_code 必须是整数")
    if status == "SUCCEEDED" and exit_code != 0:
        raise MagicContractError("build 成功时 exit_code 必须为 0")
    if not isinstance(payload.get("cleaned"), bool):
        raise MagicContractError("build-summary.cleaned 必须是布尔值")
    _validate_evidence(attempt_dir, payload.get("evidence"), "build evidence", required=True)
    distribution_value = payload.get("distribution_zip")
    if status != "SUCCEEDED" and distribution_value is None:
        return status
    distribution = _as_mapping(distribution_value, "distribution_zip")
    distribution_path = _non_empty_string(distribution.get("path"), "distribution_zip.path")
    retained = distribution.get("retained")
    if not isinstance(retained, bool):
        raise MagicContractError("distribution_zip.retained 必须是布尔值")
    if status == "SUCCEEDED":
        included_source_modules = set(
            _as_string_list(
                distribution.get("included_source_modules"),
                "distribution_zip.included_source_modules",
                require_non_empty=True,
            )
        )
        if included_source_modules != expected_source_modules:
            raise MagicContractError(
                "distribution ZIP 必须包含全部 source module 构建产物"
            )
        _validate_evidence(
            attempt_dir,
            distribution.get("contents_evidence"),
            "distribution_zip.contents_evidence",
            required=True,
        )
    _validate_project_relative_path(project_root, distribution_path, "distribution_zip.path")
    if retained:
        artifact = _validate_project_relative_path(project_root, distribution_path, "distribution_zip.path")
        _require_file(artifact, "保留的 distribution ZIP 不存在")
        checksum = _non_empty_string(distribution.get("sha256"), "distribution_zip.sha256")
        if not PROJECT_FINGERPRINT_PATTERN.fullmatch(checksum):
            raise MagicContractError("distribution_zip.sha256 必须是 64 位小写 SHA-256")
    return status


def _validate_issues(value: Any, attempt_dir: Path) -> list[dict[str, Any]]:
    entries = _as_list(value, "magic issues")
    issues: list[dict[str, Any]] = []
    for entry in entries:
        issue = _as_mapping(entry, "magic issue")
        for field in ("id", "category", "summary"):
            _non_empty_string(issue.get(field), f"magic issue {field}")
        evidence = issue.get("evidence", [])
        _validate_evidence(attempt_dir, evidence, f"issue {issue['id']} evidence", required=False)
        issues.append(issue)
    return issues


def _validate_evidence(
    attempt_dir: Path, value: Any, label: str, required: bool
) -> list[str]:
    entries = _as_string_list(value, label, require_non_empty=required)
    for relative in entries:
        _validate_attempt_reference(attempt_dir, relative, label)
    return entries


def _read_baseline_ids(path: Path, expected_sha256: str) -> set[str]:
    payload = _load_contract(path)
    if payload.get("source_zip_sha256") != expected_sha256:
        raise MagicContractError("Evaluate 行为基线的源 ZIP 指纹与工作项不一致")
    scenarios = _as_list(payload.get("scenarios"), "behavior baseline scenarios")
    identifiers: set[str] = set()
    for entry in scenarios:
        mapping = _as_mapping(entry, "behavior baseline scenario")
        identifier = _non_empty_string(mapping.get("scenario_id"), "baseline scenario_id")
        if identifier in identifiers:
            raise MagicContractError(f"行为基线场景重复：{identifier}")
        identifiers.add(identifier)
    if not identifiers:
        raise MagicContractError("Evaluate 行为基线不能为空")
    return identifiers


def _validate_project_tree(project_root: Path) -> None:
    if not project_root.is_dir():
        raise MagicContractError(f"project 根目录不存在：{project_root}")
    if project_root.is_symlink():
        raise MagicContractError("project 根目录不得是符号链接")
    for path in sorted(project_root.rglob("*")):
        if path.is_symlink():
            raise MagicContractError(f"project 不得包含符号链接：{path}")
        if path.is_dir() and path.name == "target":
            raise MagicContractError(f"提交 Magic 前必须清理 Maven target：{path}")
        if path.is_file() and path.suffix.casefold() in {".jar", ".class", ".zip"}:
            raise MagicContractError(f"project 不得保留未解释的二进制归档：{path}")


def _validate_project_relative_path(project_root: Path, value: str, label: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise MagicContractError(f"{label} 必须是 project 内的相对路径：{value}")
    candidate = (project_root / relative).resolve()
    try:
        candidate.relative_to(project_root)
    except ValueError as exc:
        raise MagicContractError(f"{label} 解析后超出 project：{value}") from exc
    return candidate


def _validate_project_relative_file(
    project_root: Path, value: str, label: str, required: bool
) -> Path:
    candidate = _validate_project_relative_path(project_root, value, label)
    if required:
        _require_file(candidate, f"{label} 不存在：{value}")
    return candidate


def _validate_attempt_reference(attempt_dir: Path, value: str, label: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise MagicContractError(f"{label} 必须是 attempt 内的相对路径：{value}")
    if relative.parts[0] not in {"outputs", "evidence"}:
        raise MagicContractError(f"{label} 必须位于 outputs/ 或 evidence/：{value}")
    candidate = (attempt_dir / relative).resolve()
    try:
        candidate.relative_to(attempt_dir)
    except ValueError as exc:
        raise MagicContractError(f"{label} 解析后超出当前 attempt：{value}") from exc
    if not candidate.exists():
        raise MagicContractError(f"{label} 引用不存在：{value}")
    return candidate


def _reject_attempt_binaries(attempt_dir: Path) -> None:
    for root_name in ("outputs", "evidence"):
        root = attempt_dir / root_name
        for path in root.rglob("*"):
            if path.is_symlink():
                raise MagicContractError(f"attempt 结果目录不得包含符号链接：{path}")
            if path.is_file() and path.suffix.casefold() in {".jar", ".class", ".zip"}:
                raise MagicContractError(f"Magic attempt 不得持久化原始二进制：{path}")


def _read_fingerprint(path: Path) -> str:
    value = path.read_text(encoding="ascii").strip()
    if not PROJECT_FINGERPRINT_PATTERN.fullmatch(value):
        raise MagicContractError("project-fingerprint.txt 必须是 64 位小写 SHA-256")
    return value


def _fingerprint_project(path: Path) -> str:
    # Import lazily so the contract script remains usable with the repository's
    # ``sys.path`` bootstrap when invoked directly.
    import sys

    repository_root = Path(__file__).resolve().parents[3]
    package_root = repository_root / "harness-core" / "src"
    if str(package_root) not in sys.path:
        sys.path.insert(0, str(package_root))
    from harness_core.fingerprinting import fingerprint_project

    try:
        return fingerprint_project(path)
    except (OSError, ValueError) as exc:
        raise MagicContractError(f"无法计算 project 指纹：{path}") from exc


def _load_contract(path: Path) -> dict[str, Any]:
    _require_file(path, f"缺少契约文件 {path}")
    try:
        payload = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise MagicContractError(f"无法读取 YAML：{path}") from exc
    mapping = _as_mapping(payload, str(path))
    if mapping.get("schema_version") != 1:
        raise MagicContractError(f"{path} 必须包含 schema_version: 1")
    return mapping


def _require_file(path: Path, message: str) -> None:
    if not path.is_file():
        raise MagicContractError(message)


def _as_mapping(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise MagicContractError(f"{label} 必须是映射")
    return value


def _as_list(value: Any, label: str) -> list[Any]:
    if not isinstance(value, list):
        raise MagicContractError(f"{label} 必须是列表")
    return value


def _as_string_list(value: Any, label: str, require_non_empty: bool = False) -> list[str]:
    entries = _as_list(value, label)
    result = [_non_empty_string(entry, label) for entry in entries]
    if require_non_empty and not result:
        raise MagicContractError(f"{label} 不得为空")
    return result


def _non_empty_string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise MagicContractError(f"{label} 必须是非空字符串")
    return value.strip()
