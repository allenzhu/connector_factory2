"""Validate the file contract produced by one connector-magic attempt."""

from __future__ import annotations

import re
import shlex
import unicodedata
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

PROJECT_LICENSE_TEMPLATE = Path(__file__).resolve().parents[1] / "assets/LICENSE"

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
JAVA_EMPTY_PACKAGE_PATTERN = re.compile(r"package[ \t\f\r\n]*;")
JAVA_TYPE_DECLARATION_PATTERN = re.compile(
    r"(?<![.\w$])(?:class|interface|enum|record)\b"
)
CONFLUENT_HEADER_COMMENT_PATTERN = re.compile(r"confluent", re.IGNORECASE)
SAFE_OPENREWRITE_SOURCE_RECIPES = frozenset(
    {
        "org.openrewrite.java.RemoveUnusedImports",
        "org.openrewrite.java.format.AutoFormat",
        "org.openrewrite.java.format.BlankLines",
        "org.openrewrite.java.format.EmptyNewlineAtEndOfFile",
        "org.openrewrite.java.format.MethodParamPad",
        "org.openrewrite.java.format.NoWhitespaceAfter",
        "org.openrewrite.java.format.NoWhitespaceBefore",
        "org.openrewrite.java.format.NormalizeFormat",
        "org.openrewrite.java.format.NormalizeLineBreaks",
        "org.openrewrite.java.format.NormalizeTabsOrSpaces",
        "org.openrewrite.java.format.PadEmptyForLoopComponents",
        "org.openrewrite.java.format.RemoveTrailingWhitespace",
        "org.openrewrite.java.format.SingleLineComments",
        "org.openrewrite.java.format.Spaces",
        "org.openrewrite.java.format.TabsAndIndents",
        "org.openrewrite.java.format.TypecastParenPad",
        "org.openrewrite.java.format.WrappingAndBraces",
    }
)
MAVEN_REACTOR_NARROWING_OPTIONS = frozenset(
    {
        "-n",
        "--non-recursive",
        "-f",
        "--file",
        "-pl",
        "--projects",
        "-rf",
        "--resume-from",
    }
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
    versions: frozenset[str] = frozenset()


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


@dataclass(frozen=True)
class MavenCommandContext:
    """Maven profile selectors and user properties from one recorded command."""

    active_profile_ids: frozenset[str] = frozenset()
    user_properties: tuple[tuple[str, str], ...] = ()


DEFAULT_MAVEN_COMMAND_CONTEXTS = (MavenCommandContext(),)


def validate_magic_attempt(
    attempt_dir: Path,
    expected_sha256: str,
    expected_project_version: str,
    project_dir: Path,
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
    project_dir = project_dir.expanduser().resolve()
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
    _validate_project_workspace(project_dir, project_root)
    _validate_project_tree(project_root)
    _validate_nonempty_java_package_directories(project_root)
    _validate_no_empty_java_package_declarations(project_root)

    summary = _load_contract(attempt_dir / "outputs/magic-summary.yaml")
    component_map = _load_contract(attempt_dir / "outputs/analysis/component-map.yaml")
    decompilation = _load_contract(attempt_dir / "outputs/analysis/decompilation.yaml")
    dependencies = _load_contract(attempt_dir / "outputs/analysis/dependencies.yaml")
    compatibility = _load_contract(attempt_dir / "outputs/analysis/compatibility.yaml")
    project_manifest = _load_contract(attempt_dir / "outputs/project-manifest.yaml")
    e2e_migration = _load_contract(attempt_dir / "outputs/e2e-migration.yaml")
    build_summary = _load_contract(attempt_dir / "outputs/build-summary.yaml")
    maven_command_contexts = _read_maven_command_contexts(build_summary, project_root)

    status = _validate_summary(
        summary,
        expected_sha256,
        expected_evaluate_attempt,
        expected_project_relative,
    )
    expected_project_version = _non_empty_string(
        expected_project_version, "expected project version"
    )
    project_version = _non_empty_string(
        project_manifest.get("version"), "project version"
    )
    if project_version != expected_project_version:
        raise MagicContractError(
            "project-manifest.version 与工作项 Connector 版本不一致"
        )
    inventory_jars = _read_component_inventory(
        component_inventory_path,
        expected_sha256,
        project_version=expected_project_version,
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
        maven_command_contexts,
    )
    _validate_migrated_source_references(
        project_root,
        source_module_roots,
        production_module_roots,
        recovered_classes,
        maven_command_contexts,
        fail_on_unresolved=status == "SUCCEEDED",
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
    e2e_test_contract = _validate_e2e_test_contract(
        project_root,
        e2e_migration,
        package_origin,
    )
    build_status = _validate_build_summary(
        attempt_dir,
        build_summary,
        project_root,
        set(source_module_roots),
        require_source_normalization=status == "SUCCEEDED",
    )
    if status == "SUCCEEDED":
        _validate_project_license(project_root)
        _validate_project_header_comments(
            project_root,
            production_module_roots,
            e2e_root,
            e2e_test_contract,
            maven_command_contexts,
        )
        _validate_java_source_format(
            project_root,
            production_module_roots,
            e2e_root,
            e2e_test_contract,
            maven_command_contexts,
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
    path: Path,
    expected_sha256: str,
    project_version: str | None = None,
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
        versions: set[str] = set()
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
                version_names = (
                    _version_name_variants(version) if version is not None else set()
                )
                matches_versioned_artifact = any(
                    jar_stem == f"{artifact_id}-{version_name}"
                    or jar_stem.startswith(f"{artifact_id}-{version_name}-")
                    for version_name in version_names
                )
                if jar_stem == artifact_id or matches_versioned_artifact:
                    artifact_ids.add(artifact_id)
                    if version is not None and matches_versioned_artifact:
                        versions.add(version)
        manifest = _as_mapping(
            component.get("manifest", {}),
            f"component inventory {archive_path} manifest",
        )
        for manifest_key in ("Implementation-Version", "Bundle-Version"):
            manifest_version = manifest.get(manifest_key)
            if manifest_version is None:
                continue
            version = _non_empty_string(
                manifest_version,
                f"component inventory {archive_path} manifest {manifest_key}",
            )
            if _version_marker_index(jar_stem, version) is not None:
                versions.add(version)
        if (
            project_version is not None
            and _version_marker_index(jar_stem, project_version) is not None
            and jar_stem not in artifact_ids
        ):
            versions.add(project_version)
        inventory_jars[archive_path] = InventoryJar(
            archive_path=archive_path,
            artifact_ids=frozenset(artifact_ids),
            versions=frozenset(versions),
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
            if _contains_known_version_fragment(source_module, inventory_jar.versions):
                raise MagicContractError(
                    f"组件 {archive_path} 的 source_module 不得包含原始 JAR 版本号："
                    f"{source_module}"
                )
            jar_name = PurePosixPath(inventory_jar.archive_path).name
            if not jar_name.casefold().endswith(".jar"):
                raise MagicContractError(
                    f"组件 {archive_path} 的 inventory path 必须是 JAR"
                )
            allowed_module_names = _module_identity_names(inventory_jar)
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


def _module_identity_names(inventory_jar: InventoryJar) -> set[str]:
    """Return stable names that can identify a source module's owning JAR."""

    jar_name = PurePosixPath(inventory_jar.archive_path).name
    jar_stem = jar_name[:-4] if jar_name.casefold().endswith(".jar") else jar_name
    candidates = {jar_stem}
    # Multiple matching pom.properties entries are ambiguous (for example a
    # shaded archive).  Keep the basename as the only identity in that case.
    if len(inventory_jar.artifact_ids) == 1:
        candidates.update(inventory_jar.artifact_ids)
    for version in sorted(inventory_jar.versions, key=len, reverse=True):
        marker_index = _version_marker_index(jar_stem, version)
        if marker_index is not None:
            candidates.add(jar_stem[:marker_index])
    return candidates


def _version_name_variants(version: str) -> set[str]:
    """Accept the common optional ``v`` prefix used in JAR filenames."""

    variants = {version}
    if version.casefold().startswith("v") and len(version) > 1:
        variants.add(version[1:])
    elif not version.casefold().startswith("v"):
        variants.add(f"v{version}")
    return variants


def _version_marker_index(value: str, version: str) -> int | None:
    """Locate an evidenced version suffix, allowing a following classifier."""

    indexes: list[int] = []
    for version_name in _version_name_variants(version):
        marker = f"-{version_name}"
        start = 0
        while (marker_index := value.find(marker, start)) >= 0:
            marker_end = marker_index + len(marker)
            if marker_index > 0 and (
                marker_end == len(value) or value[marker_end] == "-"
            ):
                indexes.append(marker_index)
            start = marker_index + 1
    return max(indexes) if indexes else None


def _contains_known_version_fragment(
    value: str, versions: frozenset[str] | set[str]
) -> bool:
    """Match only version fragments proven by inventory metadata, not arbitrary digits."""

    for version in versions:
        for version_name in _version_name_variants(version):
            escaped = re.escape(version_name)
            # Treat common artifact-name separators as version-fragment boundaries, while
            # avoiding a shorter numeric version matching the prefix of a longer
            # dotted version (for example ``1.0`` in ``1.0.0``).
            if (
                re.search(
                    rf"(?:^|[-_.]){escaped}(?=$|[-_.])(?!\.\d)",
                    value,
                )
                is not None
            ):
                return True
    return False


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
    maven_command_contexts: tuple[MavenCommandContext, ...] = (
        DEFAULT_MAVEN_COMMAND_CONTEXTS
    ),
) -> tuple[dict[str, Path], set[Path], Path]:
    if payload.get("project_root") != expected_project_relative:
        raise MagicContractError("project-manifest.project_root 与 task.yaml 不一致")
    _non_empty_string(payload.get("connector_name"), "project connector_name")
    project_version = _non_empty_string(payload.get("version"), "project version")
    modules = _as_list(payload.get("modules"), "project modules")
    if not modules:
        raise MagicContractError("project-manifest.modules 至少需要一个模块")
    kinds: set[str] = set()
    names: set[str] = set()
    paths: set[str] = set()
    source_jars: dict[str, str] = {}
    source_module_roots: dict[str, Path] = {}
    manifest_module_roots: set[Path] = set()
    manifest_poms: set[Path] = set()
    production_module_roots: set[Path] = set()
    production_poms: set[Path] = set()
    for entry in modules:
        module = _as_mapping(entry, "project module")
        name = _non_empty_string(module.get("name"), "module name")
        path = _non_empty_string(module.get("path"), f"module {name} path")
        kind = _non_empty_string(module.get("kind"), f"module {name} kind")
        if kind not in {"source", "distribution", "e2e-tests", "auxiliary"}:
            raise MagicContractError(f"module {name} kind 无效：{kind}")
        if kind != "source" and _contains_known_version_fragment(
            name, {project_version}
        ):
            raise MagicContractError(
                f"module {name} 名称不得包含已确认的版本号；"
                "版本只应出现在 project/POM version、source_jar 或 distribution 文件名中"
            )
        if name in names:
            raise MagicContractError(f"模块名称重复：{name}")
        names.add(name)
        if path in paths:
            raise MagicContractError(f"模块路径重复：{path}")
        paths.add(path)
        kinds.add(kind)
        module_root = _validate_project_relative_path(project_root, path, f"module {name} path")
        manifest_module_roots.add(module_root.resolve())
        module_pom = module_root / "pom.xml"
        _require_file(module_pom, f"模块 {name} 缺少 pom.xml")
        manifest_poms.add(module_pom)
        artifact_id = _read_maven_artifact_id(module_pom, project_root)
        if kind != "source" and _contains_known_version_fragment(
            artifact_id, {project_version}
        ):
            raise MagicContractError(
                f"module {name} 的 Maven artifactId 不得包含已确认的版本号："
                f"{artifact_id}"
            )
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
            version_bearing_identities = {
                identity
                for identity in source_component.identity_names
                if _contains_known_version_fragment(identity, {project_version})
            }
            if (
                _contains_known_version_fragment(name, {project_version})
                and not _matches_original_jar_name(
                    name, version_bearing_identities
                )
            ):
                raise MagicContractError(
                    f"source module {name} 名称不得包含已确认的 Connector 版本号；"
                    "版本只应出现在 project/POM version、source_jar 或 distribution 文件名中"
                )
            if (
                _contains_known_version_fragment(artifact_id, {project_version})
                and not _matches_original_jar_name(
                    artifact_id, version_bearing_identities
                )
            ):
                raise MagicContractError(
                    f"source module {name} 的 Maven artifactId 不得包含已确认的 "
                    f"Connector 版本号：{artifact_id}"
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
    root_artifact_id = _read_maven_artifact_id(root_pom, project_root)
    if _contains_known_version_fragment(root_artifact_id, {project_version}):
        raise MagicContractError(
            "项目根 Maven artifactId 不得包含已确认的版本号："
            f"{root_artifact_id}"
        )
    root_version = _read_maven_project_version(root_pom, project_root)
    if root_version != project_version:
        raise MagicContractError(
            "项目根 POM version 与 project-manifest.version 不一致"
        )
    reactor_module_roots: set[Path] = set()
    for context in maven_command_contexts:
        reactor_module_roots.update(
            _read_maven_reactor_module_roots(
                root_pom,
                project_root,
                context.active_profile_ids,
                dict(context.user_properties),
            )
        )
    undeclared_reactor_modules = sorted(
        path.relative_to(project_root).as_posix()
        for path in reactor_module_roots - manifest_module_roots
    )
    if undeclared_reactor_modules:
        raise MagicContractError(
            "Maven reactor module 未在 project-manifest 中声明："
            + ", ".join(undeclared_reactor_modules)
        )
    _reject_maven_system_dependencies(
        {root_pom, *production_poms}, source_components
    )
    effective_poms = {
        root_pom,
        *manifest_poms,
        *(module_root / "pom.xml" for module_root in reactor_module_roots),
    }
    effective_poms_with_parents: set[Path] = set()
    for pom_path in effective_poms:
        effective_poms_with_parents.update(
            model_path
            for model_path, _ in _read_local_maven_model_chain(
                pom_path, project_root
            )
        )
    undeclared_maven_projects = sorted(
        path.relative_to(project_root).as_posix()
        for path in project_root.rglob("pom.xml")
        if path.is_file() and path.resolve() not in effective_poms_with_parents
    )
    if undeclared_maven_projects:
        raise MagicContractError(
            "当前 Connector 工程不得包含未声明的其他 Maven 项目："
            + ", ".join(undeclared_maven_projects)
        )
    _reject_persistent_openrewrite_plugin(
        effective_poms_with_parents,
        project_root,
        maven_command_contexts,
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
    raise MagicContractError(f"Maven POM 缺少 artifactId：{pom_path}")


def _read_maven_command_contexts(
    build_summary: dict[str, Any],
    project_root: Path,
) -> tuple[MavenCommandContext, ...]:
    """Read effective profile selectors and properties for each Maven command."""

    jvm_config_tokens = _read_maven_option_file(
        project_root / ".mvn/jvm.config", ".mvn/jvm.config"
    )
    maven_config_tokens = _read_maven_option_file(
        project_root / ".mvn/maven.config", ".mvn/maven.config"
    )
    _reject_implicit_openrewrite_properties(
        jvm_config_tokens, ".mvn/jvm.config"
    )
    _reject_implicit_openrewrite_properties(
        maven_config_tokens, ".mvn/maven.config"
    )
    _reject_maven_reactor_narrowing(
        maven_config_tokens,
        ".mvn/maven.config 不得限制 Maven reactor module 范围",
    )

    implicit_active: set[str] = set()
    implicit_properties: dict[str, str] = {}
    _merge_maven_context_tokens(
        jvm_config_tokens,
        implicit_active,
        implicit_properties,
        include_profiles=False,
    )
    _merge_maven_context_tokens(
        maven_config_tokens,
        implicit_active,
        implicit_properties,
    )

    commands: list[str] = []
    build_command = build_summary.get("command")
    if isinstance(build_command, str):
        commands.append(build_command)
    normalization = build_summary.get("source_normalization")
    if isinstance(normalization, dict):
        normalization_command = normalization.get("command")
        if isinstance(normalization_command, str):
            commands.append(normalization_command)

    contexts: list[MavenCommandContext] = []
    for command in commands or [""]:
        active = set(implicit_active)
        user_properties = dict(implicit_properties)
        try:
            tokens = shlex.split(command)
        except ValueError:
            tokens = []
        _merge_maven_context_tokens(tokens[1:], active, user_properties)
        contexts.append(
            MavenCommandContext(
                active_profile_ids=frozenset(active),
                user_properties=tuple(sorted(user_properties.items())),
            )
        )
    return tuple(dict.fromkeys(contexts)) or DEFAULT_MAVEN_COMMAND_CONTEXTS


def _read_maven_option_file(path: Path, label: str) -> tuple[str, ...]:
    if not path.exists():
        return ()
    if not path.is_file():
        raise MagicContractError(f"{label} 必须是普通文件")
    try:
        content = path.read_text(encoding="utf-8")
        return tuple(shlex.split(content, comments=True, posix=True))
    except (OSError, UnicodeError, ValueError) as exc:
        raise MagicContractError(f"{label} 不是可解析的 Maven 配置") from exc


def _iter_maven_property_declarations(
    tokens: tuple[str, ...] | list[str],
) -> Iterator[tuple[str, str]]:
    index = 0
    while index < len(tokens):
        token = tokens[index]
        declaration: str | None = None
        if token in {"-D", "--define"}:
            index += 1
            if index < len(tokens):
                declaration = tokens[index]
        elif token.startswith("--define="):
            declaration = token[len("--define=") :]
        elif token.startswith("-D") and len(token) > 2:
            declaration = token[2:]
        if declaration:
            if "=" in declaration:
                property_name, property_value = declaration.split("=", 1)
            else:
                property_name, property_value = declaration, "true"
            if property_name:
                yield property_name, property_value
        index += 1


def _merge_maven_context_tokens(
    tokens: tuple[str, ...] | list[str],
    active_profile_ids: set[str],
    user_properties: dict[str, str],
    *,
    include_profiles: bool = True,
) -> None:
    for property_name, property_value in _iter_maven_property_declarations(tokens):
        user_properties[property_name] = property_value
    if not include_profiles:
        return

    index = 0
    while index < len(tokens):
        token = tokens[index]
        profile_value: str | None = None
        if token in {"-P", "--activate-profiles"}:
            index += 1
            if index < len(tokens):
                profile_value = tokens[index]
        elif token.startswith("--activate-profiles="):
            profile_value = token.split("=", 1)[1]
        elif token.startswith("-P") and len(token) > 2:
            profile_value = token[2:].removeprefix("=")
        if profile_value is not None:
            for selector in profile_value.split(","):
                selector = selector.strip()
                if not selector:
                    continue
                selector = selector.lstrip("?")
                deactivated = selector.startswith(("!", "-"))
                profile_id = selector.lstrip("!+-")
                if profile_id:
                    active_profile_ids.add(
                        f"!{profile_id}" if deactivated else profile_id
                    )
        index += 1


def _reject_implicit_openrewrite_properties(
    tokens: tuple[str, ...], label: str
) -> None:
    for property_name, _ in _iter_maven_property_declarations(tokens):
        if property_name.casefold().startswith("rewrite."):
            raise MagicContractError(
                f"{label} 不得隐式声明 OpenRewrite 参数：{property_name}"
            )


def _is_maven_reactor_narrowing_option(token: str) -> bool:
    normalized_token = token.casefold()
    option_name = normalized_token.split("=", 1)[0]
    compact_file_selection = (
        normalized_token.startswith("-f")
        and not normalized_token.startswith("--")
        and normalized_token not in {"-fae", "-ff", "-fn"}
    )
    return (
        option_name in MAVEN_REACTOR_NARROWING_OPTIONS
        or normalized_token.startswith(("-pl", "-rf"))
        or compact_file_selection
    )


def _reject_maven_reactor_narrowing(
    tokens: tuple[str, ...] | list[str], message: str
) -> None:
    if any(_is_maven_reactor_narrowing_option(token) for token in tokens):
        raise MagicContractError(message)


def _read_maven_project_version(pom_path: Path, project_root: Path) -> str:
    root = _read_maven_pom(pom_path)
    version_element = next(
        (child for child in root if _xml_local_name(child.tag) == "version"),
        None,
    )
    if version_element is None:
        parent = next(
            (child for child in root if _xml_local_name(child.tag) == "parent"),
            None,
        )
        if parent is not None:
            version_element = next(
                (child for child in parent if _xml_local_name(child.tag) == "version"),
                None,
            )
    if version_element is None:
        raise MagicContractError(f"Maven POM 缺少 project version：{pom_path}")
    expression = _non_empty_string(version_element.text, f"{pom_path} project version")
    properties = _read_maven_properties_with_parents(
        pom_path, project_root.resolve(), set()
    )
    return _resolve_maven_value(expression, properties, f"{pom_path} project version")


def _read_maven_reactor_module_roots(
    root_pom: Path,
    project_root: Path,
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
) -> set[Path]:
    project_root = project_root.resolve()
    maven_user_properties = maven_user_properties or {}
    module_roots: set[Path] = set()
    visited: set[Path] = set()

    def visit(pom_path: Path) -> None:
        pom_path = pom_path.resolve()
        if pom_path in visited:
            return
        visited.add(pom_path)
        pom = _read_maven_pom(pom_path)
        properties = _read_maven_properties_with_parents(
            pom_path,
            project_root,
            set(),
            active_maven_profiles,
            maven_user_properties,
        )
        properties.update(
            {
                "basedir": str(pom_path.parent),
                "project.basedir": str(pom_path.parent),
            }
        )
        model_elements = [
            pom,
            *_iter_active_maven_profiles(
                pom, active_maven_profiles, maven_user_properties
            ),
        ]
        module_elements = [
            child
            for model_element in model_elements
            for child in model_element
            if _xml_local_name(child.tag) == "modules"
        ]
        for modules in module_elements:
            for module in modules:
                if _xml_local_name(module.tag) != "module":
                    continue
                expression = _non_empty_string(
                    module.text, f"{pom_path} reactor module"
                )
                relative = _resolve_maven_value(
                    expression, properties, f"{pom_path} reactor module"
                )
                candidate = (pom_path.parent / relative).resolve()
                candidate_pom = candidate if candidate.is_file() else candidate / "pom.xml"
                try:
                    candidate_pom.relative_to(project_root)
                except ValueError as exc:
                    raise MagicContractError(
                        f"Maven reactor module 必须位于 project 内：{relative}"
                    ) from exc
                _require_file(candidate_pom, f"Maven reactor module 缺少 POM：{relative}")
                module_root = candidate_pom.parent.resolve()
                module_roots.add(module_root)
                visit(candidate_pom)

    visit(root_pom)
    return module_roots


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
    pom_path: Path,
    project_root: Path,
    visited: set[Path],
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
) -> dict[str, str]:
    pom_path = pom_path.resolve()
    if pom_path in visited:
        return {}
    visited.add(pom_path)
    root = _read_maven_pom(pom_path)
    maven_user_properties = maven_user_properties or {}
    properties: dict[str, str] = {}
    parent_pom = _read_local_maven_parent_pom(root, pom_path, project_root)
    if parent_pom is not None:
        properties.update(
            _read_maven_properties_with_parents(
                parent_pom,
                project_root,
                visited,
                active_maven_profiles,
                maven_user_properties,
            )
        )
    properties.update(_read_maven_properties(root, pom_path))
    for profile in _iter_active_maven_profiles(
        root, active_maven_profiles, maven_user_properties
    ):
        properties.update(_read_maven_properties(profile, pom_path))
    properties.update(maven_user_properties)
    return properties


def _read_local_maven_parent_pom(
    pom: ET.Element, pom_path: Path, project_root: Path
) -> Path | None:
    """Resolve a POM's local parent without leaving the generated project."""

    parent = next(
        (child for child in pom if _xml_local_name(child.tag) == "parent"), None
    )
    if parent is None:
        return None
    relative_element = next(
        (
            child
            for child in parent
            if _xml_local_name(child.tag) == "relativePath"
        ),
        None,
    )
    relative = (
        "../pom.xml"
        if relative_element is None
        else (relative_element.text or "").strip()
    )
    if not relative:
        return None
    candidate = (pom_path.parent / relative).resolve()
    try:
        candidate.relative_to(project_root.resolve())
    except ValueError:
        return None
    return candidate if candidate.is_file() else None


def _iter_active_maven_profiles(
    pom: ET.Element,
    active_profile_ids: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
) -> Iterator[ET.Element]:
    """Yield default profiles plus local profiles explicitly selected by ID."""

    profiles = next(
        (child for child in pom if _xml_local_name(child.tag) == "profiles"), None
    )
    if profiles is None:
        return
    maven_user_properties = maven_user_properties or {}
    profile_entries = [
        profile
        for profile in profiles
        if _xml_local_name(profile.tag) == "profile"
    ]
    explicit_profile_ids = {
        profile_id
        for profile_id in active_profile_ids
        if not profile_id.startswith("!")
    }
    deactivated_profile_ids = {
        profile_id[1:]
        for profile_id in active_profile_ids
        if profile_id.startswith("!")
    }
    local_profile_ids = {
        (child.text or "").strip()
        for profile in profile_entries
        for child in profile
        if _xml_local_name(child.tag) == "id" and (child.text or "").strip()
    }
    property_active_profile_ids = {
        _maven_profile_id(profile)
        for profile in profile_entries
        if _maven_profile_property_is_active(profile, maven_user_properties)
    }
    property_active_profile_ids.discard("")
    environment_profile_ids = {
        _maven_profile_id(profile)
        for profile in profile_entries
        if _maven_profile_has_environment_activation(profile)
    }
    environment_profile_ids.discard("")
    has_explicit_local_profile = bool(
        (explicit_profile_ids | property_active_profile_ids) & local_profile_ids
    )
    for profile in profile_entries:
        activation = next(
            (
                child
                for child in profile
                if _xml_local_name(child.tag) == "activation"
            ),
            None,
        )
        active_by_default = (
            next(
                (
                    (child.text or "").strip()
                    for child in activation
                    if _xml_local_name(child.tag) == "activeByDefault"
                ),
                "",
            )
            if activation is not None
            else ""
        )
        profile_id = _maven_profile_id(profile)
        if profile_id in deactivated_profile_ids:
            continue
        if (
            profile_id in explicit_profile_ids
            or profile_id in property_active_profile_ids
            # JDK, OS, and file activation can take effect without appearing
            # in the recorded command. Cover these profiles conservatively so
            # they cannot hide reactor modules or Java source roots.
            or profile_id in environment_profile_ids
            or (
                active_by_default.casefold() == "true"
                and not has_explicit_local_profile
            )
        ):
            yield profile


def _maven_profile_id(profile: ET.Element) -> str:
    return next(
        (
            (child.text or "").strip()
            for child in profile
            if _xml_local_name(child.tag) == "id"
        ),
        "",
    )


def _maven_profile_has_environment_activation(profile: ET.Element) -> bool:
    activation = next(
        (child for child in profile if _xml_local_name(child.tag) == "activation"),
        None,
    )
    return activation is not None and any(
        _xml_local_name(child.tag) in {"file", "jdk", "os"}
        for child in activation
    )


def _maven_profile_property_is_active(
    profile: ET.Element, maven_user_properties: dict[str, str]
) -> bool:
    activation = next(
        (child for child in profile if _xml_local_name(child.tag) == "activation"),
        None,
    )
    if activation is None:
        return False
    property_activation = next(
        (
            child
            for child in activation
            if _xml_local_name(child.tag) == "property"
        ),
        None,
    )
    if property_activation is None:
        return False
    name = next(
        (
            (child.text or "").strip()
            for child in property_activation
            if _xml_local_name(child.tag) == "name"
        ),
        "",
    )
    value = next(
        (
            (child.text or "").strip()
            for child in property_activation
            if _xml_local_name(child.tag) == "value"
        ),
        None,
    )
    if not name:
        return False
    if name.startswith("!"):
        return name[1:] not in maven_user_properties
    if value is not None and value.startswith("!"):
        return maven_user_properties.get(name) != value[1:]
    if name not in maven_user_properties:
        return False
    actual = maven_user_properties[name]
    if value is None:
        return True
    return actual == value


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


def _reject_persistent_openrewrite_plugin(
    pom_paths: set[Path],
    project_root: Path,
    maven_command_contexts: tuple[MavenCommandContext, ...],
) -> None:
    """Keep effective one-shot formatter configuration out of generated POMs."""

    for pom_path in sorted(pom_paths):
        pom = _read_maven_pom(pom_path)
        property_values: dict[str, set[str]] = {}
        for _, model in _read_local_maven_model_chain(pom_path, project_root):
            for properties in model.iter():
                if _xml_local_name(properties.tag) != "properties":
                    continue
                for property_element in properties:
                    property_value = (property_element.text or "").strip()
                    if property_value:
                        property_values.setdefault(
                            _xml_local_name(property_element.tag), set()
                        ).add(property_value)
        for context in maven_command_contexts:
            for property_name, property_value in context.user_properties:
                property_values.setdefault(property_name, set()).add(property_value)
        project_artifact_id = next(
            (
                (child.text or "").strip()
                for child in pom
                if _xml_local_name(child.tag) == "artifactId"
            ),
            "",
        )
        if project_artifact_id:
            for property_name in ("artifactId", "pom.artifactId", "project.artifactId"):
                property_values.setdefault(property_name, set()).add(project_artifact_id)
        for properties in pom.iter():
            if _xml_local_name(properties.tag) != "properties":
                continue
            for property_element in properties:
                property_name = _xml_local_name(property_element.tag)
                if property_name.casefold().startswith("rewrite."):
                    raise MagicContractError(
                        "生成工程 POM 不得声明 rewrite.* 属性；"
                        f"Magic 必须显式控制 OpenRewrite 参数：{pom_path}"
                    )
        for plugin in pom.iter():
            if _xml_local_name(plugin.tag) != "plugin":
                continue
            artifact_id = next(
                (
                    (child.text or "").strip()
                    for child in plugin
                    if _xml_local_name(child.tag) == "artifactId"
                ),
                "",
            )
            if _maven_expression_can_resolve_to(
                artifact_id, "rewrite-maven-plugin", property_values
            ):
                raise MagicContractError(
                    "生成工程 POM 不得保留 rewrite-maven-plugin 配置；"
                    "Magic 必须使用临时的全限定 OpenRewrite goal"
                )


def _maven_expression_can_resolve_to(
    expression: str,
    target: str,
    property_values: dict[str, set[str]],
) -> bool:
    candidates = {expression}
    visited: set[str] = set()
    for _ in range(20):
        if target in candidates:
            return True
        next_candidates: set[str] = set()
        for candidate in candidates - visited:
            visited.add(candidate)
            match = MAVEN_PROPERTY_PATTERN.search(candidate)
            if match is None:
                continue
            for replacement in property_values.get(match.group(1), set()):
                next_candidates.add(
                    candidate[: match.start()] + replacement + candidate[match.end() :]
                )
        if not next_candidates:
            return False
        candidates = next_candidates
    return target in candidates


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


def _read_build_helper_directories(
    build: ET.Element | None,
    goal: str,
    *,
    inherited: bool = False,
    resource_directories: bool = False,
) -> list[str]:
    """Read source or resource roots from a build-helper execution."""

    if build is None:
        return []
    plugins = next(
        (child for child in build if _xml_local_name(child.tag) == "plugins"),
        None,
    )
    if plugins is None:
        return []
    directories: list[str] = []
    for plugin in plugins:
        if _xml_local_name(plugin.tag) != "plugin":
            continue
        artifact_id = next(
            (
                (child.text or "").strip()
                for child in plugin
                if _xml_local_name(child.tag) == "artifactId"
            ),
            "",
        )
        if artifact_id != "build-helper-maven-plugin":
            continue
        if inherited and not _maven_element_is_inherited(plugin):
            continue
        plugin_configuration = next(
            (
                child
                for child in plugin
                if _xml_local_name(child.tag) == "configuration"
            ),
            None,
        )
        executions = next(
            (child for child in plugin if _xml_local_name(child.tag) == "executions"),
            None,
        )
        if executions is None:
            continue
        for execution in executions:
            if _xml_local_name(execution.tag) != "execution":
                continue
            if inherited and not _maven_element_is_inherited(execution):
                continue
            goals = {
                (candidate.text or "").strip()
                for goals_element in execution
                if _xml_local_name(goals_element.tag) == "goals"
                for candidate in goals_element
                if _xml_local_name(candidate.tag) == "goal"
            }
            if goal not in goals:
                continue
            execution_configuration = next(
                (
                    child
                    for child in execution
                    if _xml_local_name(child.tag) == "configuration"
                ),
                None,
            )
            for configuration in (plugin_configuration, execution_configuration):
                if configuration is None:
                    continue
                if resource_directories:
                    directories.extend(
                        (directory.text or "").strip()
                        for resource in configuration.iter()
                        if _xml_local_name(resource.tag) == "resource"
                        for directory in resource
                        if _xml_local_name(directory.tag) == "directory"
                        and (directory.text or "").strip()
                    )
                else:
                    directories.extend(
                        (source.text or "").strip()
                        for source in configuration.iter()
                        if _xml_local_name(source.tag) == "source"
                        and (source.text or "").strip()
                    )
    return list(dict.fromkeys(directories))


def _read_build_helper_source_directories(
    build: ET.Element | None, goal: str, *, inherited: bool = False
) -> list[str]:
    return _read_build_helper_directories(build, goal, inherited=inherited)


def _read_build_helper_resource_directories(
    build: ET.Element | None, goal: str, *, inherited: bool = False
) -> list[str]:
    return _read_build_helper_directories(
        build,
        goal,
        inherited=inherited,
        resource_directories=True,
    )


def _maven_element_is_inherited(element: ET.Element) -> bool:
    inherited = next(
        (
            (child.text or "").strip()
            for child in element
            if _xml_local_name(child.tag) == "inherited"
        ),
        "true",
    )
    return inherited.casefold() != "false"


def _read_local_maven_model_chain(
    pom_path: Path, project_root: Path
) -> list[tuple[Path, ET.Element]]:
    """Return local Maven models from the oldest parent through the target POM."""

    models: list[tuple[Path, ET.Element]] = []
    visited: set[Path] = set()
    current = pom_path.resolve()
    project_root = project_root.resolve()
    while current not in visited:
        visited.add(current)
        pom = _read_maven_pom(current)
        models.append((current, pom))
        parent = _read_local_maven_parent_pom(pom, current, project_root)
        if parent is None:
            break
        current = parent
    return list(reversed(models))


def _read_inherited_build_helper_directories(
    pom_path: Path,
    project_root: Path,
    goal: str,
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
    *,
    resource_directories: bool = False,
) -> list[str]:
    """Read active build-helper source or resource roots from local parents."""

    directories: list[str] = []
    maven_user_properties = maven_user_properties or {}
    target_pom = pom_path.resolve()
    for model_path, pom in _read_local_maven_model_chain(pom_path, project_root):
        inherited = model_path != target_pom
        model_elements = [
            pom,
            *_iter_active_maven_profiles(
                pom, active_maven_profiles, maven_user_properties
            ),
        ]
        builds = [
            child
            for model_element in model_elements
            for child in model_element
            if _xml_local_name(child.tag) == "build"
        ]
        for build in builds:
            directories.extend(
                _read_build_helper_directories(
                    build,
                    goal,
                    inherited=inherited,
                    resource_directories=resource_directories,
                )
            )
    return list(dict.fromkeys(directories))


def _read_inherited_build_helper_source_directories(
    pom_path: Path,
    project_root: Path,
    goal: str,
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
) -> list[str]:
    return _read_inherited_build_helper_directories(
        pom_path,
        project_root,
        goal,
        active_maven_profiles,
        maven_user_properties,
    )


def _read_inherited_build_helper_resource_directories(
    pom_path: Path,
    project_root: Path,
    goal: str,
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
) -> list[str]:
    return _read_inherited_build_helper_directories(
        pom_path,
        project_root,
        goal,
        active_maven_profiles,
        maven_user_properties,
        resource_directories=True,
    )


def _read_effective_maven_build_directory(
    pom_path: Path,
    project_root: Path,
    element_name: str,
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
) -> str | None:
    """Resolve one inherited build directory with narrow profile support."""

    value: str | None = None
    maven_user_properties = maven_user_properties or {}
    target_pom = pom_path.resolve()
    for model_path, pom in _read_local_maven_model_chain(pom_path, project_root):
        direct_build = next(
            (child for child in pom if _xml_local_name(child.tag) == "build"), None
        )
        profile_builds = [
            child
            for profile in _iter_active_maven_profiles(
                pom, active_maven_profiles, maven_user_properties
            )
            for child in profile
            if _xml_local_name(child.tag) == "build"
        ]
        # Keep the child's direct declaration authoritative while allowing an
        # active-by-default profile to override inherited parent defaults.
        builds = (
            [*profile_builds, direct_build]
            if model_path == target_pom
            else [direct_build, *profile_builds]
        )
        for build in builds:
            if build is None:
                continue
            configured = next(
                (
                    child
                    for child in build
                    if _xml_local_name(child.tag) == element_name
                ),
                None,
            )
            if configured is not None and (configured.text or "").strip():
                value = (configured.text or "").strip()
    return value


def _read_maven_production_roots(
    module_root: Path,
    project_root: Path,
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
    *,
    fail_on_unresolved: bool = True,
    include_default_roots: bool = True,
) -> list[tuple[Path, bool]]:
    pom_path = module_root / "pom.xml"
    pom = _read_maven_pom(pom_path)
    maven_user_properties = maven_user_properties or {}
    properties = _read_maven_properties_with_parents(
        pom_path,
        project_root.resolve(),
        set(),
        active_maven_profiles,
        maven_user_properties,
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
    configured_source_directory = _read_effective_maven_build_directory(
        pom_path,
        project_root,
        "sourceDirectory",
        active_maven_profiles,
        maven_user_properties,
    )
    source_directories = []
    if configured_source_directory:
        source_directories.append(configured_source_directory)
    elif include_default_roots:
        source_directories.append("src/main/java")
    resource_directories = ["src/main/resources"] if include_default_roots else []
    if build is not None:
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
    source_directories.extend(
        _read_inherited_build_helper_source_directories(
            pom_path,
            project_root,
            "add-source",
            active_maven_profiles,
            maven_user_properties,
        )
    )

    root_specs = [(value, True) for value in source_directories]
    root_specs.extend((value, False) for value in resource_directories)
    roots: list[tuple[Path, bool]] = []
    for value, java_sources in root_specs:
        try:
            resolved_value = _resolve_maven_value(
                value, properties, f"{pom_path} production root"
            )
        except MagicContractError:
            if fail_on_unresolved:
                raise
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


def _read_maven_test_source_roots(
    module_root: Path,
    project_root: Path,
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
    *,
    fail_on_unresolved: bool = True,
    include_default_roots: bool = True,
) -> list[Path]:
    pom_path = module_root / "pom.xml"
    maven_user_properties = maven_user_properties or {}
    properties = _read_maven_properties_with_parents(
        pom_path,
        project_root.resolve(),
        set(),
        active_maven_profiles,
        maven_user_properties,
    )
    properties.update(
        {
            "basedir": str(module_root),
            "project.basedir": str(module_root),
        }
    )
    configured_test_source_directory = _read_effective_maven_build_directory(
        pom_path,
        project_root,
        "testSourceDirectory",
        active_maven_profiles,
        maven_user_properties,
    )
    test_source_directories = []
    if configured_test_source_directory:
        test_source_directories.append(configured_test_source_directory)
    elif include_default_roots:
        test_source_directories.append("src/test/java")
    test_source_directories.extend(
        _read_inherited_build_helper_source_directories(
            pom_path,
            project_root,
            "add-test-source",
            active_maven_profiles,
            maven_user_properties,
        )
    )

    roots: list[Path] = []
    for value in test_source_directories:
        try:
            resolved_value = _resolve_maven_value(
                value, properties, f"{pom_path} test source root"
            )
        except MagicContractError:
            if fail_on_unresolved:
                raise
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
        if candidate.is_dir() and candidate not in roots:
            roots.append(candidate)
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


def _validate_project_header_comments(
    project_root: Path,
    production_module_roots: set[Path],
    e2e_root: Path,
    e2e_test_contract: Path,
    maven_command_contexts: tuple[MavenCommandContext, ...] = (
        DEFAULT_MAVEN_COMMAND_CONTEXTS
    ),
) -> None:
    """Reject Confluent comments in headers of generated build inputs."""

    try:
        project_files = _collect_header_check_files(
            project_root,
            production_module_roots,
            e2e_root,
            e2e_test_contract,
            maven_command_contexts,
        )
        for path, style in project_files.items():
            content = _read_project_header_text(path)
            if content is not None and _has_confluent_project_header_comment(
                content, style
            ):
                raise MagicContractError(
                    "改写文件的文件头不得保留包含 Confluent 的注释："
                    f"{path.relative_to(project_root)}"
                )
    except MagicContractError:
        raise
    except OSError as exc:
        raise MagicContractError(
            f"无法读取改写工程文件进行文件头校验：{project_root}"
        ) from exc


def _collect_header_check_files(
    project_root: Path,
    production_module_roots: set[Path],
    e2e_root: Path,
    e2e_test_contract: Path,
    maven_command_contexts: tuple[MavenCommandContext, ...],
) -> dict[Path, str]:
    """Collect only generated Maven sources, resources, and named contracts."""

    project_root = project_root.resolve()
    module_roots = {
        *(path.resolve() for path in production_module_roots),
        e2e_root.resolve(),
    }
    # A normal generated project has an aggregate POM at the root.  Include
    # the root in root discovery as well so a non-aggregate or explicitly
    # configured root POM is checked without treating an aggregate's defaults
    # as source inputs.
    scan_roots = {project_root, *module_roots}
    selected: dict[Path, str] = {}
    include_default_roots_by_module: dict[Path, bool] = {}

    def add(path: Path, style: str | None = None) -> None:
        candidate = path.resolve()
        try:
            candidate.relative_to(project_root)
        except ValueError:
            return
        if not candidate.is_file():
            return
        resolved_style = style or _project_header_comment_style(candidate)
        if resolved_style is not None:
            selected[candidate] = resolved_style

    def add_root_files(root: Path, *, java_only: bool) -> None:
        if not root.is_dir():
            return
        for candidate in sorted(root.rglob("*")):
            if not candidate.is_file():
                continue
            if java_only and candidate.suffix.casefold() != ".java":
                continue
            add(candidate)

    for module_root in scan_roots:
        module_pom = module_root / "pom.xml"
        include_default_roots = True
        add(module_pom, "xml")
        if module_pom.is_file():
            pom = _read_maven_pom(module_pom)
            packaging = next(
                (
                    (child.text or "").strip()
                    for child in pom
                    if _xml_local_name(child.tag) == "packaging"
                ),
                "",
            )
            include_default_roots = packaging.casefold() != "pom"
            for parent_pom, _ in _read_local_maven_model_chain(
                module_pom, project_root
            ):
                add(parent_pom, "xml")
        if module_root in scan_roots:
            include_default_roots_by_module[module_root] = include_default_roots
        # Assembly descriptors are build inputs but are not Maven resource roots.
        for assembly_root in (
            module_root / "src/assembly",
            module_root / "src/main/assembly",
        ):
            for candidate in sorted(assembly_root.rglob("*")):
                if candidate.is_file() and candidate.suffix.casefold() == ".xml":
                    add(candidate, "xml")

    for context in maven_command_contexts:
        active_profiles = context.active_profile_ids
        user_properties = dict(context.user_properties)
        for module_root in scan_roots:
            include_default_roots = include_default_roots_by_module.get(
                module_root, True
            )
            for source_root, java_sources in _read_maven_production_roots(
                module_root,
                project_root,
                active_profiles,
                user_properties,
                include_default_roots=include_default_roots,
            ):
                add_root_files(source_root, java_only=java_sources)
            for resource_root in _read_maven_configured_resource_roots(
                module_root,
                project_root,
                active_profiles,
                user_properties,
                resources_element_name="resources",
                resource_element_name="resource",
                label="production resource root",
                include_default_roots=include_default_roots,
            ):
                add_root_files(resource_root, java_only=False)
            for test_source_root in _read_maven_test_source_roots(
                module_root,
                project_root,
                active_profiles,
                user_properties,
                include_default_roots=include_default_roots,
            ):
                add_root_files(test_source_root, java_only=True)
            for test_resource_root in _read_maven_test_resource_roots(
                module_root,
                project_root,
                active_profiles,
                user_properties,
                include_default_roots=include_default_roots,
            ):
                add_root_files(test_resource_root, java_only=False)

    # This file is an explicit E2E runtime contract, not an arbitrary project file.
    add(e2e_test_contract, "yaml")

    return dict(sorted(selected.items(), key=lambda item: item[0].as_posix()))


def _read_maven_test_resource_roots(
    module_root: Path,
    project_root: Path,
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
    *,
    fail_on_unresolved: bool = True,
    include_default_roots: bool = True,
) -> list[Path]:
    """Resolve the small Maven test-resource subset needed by the header gate."""

    return _read_maven_configured_resource_roots(
        module_root,
        project_root,
        active_maven_profiles,
        maven_user_properties,
        resources_element_name="testResources",
        resource_element_name="testResource",
        label="test resource root",
        fail_on_unresolved=fail_on_unresolved,
        include_default_roots=include_default_roots,
    )


def _read_maven_configured_resource_roots(
    module_root: Path,
    project_root: Path,
    active_maven_profiles: frozenset[str],
    maven_user_properties: dict[str, str] | None,
    *,
    resources_element_name: str,
    resource_element_name: str,
    label: str,
    fail_on_unresolved: bool = True,
    include_default_roots: bool = True,
) -> list[Path]:
    """Resolve resource roots for the header gate without changing other checks."""

    pom_path = module_root / "pom.xml"
    maven_user_properties = maven_user_properties or {}
    properties = _read_maven_properties_with_parents(
        pom_path,
        project_root.resolve(),
        set(),
        active_maven_profiles,
        maven_user_properties,
    )
    properties.update(
        {
            "basedir": str(module_root),
            "project.basedir": str(module_root),
        }
    )
    resource_directories = _read_maven_resource_directories(
        pom_path,
        project_root,
        resources_element_name,
        resource_element_name,
        active_maven_profiles,
        maven_user_properties,
        include_default_roots=include_default_roots,
    )

    roots: list[Path] = []
    for value in resource_directories:
        try:
            resolved_value = _resolve_maven_value(
                value, properties, f"{pom_path} {label}"
            )
        except MagicContractError:
            if fail_on_unresolved:
                raise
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
        if candidate.is_dir() and candidate not in roots:
            roots.append(candidate)
    return roots


def _read_maven_resource_directories(
    pom_path: Path,
    project_root: Path,
    resources_element_name: str,
    resource_element_name: str,
    active_maven_profiles: frozenset[str] = frozenset(),
    maven_user_properties: dict[str, str] | None = None,
    *,
    include_default_roots: bool = True,
) -> list[str]:
    """Read direct and active-profile resource directories from local Maven models."""

    maven_user_properties = maven_user_properties or {}
    directories: list[str] = []
    for _, pom in _read_local_maven_model_chain(pom_path, project_root):
        model_elements = [
            pom,
            *_iter_active_maven_profiles(
                pom, active_maven_profiles, maven_user_properties
            ),
        ]
        for model_element in model_elements:
            build = next(
                (
                    child
                    for child in model_element
                    if _xml_local_name(child.tag) == "build"
                ),
                None,
            )
            if build is None:
                continue
            resources = next(
                (
                    child
                    for child in build
                    if _xml_local_name(child.tag) == resources_element_name
                ),
                None,
            )
            if resources is None:
                continue
            directories.extend(
                (directory.text or "").strip()
                for resource in resources
                if _xml_local_name(resource.tag) == resource_element_name
                for directory in resource
                if _xml_local_name(directory.tag) == "directory"
                and (directory.text or "").strip()
            )

    helper_goal = (
        "add-test-resource"
        if resources_element_name == "testResources"
        else "add-resource"
    )
    directories.extend(
        _read_inherited_build_helper_resource_directories(
            pom_path,
            project_root,
            helper_goal,
            active_maven_profiles,
            maven_user_properties,
        )
    )

    if not directories and include_default_roots:
        directories.append(
            "src/test/resources"
            if resources_element_name == "testResources"
            else "src/main/resources"
        )
    return list(dict.fromkeys(directories))


def _project_header_comment_style(path: Path) -> str | None:
    """Return the known comment grammar for one selected project file."""

    if (
        path.parent.name.casefold() == "services"
        and path.parent.parent.name.casefold() == "meta-inf"
    ):
        return "hash"
    suffix = path.suffix.casefold()
    if suffix == ".java":
        return "java"
    if suffix == ".xml":
        return "xml"
    if suffix == ".properties":
        return "properties"
    if suffix in {".yaml", ".yml"}:
        return "yaml"
    return None


def _read_project_header_text(path: Path) -> str | None:
    """Read supported text, returning ``None`` for binary/undecodable files."""

    data = path.read_bytes()
    if data.startswith((b"\xff\xfe\x00\x00", b"\x00\x00\xfe\xff")):
        encoding = "utf-32"
    elif data.startswith((b"\xff\xfe", b"\xfe\xff")):
        encoding = "utf-16"
    else:
        encoding = "utf-8-sig"
    try:
        text = data.decode(encoding)
    except UnicodeDecodeError:
        return None
    if "\x00" in text:
        return None
    return text


def _has_confluent_project_header_comment(source: str, style: str) -> bool:
    index = 0
    header_token_skipper: Callable[[str, int], int] | None = None
    if style == "java":
        source = _translate_java_unicode_escapes(source)
        line_prefixes = ("//",)
        block_delimiters = (("/*", "*/"),)
    elif style == "xml":
        index = _skip_xml_declaration(source)
        line_prefixes = ()
        block_delimiters = (("<!--", "-->"),)
    elif style == "properties":
        line_prefixes = ("#", "!")
        block_delimiters = ()
    elif style == "hash":
        line_prefixes = ("#",)
        block_delimiters = ()
    elif style == "yaml":
        line_prefixes = ("#",)
        block_delimiters = ()
        header_token_skipper = _skip_yaml_header_token
    else:
        return False
    return _has_confluent_leading_comment(
        source,
        index=index,
        line_prefixes=line_prefixes,
        block_delimiters=block_delimiters,
        header_token_skipper=header_token_skipper,
    )


def _has_confluent_leading_comment(
    source: str,
    *,
    index: int,
    line_prefixes: tuple[str, ...],
    block_delimiters: tuple[tuple[str, str], ...],
    header_token_skipper: Callable[[str, int], int] | None = None,
) -> bool:
    index = _skip_header_whitespace(source, index)
    while index < len(source):
        if header_token_skipper is not None:
            skipped_index = header_token_skipper(source, index)
            if skipped_index != index:
                index = _skip_header_whitespace(source, skipped_index)
                continue
        comment_end: int | None = None
        for opening, closing in block_delimiters:
            if not source.startswith(opening, index):
                continue
            closing_index = source.find(closing, index + len(opening))
            comment_end = (
                len(source) if closing_index < 0 else closing_index + len(closing)
            )
            break
        if comment_end is None:
            for prefix in line_prefixes:
                if source.startswith(prefix, index):
                    comment_end = index + len(prefix)
                    break
        if comment_end is None:
            return False
        if any(source.startswith(prefix, index) for prefix in line_prefixes):
            while comment_end < len(source) and source[comment_end] not in "\r\n":
                comment_end += 1
        if CONFLUENT_HEADER_COMMENT_PATTERN.search(source[index:comment_end]):
            return True
        index = _skip_header_whitespace(source, comment_end)
    return False


def _skip_header_whitespace(source: str, index: int) -> int:
    if index == 0 and source.startswith("\ufeff"):
        index = 1
    while index < len(source) and source[index].isspace():
        index += 1
    return index


def _skip_xml_declaration(source: str) -> int:
    index = _skip_header_whitespace(source, 0)
    if not source.startswith("<?xml", index):
        return index
    declaration_prefix_end = index + len("<?xml")
    if (
        declaration_prefix_end >= len(source)
        or source[declaration_prefix_end] not in " \t\r\n"
    ):
        return index
    declaration_end = source.find("?>", declaration_prefix_end + 1)
    return index if declaration_end < 0 else declaration_end + 2


def _skip_yaml_header_token(source: str, index: int) -> int:
    """Skip YAML directives/document markers before the first data node."""

    index = _skip_header_whitespace(source, index)
    line_end = source.find("\n", index)
    if line_end < 0:
        line_end = len(source)
    line = source[index:line_end].rstrip("\r")
    stripped = line.strip(" \t")
    if re.fullmatch(r"---(?:[ \t]+#.*)?", stripped) or re.fullmatch(
        r"%[A-Za-z0-9_-]+(?:[ \t].*)?", stripped
    ):
        for offset, character in enumerate(line):
            if character == "#" and (
                offset == 0 or line[offset - 1].isspace()
            ):
                return index + offset
        return line_end
    return index


def _validate_migrated_source_references(
    project_root: Path,
    source_module_roots: dict[str, Path],
    production_module_roots: set[Path],
    recovered_classes: list[RecoveredClass],
    maven_command_contexts: tuple[MavenCommandContext, ...] = (
        DEFAULT_MAVEN_COMMAND_CONTEXTS
    ),
    *,
    fail_on_unresolved: bool = True,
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
        for context in maven_command_contexts:
            for production_root, java_sources in _read_maven_production_roots(
                module_root,
                project_root,
                context.active_profile_ids,
                dict(context.user_properties),
                fail_on_unresolved=fail_on_unresolved,
            ):
                candidates = (
                    production_root.rglob("*.java")
                    if java_sources
                    else production_root.rglob("*")
                )
                production_files.update(
                    path for path in candidates if path.is_file()
                )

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
) -> Path:
    contract_path = _non_empty_string(migration.get("test_contract"), "e2e test_contract")
    resolved_contract = _validate_project_relative_path(
        project_root,
        contract_path,
        "e2e test_contract",
    )
    contract = _load_contract(resolved_contract)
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
    non_original_metadata = {
        key: value
        for key, value in contract.items()
        if key not in {"original_test_command", "runtime_profiles"}
    }
    non_original_metadata["rewritten_test_command"] = rewritten_command
    non_original_metadata["runtime_profiles"] = {
        key: value for key, value in profiles.items() if key != "original"
    }
    if _contains_cp_kafka_connect_reference(non_original_metadata):
        raise MagicContractError(
            "迁移后的 test-contract 仅允许 original runtime 审计元数据引用 "
            "cp-kafka-connect"
        )
    return resolved_contract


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
    require_source_normalization: bool = False,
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
    _validate_source_normalization(
        attempt_dir,
        payload.get("source_normalization"),
        required=require_source_normalization,
    )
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


def _validate_source_normalization(
    attempt_dir: Path,
    value: Any,
    required: bool = False,
) -> None:
    """Require an auditable OpenRewrite pass for successful Magic builds."""

    if value is None:
        if required:
            raise MagicContractError(
                "Magic 成功时 build-summary.source_normalization 必须记录 OpenRewrite"
            )
        return

    normalization = _as_mapping(value, "source_normalization")
    status = _non_empty_string(
        normalization.get("status"), "source_normalization.status"
    )
    successful = status in {"SUCCEEDED", "PASSED"}
    if not successful and not required:
        # A failed/blocked build may record only the terminal normalization
        # status and an optional diagnostic evidence list.  Do not turn a
        # partial failure report into a second, unrelated contract failure.
        if normalization.get("evidence") is not None:
            _validate_evidence(
                attempt_dir,
                normalization.get("evidence"),
                "source_normalization.evidence",
                required=False,
            )
        return
    if not successful:
        raise MagicContractError(
            "Magic 成功时 source_normalization.status 必须是 SUCCEEDED 或 PASSED"
        )
    tool = _non_empty_string(normalization.get("tool"), "source_normalization.tool")
    if tool.casefold() != "openrewrite":
        raise MagicContractError("source_normalization.tool 必须是 OpenRewrite")
    version = _non_empty_string(
        normalization.get("version"), "source_normalization.version"
    )
    if (
        re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", version) is None
        or version.casefold() in {"latest", "release", "latest.release", "latest.integration"}
        or version.casefold().endswith("-snapshot")
    ):
        raise MagicContractError(
            "source_normalization.version 必须使用固定版本的 OpenRewrite 插件"
        )
    recipes = _as_string_list(
        normalization.get("recipes"),
        "source_normalization.recipes",
        require_non_empty=True,
    )
    if len(recipes) != len(set(recipes)):
        raise MagicContractError("source_normalization.recipes 不得包含重复 recipe")
    if not set(recipes).issubset(SAFE_OPENREWRITE_SOURCE_RECIPES):
        raise MagicContractError(
            "source_normalization.recipes 只能使用允许的 OpenRewrite 内置 Java 源码归一化 recipe"
        )
    if "org.openrewrite.java.format.AutoFormat" not in recipes:
        raise MagicContractError(
            "source_normalization.recipes 必须包含 OpenRewrite AutoFormat"
        )
    if "org.openrewrite.java.RemoveUnusedImports" not in recipes:
        raise MagicContractError(
            "source_normalization.recipes 必须包含 OpenRewrite RemoveUnusedImports"
        )
    if recipes.index("org.openrewrite.java.RemoveUnusedImports") > recipes.index(
        "org.openrewrite.java.format.AutoFormat"
    ):
        raise MagicContractError(
            "source_normalization.recipes 必须先执行 RemoveUnusedImports，再执行 AutoFormat"
        )
    styles = _as_string_list(
        normalization.get("styles"),
        "source_normalization.styles",
        require_non_empty=True,
    )
    configuration_evidence = _validate_openrewrite_configuration(
        attempt_dir,
        normalization.get("configuration_evidence"),
        styles,
    )
    command = _non_empty_string(
        normalization.get("command"), "source_normalization.command"
    )
    config_location = _validate_declared_openrewrite_options(
        command, version, recipes, styles
    )
    _validate_openrewrite_configuration_location(
        config_location, configuration_evidence
    )
    exit_code = normalization.get("exit_code")
    if type(exit_code) is not int:
        raise MagicContractError("source_normalization.exit_code 必须是整数")
    if exit_code != 0:
        raise MagicContractError(
            "source_normalization 成功时 exit_code 必须为 0"
        )
    parse_failures = normalization.get("parse_failures")
    if type(parse_failures) is not int or parse_failures < 0:
        raise MagicContractError(
            "source_normalization.parse_failures 必须是非负整数"
        )
    if parse_failures != 0:
        raise MagicContractError(
            "source_normalization 成功时 parse_failures 必须为 0"
        )
    evidence_entries = _validate_evidence(
        attempt_dir,
        normalization.get("evidence"),
        "source_normalization.evidence",
        required=True,
    )
    for relative in evidence_entries:
        evidence_path = _validate_attempt_reference(
            attempt_dir, relative, "source_normalization.evidence"
        )
        try:
            is_non_empty_file = evidence_path.is_file() and evidence_path.stat().st_size > 0
        except OSError as exc:
            raise MagicContractError(
                f"无法读取 source_normalization.evidence：{relative}"
            ) from exc
        if not is_non_empty_file:
            raise MagicContractError(
                "source_normalization.evidence 必须引用非空普通文件："
                f"{relative}"
            )


def _validate_openrewrite_configuration(
    attempt_dir: Path, value: Any, styles: list[str]
) -> str:
    """Verify that the retained OpenRewrite configuration is formatting-only."""

    relative = _non_empty_string(
        value, "source_normalization.configuration_evidence"
    )
    config_path = _validate_attempt_reference(
        attempt_dir,
        relative,
        "source_normalization.configuration_evidence",
    )
    _require_file(
        config_path,
        "source_normalization.configuration_evidence 必须引用实际使用的 YAML 文件",
    )
    try:
        documents = [
            document
            for document in yaml.safe_load_all(config_path.read_text(encoding="utf-8"))
            if document is not None
        ]
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise MagicContractError(
            "source_normalization.configuration_evidence 不是有效 YAML"
        ) from exc
    if not documents:
        raise MagicContractError(
            "source_normalization.configuration_evidence 不得为空"
        )

    configured_styles: set[str] = set()
    style_configs: dict[str, dict[str, Any]] = {}
    for index, document in enumerate(documents):
        style_document = _as_mapping(
            document,
            f"source_normalization.configuration_evidence 文档 {index}",
        )
        if style_document.get("type") != "specs.openrewrite.org/v1beta/style":
            raise MagicContractError(
                "source_normalization.configuration_evidence 只能包含 OpenRewrite style 文档"
            )
        style_name = _non_empty_string(
            style_document.get("name"),
            "source_normalization.configuration_evidence style name",
        )
        if style_name in configured_styles:
            raise MagicContractError(
                "source_normalization.configuration_evidence style name 不得重复"
            )
        configured_styles.add(style_name)
        for entry in _as_list(
            style_document.get("styleConfigs"),
            f"OpenRewrite style {style_name} styleConfigs",
        ):
            style_entry = _as_mapping(entry, f"OpenRewrite style {style_name} 配置")
            if len(style_entry) != 1:
                raise MagicContractError("OpenRewrite style 配置必须一次声明一个 style 类型")
            style_type, raw_config = next(iter(style_entry.items()))
            if style_type in style_configs:
                raise MagicContractError(f"OpenRewrite style 配置重复：{style_type}")
            style_configs[style_type] = _as_mapping(
                raw_config, f"OpenRewrite style {style_type}"
            )

    if configured_styles != set(styles):
        raise MagicContractError(
            "source_normalization.configuration_evidence 的 style 必须与记录一致"
        )
    _validate_core_openrewrite_style(style_configs)
    return relative


def _validate_openrewrite_configuration_location(
    config_location: str, configuration_evidence: str
) -> None:
    """Bind the retained style YAML to a project-relative config location."""

    normalized_location = config_location.replace("\\", "/")
    location_path = PurePosixPath(normalized_location)
    if (
        location_path.is_absolute()
        or ".." in location_path.parts
        or "://" in normalized_location
        or re.match(r"^[A-Za-z]:/", normalized_location)
    ):
        raise MagicContractError(
            "source_normalization.command 的 configLocation 必须是 project 内相对路径"
        )
    evidence_path = PurePosixPath(configuration_evidence)
    location_parts = location_path.parts
    if (
        not location_parts
        or len(evidence_path.parts) < len(location_parts)
        or evidence_path.parts[-len(location_parts) :] != location_parts
    ):
        raise MagicContractError(
            "source_normalization.configuration_evidence 必须对应命令中的 configLocation"
        )


def _validate_core_openrewrite_style(
    style_configs: dict[str, dict[str, Any]],
) -> None:
    """Check only the style values needed for the requested source invariants."""

    tabs_name = "org.openrewrite.java.style.TabsAndIndentsStyle"
    wrapping_name = "org.openrewrite.java.style.WrappingAndBracesStyle"
    tabs = _as_mapping(style_configs.get(tabs_name), f"OpenRewrite style {tabs_name}")
    wrapping = _as_mapping(
        style_configs.get(wrapping_name), f"OpenRewrite style {wrapping_name}"
    )

    expected_tab_values = {
        "useTabCharacter": False,
        "tabSize": 4,
        "indentSize": 4,
        "continuationIndent": 4,
    }
    for field, expected in expected_tab_values.items():
        actual = tabs.get(field)
        if type(actual) is not type(expected) or actual != expected:
            raise MagicContractError(
                f"OpenRewrite 核心格式参数 {tabs_name}.{field} 必须为 {expected}"
            )
    hard_wrap_at = wrapping.get("hardWrapAt")
    if type(hard_wrap_at) is not int or hard_wrap_at != 120:
        raise MagicContractError(
            f"OpenRewrite 核心格式参数 {wrapping_name}.hardWrapAt 必须为 120"
        )

    expected_wrapping = {
        "extendsImplementsPermitsList": {
            "wrap": "ChopIfTooLong",
            "alignWhenMultiline": False,
        },
        "extendsImplementsPermitsKeyword": {"wrap": "DoNotWrap"},
        "chainedMethodCalls": {
            "wrap": "ChopIfTooLong",
            "wrapFirstCall": False,
            "alignWhenMultiline": True,
        },
    }
    for section, expected_values in expected_wrapping.items():
        actual_values = _as_mapping(
            wrapping.get(section),
            f"OpenRewrite style {wrapping_name}.{section}",
        )
        for field, expected in expected_values.items():
            actual = actual_values.get(field)
            if type(actual) is not type(expected) or actual != expected:
                raise MagicContractError(
                    "OpenRewrite 核心格式参数 "
                    f"{wrapping_name}.{section}.{field} 必须为 {expected}"
                )


def _validate_declared_openrewrite_options(
    command: str, version: str, recipes: list[str], styles: list[str]
) -> str:
    """Validate one auditable OpenRewrite invocation and its explicit options."""

    if "\n" in command or "\r" in command:
        raise MagicContractError(
            "source_normalization.command 必须是单条 OpenRewrite 命令"
        )
    try:
        lexer = shlex.shlex(command, posix=True, punctuation_chars=";&|<>")
        lexer.whitespace_split = True
        lexer.commenters = ""
        tokens = list(lexer)
    except ValueError as exc:
        raise MagicContractError(
            "source_normalization.command 不是可解析的命令"
        ) from exc
    if (
        "#" in command
        or any(
            token and all(character in ";&|<>" for character in token)
            for token in tokens
        )
        or any("$(" in token or "`" in token for token in tokens)
    ):
        raise MagicContractError(
            "source_normalization.command 不得包含 shell 复合、注释、重定向或替换"
        )

    executable = Path(tokens[0]).name.casefold() if tokens else ""
    expected_goals = {
        f"org.openrewrite.maven:rewrite-maven-plugin:{version}:run",
        f"org.openrewrite.maven:rewrite-maven-plugin:{version}:runNoFork",
    }
    positional_arguments: list[str] = []
    index = 1
    while index < len(tokens):
        token = tokens[index]
        if token in {"-P", "--activate-profiles"}:
            if index + 1 >= len(tokens):
                raise MagicContractError(
                    "source_normalization.command 的 Maven profile 参数缺少值"
                )
            index += 2
            continue
        if not token.startswith("-"):
            positional_arguments.append(token)
        index += 1
    rewrite_goals = [
        token for token in positional_arguments if token in expected_goals
    ]
    has_rewrite_goal = (
        executable in {"mvn", "mvn.cmd", "mvnw", "mvnw.cmd"}
        and len(rewrite_goals) == 1
    )
    if not has_rewrite_goal:
        raise MagicContractError(
            "source_normalization.command 必须直接执行记录版本的 OpenRewrite Maven run goal"
        )
    unexpected_positionals = [
        token
        for token in positional_arguments
        if token not in expected_goals
    ]
    if unexpected_positionals:
        raise MagicContractError(
            "source_normalization.command 只能包含一个 OpenRewrite Maven goal"
        )

    _reject_maven_reactor_narrowing(
        tokens[1:],
        "source_normalization.command 不得限制 Maven reactor module 范围",
    )

    allowed_rewrite_properties = {
        "rewrite.activeRecipes",
        "rewrite.activeStyles",
        "rewrite.checkstyleDetectionEnabled",
        "rewrite.configLocation",
        "rewrite.failOnInvalidActiveRecipes",
        "rewrite.skip",
    }
    declared_rewrite_properties: list[tuple[str, str]] = []
    for property_name, property_value in _iter_maven_property_declarations(tokens[1:]):
        if not property_name.casefold().startswith("rewrite."):
            continue
        if property_name not in allowed_rewrite_properties:
            raise MagicContractError(
                "source_normalization.command 包含不允许的 OpenRewrite 参数："
                f"{property_name}"
            )
        declared_rewrite_properties.append((property_name, property_value))

    def read_property(name: str) -> str:
        values = [
            value
            for property_name, value in declared_rewrite_properties
            if property_name == name
        ]
        if len(values) != 1 or not values[0].strip():
            raise MagicContractError(
                f"source_normalization.command 必须且只能声明一次 {name}"
            )
        return values[0].strip()

    active_recipes = [
        entry.strip()
        for entry in read_property("rewrite.activeRecipes").split(",")
        if entry.strip()
    ]
    if active_recipes != recipes:
        raise MagicContractError(
            "source_normalization.command 的 rewrite.activeRecipes 必须与记录一致且顺序相同"
        )
    active_styles = {
        entry.strip()
        for entry in read_property("rewrite.activeStyles").split(",")
        if entry.strip()
    }
    if active_styles != set(styles):
        raise MagicContractError(
            "source_normalization.command 的 rewrite.activeStyles 必须与记录一致"
        )
    config_location = read_property("rewrite.configLocation")
    if read_property("rewrite.checkstyleDetectionEnabled").casefold() != "false":
        raise MagicContractError(
            "source_normalization.command 必须禁用 checkstyleDetectionEnabled"
        )
    if read_property("rewrite.failOnInvalidActiveRecipes").casefold() != "true":
        raise MagicContractError(
            "source_normalization.command 必须启用 failOnInvalidActiveRecipes"
        )
    if read_property("rewrite.skip").casefold() != "false":
        raise MagicContractError("source_normalization.command 不得跳过 OpenRewrite")
    return config_location


def _validate_java_source_format(
    project_root: Path,
    production_module_roots: set[Path],
    e2e_root: Path,
    e2e_test_contract: Path,
    maven_command_contexts: tuple[MavenCommandContext, ...] = (
        DEFAULT_MAVEN_COMMAND_CONTEXTS
    ),
) -> None:
    """Apply only the small, lexical postconditions that are safe to audit here."""

    java_files: set[Path] = set()
    for module_root in {project_root, *production_module_roots}:
        for context in maven_command_contexts:
            user_properties = dict(context.user_properties)
            for source_root, is_java_source in _read_maven_production_roots(
                module_root,
                project_root,
                context.active_profile_ids,
                user_properties,
            ):
                if is_java_source:
                    java_files.update(source_root.rglob("*.java"))
            for test_source_root in _read_maven_test_source_roots(
                module_root,
                project_root,
                context.active_profile_ids,
                user_properties,
            ):
                java_files.update(test_source_root.rglob("*.java"))
    for context in maven_command_contexts:
        user_properties = dict(context.user_properties)
        for source_root, is_java_source in _read_maven_production_roots(
            e2e_root,
            project_root,
            context.active_profile_ids,
            user_properties,
        ):
            if is_java_source:
                java_files.update(source_root.rglob("*.java"))
        for test_source_root in _read_maven_test_source_roots(
            e2e_root,
            project_root,
            context.active_profile_ids,
            user_properties,
        ):
            java_files.update(test_source_root.rglob("*.java"))

    _validate_e2e_test_assets(e2e_root, project_root, e2e_test_contract)

    for path in sorted(path for path in java_files if path.is_file()):
        try:
            content = path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            raise MagicContractError(f"无法读取 Java 源码进行格式校验：{path}") from exc
        relative = path.relative_to(project_root)
        structural_content, raw_spans = _translate_java_unicode_escapes_with_spans(
            content
        )
        structural_masked_content = _strip_java_comments(
            structural_content,
            preserve_literals=False,
        )
        _validate_short_inheritance_declarations(
            content,
            raw_spans,
            structural_masked_content,
            relative,
        )
        masked_content = _strip_java_comments(content, preserve_literals=False)
        masked_lines = masked_content.splitlines()
        comment_free_lines = _strip_java_comments(
            content, preserve_literals=True
        ).splitlines()
        brace_depth = 0
        inside_text_block = False
        for line_number, line in enumerate(content.splitlines(), start=1):
            if len(line.rstrip("\r")) > 120:
                raise MagicContractError(
                    f"Java 源码行长度超过 120：{relative}:{line_number}"
                )
            leading = line[: len(line) - len(line.lstrip(" \t"))]
            masked_line = (
                masked_lines[line_number - 1]
                if line_number <= len(masked_lines)
                else ""
            )
            comment_free_line = (
                comment_free_lines[line_number - 1]
                if line_number <= len(comment_free_lines)
                else ""
            )
            masked_first_token = masked_line.lstrip(" \t")
            delimiter_index = comment_free_line.find('"""')
            text_block_delimiter_line = (
                delimiter_index >= 0
                and not masked_line[:delimiter_index].strip()
            )
            semantic_text_block_line = text_block_delimiter_line or (
                inside_text_block and not masked_line.strip()
            )
            if comment_free_line.count('"""') % 2 == 1:
                inside_text_block = not inside_text_block
            comment_only_line = (
                bool(line.strip()) and not comment_free_line.strip()
            )
            indentation_subject = bool(line.strip()) and not semantic_text_block_line
            if (
                "\t" in leading
                and bool(line.strip())
                and not semantic_text_block_line
            ):
                raise MagicContractError(
                    f"Java 源码缩进不得使用 tab：{relative}:{line_number}"
                )
            # Chained-call alignment targets the expression start and can
            # therefore use a column that is not a multiple of four.  Keep
            # the four-space invariant for ordinary code lines while allowing
            # explicit chain alignment. Text-block delimiter indentation also
            # affects the literal value, so it must remain under the AST
            # formatter's control rather than this lexical postcondition.
            if (
                indentation_subject
                and not masked_first_token.startswith(".")
                and not semantic_text_block_line
            ):
                javadoc_continuation = (
                    comment_only_line
                    and line.lstrip(" \t").startswith("*")
                )
                valid_indent = len(leading) % 4 == 0 or (
                    javadoc_continuation
                    and len(leading) > 0
                    and (len(leading) - 1) % 4 == 0
                )
                if not valid_indent:
                    raise MagicContractError(
                        "Java 源码缩进必须使用 4 个空格的倍数："
                        f"{relative}:{line_number}"
                    )
            if masked_line.strip() and masked_first_token.startswith("."):
                minimum_chain_indent = (brace_depth + 1) * 4
                if len(leading) < minimum_chain_indent:
                    raise MagicContractError(
                        "Java 链式调用必须相对于起始表达式缩进："
                        f"{relative}:{line_number}"
                    )
            if not text_block_delimiter_line:
                brace_depth = max(
                    0,
                    brace_depth
                    + masked_line.count("{")
                    - masked_line.count("}"),
                )


def _validate_e2e_test_assets(
    e2e_root: Path,
    project_root: Path,
    e2e_test_contract: Path,
) -> None:
    """Reject obsolete runtime setup outside the original-runtime audit record."""

    for asset_path in sorted(e2e_root.rglob("*")):
        if not asset_path.is_file() or asset_path == e2e_test_contract:
            continue
        try:
            content = asset_path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            content = ""
        except OSError as exc:
            raise MagicContractError(
                f"无法读取迁移后的 E2E 测试文件：{asset_path}"
            ) from exc
        relative = asset_path.relative_to(project_root)
        if _contains_cp_kafka_connect_reference(
            relative.as_posix()
        ) or _contains_cp_kafka_connect_reference(content):
            raise MagicContractError(
                "迁移后的 E2E 测试工程不得保留无关的 cp-kafka-connect 镜像引用："
                f"{relative}"
            )


def _contains_cp_kafka_connect_reference(value: Any) -> bool:
    """Recognize direct and trivially concatenated cp-kafka-connect references."""

    if isinstance(value, str):
        translated = _translate_java_unicode_escapes(value)
        compact = re.sub(r"[\s\"'`+]+", "", translated.casefold())
        return "cp-kafka-connect" in compact
    if isinstance(value, dict):
        return any(
            _contains_cp_kafka_connect_reference(key)
            or _contains_cp_kafka_connect_reference(entry)
            for key, entry in value.items()
        )
    if isinstance(value, (list, tuple, set)):
        return any(_contains_cp_kafka_connect_reference(entry) for entry in value)
    return False


def _validate_nonempty_java_package_directories(project_root: Path) -> None:
    """Reject package directories with no file anywhere below them."""

    source_roots = {
        path
        for path in project_root.rglob("java")
        if path.is_dir()
        and path.parent.name in {"main", "test"}
        and path.parent.parent.name == "src"
    }
    for source_root in sorted(source_roots):
        package_dirs = {
            path for path in source_root.rglob("*") if path.is_dir()
        }
        package_dirs_with_files: set[Path] = set()
        for file_path in (
            path for path in source_root.rglob("*") if path.is_file()
        ):
            parent = file_path.parent
            while parent != source_root:
                package_dirs_with_files.add(parent)
                parent = parent.parent
        for package_dir in sorted(package_dirs - package_dirs_with_files):
            raise MagicContractError(
                "Java package 目录不得没有任何文件后代："
                f"{package_dir.relative_to(project_root)}"
            )


def _validate_no_empty_java_package_declarations(project_root: Path) -> None:
    """Reject empty package declarations in every Java file in the project."""

    for source_path in sorted(project_root.rglob("*.java")):
        if not source_path.is_file():
            continue
        try:
            content = source_path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            raise MagicContractError(
                f"无法读取 Java 源码检查 package 声明：{source_path}"
            ) from exc
        structural_content = _translate_java_unicode_escapes(content)
        masked_content = _strip_java_comments(
            structural_content,
            preserve_literals=False,
        )
        if _contains_empty_java_package_declaration(masked_content):
            raise MagicContractError(
                "Java 源码不得存在空 package："
                f"{source_path.relative_to(project_root)}"
            )


def _validate_short_inheritance_declarations(
    raw_content: str,
    raw_spans: list[tuple[int, int]],
    masked_content: str,
    relative: Path,
) -> None:
    """Require short type declarations with extends/implements on one line."""

    for match in JAVA_TYPE_DECLARATION_PATTERN.finditer(masked_content):
        previous_index = match.start() - 1
        while previous_index >= 0 and masked_content[previous_index].isspace():
            previous_index -= 1
        if previous_index >= 0 and masked_content[previous_index] == ".":
            continue
        angle_depth = 0
        parenthesis_depth = 0
        bracket_depth = 0
        has_inheritance_clause = False
        body_index: int | None = None
        index = match.end()
        while index < len(masked_content):
            character = masked_content[index]
            if (
                character == "<"
                and parenthesis_depth == 0
                and bracket_depth == 0
            ):
                angle_depth += 1
            elif (
                character == ">"
                and angle_depth
                and parenthesis_depth == 0
                and bracket_depth == 0
            ):
                angle_depth -= 1
            elif character == "(":
                parenthesis_depth += 1
            elif character == ")" and parenthesis_depth:
                parenthesis_depth -= 1
            elif character == "[":
                bracket_depth += 1
            elif character == "]" and bracket_depth:
                bracket_depth -= 1
            elif (
                character == "{"
                and angle_depth == 0
                and parenthesis_depth == 0
                and bracket_depth == 0
            ):
                body_index = index
                break
            elif (
                character == ";"
                and angle_depth == 0
                and parenthesis_depth == 0
                and bracket_depth == 0
            ):
                break
            elif (
                (character.isalpha() or character in "_$")
                and angle_depth == 0
                and parenthesis_depth == 0
                and bracket_depth == 0
            ):
                token_end = index + 1
                while token_end < len(masked_content) and (
                    masked_content[token_end].isalnum()
                    or masked_content[token_end] in "_$"
                ):
                    token_end += 1
                if masked_content[index:token_end] in {"extends", "implements"}:
                    has_inheritance_clause = True
                index = token_end
                continue
            index += 1

        if body_index is None or not has_inheritance_clause:
            continue
        raw_match_start = raw_spans[match.start()][0]
        raw_body_end = raw_spans[body_index][1]
        line_start = raw_content.rfind("\n", 0, raw_match_start) + 1
        declaration = raw_content[line_start:raw_body_end]
        if "\n" not in declaration and "\r" not in declaration:
            continue
        first_line = declaration.splitlines()[0]
        indentation = len(first_line) - len(first_line.lstrip(" \t"))
        collapsed = _collapse_java_code_whitespace(declaration)
        if indentation + len(collapsed) <= 120:
            line_number = raw_content.count("\n", 0, raw_match_start) + 1
            raise MagicContractError(
                "不超过 120 字符的 extends/implements 类型声明必须合并为单行："
                f"{relative}:{line_number}"
            )


def _collapse_java_code_whitespace(source: str) -> str:
    """Collapse code whitespace while retaining literal and comment contents."""

    output: list[str] = []
    index = 0
    state = "code"
    pending_space = False
    parenthesis_kinds: list[str] = []

    def output_ends_with_annotation_name() -> bool:
        output_index = len(output) - 1
        while output_index >= 0 and (
            output[output_index].isalnum()
            or output[output_index] in {"_", "$", "."}
        ):
            output_index -= 1
        return output_index >= 0 and output[output_index] == "@"

    def flush_space(next_character: str) -> None:
        nonlocal pending_space
        if not pending_space or not output or output[-1].isspace():
            pending_space = False
            return
        previous_character = output[-1]
        before_call_parenthesis = (
            next_character == "("
            and previous_character not in "=+-*/%&|^!~?:<>"
        )
        type_context = not parenthesis_kinds or parenthesis_kinds[-1] == "type"
        omit = (
            next_character in {",", ";", ")", "[", "]", "."}
            or before_call_parenthesis
            or previous_character in {"(", "[", ".", "@"}
            or (
                type_context
                and (next_character in {"<", ">"} or previous_character == "<")
            )
            or (
                bool(parenthesis_kinds)
                and (next_character == "}" or previous_character == "{")
            )
        )
        if not omit:
            output.append(" ")
        pending_space = False

    while index < len(source):
        if state == "code":
            if source.startswith("//", index):
                flush_space("/")
                output.append("//")
                index += 2
                state = "line_comment"
                continue
            if source.startswith("/*", index):
                flush_space("/")
                output.append("/*")
                index += 2
                state = "block_comment"
                continue
            if source.startswith('"""', index):
                flush_space('"')
                output.append('"""')
                index += 3
                state = "text_block"
                continue
            character = source[index]
            if character == '"':
                flush_space(character)
                output.append(character)
                index += 1
                state = "string"
                continue
            if character == "'":
                flush_space(character)
                output.append(character)
                index += 1
                state = "character"
                continue
            if character.isspace():
                pending_space = True
            else:
                if character == "{" and not parenthesis_kinds:
                    pending_space = True
                annotation_parenthesis = (
                    character == "(" and output_ends_with_annotation_name()
                )
                flush_space(character)
                output.append(character)
                if character == "(":
                    expression_parenthesis = (
                        bool(parenthesis_kinds)
                        and parenthesis_kinds[-1] == "expression"
                    ) or annotation_parenthesis
                    parenthesis_kinds.append(
                        "expression" if expression_parenthesis else "type"
                    )
                elif character == ")" and parenthesis_kinds:
                    parenthesis_kinds.pop()
                elif character == ",":
                    pending_space = True
            index += 1
            continue

        if state == "line_comment":
            character = source[index]
            output.append(character)
            index += 1
            if character in "\r\n":
                state = "code"
            continue

        if state == "block_comment":
            if source.startswith("*/", index):
                output.append("*/")
                index += 2
                state = "code"
            else:
                output.append(source[index])
                index += 1
            continue

        if state == "text_block" and source.startswith('"""', index):
            output.append('"""')
            index += 3
            state = "code"
            continue

        character = source[index]
        output.append(character)
        index += 1
        if character == "\\" and index < len(source):
            output.append(source[index])
            index += 1
        elif (state == "string" and character == '"') or (
            state == "character" and character == "'"
        ):
            state = "code"

    return "".join(output).strip()


def _contains_empty_java_package_declaration(source: str) -> bool:
    for match in JAVA_EMPTY_PACKAGE_PATTERN.finditer(source):
        if match.start() == 0 or not _is_java_identifier_part(
            source[match.start() - 1]
        ):
            return True
    return False


def _is_java_identifier_part(character: str) -> bool:
    category = unicodedata.category(character)
    return (
        character in {"$", "_"}
        or character.isalnum()
        or category in {"Sc", "Pc", "Mn", "Mc", "Cf"}
    )


def _translate_java_unicode_escapes(source: str) -> str:
    """Apply Java's pre-tokenization Unicode escape translation for scanning."""

    translated, _ = _translate_java_unicode_escapes_with_spans(source)
    return translated


def _translate_java_unicode_escapes_with_spans(
    source: str,
) -> tuple[str, list[tuple[int, int]]]:
    """Translate eligible Java Unicode escapes and retain their raw source spans."""

    output: list[str] = []
    raw_spans: list[tuple[int, int]] = []
    index = 0
    trailing_backslashes = 0
    most_recent_was_translated = False
    while index < len(source):
        character = source[index]
        if character != "\\":
            output.append(character)
            raw_spans.append((index, index + 1))
            trailing_backslashes = 0
            most_recent_was_translated = False
            index += 1
            continue

        unicode_start = index + 1
        unicode_end = unicode_start
        while unicode_end < len(source) and source[unicode_end] == "u":
            unicode_end += 1
        digits_end = unicode_end + 4
        eligible = most_recent_was_translated or trailing_backslashes % 2 == 0
        digits = source[unicode_end:digits_end]
        if (
            eligible
            and unicode_end > unicode_start
            and len(digits) == 4
            and all(character in "0123456789abcdefABCDEF" for character in digits)
        ):
            translated = chr(int(digits, 16))
            output.append(translated)
            raw_spans.append((index, digits_end))
            index = digits_end
            trailing_backslashes = (
                trailing_backslashes + 1 if translated == "\\" else 0
            )
            most_recent_was_translated = True
            continue

        output.append(character)
        raw_spans.append((index, index + 1))
        trailing_backslashes += 1
        most_recent_was_translated = False
        index += 1

    return "".join(output), raw_spans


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


def _validate_project_license(project_root: Path) -> None:
    license_path = project_root / "LICENSE"
    if not any(path.name == "LICENSE" and path.is_file() for path in project_root.iterdir()):
        raise MagicContractError("Maven 工程根目录缺少 LICENSE")
    try:
        actual = license_path.read_bytes()
        expected = PROJECT_LICENSE_TEMPLATE.read_bytes()
    except OSError as exc:
        raise MagicContractError(f"无法读取 LICENSE：{exc.filename}") from exc
    if actual != expected:
        raise MagicContractError("工程 LICENSE 内容必须与 connector-magic/assets/LICENSE 逐字节一致")


def _validate_project_workspace(project_dir: Path, project_root: Path) -> None:
    """Require work-item project/ to contain only the current connector project."""

    if not project_dir.is_dir():
        raise MagicContractError(f"工作项 project/ 目录不存在：{project_dir}")
    if project_root.parent != project_dir:
        raise MagicContractError("当前 Connector Maven 工程必须是工作项 project/ 的直接子目录")
    unexpected = sorted(
        path.name
        for path in project_dir.iterdir()
        if path != project_root
    )
    if unexpected:
        raise MagicContractError(
            "工作项 project/ 除当前 Connector Maven 工程外不得保留其他内容："
            + ", ".join(unexpected)
        )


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
