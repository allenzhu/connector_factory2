"""Validate the file contract produced by one connector-magic attempt."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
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
    "unknown",
}
DECOMPILATION_STATUSES = {"recovered", "compatibility_wrapper", "unresolved"}
TERMINAL_STATUSES = {"SUCCEEDED", "FAILED", "NEEDS_HUMAN", "UNSUPPORTED"}
PROJECT_FINGERPRINT_PATTERN = re.compile(r"^[0-9a-f]{64}$")
CONFLUENT_CONNECT_IMAGE = "confluentinc/cp-kafka-connect:7.9.6"


class MagicContractError(ValueError):
    """A Magic attempt is incomplete or internally inconsistent."""


@dataclass(frozen=True)
class MagicOutcome:
    status: str
    summary: str
    project_fingerprint: str
    issues: list[dict[str, Any]]


def validate_magic_attempt(
    attempt_dir: Path,
    expected_sha256: str,
    project_root: Path,
    expected_evaluate_attempt: str,
    evaluate_baseline_path: Path,
    expected_project_relative: str,
) -> MagicOutcome:
    """Validate Magic outputs and the editable project they describe."""

    attempt_dir = attempt_dir.expanduser().resolve()
    project_root = project_root.expanduser().resolve()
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
        attempt_dir,
        summary,
        expected_sha256,
        expected_evaluate_attempt,
        expected_project_relative,
    )
    unresolved_components = _validate_component_map(attempt_dir, component_map)
    source_recovery_complete = _validate_decompilation(
        attempt_dir, decompilation, project_root
    )
    unresolved_dependencies = _validate_dependencies(attempt_dir, dependencies)
    unresolved_compatibility = _validate_compatibility(attempt_dir, compatibility)
    _validate_project_manifest(
        project_root,
        project_manifest,
        expected_project_relative,
    )
    baseline_ids = _read_baseline_ids(evaluate_baseline_path, expected_sha256)
    package_origin = _read_package_origin(evaluate_baseline_path)
    _validate_e2e_migration(
        attempt_dir,
        e2e_migration,
        expected_sha256,
        expected_evaluate_attempt,
        project_root,
        baseline_ids,
    )
    _validate_e2e_test_contract(project_root, e2e_migration, package_origin)
    build_status = _validate_build_summary(attempt_dir, build_summary, project_root)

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
    attempt_dir: Path,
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


def _validate_component_map(attempt_dir: Path, payload: dict[str, Any]) -> bool:
    components = _as_list(payload.get("components"), "component-map components")
    if not components:
        raise MagicContractError("component-map.yaml 至少需要一个组件")
    seen: set[str] = set()
    unresolved = False
    for entry in components:
        component = _as_mapping(entry, "component")
        archive_path = _non_empty_string(component.get("archive_path"), "component archive_path")
        if archive_path in seen:
            raise MagicContractError(f"组件重复：{archive_path}")
        seen.add(archive_path)
        classification = _non_empty_string(
            component.get("classification"), f"组件 {archive_path} classification"
        )
        if classification not in COMPONENT_CLASSIFICATIONS:
            raise MagicContractError(f"组件 {archive_path} classification 无效：{classification}")
        _non_empty_string(component.get("rationale"), f"组件 {archive_path} rationale")
        _validate_evidence(
            attempt_dir,
            component.get("evidence"),
            f"组件 {archive_path} evidence",
            required=True,
        )
        if classification in {"plugin_owned", "private_rewritten"}:
            _non_empty_string(component.get("source_module"), f"组件 {archive_path} source_module")
        if classification == "public_dependency":
            _non_empty_string(component.get("coordinates"), f"组件 {archive_path} coordinates")
        if classification == "unknown":
            _non_empty_string(component.get("blocker"), f"组件 {archive_path} blocker")
            unresolved = True
    return unresolved


def _validate_decompilation(
    attempt_dir: Path, payload: dict[str, Any], project_root: Path
) -> bool:
    tool = _as_mapping(payload.get("tool"), "decompilation tool")
    _non_empty_string(tool.get("name"), "decompilation tool.name")
    _non_empty_string(tool.get("command"), "decompilation tool.command")
    classes = _as_list(payload.get("classes"), "decompilation classes")
    if not classes:
        raise MagicContractError("decompilation.yaml 至少需要一个 class 记录")
    unresolved_from_classes: set[str] = set()
    for entry in classes:
        mapping = _as_mapping(entry, "decompilation class")
        original_class = _non_empty_string(mapping.get("original_class"), "original_class")
        status = _non_empty_string(mapping.get("status"), f"{original_class} status")
        if status not in DECOMPILATION_STATUSES:
            raise MagicContractError(f"{original_class} decompilation status 无效：{status}")
        if status == "unresolved":
            unresolved_from_classes.add(original_class)
        source_path = mapping.get("source_path")
        if status == "unresolved":
            if source_path is not None:
                source_path = _non_empty_string(source_path, f"{original_class} source_path")
                _validate_project_relative_file(
                    project_root, source_path, f"{original_class} source_path", required=False
                )
        else:
            source_path = _non_empty_string(source_path, f"{original_class} source_path")
            _validate_project_relative_file(project_root, source_path, f"{original_class} source_path", required=True)
        _validate_evidence(
            attempt_dir,
            mapping.get("evidence"),
            f"{original_class} evidence",
            required=True,
        )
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
    return complete


def _validate_dependencies(attempt_dir: Path, payload: dict[str, Any]) -> bool:
    dependencies = _as_list(payload.get("dependencies"), "dependencies")
    unresolved = _as_list(payload.get("unresolved"), "dependencies unresolved")
    for entry in unresolved:
        _non_empty_string(entry, "unresolved dependency")
    for entry in dependencies:
        dependency = _as_mapping(entry, "dependency")
        archive_path = _non_empty_string(dependency.get("archive_path"), "dependency archive_path")
        classification = _non_empty_string(
            dependency.get("classification"), f"dependency {archive_path} classification"
        )
        if classification not in COMPONENT_CLASSIFICATIONS:
            raise MagicContractError(f"dependency {archive_path} classification 无效：{classification}")
        _non_empty_string(dependency.get("action"), f"dependency {archive_path} action")
        _non_empty_string(dependency.get("rationale"), f"dependency {archive_path} rationale")
        _validate_evidence(
            attempt_dir,
            dependency.get("evidence"),
            f"dependency {archive_path} evidence",
            required=True,
        )
        if classification == "public_dependency":
            _non_empty_string(dependency.get("coordinates"), f"dependency {archive_path} coordinates")
        if classification == "unknown":
            unresolved.append(archive_path)
    return bool(unresolved)


def _validate_compatibility(attempt_dir: Path, payload: dict[str, Any]) -> bool:
    entrypoints = _as_list(payload.get("entrypoints"), "compatibility entrypoints")
    if not entrypoints:
        raise MagicContractError("compatibility.yaml 至少需要一个 entrypoint")
    for entry in entrypoints:
        mapping = _as_mapping(entry, "compatibility entrypoint")
        original = _non_empty_string(mapping.get("original_class"), "entrypoint original_class")
        _non_empty_string(mapping.get("implementation_class"), f"{original} implementation_class")
        _non_empty_string(mapping.get("type"), f"{original} type")
        if not isinstance(mapping.get("verified"), bool) or not mapping["verified"]:
            raise MagicContractError(f"entrypoint {original} 必须标记 verified: true")

    migration = _as_mapping(payload.get("package_migration"), "package_migration")
    original_prefix = _non_empty_string(migration.get("original_prefix"), "original_prefix")
    rewritten_prefix = _non_empty_string(migration.get("rewritten_prefix"), "rewritten_prefix")
    if not rewritten_prefix.startswith("io.automq."):
        raise MagicContractError("package_migration.rewritten_prefix 必须位于 io.automq.*")
    mappings = _as_list(migration.get("mappings"), "package_migration mappings")
    for entry in mappings:
        mapping = _as_mapping(entry, "package mapping")
        _non_empty_string(mapping.get("from"), "package mapping from")
        _non_empty_string(mapping.get("to"), "package mapping to")
        if not mapping["to"].startswith("io.automq."):
            raise MagicContractError("插件自有包的迁移目标必须位于 io.automq.*")
    if original_prefix == rewritten_prefix:
        raise MagicContractError("package_migration 必须记录原始和迁移后的不同前缀")

    dynamic_references = _as_list(payload.get("dynamic_references"), "dynamic_references")
    for entry in dynamic_references:
        mapping = _as_mapping(entry, "dynamic reference")
        _non_empty_string(mapping.get("kind"), "dynamic reference kind")
        _non_empty_string(mapping.get("original"), "dynamic reference original")
        _non_empty_string(mapping.get("rewritten"), "dynamic reference rewritten")
        if not isinstance(mapping.get("verified"), bool) or not mapping["verified"]:
            raise MagicContractError("每个 dynamic reference 都必须标记 verified: true")

    _as_list(payload.get("breaking_changes"), "breaking_changes")
    unresolved = _as_list(payload.get("unresolved"), "compatibility unresolved")
    for entry in unresolved:
        _non_empty_string(entry, "unresolved compatibility reference")
    # Keep this local variable explicit: an empty original prefix is invalid even
    # when the migration list happens to be empty for a non-Confluent connector.
    if not original_prefix:
        raise MagicContractError("package_migration.original_prefix 不能为空")
    return bool(unresolved)


def _validate_project_manifest(
    project_root: Path,
    payload: dict[str, Any],
    expected_project_relative: str,
) -> None:
    if payload.get("project_root") != expected_project_relative:
        raise MagicContractError("project-manifest.project_root 与 task.yaml 不一致")
    _non_empty_string(payload.get("connector_name"), "project connector_name")
    _non_empty_string(payload.get("version"), "project version")
    modules = _as_list(payload.get("modules"), "project modules")
    if not modules:
        raise MagicContractError("project-manifest.modules 至少需要一个模块")
    kinds: set[str] = set()
    paths: set[str] = set()
    for entry in modules:
        module = _as_mapping(entry, "project module")
        name = _non_empty_string(module.get("name"), "module name")
        path = _non_empty_string(module.get("path"), f"module {name} path")
        kind = _non_empty_string(module.get("kind"), f"module {name} kind")
        if kind not in {"source", "distribution", "e2e-tests"}:
            raise MagicContractError(f"module {name} kind 无效：{kind}")
        if path in paths:
            raise MagicContractError(f"模块路径重复：{path}")
        paths.add(path)
        kinds.add(kind)
        module_root = _validate_project_relative_path(project_root, path, f"module {name} path")
        _require_file(module_root / "pom.xml", f"模块 {name} 缺少 pom.xml")
    if not {"source", "distribution", "e2e-tests"}.issubset(kinds):
        raise MagicContractError("project-manifest 必须包含 source、distribution 和 e2e-tests 模块")
    _require_file(project_root / "pom.xml", "项目根目录缺少 pom.xml")

    distribution = _as_mapping(payload.get("distribution"), "project distribution")
    distribution_path = _non_empty_string(distribution.get("path"), "distribution.path")
    _validate_project_relative_path(project_root, distribution_path, "distribution.path")
    zip_name = _non_empty_string(distribution.get("zip_name"), "distribution.zip_name")
    if _non_empty_string(payload.get("version"), "project version") not in zip_name:
        raise MagicContractError("distribution.zip_name 必须包含 Connector 版本")
    e2e_tests = _as_mapping(payload.get("e2e_tests"), "project e2e_tests")
    e2e_path = _non_empty_string(e2e_tests.get("path"), "e2e_tests.path")
    e2e_root = _validate_project_relative_path(project_root, e2e_path, "e2e_tests.path")
    _require_file(e2e_root / "pom.xml", "e2e-tests 模块缺少 pom.xml")
    if not any(path.is_file() for path in e2e_root.rglob("*.java")):
        raise MagicContractError("生成的 e2e-tests 模块必须包含 Java 测试源码")


def _validate_e2e_migration(
    attempt_dir: Path,
    payload: dict[str, Any],
    expected_sha256: str,
    expected_evaluate_attempt: str,
    project_root: Path,
    baseline_ids: set[str],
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


def _read_package_origin(baseline_path: Path) -> str:
    connectors_path = baseline_path.parent / "analysis/connectors.yaml"
    connectors = _load_contract(connectors_path)
    package_origin = _as_mapping(connectors.get("package_origin"), "Evaluate package_origin")
    origin_type = _non_empty_string(package_origin.get("type"), "Evaluate package_origin.type")
    if origin_type not in {"confluent", "open_source"}:
        raise MagicContractError("成功的 Evaluate 必须声明 confluent 或 open_source 包来源")
    return origin_type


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
    attempt_dir: Path, payload: dict[str, Any], project_root: Path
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
    distribution = _as_mapping(payload.get("distribution_zip"), "distribution_zip")
    distribution_path = _non_empty_string(distribution.get("path"), "distribution_zip.path")
    retained = distribution.get("retained")
    if not isinstance(retained, bool):
        raise MagicContractError("distribution_zip.retained 必须是布尔值")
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
) -> None:
    candidate = _validate_project_relative_path(project_root, value, label)
    if required:
        _require_file(candidate, f"{label} 不存在：{value}")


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
