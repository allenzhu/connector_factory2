"""Validate connector-evaluate outputs before an immutable result is committed."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


DIMENSION_IDS = (
    "data_mapping",
    "task_assignment",
    "offset_recovery",
    "delivery_ordering",
    "error_retry_dlq",
    "batching_backpressure",
    "schema_evolution",
    "observability_operations",
    "external_system_recovery",
    "connect_worker_recovery",
    "kafka_recovery",
)

SCENARIO_STATUSES = {
    "BASELINE_PASSED",
    "NOT_APPLICABLE",
    "ORIGINAL_FAILED",
    "BLOCKED",
}

TERMINAL_STATUSES = {
    "SUCCEEDED",
    "FAILED",
    "NEEDS_HUMAN",
    "UNSUPPORTED",
}

CONFLUENT_CONNECT_IMAGE = "confluentinc/cp-kafka-connect:7.9.6"

REQUIRED_OUTPUTS = (
    "outputs/analysis/connectors.yaml",
    "outputs/analysis/configuration.yaml",
    "outputs/analysis/dependencies.yaml",
    "outputs/analysis/dynamic-loading.yaml",
    "outputs/analysis/behavior-analysis.md",
    "outputs/analysis/metrics-analysis.md",
    "outputs/dimension-assessment.yaml",
    "outputs/scenario-catalog.yaml",
    "outputs/behavior-baseline.yaml",
    "outputs/normalization-rules.yaml",
    "outputs/original-test-summary.yaml",
    "outputs/e2e-tests/pom.xml",
    "outputs/e2e-tests/test-contract.yaml",
)


class EvaluateContractError(ValueError):
    """An Evaluate attempt is incomplete or internally inconsistent."""


@dataclass(frozen=True)
class EvaluationOutcome:
    status: str
    summary: str
    issues: list[dict[str, Any]]


def validate_evaluate_attempt(attempt_dir: Path, expected_sha256: str) -> EvaluationOutcome:
    attempt_dir = attempt_dir.resolve()
    _require_file(attempt_dir / "report.md", "缺少 report.md")
    for relative in REQUIRED_OUTPUTS:
        _require_file(attempt_dir / relative, f"缺少必需输出 {relative}")
    _reject_persisted_binaries(attempt_dir)

    connectors = _load_contract(attempt_dir / "outputs/analysis/connectors.yaml")
    package_origin = _validate_connectors(attempt_dir, connectors)
    _load_contract(attempt_dir / "outputs/analysis/configuration.yaml")
    _load_contract(attempt_dir / "outputs/analysis/dependencies.yaml")
    _load_contract(attempt_dir / "outputs/analysis/dynamic-loading.yaml")
    _validate_metrics_analysis(attempt_dir)

    dimensions = _validate_dimensions(attempt_dir)
    scenarios = _validate_scenarios(attempt_dir)
    _validate_dimension_links(dimensions, scenarios)
    normalizations = _load_contract(attempt_dir / "outputs/normalization-rules.yaml")
    normalization_ids = _validate_normalizations(normalizations, scenarios)
    _validate_baseline(
        attempt_dir,
        scenarios,
        expected_sha256,
        normalization_ids,
        package_origin,
    )
    original_runtime = _validate_test_project(attempt_dir, package_origin)
    return _validate_summary(
        attempt_dir,
        scenarios,
        expected_sha256,
        package_origin,
        original_runtime,
    )


def iter_result_files(root: Path) -> list[Path]:
    if not root.is_dir():
        return []
    files: list[Path] = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise EvaluateContractError(f"结果目录不得包含符号链接：{path}")
        if path.is_file():
            files.append(path)
    return files


def _validate_metrics_analysis(attempt_dir: Path) -> None:
    """Require a readable, non-empty metrics analysis audit attachment.

    The analysis is intentionally Markdown rather than a rigid YAML schema so a connector
    can document JMX, REST, Prometheus, or another exposition model. This check enforces the
    required audit sections and an evidence reference while keeping table details extensible.
    """

    path = attempt_dir / "outputs/analysis/metrics-analysis.md"
    try:
        content = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError) as exc:
        raise EvaluateContractError(f"无法读取监控指标分析：{path}") from exc
    if not content.strip():
        raise EvaluateContractError("outputs/analysis/metrics-analysis.md 不得为空")
    required_headings = (
        "## 指标清单",
        "## 暴露方式",
        "## 场景变化与问题诊断",
        "## 证据与限制",
    )
    missing = [heading for heading in required_headings if heading not in content]
    if missing:
        raise EvaluateContractError(
            "outputs/analysis/metrics-analysis.md 缺少必需章节：" + ", ".join(missing)
        )
    if "evidence/" not in content:
        raise EvaluateContractError(
            "outputs/analysis/metrics-analysis.md 必须引用至少一个 evidence/ 路径"
        )


def _validate_connectors(attempt_dir: Path, payload: dict[str, Any]) -> str:
    origin = _as_mapping(payload.get("package_origin"), "connectors.yaml package_origin")
    origin_type = _non_empty_string(origin.get("type"), "package_origin.type")
    if origin_type not in {"confluent", "open_source", "unknown"}:
        raise EvaluateContractError(
            "package_origin.type 必须是 confluent、open_source 或 unknown"
        )
    _non_empty_string(origin.get("rationale"), "package_origin.rationale")
    origin_evidence = _as_string_list(
        origin.get("evidence"), "package_origin.evidence", require_non_empty=True
    )
    for relative in origin_evidence:
        _validate_reference(attempt_dir, relative, "package_origin.evidence")

    connector_entries = _as_list(payload.get("connectors"), "connectors.yaml connectors")
    if not connector_entries:
        raise EvaluateContractError("connectors.yaml 必须至少记录一个 Connector")
    for entry in connector_entries:
        connector = _as_mapping(entry, "connector")
        _non_empty_string(connector.get("class"), "connector class")
        connector_type = _non_empty_string(connector.get("type"), "connector type")
        if connector_type not in {"source", "sink"}:
            raise EvaluateContractError(f"connector type 必须是 source 或 sink：{connector_type}")
        _non_empty_string(connector.get("task_class"), "connector task_class")
    return origin_type


def _validate_dimensions(attempt_dir: Path) -> dict[str, dict[str, Any]]:
    payload = _load_contract(attempt_dir / "outputs/dimension-assessment.yaml")
    entries = _as_list(payload.get("dimensions"), "dimension-assessment.yaml dimensions")
    dimensions: dict[str, dict[str, Any]] = {}
    for entry in entries:
        mapping = _as_mapping(entry, "dimension assessment")
        dimension_id = _non_empty_string(mapping.get("id"), "dimension id")
        if dimension_id in dimensions:
            raise EvaluateContractError(f"行为维度重复：{dimension_id}")
        if dimension_id not in DIMENSION_IDS:
            raise EvaluateContractError(f"未知行为维度：{dimension_id}")
        _non_empty_string(mapping.get("assessment"), f"维度 {dimension_id} assessment")
        scenario_ids = _as_string_list(
            mapping.get("scenario_ids"),
            f"维度 {dimension_id} scenario_ids",
            require_non_empty=True,
        )
        mapping["scenario_ids"] = scenario_ids
        dimensions[dimension_id] = mapping
    missing = sorted(set(DIMENSION_IDS) - set(dimensions))
    if missing:
        raise EvaluateContractError(f"缺少行为维度评估：{', '.join(missing)}")
    return dimensions


def _validate_scenarios(attempt_dir: Path) -> dict[str, dict[str, Any]]:
    payload = _load_contract(attempt_dir / "outputs/scenario-catalog.yaml")
    entries = _as_list(payload.get("scenarios"), "scenario-catalog.yaml scenarios")
    if not entries:
        raise EvaluateContractError("scenario-catalog.yaml 至少需要一个场景")

    scenarios: dict[str, dict[str, Any]] = {}
    for entry in entries:
        mapping = _as_mapping(entry, "scenario")
        scenario_id = _non_empty_string(mapping.get("id"), "scenario id")
        if scenario_id in scenarios:
            raise EvaluateContractError(f"场景 ID 重复：{scenario_id}")
        dimension = _non_empty_string(mapping.get("dimension"), f"场景 {scenario_id} dimension")
        if dimension not in DIMENSION_IDS:
            raise EvaluateContractError(f"场景 {scenario_id} 使用未知维度 {dimension}")
        status = _non_empty_string(mapping.get("status"), f"场景 {scenario_id} status")
        if status not in SCENARIO_STATUSES:
            raise EvaluateContractError(f"场景 {scenario_id} 状态无效：{status}")
        _non_empty_string(mapping.get("rationale"), f"场景 {scenario_id} rationale")
        _non_empty_string(
            mapping.get("connector_class"), f"场景 {scenario_id} connector_class"
        )

        evidence = _as_string_list(
            mapping.get("evidence"),
            f"场景 {scenario_id} evidence",
            require_non_empty=status != "BLOCKED",
        )
        for relative in evidence:
            _validate_reference(attempt_dir, relative, f"场景 {scenario_id} evidence")

        if status in {"BASELINE_PASSED", "ORIGINAL_FAILED"}:
            test_source = _non_empty_string(
                mapping.get("test_source"), f"场景 {scenario_id} test_source"
            )
            reference = _validate_reference(attempt_dir, test_source, f"场景 {scenario_id} test_source")
            expected_root = attempt_dir / "outputs/e2e-tests"
            try:
                reference.relative_to(expected_root)
            except ValueError as exc:
                raise EvaluateContractError(
                    f"场景 {scenario_id} test_source 必须位于 outputs/e2e-tests/"
                ) from exc
            _non_empty_string(mapping.get("expected"), f"场景 {scenario_id} expected")
            _non_empty_string(mapping.get("actual"), f"场景 {scenario_id} actual")
        elif status == "BLOCKED":
            blocker = _as_mapping(mapping.get("blocker"), f"场景 {scenario_id} blocker")
            _non_empty_string(blocker.get("reason"), f"场景 {scenario_id} blocker.reason")
            disposition = _non_empty_string(
                blocker.get("disposition"), f"场景 {scenario_id} blocker.disposition"
            )
            if disposition not in {"FAILED", "NEEDS_HUMAN", "UNSUPPORTED"}:
                raise EvaluateContractError(
                    f"场景 {scenario_id} blocker.disposition 必须是非成功终态"
                )
        scenarios[scenario_id] = mapping
    return scenarios


def _validate_dimension_links(
    dimensions: dict[str, dict[str, Any]], scenarios: dict[str, dict[str, Any]]
) -> None:
    linked: list[str] = []
    for dimension_id, dimension in dimensions.items():
        for scenario_id in dimension["scenario_ids"]:
            scenario = scenarios.get(scenario_id)
            if scenario is None:
                raise EvaluateContractError(
                    f"维度 {dimension_id} 引用了不存在的场景 {scenario_id}"
                )
            if scenario["dimension"] != dimension_id:
                raise EvaluateContractError(
                    f"场景 {scenario_id} 声明维度 {scenario['dimension']}，但被 {dimension_id} 引用"
                )
            linked.append(scenario_id)
    duplicate_links = sorted(identifier for identifier, count in Counter(linked).items() if count > 1)
    if duplicate_links:
        raise EvaluateContractError(f"场景被多个维度重复引用：{', '.join(duplicate_links)}")
    unlinked = sorted(set(scenarios) - set(linked))
    if unlinked:
        raise EvaluateContractError(f"存在未关联行为维度的场景：{', '.join(unlinked)}")


def _validate_baseline(
    attempt_dir: Path,
    scenarios: dict[str, dict[str, Any]],
    expected_sha256: str,
    normalization_ids: set[str],
    package_origin: str,
) -> None:
    payload = _load_contract(attempt_dir / "outputs/behavior-baseline.yaml")
    actual_sha256 = _non_empty_string(payload.get("source_zip_sha256"), "behavior baseline source_zip_sha256")
    if actual_sha256 != expected_sha256:
        raise EvaluateContractError("behavior-baseline.yaml 的源 ZIP 指纹与工作项不一致")
    entries = _as_list(payload.get("scenarios"), "behavior-baseline.yaml scenarios")
    baseline_ids: list[str] = []
    for entry in entries:
        mapping = _as_mapping(entry, "baseline scenario")
        scenario_id = _non_empty_string(mapping.get("scenario_id"), "baseline scenario_id")
        baseline_ids.append(scenario_id)
        _non_empty_string(mapping.get("connector_class"), f"基线 {scenario_id} connector_class")
        _as_mapping(mapping.get("fixed_configuration"), f"基线 {scenario_id} fixed_configuration")
        environment = _as_mapping(mapping.get("environment"), f"基线 {scenario_id} environment")
        _validate_runtime_environment(environment, package_origin, f"基线 {scenario_id} environment")
        if "initial_data" not in mapping:
            raise EvaluateContractError(f"基线 {scenario_id} 缺少 initial_data")
        _as_string_list(
            mapping.get("operations"), f"基线 {scenario_id} operations", require_non_empty=True
        )
        _as_list(mapping.get("fault_injection"), f"基线 {scenario_id} fault_injection")
        _non_empty_string(mapping.get("expected"), f"基线 {scenario_id} expected")
        rules = _as_string_list(
            mapping.get("normalization_rules"), f"基线 {scenario_id} normalization_rules"
        )
        unknown_rules = sorted(set(rules) - normalization_ids)
        if unknown_rules:
            raise EvaluateContractError(
                f"基线 {scenario_id} 引用了未知规范化规则：{', '.join(unknown_rules)}"
            )
        _non_empty_string(mapping.get("tolerance"), f"基线 {scenario_id} tolerance")
        _non_empty_string(mapping.get("actual"), f"基线 {scenario_id} actual")
        evidence = _as_string_list(
            mapping.get("evidence"), f"基线 {scenario_id} evidence", require_non_empty=True
        )
        for relative in evidence:
            _validate_reference(attempt_dir, relative, f"基线 {scenario_id} evidence")
    if len(baseline_ids) != len(set(baseline_ids)):
        raise EvaluateContractError("behavior-baseline.yaml 包含重复场景")
    passed_ids = {
        scenario_id
        for scenario_id, scenario in scenarios.items()
        if scenario["status"] == "BASELINE_PASSED"
    }
    if set(baseline_ids) != passed_ids:
        raise EvaluateContractError(
            "behavior-baseline.yaml 必须且只能包含全部 BASELINE_PASSED 场景"
        )


def _validate_normalizations(
    payload: dict[str, Any], scenarios: dict[str, dict[str, Any]]
) -> set[str]:
    rules = _as_list(payload.get("rules"), "normalization-rules.yaml rules")
    identifiers: set[str] = set()
    for entry in rules:
        rule = _as_mapping(entry, "normalization rule")
        rule_id = _non_empty_string(rule.get("id"), "normalization rule id")
        if rule_id in identifiers:
            raise EvaluateContractError(f"规范化规则 ID 重复：{rule_id}")
        identifiers.add(rule_id)
        applies_to = _non_empty_string(rule.get("applies_to"), f"规则 {rule_id} applies_to")
        if applies_to not in scenarios:
            raise EvaluateContractError(f"规范化规则 {rule_id} 引用了未知场景 {applies_to}")
        _non_empty_string(rule.get("field"), f"规则 {rule_id} field")
        _non_empty_string(rule.get("operation"), f"规则 {rule_id} operation")
        _non_empty_string(rule.get("rationale"), f"规则 {rule_id} rationale")
    return identifiers


def _validate_test_project(attempt_dir: Path, package_origin: str) -> dict[str, Any]:
    contract = _load_contract(attempt_dir / "outputs/e2e-tests/test-contract.yaml")
    if contract.get("plugin_zip_property") != "connector.plugin.zip":
        raise EvaluateContractError(
            "e2e-tests/test-contract.yaml 必须声明 plugin_zip_property: connector.plugin.zip"
        )
    if contract.get("runtime_profile_property") != "connector.runtime.profile":
        raise EvaluateContractError(
            "e2e-tests/test-contract.yaml 必须声明 runtime_profile_property: connector.runtime.profile"
        )
    original_command = _non_empty_string(
        contract.get("original_test_command"), "original_test_command"
    )
    rewritten_command = _non_empty_string(
        contract.get("rewritten_test_command"), "rewritten_test_command"
    )
    if "-Dconnector.runtime.profile=original" not in original_command:
        raise EvaluateContractError("original_test_command 必须选择 original runtime profile")
    if "-Dconnector.runtime.profile=rewritten" not in rewritten_command:
        raise EvaluateContractError("rewritten_test_command 必须选择 rewritten runtime profile")

    profiles = _as_mapping(contract.get("runtime_profiles"), "runtime_profiles")
    original = _as_mapping(profiles.get("original"), "runtime_profiles.original")
    rewritten = _as_mapping(profiles.get("rewritten"), "runtime_profiles.rewritten")
    _validate_runtime_environment(original, package_origin, "runtime_profiles.original")
    if rewritten.get("connect_distribution") != "apache":
        raise EvaluateContractError("rewritten runtime 必须使用 Apache Kafka Connect")
    for field in ("kafka_version", "kafka_connect_version"):
        if str(rewritten.get(field)) != "3.9.1":
            raise EvaluateContractError(f"rewritten runtime {field} 必须是 3.9.1")

    test_root = attempt_dir / "outputs/e2e-tests/src/test"
    if not any(path.is_file() for path in test_root.rglob("*.java")):
        raise EvaluateContractError("outputs/e2e-tests/ 必须包含至少一个 Java 测试源码")
    return original


def _validate_summary(
    attempt_dir: Path,
    scenarios: dict[str, dict[str, Any]],
    expected_sha256: str,
    package_origin: str,
    original_runtime: dict[str, Any],
) -> EvaluationOutcome:
    payload = _load_contract(attempt_dir / "outputs/original-test-summary.yaml")
    status = _non_empty_string(payload.get("status"), "original test status")
    if status not in TERMINAL_STATUSES:
        raise EvaluateContractError(f"original-test-summary.yaml 状态无效：{status}")
    summary = _non_empty_string(payload.get("summary"), "original test summary")
    if payload.get("source_zip_sha256") != expected_sha256:
        raise EvaluateContractError("original-test-summary.yaml 的源 ZIP 指纹与工作项不一致")
    test_command = _non_empty_string(payload.get("test_command"), "original test_command")
    if "-Dconnector.runtime.profile=original" not in test_command:
        raise EvaluateContractError("original-test-summary.yaml 必须记录 original runtime profile")

    runtime = _as_mapping(payload.get("runtime"), "original test runtime")
    if runtime.get("profile") != "original":
        raise EvaluateContractError("original test runtime.profile 必须是 original")
    _validate_runtime_environment(runtime, package_origin, "original test runtime")
    for field in ("connect_distribution", "kafka_version"):
        if runtime.get(field) != original_runtime.get(field):
            raise EvaluateContractError(f"original test runtime.{field} 与 test-contract 不一致")
    if package_origin == "confluent":
        if runtime.get("image") != original_runtime.get("image"):
            raise EvaluateContractError("原始 Confluent runtime image 与 test-contract 不一致")
    elif (
        package_origin == "open_source"
        and runtime.get("kafka_connect_version")
        != original_runtime.get("kafka_connect_version")
    ):
        raise EvaluateContractError("原始开源 runtime Kafka Connect 版本与 test-contract 不一致")
    runtime_evidence = _as_string_list(
        runtime.get("evidence"), "original test runtime.evidence", require_non_empty=True
    )
    for relative in runtime_evidence:
        _validate_reference(attempt_dir, relative, "original test runtime.evidence")

    plugin = _as_mapping(payload.get("plugin"), "original test plugin")
    for field in ("discovered", "connector_started", "task_started"):
        if not isinstance(plugin.get(field), bool):
            raise EvaluateContractError(f"original test plugin.{field} 必须是布尔值")

    issues = _as_list(payload.get("issues"), "original test issues")
    for issue in issues:
        mapping = _as_mapping(issue, "original test issue")
        for field in ("id", "category", "summary"):
            _non_empty_string(mapping.get(field), f"issue {field}")

    counts = Counter(scenario["status"] for scenario in scenarios.values())
    declared_counts = _as_mapping(payload.get("scenario_counts"), "scenario_counts")
    for scenario_status in SCENARIO_STATUSES:
        declared = declared_counts.get(scenario_status, 0)
        if not isinstance(declared, int) or declared < 0:
            raise EvaluateContractError(f"scenario_counts.{scenario_status} 必须是非负整数")
        if declared != counts.get(scenario_status, 0):
            raise EvaluateContractError(
                f"scenario_counts.{scenario_status}={declared}，实际为 {counts.get(scenario_status, 0)}"
            )

    if status == "SUCCEEDED":
        if package_origin == "unknown":
            raise EvaluateContractError("包来源未知时 Evaluate 不得返回 SUCCEEDED")
        if not all(plugin[field] for field in ("discovered", "connector_started", "task_started")):
            raise EvaluateContractError("原插件未被发现并成功启动，Evaluate 不得返回 SUCCEEDED")
        if counts.get("BLOCKED", 0):
            raise EvaluateContractError("存在 BLOCKED 场景时 Evaluate 不得返回 SUCCEEDED")
        if not counts.get("BASELINE_PASSED", 0):
            raise EvaluateContractError("Evaluate 成功至少需要一个 BASELINE_PASSED 场景")
        if issues:
            raise EvaluateContractError("SUCCEEDED 的 original-test-summary.yaml 不得包含 issues")
    else:
        if not issues:
            raise EvaluateContractError(f"{status} 的 original-test-summary.yaml 至少需要一个 issue")
        if package_origin == "unknown" and not counts.get("BLOCKED", 0):
            raise EvaluateContractError("包来源未知时至少需要一个 BLOCKED 场景")

    return EvaluationOutcome(status=status, summary=summary, issues=issues)


def _validate_runtime_environment(
    runtime: dict[str, Any], package_origin: str, label: str
) -> None:
    if runtime.get("package_origin") != package_origin:
        raise EvaluateContractError(f"{label}.package_origin 与 connectors.yaml 不一致")
    if str(runtime.get("kafka_version")) != "3.9.1":
        raise EvaluateContractError(f"{label}.kafka_version 必须是 3.9.1")
    if package_origin == "confluent":
        if runtime.get("connect_distribution") != "confluent":
            raise EvaluateContractError(f"{label} 必须使用 Confluent Kafka Connect")
        if runtime.get("image") != CONFLUENT_CONNECT_IMAGE:
            raise EvaluateContractError(
                f"{label}.image 必须是 {CONFLUENT_CONNECT_IMAGE}"
            )
    elif package_origin == "open_source":
        if runtime.get("connect_distribution") != "apache":
            raise EvaluateContractError(f"{label} 必须使用 Apache Kafka Connect")
        if str(runtime.get("kafka_connect_version")) != "3.9.1":
            raise EvaluateContractError(f"{label}.kafka_connect_version 必须是 3.9.1")
    elif runtime.get("connect_distribution") != "unresolved":
        raise EvaluateContractError(f"{label} 在包来源未知时必须标记为 unresolved")


def _reject_persisted_binaries(attempt_dir: Path) -> None:
    for root_name in ("outputs", "evidence"):
        for path in (attempt_dir / root_name).rglob("*"):
            if path.is_dir() and path.name == "target":
                raise EvaluateContractError(f"Evaluate 输出不得保留 Maven target 目录：{path}")
            if path.is_file() and path.suffix.casefold() in {".zip", ".jar", ".class"}:
                raise EvaluateContractError(f"Evaluate attempt 不得持久化原始二进制：{path}")


def _validate_reference(attempt_dir: Path, value: str, label: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise EvaluateContractError(f"{label} 必须是 attempt 内的相对路径：{value}")
    if relative.parts[0] not in {"outputs", "evidence"}:
        raise EvaluateContractError(f"{label} 必须位于 outputs/ 或 evidence/：{value}")
    candidate = attempt_dir / relative
    if not candidate.exists():
        raise EvaluateContractError(f"{label} 引用不存在：{value}")
    resolved = candidate.resolve()
    try:
        resolved.relative_to(attempt_dir)
    except ValueError as exc:
        raise EvaluateContractError(f"{label} 解析后超出当前 attempt：{value}") from exc
    return resolved


def _load_contract(path: Path) -> dict[str, Any]:
    _require_file(path, f"缺少契约文件 {path}")
    try:
        payload = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise EvaluateContractError(f"无法读取 YAML：{path}") from exc
    mapping = _as_mapping(payload, str(path))
    if mapping.get("schema_version") != 1:
        raise EvaluateContractError(f"{path} 必须包含 schema_version: 1")
    return mapping


def _require_file(path: Path, message: str) -> None:
    if not path.is_file():
        raise EvaluateContractError(message)


def _as_mapping(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise EvaluateContractError(f"{label} 必须是映射")
    return value


def _as_list(value: Any, label: str) -> list[Any]:
    if not isinstance(value, list):
        raise EvaluateContractError(f"{label} 必须是列表")
    return value


def _as_string_list(value: Any, label: str, require_non_empty: bool = False) -> list[str]:
    entries = _as_list(value, label)
    result = [_non_empty_string(entry, label) for entry in entries]
    if require_non_empty and not result:
        raise EvaluateContractError(f"{label} 不得为空")
    return result


def _non_empty_string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise EvaluateContractError(f"{label} 必须是非空字符串")
    return value.strip()
