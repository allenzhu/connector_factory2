"""Validate the file contract produced by one connector-e2e attempt.

The E2E stage is intentionally connector-specific at execution time: the skill
must run the Maven/Testcontainers suite that Magic migrated into the project.
This module validates the stable boundary around that work so a result cannot
claim success for a different project, baseline, runtime, or ZIP artifact.
"""

from __future__ import annotations

import hashlib
import re
import sys
import zipfile
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
if str(PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.fingerprinting import fingerprint_project  # noqa: E402


REQUIRED_OUTPUTS = (
    "outputs/test-summary.yaml",
    "outputs/issues.yaml",
    "outputs/project-fingerprint.txt",
)
TERMINAL_STATUSES = {"SUCCEEDED", "FAILED", "NEEDS_HUMAN", "UNSUPPORTED"}
SCENARIO_STATUSES = {"PASSED", "FAILED", "BLOCKED", "NOT_RUN"}
FINGERPRINT_PATTERN = re.compile(r"^[0-9a-f]{64}$")
ARTIFACT_RELATIVE = Path("outputs/tested-artifact.zip")
ARTIFACT_CHECKSUM_RELATIVE = Path("outputs/tested-artifact.zip.sha256")
PROJECT_BINARY_SUFFIXES = {".class", ".jar", ".zip"}


class E2EContractError(ValueError):
    """An E2E attempt is incomplete or internally inconsistent."""


@dataclass(frozen=True)
class E2EOutcome:
    """The validated E2E summary used to construct a Core ``Result``."""

    status: str
    summary: str
    project_fingerprint: str
    issues: list[dict[str, Any]]


def validate_e2e_attempt(
    attempt_dir: Path,
    project_root: Path,
    expected_magic_attempt: str,
    expected_evaluate_attempt: str,
    evaluate_baseline_path: Path,
    expected_project_relative: str,
    expected_optimize_attempt: str | None = None,
    e2e_tests_path: str = "e2e-tests",
    distribution_path: str = "distribution",
    expected_project_fingerprint: str | None = None,
    expected_source_zip_sha256: str | None = None,
) -> E2EOutcome:
    """Validate E2E outputs against the immutable task inputs and live project.

    ``tested-artifact.zip`` is required for a successful run.  An early build
    or environment failure may legitimately have no artifact, but the summary
    must still declare that the artifact was unavailable and provide a
    structured issue.
    """

    attempt_candidate = attempt_dir.expanduser()
    project_candidate = project_root.expanduser()
    if attempt_candidate.is_symlink():
        raise E2EContractError("attempt 目录不得是符号链接")
    if project_candidate.is_symlink():
        raise E2EContractError("project 根目录不得是符号链接")
    attempt_dir = attempt_candidate.resolve()
    project_root = project_candidate.resolve()
    evaluate_baseline_path = evaluate_baseline_path.expanduser().resolve()

    _require_file(attempt_dir / "report.md", "缺少 report.md")
    for relative in REQUIRED_OUTPUTS:
        _require_file(attempt_dir / relative, f"缺少必需输出 {relative}")
    _reject_attempt_files(attempt_dir)

    baseline_ids = _read_baseline_ids(
        evaluate_baseline_path,
        expected_source_zip_sha256=expected_source_zip_sha256,
    )
    _validate_project_tree(project_root)
    current_fingerprint = _read_fingerprint(
        attempt_dir / "outputs/project-fingerprint.txt", "project-fingerprint.txt"
    )
    actual_fingerprint = _fingerprint_project(project_root)
    if current_fingerprint != actual_fingerprint:
        raise E2EContractError("project-fingerprint.txt 与当前 project/ 内容不一致")
    if expected_project_fingerprint is not None and current_fingerprint != expected_project_fingerprint:
        raise E2EContractError("project-fingerprint.txt 与 prepare 阶段冻结的 project 指纹不一致")

    _validate_before_evidence(
        attempt_dir,
        project_root,
        expected_project_relative,
        current_fingerprint,
    )
    _validate_test_project(project_root, e2e_tests_path, distribution_path)

    summary = _load_contract(attempt_dir / "outputs/test-summary.yaml")
    status = _validate_summary_identity(
        summary,
        expected_magic_attempt=expected_magic_attempt,
        expected_evaluate_attempt=expected_evaluate_attempt,
        expected_optimize_attempt=expected_optimize_attempt,
        expected_project_relative=expected_project_relative,
        project_fingerprint=current_fingerprint,
    )
    scenarios = _validate_scenarios(attempt_dir, summary, baseline_ids)
    _validate_scenario_counts(summary, scenarios)
    issues = _validate_issues_file(attempt_dir, summary, baseline_ids)
    _validate_runtime(attempt_dir, summary)
    _validate_build(attempt_dir, summary, status)
    _validate_plugin(summary, status)
    _validate_artifact(attempt_dir, summary, status)

    if status == "SUCCEEDED":
        if any(entry["status"] != "PASSED" for entry in scenarios):
            raise E2EContractError("E2E 成功时所有行为基线场景都必须 PASSED")
        if issues:
            raise E2EContractError("SUCCEEDED 的 issues.yaml 不得包含问题")
    elif not issues:
        raise E2EContractError(f"{status} 的 E2E attempt 至少需要一个结构化问题")

    return E2EOutcome(
        status=status,
        summary=_non_empty_string(summary.get("summary"), "test summary"),
        project_fingerprint=current_fingerprint,
        issues=issues,
    )


def iter_result_files(root: Path) -> list[Path]:
    """Return result files while rejecting symlinks."""

    if not root.is_dir():
        return []
    files: list[Path] = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise E2EContractError(f"结果目录不得包含符号链接：{path}")
        if path.is_file():
            files.append(path)
    return files


def _validate_summary_identity(
    payload: dict[str, Any],
    *,
    expected_magic_attempt: str,
    expected_evaluate_attempt: str,
    expected_optimize_attempt: str | None,
    expected_project_relative: str,
    project_fingerprint: str,
) -> str:
    status = _non_empty_string(payload.get("status"), "test-summary.status")
    if status not in TERMINAL_STATUSES:
        raise E2EContractError(f"test-summary.status 无效：{status}")
    _non_empty_string(payload.get("summary"), "test-summary.summary")
    if payload.get("magic_attempt") != expected_magic_attempt:
        raise E2EContractError("test-summary.magic_attempt 与 task.yaml 不一致")
    if payload.get("evaluate_attempt") != expected_evaluate_attempt:
        raise E2EContractError("test-summary.evaluate_attempt 与 task.yaml 不一致")
    if payload.get("optimize_attempt") != expected_optimize_attempt:
        raise E2EContractError("test-summary.optimize_attempt 与 task.yaml 不一致")
    if payload.get("project_root") != expected_project_relative:
        raise E2EContractError("test-summary.project_root 与 task.yaml 不一致")
    if payload.get("project_fingerprint") != project_fingerprint:
        raise E2EContractError("test-summary.project_fingerprint 与 project 指纹不一致")
    test_command = _non_empty_string(payload.get("test_command"), "test-summary.test_command")
    if "-Dconnector.runtime.profile=rewritten" not in test_command:
        raise E2EContractError("test-summary.test_command 必须使用 rewritten runtime profile")
    return status


def _validate_scenarios(
    attempt_dir: Path,
    summary: dict[str, Any],
    baseline_ids: set[str],
) -> list[dict[str, str]]:
    raw_scenarios = summary.get("scenarios")
    if raw_scenarios is None:
        raw_scenarios = summary.get("scenario_results")
    entries = _as_list(raw_scenarios, "test-summary scenarios")
    if not entries:
        raise E2EContractError("test-summary.scenarios 不得为空")

    seen: set[str] = set()
    normalized: list[dict[str, str]] = []
    for entry in entries:
        mapping = _as_mapping(entry, "E2E scenario")
        scenario_id = mapping.get("scenario_id", mapping.get("id"))
        scenario_id = _non_empty_string(scenario_id, "E2E scenario id")
        if scenario_id in seen:
            raise E2EContractError(f"E2E 场景重复：{scenario_id}")
        seen.add(scenario_id)
        status = _normalize_scenario_status(mapping.get("status"), scenario_id)
        expected = _non_empty_string(
            mapping.get("expected"), f"E2E 场景 {scenario_id} expected"
        )
        actual = _non_empty_string(mapping.get("actual"), f"E2E 场景 {scenario_id} actual")
        evidence = _as_string_list(
            mapping.get("evidence"),
            f"E2E 场景 {scenario_id} evidence",
            require_non_empty=True,
        )
        for relative in evidence:
            _validate_attempt_reference(attempt_dir, relative, f"E2E 场景 {scenario_id} evidence")
        normalized.append(
            {
                "scenario_id": scenario_id,
                "status": status,
                "expected": expected,
                "actual": actual,
            }
        )

    if seen != baseline_ids:
        missing = sorted(baseline_ids - seen)
        extra = sorted(seen - baseline_ids)
        raise E2EContractError(f"E2E 场景必须精确覆盖行为基线；遗漏={missing}，多报={extra}")
    return normalized


def _validate_scenario_counts(
    summary: dict[str, Any], scenarios: list[dict[str, str]]
) -> None:
    counts = Counter(entry["status"] for entry in scenarios)
    declared = _as_mapping(summary.get("scenario_counts"), "test-summary.scenario_counts")
    aliases = {
        "PASSED": ("PASSED", "BASELINE_PASSED"),
        "FAILED": ("FAILED",),
        "BLOCKED": ("BLOCKED",),
        "NOT_RUN": ("NOT_RUN",),
    }
    for canonical, keys in aliases.items():
        values = [declared[key] for key in keys if key in declared]
        if not values:
            raise E2EContractError(f"scenario_counts 缺少 {canonical}")
        if any(not isinstance(value, int) or value < 0 for value in values):
            raise E2EContractError(f"scenario_counts.{canonical} 必须是非负整数")
        if len(set(values)) != 1:
            raise E2EContractError(f"scenario_counts.{canonical} 的别名值不一致")
        if values[0] != counts.get(canonical, 0):
            raise E2EContractError(
                f"scenario_counts.{canonical}={values[0]}，实际为 {counts.get(canonical, 0)}"
            )


def _validate_issues_file(
    attempt_dir: Path,
    summary: dict[str, Any],
    baseline_ids: set[str],
) -> list[dict[str, Any]]:
    payload = _load_contract(attempt_dir / "outputs/issues.yaml")
    entries = _as_list(payload.get("issues"), "issues.yaml issues")
    issues: list[dict[str, Any]] = []
    identifiers: set[str] = set()
    for entry in entries:
        issue = _as_mapping(entry, "E2E issue")
        identifier = _non_empty_string(issue.get("id"), "E2E issue id")
        if identifier in identifiers:
            raise E2EContractError(f"E2E issue ID 重复：{identifier}")
        identifiers.add(identifier)
        for field in ("category", "summary"):
            _non_empty_string(issue.get(field), f"E2E issue {identifier} {field}")
        scenario = issue.get("scenario")
        if scenario is not None:
            scenario = _non_empty_string(scenario, f"E2E issue {identifier} scenario")
            if scenario not in baseline_ids:
                raise E2EContractError(f"E2E issue {identifier} 引用了未知场景 {scenario}")
        evidence = _as_string_list(issue.get("evidence", []), f"E2E issue {identifier} evidence")
        for relative in evidence:
            _validate_attempt_reference(attempt_dir, relative, f"E2E issue {identifier} evidence")
        reproducible = issue.get("reproducible")
        if reproducible is not None and not isinstance(reproducible, bool):
            raise E2EContractError(f"E2E issue {identifier} reproducible 必须是布尔值")
        issues.append(issue)

    summary_issues = summary.get("issues")
    if summary_issues is not None:
        summary_entries = _as_list(summary_issues, "test-summary.issues")
        summary_ids = {
            _non_empty_string(_as_mapping(entry, "test-summary issue").get("id"), "summary issue id")
            for entry in summary_entries
        }
        if summary_ids != identifiers:
            raise E2EContractError("test-summary.issues 与 outputs/issues.yaml 的 issue 集合不一致")
    return issues


def _validate_runtime(attempt_dir: Path, summary: dict[str, Any]) -> None:
    runtime = _as_mapping(summary.get("runtime"), "test-summary.runtime")
    if runtime.get("profile") != "rewritten":
        raise E2EContractError("E2E runtime.profile 必须是 rewritten")
    if runtime.get("connect_distribution") != "apache":
        raise E2EContractError("E2E 必须使用 Apache Kafka Connect")
    for field in ("kafka_version", "kafka_connect_version"):
        if str(runtime.get(field)) != "3.9.1":
            raise E2EContractError(f"E2E runtime.{field} 必须是 3.9.1")
    evidence = runtime.get("evidence")
    if evidence is not None:
        for relative in _as_string_list(
            evidence, "test-summary.runtime.evidence", require_non_empty=True
        ):
            _validate_attempt_reference(
                attempt_dir,
                relative,
                "test-summary.runtime.evidence",
            )


def _validate_plugin(summary: dict[str, Any], status: str) -> None:
    plugin = _as_mapping(summary.get("plugin"), "test-summary.plugin")
    for field in ("discovered", "connector_started", "task_started"):
        if not isinstance(plugin.get(field), bool):
            raise E2EContractError(f"test-summary.plugin.{field} 必须是布尔值")
    if status == "SUCCEEDED" and not all(plugin[field] for field in ("discovered", "connector_started", "task_started")):
        raise E2EContractError("E2E 成功时插件必须被发现且 Connector/Task 均已启动")


def _validate_build(attempt_dir: Path, summary: dict[str, Any], status: str) -> None:
    build = _as_mapping(summary.get("build"), "test-summary.build")
    build_status = _non_empty_string(build.get("status"), "test-summary.build.status")
    if build_status == "PASSED":
        build_status = "SUCCEEDED"
    if build_status == "NOT_APPLICABLE":
        build_status = "BLOCKED"
    if build_status not in TERMINAL_STATUSES | {"BLOCKED"}:
        raise E2EContractError(f"test-summary.build.status 无效：{build_status}")
    _non_empty_string(build.get("command"), "test-summary.build.command")
    exit_code = build.get("exit_code")
    if build_status in {"SUCCEEDED", "FAILED"} and not isinstance(exit_code, int):
        raise E2EContractError("test-summary.build.exit_code 必须是整数")
    if build_status == "SUCCEEDED" and exit_code != 0:
        raise E2EContractError("build.status=SUCCEEDED 时 exit_code 必须为 0")
    if build_status != "SUCCEEDED" and exit_code == 0:
        raise E2EContractError("build.status 非 SUCCEEDED 时 exit_code 不得为 0")
    evidence = _as_string_list(
        build.get("evidence"), "test-summary.build.evidence", require_non_empty=True
    )
    for relative in evidence:
        _validate_attempt_reference(attempt_dir, relative, "test-summary.build.evidence")
    if status == "SUCCEEDED" and build_status != "SUCCEEDED":
        raise E2EContractError("E2E 成功时 clean build 必须成功")


def _validate_artifact(attempt_dir: Path, summary: dict[str, Any], status: str) -> None:
    artifact_path = attempt_dir / ARTIFACT_RELATIVE
    checksum_path = attempt_dir / ARTIFACT_CHECKSUM_RELATIVE
    if checksum_path.exists() and not artifact_path.exists():
        raise E2EContractError("存在 tested-artifact.zip.sha256，但缺少 tested-artifact.zip")

    artifact = summary.get("artifact")
    if artifact is None:
        artifact = summary.get("tested_artifact")
    if artifact is not None:
        artifact = _as_mapping(artifact, "test-summary.artifact")
        declared_path = artifact.get("path")
        if declared_path is not None and declared_path != ARTIFACT_RELATIVE.as_posix():
            raise E2EContractError("test-summary.artifact.path 必须是 outputs/tested-artifact.zip")
        declared_available = artifact.get("available")
        if declared_available is not None and not isinstance(declared_available, bool):
            raise E2EContractError("test-summary.artifact.available 必须是布尔值")
    else:
        declared_available = None

    if not artifact_path.exists():
        if status == "SUCCEEDED":
            raise E2EContractError("E2E 成功时必须保存 outputs/tested-artifact.zip")
        if declared_available is True:
            raise E2EContractError("artifact.available=true 时必须存在 tested-artifact.zip")
        if declared_available is None:
            raise E2EContractError("没有测试 ZIP 时必须声明 artifact.available=false")
        return

    if not artifact_path.is_file() or artifact_path.is_symlink():
        raise E2EContractError("tested-artifact.zip 必须是普通文件")
    if not checksum_path.is_file():
        raise E2EContractError("tested-artifact.zip 缺少 SHA-256 文件")
    actual_sha = _sha256_file(artifact_path)
    recorded_sha = checksum_path.read_text(encoding="ascii").strip()
    if not FINGERPRINT_PATTERN.fullmatch(recorded_sha):
        raise E2EContractError("tested-artifact.zip.sha256 必须是 64 位小写 SHA-256")
    if recorded_sha != actual_sha:
        raise E2EContractError("tested-artifact.zip.sha256 与 ZIP 内容不一致")
    if artifact is not None:
        declared_sha = artifact.get("sha256")
        if declared_sha is not None and declared_sha != actual_sha:
            raise E2EContractError("test-summary.artifact.sha256 与 ZIP 内容不一致")
        if declared_available is False:
            raise E2EContractError("artifact.available=false 时不得保存 tested-artifact.zip")
    try:
        with zipfile.ZipFile(artifact_path, "r") as archive:
            broken = archive.testzip()
            if broken is not None:
                raise E2EContractError(f"tested-artifact.zip 完整性检查失败：{broken}")
    except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
        raise E2EContractError("tested-artifact.zip 不是可读取的完整 ZIP") from exc


def _validate_before_evidence(
    attempt_dir: Path,
    project_root: Path,
    expected_project_relative: str,
    fingerprint: str,
) -> None:
    path = attempt_dir / "evidence/project-before.yaml"
    if not path.is_file():
        return
    payload = _load_contract(path)
    if payload.get("project_root") != expected_project_relative:
        raise E2EContractError("project-before.project_root 与 task.yaml 不一致")
    if payload.get("fingerprint") != fingerprint:
        raise E2EContractError("project-before.fingerprint 与 project-fingerprint.txt 不一致")
    files = _as_list(payload.get("files"), "project-before files")
    if not files:
        raise E2EContractError("project-before.files 不得为空")
    actual_files = [
        {
            "relative_path": entry.relative_path,
            "size_bytes": entry.size_bytes,
            "mode": entry.mode,
            "sha256": entry.sha256,
        }
        for entry in _collect_project_files(project_root)
    ]
    if files != actual_files:
        raise E2EContractError("project-before 文件清单与当前 project 不一致")


def _validate_test_project(project_root: Path, e2e_tests_path: str, distribution_path: str) -> None:
    e2e_root = _project_path(project_root, e2e_tests_path, "e2e_tests_path")
    distribution_root = _project_path(project_root, distribution_path, "distribution_path")
    _require_file(e2e_root / "pom.xml", "e2e-tests 模块缺少 pom.xml")
    if not any(path.is_file() for path in e2e_root.rglob("*.java")):
        raise E2EContractError("e2e-tests 模块必须包含 Java 测试源码")
    _require_file(e2e_root / "test-contract.yaml", "e2e-tests/test-contract.yaml 不存在")
    contract = _load_contract(e2e_root / "test-contract.yaml")
    if contract.get("plugin_zip_property") != "connector.plugin.zip":
        raise E2EContractError("test-contract 必须使用 connector.plugin.zip")
    if contract.get("runtime_profile_property") != "connector.runtime.profile":
        raise E2EContractError("test-contract 必须使用 connector.runtime.profile")
    rewritten_command = _non_empty_string(
        contract.get("rewritten_test_command"), "rewritten_test_command"
    )
    if "-Dconnector.runtime.profile=rewritten" not in rewritten_command:
        raise E2EContractError("rewritten_test_command 必须使用 rewritten profile")
    profiles = _as_mapping(contract.get("runtime_profiles"), "test-contract.runtime_profiles")
    rewritten = _as_mapping(profiles.get("rewritten"), "test-contract rewritten runtime")
    if rewritten.get("connect_distribution") != "apache":
        raise E2EContractError("test-contract rewritten runtime 必须使用 Apache Kafka Connect")
    for field in ("kafka_version", "kafka_connect_version"):
        if str(rewritten.get(field)) != "3.9.1":
            raise E2EContractError(f"test-contract rewritten runtime {field} 必须是 3.9.1")
    if not distribution_root.is_dir():
        raise E2EContractError(f"distribution 模块目录不存在：{distribution_root}")


def _read_baseline_ids(path: Path, expected_source_zip_sha256: str | None = None) -> set[str]:
    payload = _load_contract(path)
    source_sha256 = _non_empty_string(
        payload.get("source_zip_sha256"), "behavior baseline source_zip_sha256"
    )
    if not FINGERPRINT_PATTERN.fullmatch(source_sha256):
        raise E2EContractError("behavior baseline source_zip_sha256 必须是 64 位小写 SHA-256")
    if expected_source_zip_sha256 is not None and source_sha256 != expected_source_zip_sha256:
        raise E2EContractError("behavior baseline source_zip_sha256 与 task.yaml 不一致")
    scenarios = _as_list(payload.get("scenarios"), "behavior baseline scenarios")
    identifiers: set[str] = set()
    for entry in scenarios:
        mapping = _as_mapping(entry, "behavior baseline scenario")
        identifier = _non_empty_string(mapping.get("scenario_id"), "baseline scenario_id")
        if identifier in identifiers:
            raise E2EContractError(f"行为基线场景重复：{identifier}")
        identifiers.add(identifier)
    if not identifiers:
        raise E2EContractError("Evaluate 行为基线不能为空")
    return identifiers


def _normalize_scenario_status(value: Any, scenario_id: str) -> str:
    status = _non_empty_string(value, f"E2E 场景 {scenario_id} status")
    if status == "BASELINE_PASSED":
        status = "PASSED"
    if status not in SCENARIO_STATUSES:
        raise E2EContractError(f"E2E 场景 {scenario_id} status 无效：{status}")
    return status


def _validate_project_tree(project_root: Path) -> None:
    if not project_root.is_dir():
        raise E2EContractError(f"project 根目录不存在：{project_root}")
    if project_root.is_symlink():
        raise E2EContractError("project 根目录不得是符号链接")
    for path in sorted(project_root.rglob("*")):
        if path.is_symlink():
            raise E2EContractError(f"project 不得包含符号链接：{path}")
        if path.is_dir() and path.name == "target":
            raise E2EContractError(f"提交 E2E 前必须清理 Maven target：{path}")
        if path.is_file() and path.suffix.casefold() in PROJECT_BINARY_SUFFIXES:
            raise E2EContractError(f"提交 E2E 前 project 不得保留构建二进制：{path}")


def _reject_attempt_files(attempt_dir: Path) -> None:
    for root_name in ("outputs", "evidence"):
        root = attempt_dir / root_name
        if not root.exists():
            continue
        for path in root.rglob("*"):
            if path.is_symlink():
                raise E2EContractError(f"attempt 结果目录不得包含符号链接：{path}")
            if path.is_dir() and path.name == "target":
                raise E2EContractError(f"E2E attempt 结果目录不得包含 target：{path}")
            if path.is_file() and path.suffix.casefold() in PROJECT_BINARY_SUFFIXES:
                if path not in {attempt_dir / ARTIFACT_RELATIVE}:
                    raise E2EContractError(f"E2E attempt 不得保存未声明的构建二进制：{path}")


def _validate_attempt_reference(attempt_dir: Path, value: str, label: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise E2EContractError(f"{label} 必须是 attempt 内的相对路径：{value}")
    if relative.parts[0] not in {"outputs", "evidence"}:
        raise E2EContractError(f"{label} 必须位于 outputs/ 或 evidence/：{value}")
    candidate = (attempt_dir / relative).resolve()
    try:
        candidate.relative_to(attempt_dir)
    except ValueError as exc:
        raise E2EContractError(f"{label} 解析后超出当前 attempt：{value}") from exc
    if not candidate.exists():
        raise E2EContractError(f"{label} 引用不存在：{value}")
    return candidate


def _project_path(project_root: Path, value: str, label: str) -> Path:
    relative = Path(_non_empty_string(value, label))
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise E2EContractError(f"{label} 必须是 project 内的安全相对路径：{value}")
    candidate = (project_root / relative).resolve()
    try:
        candidate.relative_to(project_root)
    except ValueError as exc:
        raise E2EContractError(f"{label} 解析后超出 project：{value}") from exc
    return candidate


def _fingerprint_project(path: Path) -> str:
    try:
        return fingerprint_project(path)
    except (OSError, ValueError) as exc:
        raise E2EContractError(f"无法计算 project 指纹：{path}") from exc


def _collect_project_files(path: Path) -> list[Any]:
    try:
        from harness_core.fingerprinting import collect_project_files

        return collect_project_files(path)
    except (OSError, ValueError) as exc:
        raise E2EContractError(f"无法读取 project 文件清单：{path}") from exc


def _read_fingerprint(path: Path, label: str) -> str:
    try:
        value = path.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError) as exc:
        raise E2EContractError(f"无法读取 {label}") from exc
    if not FINGERPRINT_PATTERN.fullmatch(value):
        raise E2EContractError(f"{label} 必须是 64 位小写 SHA-256")
    return value


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
    except OSError as exc:
        raise E2EContractError(f"无法读取文件：{path}") from exc
    return digest.hexdigest()


def _load_contract(path: Path) -> dict[str, Any]:
    _require_file(path, f"缺少契约文件 {path}")
    try:
        payload = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise E2EContractError(f"无法读取 YAML：{path}") from exc
    mapping = _as_mapping(payload, str(path))
    if mapping.get("schema_version") != 1:
        raise E2EContractError(f"{path} 必须包含 schema_version: 1")
    return mapping


def _require_file(path: Path, message: str) -> None:
    if not path.is_file():
        raise E2EContractError(message)


def _as_mapping(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise E2EContractError(f"{label} 必须是映射")
    return value


def _as_list(value: Any, label: str) -> list[Any]:
    if not isinstance(value, list):
        raise E2EContractError(f"{label} 必须是列表")
    return value


def _as_string_list(value: Any, label: str, require_non_empty: bool = False) -> list[str]:
    entries = _as_list(value, label)
    result = [_non_empty_string(entry, label) for entry in entries]
    if len(result) != len(set(result)):
        raise E2EContractError(f"{label} 不得包含重复值")
    if require_non_empty and not result:
        raise E2EContractError(f"{label} 不得为空")
    return result


def _non_empty_string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise E2EContractError(f"{label} 必须是非空字符串")
    return value.strip()
