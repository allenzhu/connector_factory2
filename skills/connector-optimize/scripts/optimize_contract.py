"""Validate the file contract produced by one connector-optimize attempt."""

from __future__ import annotations

import hashlib
import re
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
if str(PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.fingerprinting import collect_project_files, fingerprint_project  # noqa: E402


REQUIRED_OUTPUTS = (
    "outputs/optimize-summary.yaml",
    "outputs/project-fingerprint-before.txt",
    "outputs/project-fingerprint-after.txt",
    "outputs/change-set.yaml",
    "outputs/issue-resolution.yaml",
    "outputs/verification-summary.yaml",
    "outputs/baseline-guard.yaml",
)
REQUIRED_CHECKS = {
    "clean_build",
    "dependency_convergence",
    "formatting",
    "unit_tests",
    "static_analysis",
    "dynamic_loading",
    "distribution",
}
TERMINAL_STATUSES = {"SUCCEEDED", "FAILED", "NEEDS_HUMAN", "UNSUPPORTED"}
CHECK_STATUSES = {"PASSED", "FAILED", "BLOCKED", "NOT_APPLICABLE"}
RESOLUTION_STATUSES = {
    "RESOLVED",
    "NOT_REPRODUCIBLE",
    "BLOCKED",
    "UNSUPPORTED",
    "REQUIRES_BASELINE_REVALIDATION",
}
SUCCESS_RESOLUTIONS = {"RESOLVED", "NOT_REPRODUCIBLE"}
BASELINE_EFFECTS = {
    "UNCHANGED",
    "STRENGTHENED",
    "REGRESSION_COVERAGE",
    "ENVIRONMENT_ONLY",
    "REQUIRES_BASELINE_REVALIDATION",
}
CHANGE_ACTIONS = {"added", "modified", "deleted"}
FINGERPRINT_PATTERN = re.compile(r"^[0-9a-f]{64}$")
BINARY_SUFFIXES = {".jar", ".class", ".zip"}


class OptimizeContractError(ValueError):
    """An Optimize attempt is incomplete or internally inconsistent."""


@dataclass(frozen=True)
class OptimizeOutcome:
    status: str
    summary: str
    project_fingerprint: str
    issues: list[dict[str, Any]]


def validate_optimize_attempt(
    attempt_dir: Path,
    project_root: Path,
    mode: str,
    expected_magic_attempt: str,
    expected_e2e_attempt: str | None,
    expected_source_issue_ids: set[str],
    expected_project_relative: str,
    expected_before_fingerprint: str,
    expected_evaluate_attempt: str,
    evaluate_baseline_path: Path,
    e2e_tests_path: str,
    distribution_path: str,
) -> OptimizeOutcome:
    """Validate Optimize outputs against the actual before and after project states."""

    attempt_dir = attempt_dir.expanduser().resolve()
    project_root = project_root.expanduser().resolve()
    if mode not in {"initial", "repair"}:
        raise OptimizeContractError(f"Optimize mode 无效：{mode}")
    if mode == "initial" and (expected_e2e_attempt is not None or expected_source_issue_ids):
        raise OptimizeContractError("initial 模式不得携带 E2E failure 输入")
    if mode == "repair" and (expected_e2e_attempt is None or not expected_source_issue_ids):
        raise OptimizeContractError("repair 模式必须携带失败 E2E attempt 和非空 issue 集合")

    _require_file(attempt_dir / "report.md", "缺少 report.md")
    for relative in REQUIRED_OUTPUTS:
        _require_file(attempt_dir / relative, f"缺少必需输出 {relative}")
    _require_file(
        attempt_dir / "evidence/project-before.yaml",
        "缺少 prepare 脚本生成的 evidence/project-before.yaml",
    )
    _reject_attempt_binaries(attempt_dir)
    _validate_project_tree(project_root)

    before_state = _validate_before_state(
        attempt_dir,
        expected_project_relative,
        expected_before_fingerprint,
    )
    current_entries = [asdict(entry) for entry in collect_project_files(project_root)]
    current_state = _state_map(current_entries, "current project")
    try:
        current_fingerprint = fingerprint_project(project_root)
    except (OSError, ValueError) as exc:
        raise OptimizeContractError(f"无法计算当前 project 指纹：{exc}") from exc
    after_file_fingerprint = _read_fingerprint(
        attempt_dir / "outputs/project-fingerprint-after.txt",
        "project-fingerprint-after.txt",
    )
    if after_file_fingerprint != current_fingerprint:
        raise OptimizeContractError("project-fingerprint-after.txt 与当前 project/ 内容不一致")

    actual_changes = _diff_states(before_state, current_state)
    summary = _load_contract(attempt_dir / "outputs/optimize-summary.yaml")
    status = _validate_summary(
        attempt_dir=attempt_dir,
        payload=summary,
        mode=mode,
        expected_magic_attempt=expected_magic_attempt,
        expected_e2e_attempt=expected_e2e_attempt,
        expected_project_relative=expected_project_relative,
        expected_before_fingerprint=expected_before_fingerprint,
        current_fingerprint=current_fingerprint,
        actual_change_count=len(actual_changes),
    )
    changes = _validate_change_set(
        attempt_dir=attempt_dir,
        payload=_load_contract(attempt_dir / "outputs/change-set.yaml"),
        mode=mode,
        source_issue_ids=expected_source_issue_ids,
        expected_before_fingerprint=expected_before_fingerprint,
        current_fingerprint=current_fingerprint,
        actual_changes=actual_changes,
    )
    check_ids = _validate_verification(
        attempt_dir=attempt_dir,
        project_root=project_root,
        distribution_path=distribution_path,
        payload=_load_contract(attempt_dir / "outputs/verification-summary.yaml"),
        mode=mode,
        status=status,
    )
    _validate_issue_resolution(
        attempt_dir=attempt_dir,
        project_root=project_root,
        e2e_tests_path=e2e_tests_path,
        payload=_load_contract(attempt_dir / "outputs/issue-resolution.yaml"),
        mode=mode,
        status=status,
        expected_e2e_attempt=expected_e2e_attempt,
        source_issue_ids=expected_source_issue_ids,
        changes=changes,
        check_ids=check_ids,
    )
    _validate_baseline_guard(
        attempt_dir=attempt_dir,
        payload=_load_contract(attempt_dir / "outputs/baseline-guard.yaml"),
        mode=mode,
        status=status,
        expected_evaluate_attempt=expected_evaluate_attempt,
        evaluate_baseline_path=evaluate_baseline_path,
        e2e_tests_path=e2e_tests_path,
        actual_changes=actual_changes,
    )

    issues = _validate_issues(summary.get("issues"), attempt_dir)
    if status == "SUCCEEDED" and issues:
        raise OptimizeContractError("SUCCEEDED 的 optimize-summary 不得包含 issues")
    if status != "SUCCEEDED" and not issues:
        raise OptimizeContractError(f"{status} 的 optimize-summary 至少需要一个 issue")

    return OptimizeOutcome(
        status=status,
        summary=_non_empty_string(summary.get("summary"), "optimize summary"),
        project_fingerprint=current_fingerprint,
        issues=issues,
    )


def iter_result_files(root: Path) -> list[Path]:
    """Return regular result files while rejecting symlinks."""

    if not root.is_dir():
        return []
    files: list[Path] = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise OptimizeContractError(f"结果目录不得包含符号链接：{path}")
        if path.is_file():
            files.append(path)
    return files


def read_e2e_issue_ids(path: Path) -> set[str]:
    """Read and validate the stable identifiers from an E2E issues file."""

    payload = _load_contract(path)
    entries = _as_list(payload.get("issues"), "E2E issues")
    if not entries:
        raise OptimizeContractError("失败 E2E 的 issues.yaml 必须包含至少一个 issue")
    identifiers: set[str] = set()
    for entry in entries:
        issue = _as_mapping(entry, "E2E issue")
        identifier = _non_empty_string(issue.get("id"), "E2E issue id")
        _non_empty_string(issue.get("category"), f"E2E issue {identifier} category")
        _non_empty_string(issue.get("summary"), f"E2E issue {identifier} summary")
        if identifier in identifiers:
            raise OptimizeContractError(f"E2E issue ID 重复：{identifier}")
        identifiers.add(identifier)
    return identifiers


def _validate_before_state(
    attempt_dir: Path,
    expected_project_relative: str,
    expected_before_fingerprint: str,
) -> dict[str, dict[str, Any]]:
    recorded = _read_fingerprint(
        attempt_dir / "outputs/project-fingerprint-before.txt",
        "project-fingerprint-before.txt",
    )
    if recorded != expected_before_fingerprint:
        raise OptimizeContractError(
            "project-fingerprint-before.txt 与 task.yaml 的修改前指纹不一致"
        )
    payload = _load_contract(attempt_dir / "evidence/project-before.yaml")
    if payload.get("project_root") != expected_project_relative:
        raise OptimizeContractError("project-before.project_root 与 task.yaml 不一致")
    if payload.get("fingerprint") != expected_before_fingerprint:
        raise OptimizeContractError("project-before.fingerprint 与 task.yaml 不一致")
    entries = _as_list(payload.get("files"), "project-before files")
    if not entries:
        raise OptimizeContractError("project-before.files 不得为空")
    state = _state_map(entries, "project-before files")
    if _fingerprint_state(state) != expected_before_fingerprint:
        raise OptimizeContractError("project-before 文件清单无法重建 task.yaml 中的项目指纹")
    return state


def _validate_summary(
    attempt_dir: Path,
    payload: dict[str, Any],
    mode: str,
    expected_magic_attempt: str,
    expected_e2e_attempt: str | None,
    expected_project_relative: str,
    expected_before_fingerprint: str,
    current_fingerprint: str,
    actual_change_count: int,
) -> str:
    status = _non_empty_string(payload.get("status"), "optimize status")
    if status not in TERMINAL_STATUSES:
        raise OptimizeContractError(f"optimize-summary.status 无效：{status}")
    _non_empty_string(payload.get("summary"), "optimize summary")
    if payload.get("mode") != mode:
        raise OptimizeContractError("optimize-summary.mode 与 task.yaml 不一致")
    if payload.get("magic_attempt") != expected_magic_attempt:
        raise OptimizeContractError("optimize-summary.magic_attempt 与 task.yaml 不一致")
    if payload.get("e2e_attempt") != expected_e2e_attempt:
        raise OptimizeContractError("optimize-summary.e2e_attempt 与 task.yaml 不一致")
    if payload.get("project_root") != expected_project_relative:
        raise OptimizeContractError("optimize-summary.project_root 与 task.yaml 不一致")
    if payload.get("before_project_fingerprint") != expected_before_fingerprint:
        raise OptimizeContractError("optimize-summary.before_project_fingerprint 不一致")
    if payload.get("after_project_fingerprint") != current_fingerprint:
        raise OptimizeContractError("optimize-summary.after_project_fingerprint 不一致")
    changed_file_count = payload.get("changed_file_count")
    if not isinstance(changed_file_count, int) or changed_file_count < 0:
        raise OptimizeContractError("optimize-summary.changed_file_count 必须是非负整数")
    if changed_file_count != actual_change_count:
        raise OptimizeContractError("optimize-summary.changed_file_count 与真实文件变化数不一致")
    if not isinstance(payload.get("key_findings"), list):
        raise OptimizeContractError("optimize-summary.key_findings 必须是列表")
    _validate_issues(payload.get("issues"), attempt_dir)
    return status


def _validate_change_set(
    attempt_dir: Path,
    payload: dict[str, Any],
    mode: str,
    source_issue_ids: set[str],
    expected_before_fingerprint: str,
    current_fingerprint: str,
    actual_changes: dict[str, str],
) -> dict[str, dict[str, Any]]:
    if payload.get("before_project_fingerprint") != expected_before_fingerprint:
        raise OptimizeContractError("change-set.before_project_fingerprint 不一致")
    if payload.get("after_project_fingerprint") != current_fingerprint:
        raise OptimizeContractError("change-set.after_project_fingerprint 不一致")
    entries = _as_list(payload.get("changes"), "change-set changes")
    reported: dict[str, dict[str, Any]] = {}
    for entry in entries:
        change = _as_mapping(entry, "change-set change")
        path = _project_relative_string(change.get("path"), "change path")
        if path in reported:
            raise OptimizeContractError(f"change-set 路径重复：{path}")
        action = _non_empty_string(change.get("action"), f"change {path} action")
        if action not in CHANGE_ACTIONS:
            raise OptimizeContractError(f"change {path} action 无效：{action}")
        _non_empty_string(change.get("rationale"), f"change {path} rationale")
        issue_ids = set(_string_list(change.get("issue_ids"), f"change {path} issue_ids"))
        if mode == "initial" and issue_ids:
            raise OptimizeContractError("initial 模式的 change-set 不得引用 E2E issue")
        if not issue_ids.issubset(source_issue_ids):
            raise OptimizeContractError(f"change {path} 引用了 task 中不存在的 E2E issue")
        _validate_evidence(
            attempt_dir,
            change.get("evidence"),
            f"change {path} evidence",
            required=True,
        )
        reported[path] = change
    if set(reported) != set(actual_changes):
        missing = sorted(set(actual_changes) - set(reported))
        extra = sorted(set(reported) - set(actual_changes))
        raise OptimizeContractError(
            f"change-set 必须精确覆盖真实文件变化；遗漏={missing}，多报={extra}"
        )
    for path, action in actual_changes.items():
        if reported[path].get("action") != action:
            raise OptimizeContractError(
                f"change-set 中 {path} 的 action 应为 {action}"
            )
    return reported


def _validate_verification(
    attempt_dir: Path,
    project_root: Path,
    distribution_path: str,
    payload: dict[str, Any],
    mode: str,
    status: str,
) -> set[str]:
    if payload.get("status") != status:
        raise OptimizeContractError("verification-summary.status 与 optimize-summary 不一致")
    if payload.get("mode") != mode:
        raise OptimizeContractError("verification-summary.mode 与 task.yaml 不一致")
    entries = _as_list(payload.get("checks"), "verification checks")
    checks: dict[str, dict[str, Any]] = {}
    for entry in entries:
        check = _as_mapping(entry, "verification check")
        identifier = _non_empty_string(check.get("id"), "verification check id")
        if identifier in checks:
            raise OptimizeContractError(f"verification check ID 重复：{identifier}")
        check_status = _non_empty_string(check.get("status"), f"check {identifier} status")
        if check_status not in CHECK_STATUSES:
            raise OptimizeContractError(f"check {identifier} status 无效：{check_status}")
        _non_empty_string(check.get("method"), f"check {identifier} method")
        _non_empty_string(check.get("summary"), f"check {identifier} summary")
        exit_code = check.get("exit_code")
        if check_status in {"PASSED", "FAILED"} and not isinstance(exit_code, int):
            raise OptimizeContractError(f"check {identifier} 必须记录整数 exit_code")
        if check_status == "PASSED" and exit_code != 0:
            raise OptimizeContractError(f"check {identifier} PASSED 时 exit_code 必须为 0")
        if check_status == "FAILED" and exit_code == 0:
            raise OptimizeContractError(f"check {identifier} FAILED 时 exit_code 不得为 0")
        _validate_evidence(
            attempt_dir,
            check.get("evidence"),
            f"check {identifier} evidence",
            required=True,
        )
        checks[identifier] = check
    missing = REQUIRED_CHECKS - set(checks)
    if missing:
        raise OptimizeContractError(f"verification-summary 缺少强制检查：{sorted(missing)}")
    if status == "SUCCEEDED":
        failed = sorted(
            identifier
            for identifier in REQUIRED_CHECKS
            if checks[identifier]["status"] != "PASSED"
        )
        if failed:
            raise OptimizeContractError(f"Optimize 成功时强制检查必须全部 PASSED：{failed}")

    distribution = _as_mapping(payload.get("distribution"), "verification distribution")
    artifact_path = _project_relative_string(
        distribution.get("path"), "verification distribution.path"
    )
    distribution_root = _project_path(project_root, distribution_path, "distribution_path")
    artifact = _project_path(project_root, artifact_path, "verification distribution.path")
    try:
        artifact.relative_to(distribution_root)
    except ValueError as exc:
        raise OptimizeContractError(
            "verification distribution.path 必须位于 Magic 声明的 distribution 模块"
        ) from exc
    if artifact.suffix.casefold() != ".zip":
        raise OptimizeContractError("verification distribution.path 必须指向 ZIP")
    checksum = _non_empty_string(distribution.get("sha256"), "distribution sha256")
    if not FINGERPRINT_PATTERN.fullmatch(checksum):
        raise OptimizeContractError("distribution.sha256 必须是 64 位小写 SHA-256")
    if distribution.get("retained") is not False:
        raise OptimizeContractError("Optimize 提交前 distribution.retained 必须为 false")
    if distribution.get("cleaned") is not True:
        raise OptimizeContractError("Optimize 提交前 distribution.cleaned 必须为 true")
    if artifact.exists():
        raise OptimizeContractError("Optimize 提交前必须删除已验证的 distribution ZIP")
    _validate_evidence(
        attempt_dir,
        distribution.get("evidence"),
        "distribution evidence",
        required=True,
    )
    return set(checks)


def _validate_issue_resolution(
    attempt_dir: Path,
    project_root: Path,
    e2e_tests_path: str,
    payload: dict[str, Any],
    mode: str,
    status: str,
    expected_e2e_attempt: str | None,
    source_issue_ids: set[str],
    changes: dict[str, dict[str, Any]],
    check_ids: set[str],
) -> None:
    if payload.get("mode") != mode:
        raise OptimizeContractError("issue-resolution.mode 与 task.yaml 不一致")
    if payload.get("source_e2e_attempt") != expected_e2e_attempt:
        raise OptimizeContractError("issue-resolution.source_e2e_attempt 与 task.yaml 不一致")
    reported_source_ids = set(
        _string_list(payload.get("source_issue_ids"), "issue-resolution source_issue_ids")
    )
    if reported_source_ids != source_issue_ids:
        raise OptimizeContractError("issue-resolution.source_issue_ids 与 task 中的 E2E issue 不一致")
    entries = _as_list(payload.get("resolutions"), "issue resolutions")
    resolutions: dict[str, dict[str, Any]] = {}
    e2e_root = _project_path(project_root, e2e_tests_path, "e2e_tests_path")
    for entry in entries:
        resolution = _as_mapping(entry, "issue resolution")
        issue_id = _non_empty_string(resolution.get("issue_id"), "resolution issue_id")
        if issue_id in resolutions:
            raise OptimizeContractError(f"issue resolution 重复：{issue_id}")
        resolution_status = _non_empty_string(
            resolution.get("status"), f"resolution {issue_id} status"
        )
        if resolution_status not in RESOLUTION_STATUSES:
            raise OptimizeContractError(
                f"resolution {issue_id} status 无效：{resolution_status}"
            )
        _non_empty_string(resolution.get("summary"), f"resolution {issue_id} summary")
        changed_files = _string_list(
            resolution.get("changed_files"), f"resolution {issue_id} changed_files"
        )
        for path in changed_files:
            if path not in changes:
                raise OptimizeContractError(
                    f"resolution {issue_id} 引用了不在真实 change-set 中的文件：{path}"
                )
            linked = set(
                _string_list(
                    changes[path].get("issue_ids"),
                    f"change {path} issue_ids",
                )
            )
            if issue_id not in linked:
                raise OptimizeContractError(
                    f"change-set 中 {path} 未反向关联 resolution {issue_id}"
                )
        regression_tests = _string_list(
            resolution.get("regression_tests"),
            f"resolution {issue_id} regression_tests",
        )
        for relative in regression_tests:
            test_path = _project_path(project_root, relative, "regression test")
            try:
                test_path.relative_to(e2e_root)
            except ValueError as exc:
                raise OptimizeContractError(
                    f"resolution {issue_id} 的 regression test 必须位于 e2e-tests：{relative}"
                ) from exc
            _require_file(test_path, f"resolution {issue_id} 的 regression test 不存在：{relative}")
        verification_checks = set(
            _string_list(
                resolution.get("verification_checks"),
                f"resolution {issue_id} verification_checks",
                require_non_empty=True,
            )
        )
        if not verification_checks.issubset(check_ids):
            raise OptimizeContractError(
                f"resolution {issue_id} 引用了不存在的 verification check"
            )
        _validate_evidence(
            attempt_dir,
            resolution.get("evidence"),
            f"resolution {issue_id} evidence",
            required=True,
        )
        if resolution_status == "RESOLVED" and not (changed_files or regression_tests):
            raise OptimizeContractError(
                f"RESOLVED 的 {issue_id} 必须关联真实修改或回归测试"
            )
        resolutions[issue_id] = resolution

    if mode == "initial":
        if entries or source_issue_ids:
            raise OptimizeContractError("initial 模式的 issue-resolution 必须为空")
        return
    if set(resolutions) != source_issue_ids:
        missing = sorted(source_issue_ids - set(resolutions))
        extra = sorted(set(resolutions) - source_issue_ids)
        raise OptimizeContractError(
            f"repair 必须逐项处理全部源 E2E issue；遗漏={missing}，多报={extra}"
        )
    if status == "SUCCEEDED":
        unresolved = sorted(
            issue_id
            for issue_id, resolution in resolutions.items()
            if resolution["status"] not in SUCCESS_RESOLUTIONS
        )
        if unresolved:
            raise OptimizeContractError(
                f"Optimize 成功时 repair issue 只能是 RESOLVED 或 NOT_REPRODUCIBLE：{unresolved}"
            )


def _validate_baseline_guard(
    attempt_dir: Path,
    payload: dict[str, Any],
    mode: str,
    status: str,
    expected_evaluate_attempt: str,
    evaluate_baseline_path: Path,
    e2e_tests_path: str,
    actual_changes: dict[str, str],
) -> None:
    if payload.get("mode") != mode:
        raise OptimizeContractError("baseline-guard.mode 与 task.yaml 不一致")
    if payload.get("evaluate_attempt") != expected_evaluate_attempt:
        raise OptimizeContractError("baseline-guard.evaluate_attempt 与 task.yaml 不一致")
    expected_baseline_ids = _read_baseline_ids(evaluate_baseline_path)
    reported_baseline_ids = set(
        _string_list(
            payload.get("baseline_scenario_ids"),
            "baseline-guard baseline_scenario_ids",
            require_non_empty=True,
        )
    )
    if reported_baseline_ids != expected_baseline_ids:
        raise OptimizeContractError("baseline-guard.baseline_scenario_ids 与 Evaluate 基线不一致")

    prefix = e2e_tests_path.rstrip("/")
    expected_test_changes = {
        path for path in actual_changes if path == prefix or path.startswith(f"{prefix}/")
    }
    reported_test_changes = set(
        _string_list(payload.get("changed_test_paths"), "baseline changed_test_paths")
    )
    if reported_test_changes != expected_test_changes:
        raise OptimizeContractError(
            "baseline-guard.changed_test_paths 必须精确覆盖 e2e-tests 中的真实变化"
        )
    reviews = _as_list(payload.get("reviews"), "baseline reviews")
    review_paths: set[str] = set()
    has_revalidation_effect = False
    for entry in reviews:
        review = _as_mapping(entry, "baseline review")
        path = _project_relative_string(review.get("path"), "baseline review path")
        if path in review_paths:
            raise OptimizeContractError(f"baseline review 路径重复：{path}")
        review_paths.add(path)
        _non_empty_string(review.get("kind"), f"baseline review {path} kind")
        effect = _non_empty_string(review.get("effect"), f"baseline review {path} effect")
        if effect not in BASELINE_EFFECTS:
            raise OptimizeContractError(f"baseline review {path} effect 无效：{effect}")
        if effect == "REQUIRES_BASELINE_REVALIDATION":
            has_revalidation_effect = True
        _non_empty_string(review.get("rationale"), f"baseline review {path} rationale")
        _validate_evidence(
            attempt_dir,
            review.get("evidence"),
            f"baseline review {path} evidence",
            required=True,
        )
    if review_paths != expected_test_changes:
        raise OptimizeContractError("baseline reviews 必须逐项覆盖 changed_test_paths")

    removed = _string_list(payload.get("removed_scenario_ids"), "removed_scenario_ids")
    unknown_removed = set(removed) - expected_baseline_ids
    if unknown_removed:
        raise OptimizeContractError(f"removed_scenario_ids 包含未知基线场景：{sorted(unknown_removed)}")
    weakened = _as_list(payload.get("weakened_assertions"), "weakened_assertions")
    expanded = _as_list(payload.get("expanded_tolerances"), "expanded_tolerances")
    revalidation = payload.get("baseline_revalidation_required")
    if not isinstance(revalidation, bool):
        raise OptimizeContractError("baseline_revalidation_required 必须是布尔值")
    if has_revalidation_effect and not revalidation:
        raise OptimizeContractError(
            "存在 REQUIRES_BASELINE_REVALIDATION review 时必须设置基线重验标记"
        )
    if status == "SUCCEEDED":
        if removed:
            raise OptimizeContractError("Optimize 成功时不得删除 Evaluate 基线场景")
        if weakened:
            raise OptimizeContractError("Optimize 成功时不得削弱有效行为断言")
        if expanded:
            raise OptimizeContractError("Optimize 成功时不得扩大既有容差")
        if revalidation or has_revalidation_effect:
            raise OptimizeContractError("需要重新验证行为基线时 Optimize 不得返回 SUCCEEDED")


def _validate_issues(value: Any, attempt_dir: Path) -> list[dict[str, Any]]:
    entries = _as_list(value, "optimize issues")
    issues: list[dict[str, Any]] = []
    identifiers: set[str] = set()
    for entry in entries:
        issue = _as_mapping(entry, "optimize issue")
        for field in ("id", "category", "summary"):
            _non_empty_string(issue.get(field), f"optimize issue {field}")
        identifier = issue["id"].strip()
        if identifier in identifiers:
            raise OptimizeContractError(f"optimize issue ID 重复：{identifier}")
        identifiers.add(identifier)
        _validate_evidence(
            attempt_dir,
            issue.get("evidence", []),
            f"issue {identifier} evidence",
            required=False,
        )
        issues.append(issue)
    return issues


def _read_baseline_ids(path: Path) -> set[str]:
    payload = _load_contract(path)
    scenarios = _as_list(payload.get("scenarios"), "behavior baseline scenarios")
    identifiers: set[str] = set()
    for entry in scenarios:
        scenario = _as_mapping(entry, "behavior baseline scenario")
        identifier = _non_empty_string(scenario.get("scenario_id"), "baseline scenario_id")
        if identifier in identifiers:
            raise OptimizeContractError(f"行为基线场景重复：{identifier}")
        identifiers.add(identifier)
    if not identifiers:
        raise OptimizeContractError("Evaluate 行为基线不能为空")
    return identifiers


def _state_map(entries: list[Any], label: str) -> dict[str, dict[str, Any]]:
    state: dict[str, dict[str, Any]] = {}
    for entry in entries:
        item = _as_mapping(entry, label)
        relative_path = _project_relative_string(item.get("relative_path"), f"{label} path")
        if relative_path in state:
            raise OptimizeContractError(f"{label} 路径重复：{relative_path}")
        size_bytes = item.get("size_bytes")
        mode = item.get("mode")
        checksum = item.get("sha256")
        if not isinstance(size_bytes, int) or size_bytes < 0:
            raise OptimizeContractError(f"{label} {relative_path} size_bytes 无效")
        if not isinstance(mode, int) or mode < 0:
            raise OptimizeContractError(f"{label} {relative_path} mode 无效")
        if not isinstance(checksum, str) or not FINGERPRINT_PATTERN.fullmatch(checksum):
            raise OptimizeContractError(f"{label} {relative_path} sha256 无效")
        state[relative_path] = {
            "relative_path": relative_path,
            "size_bytes": size_bytes,
            "mode": mode,
            "sha256": checksum,
        }
    return state


def _fingerprint_state(state: dict[str, dict[str, Any]]) -> str:
    digest = hashlib.sha256()
    for path in sorted(state):
        item = state[path]
        digest.update(
            f"{path}\t{item['size_bytes']}\t{item['mode']:o}\t{item['sha256']}\n".encode(
                "utf-8"
            )
        )
    return digest.hexdigest()


def _diff_states(
    before: dict[str, dict[str, Any]], after: dict[str, dict[str, Any]]
) -> dict[str, str]:
    changes: dict[str, str] = {}
    for path in sorted(set(before) | set(after)):
        if path not in before:
            changes[path] = "added"
        elif path not in after:
            changes[path] = "deleted"
        elif before[path] != after[path]:
            changes[path] = "modified"
    return changes


def _validate_project_tree(project_root: Path) -> None:
    if not project_root.is_dir():
        raise OptimizeContractError(f"project 根目录不存在：{project_root}")
    if project_root.is_symlink():
        raise OptimizeContractError("project 根目录不得是符号链接")
    for path in sorted(project_root.rglob("*")):
        if path.is_symlink():
            raise OptimizeContractError(f"project 不得包含符号链接：{path}")
        if path.is_dir() and path.name == "target":
            raise OptimizeContractError(f"提交 Optimize 前必须清理 Maven target：{path}")
        if path.is_file() and path.suffix.casefold() in BINARY_SUFFIXES:
            raise OptimizeContractError(f"project 不得保留构建二进制：{path}")


def _reject_attempt_binaries(attempt_dir: Path) -> None:
    for root_name in ("outputs", "evidence"):
        root = attempt_dir / root_name
        for path in root.rglob("*"):
            if path.is_symlink():
                raise OptimizeContractError(f"attempt 结果目录不得包含符号链接：{path}")
            if path.is_dir() and path.name == "target":
                raise OptimizeContractError(f"attempt 结果目录不得包含 target：{path}")
            if path.is_file() and path.suffix.casefold() in BINARY_SUFFIXES:
                raise OptimizeContractError(f"Optimize attempt 不得持久化构建二进制：{path}")


def _validate_evidence(
    attempt_dir: Path, value: Any, label: str, required: bool
) -> list[str]:
    entries = _string_list(value, label, require_non_empty=required)
    for relative in entries:
        _attempt_path(attempt_dir, relative, label)
    return entries


def _attempt_path(attempt_dir: Path, value: str, label: str) -> Path:
    relative = Path(value)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise OptimizeContractError(f"{label} 必须是 attempt 内的相对路径：{value}")
    if relative.parts[0] not in {"outputs", "evidence"}:
        raise OptimizeContractError(f"{label} 必须位于 outputs/ 或 evidence/：{value}")
    candidate = (attempt_dir / relative).resolve()
    try:
        candidate.relative_to(attempt_dir)
    except ValueError as exc:
        raise OptimizeContractError(f"{label} 解析后超出当前 attempt：{value}") from exc
    if not candidate.exists():
        raise OptimizeContractError(f"{label} 引用不存在：{value}")
    return candidate


def _project_path(project_root: Path, value: str, label: str) -> Path:
    relative = Path(_project_relative_string(value, label))
    candidate = (project_root / relative).resolve()
    try:
        candidate.relative_to(project_root)
    except ValueError as exc:
        raise OptimizeContractError(f"{label} 解析后超出 project：{value}") from exc
    return candidate


def _project_relative_string(value: Any, label: str) -> str:
    text = _non_empty_string(value, label)
    relative = Path(text)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise OptimizeContractError(f"{label} 必须是 project 内的安全相对路径：{text}")
    return relative.as_posix()


def _read_fingerprint(path: Path, label: str) -> str:
    try:
        value = path.read_text(encoding="ascii").strip()
    except (OSError, UnicodeError) as exc:
        raise OptimizeContractError(f"无法读取 {label}") from exc
    if not FINGERPRINT_PATTERN.fullmatch(value):
        raise OptimizeContractError(f"{label} 必须是 64 位小写 SHA-256")
    return value


def _load_contract(path: Path) -> dict[str, Any]:
    _require_file(path, f"缺少契约文件 {path}")
    try:
        payload = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise OptimizeContractError(f"无法读取 YAML：{path}") from exc
    mapping = _as_mapping(payload, str(path))
    if mapping.get("schema_version") != 1:
        raise OptimizeContractError(f"{path} 必须包含 schema_version: 1")
    return mapping


def _require_file(path: Path, message: str) -> None:
    if not path.is_file():
        raise OptimizeContractError(message)


def _as_mapping(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise OptimizeContractError(f"{label} 必须是映射")
    return value


def _as_list(value: Any, label: str) -> list[Any]:
    if not isinstance(value, list):
        raise OptimizeContractError(f"{label} 必须是列表")
    return value


def _string_list(
    value: Any, label: str, require_non_empty: bool = False
) -> list[str]:
    entries = _as_list(value, label)
    result = [_non_empty_string(entry, label) for entry in entries]
    if len(result) != len(set(result)):
        raise OptimizeContractError(f"{label} 不得包含重复值")
    if require_non_empty and not result:
        raise OptimizeContractError(f"{label} 不得为空")
    return result


def _non_empty_string(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise OptimizeContractError(f"{label} 必须是非空字符串")
    return value.strip()
