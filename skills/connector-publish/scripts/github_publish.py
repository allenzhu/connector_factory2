"""Publish a validated connector project to a GitHub repository.

The source project is never initialized as a Git repository or otherwise
modified.  All Git work happens in a temporary snapshot, and every external
command goes through an injectable runner so callers can test the workflow
without contacting GitHub.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Protocol, Sequence


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
if str(PACKAGE_ROOT) not in sys.path:
    sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.fingerprinting import (  # noqa: E402
    EXCLUDED_DIRECTORY_NAMES,
    EXCLUDED_FILE_NAMES,
    EXCLUDED_FILE_SUFFIXES,
    collect_project_files,
    fingerprint_project,
)


DEFAULT_OWNER = "allenzhu"
DEFAULT_VISIBILITY = "private"
BASE_BRANCH = "main"
_FINGERPRINT_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_REPOSITORY_COMPONENT_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
_HTTP_STATUS_PATTERN = re.compile(r"\bHTTP(?:/\S+)?\s+(\d{3})\b", re.IGNORECASE)
_PULL_REQUEST_URL_PATTERN = re.compile(r"https://github\.com/[^\s]+/pull/\d+")
_GIT_REDIRECT_ENVIRONMENT = {
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_CONFIG",
    "GIT_CONFIG_COUNT",
    "GIT_CONFIG_GLOBAL",
    "GIT_CONFIG_NOSYSTEM",
    "GIT_CONFIG_PARAMETERS",
    "GIT_CONFIG_SYSTEM",
    "GIT_DIR",
    "GIT_EXEC_PATH",
    "GIT_ASKPASS",
    "GIT_INDEX_FILE",
    "GIT_INTERNAL_SUPER_PREFIX",
    "GIT_NAMESPACE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_PREFIX",
    "GIT_QUARANTINE_PATH",
    "GIT_REPLACE_REF_BASE",
    "GIT_SHALLOW_FILE",
    "GIT_SSH",
    "GIT_SSH_COMMAND",
    "GIT_SSH_VARIANT",
    "GIT_SSL_NO_VERIFY",
    "GIT_TEMPLATE_DIR",
    "GIT_WORK_TREE",
    "SSH_ASKPASS",
}


@dataclass(frozen=True)
class CommandResult:
    """Captured result returned by a command runner."""

    returncode: int
    stdout: str = ""
    stderr: str = ""


class CommandRunner(Protocol):
    """Run one argv-only command in the requested working directory."""

    def __call__(self, command: Sequence[str], cwd: Path) -> CommandResult: ...


class SubprocessCommandRunner:
    """Non-interactive runner used by the real Publish workflow."""

    def __call__(self, command: Sequence[str], cwd: Path) -> CommandResult:
        environment = os.environ.copy()
        for name in tuple(environment):
            if (
                name in {"DEBUG", "GH_DEBUG", "GIT_CURL_VERBOSE"}
                or name in _GIT_REDIRECT_ENVIRONMENT
                or name.startswith("GIT_TRACE")
                or name.startswith("GIT_CONFIG_KEY_")
                or name.startswith("GIT_CONFIG_VALUE_")
            ):
                environment.pop(name, None)
        environment["GH_PROMPT_DISABLED"] = "1"
        environment["GH_HOST"] = "github.com"
        environment["GIT_ATTR_NOSYSTEM"] = "1"
        environment["GIT_CONFIG_GLOBAL"] = os.devnull
        environment["GIT_CONFIG_SYSTEM"] = os.devnull
        environment["GIT_CONFIG_NOSYSTEM"] = "1"
        environment["GIT_TERMINAL_PROMPT"] = "0"
        environment["GIT_CONFIG_COUNT"] = "2"
        environment["GIT_CONFIG_KEY_0"] = "credential.https://github.com.helper"
        environment["GIT_CONFIG_VALUE_0"] = ""
        environment["GIT_CONFIG_KEY_1"] = "credential.https://github.com.helper"
        environment["GIT_CONFIG_VALUE_1"] = "!gh auth git-credential"
        completed = subprocess.run(
            list(command),
            cwd=cwd,
            env=environment,
            text=True,
            capture_output=True,
            check=False,
        )
        return CommandResult(
            returncode=completed.returncode,
            stdout=completed.stdout,
            stderr=completed.stderr,
        )


class GitHubPublishError(RuntimeError):
    """A classified failure that prevents safe GitHub publication."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        state: dict[str, object] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.state = dict(state or {})


@dataclass(frozen=True)
class GitHubPublishResult:
    """GitHub state produced or reused by one publication."""

    repository_url: str
    branch: str
    commit_sha: str
    pull_request_url: str | None
    repository_created: bool
    branch_created: bool
    pull_request_created: bool
    pending_approval: bool
    no_changes: bool
    main_fingerprint: str
    visibility: str


@dataclass(frozen=True)
class _PullRequest:
    url: str
    state: str
    merged_at: str | None
    head_owner: str
    head_repository: str
    head_branch: str
    head_commit: str
    base_branch: str
    is_cross_repository: bool


@dataclass(frozen=True)
class _RepositoryInfo:
    full_name: str
    visibility: str


def publish_project_to_github(
    project_root: Path,
    connector_name: str,
    version: str,
    project_fingerprint: str,
    *,
    owner: str = DEFAULT_OWNER,
    visibility: Literal["private", "public"] = DEFAULT_VISIBILITY,
    runner: CommandRunner | None = None,
) -> GitHubPublishResult:
    """Publish one Maven project without ever merging a pull request.

    A missing repository is created with the snapshot committed directly to
    ``main``.  For an existing repository, identical ``main`` content is a
    no-op; changed content is committed to a deterministic branch and exposed
    through an open pull request for human approval.
    """

    _validate_inputs(connector_name, owner, version, project_fingerprint, visibility)
    command_runner = runner or SubprocessCommandRunner()
    repository = f"{owner}/{connector_name}"
    repository_url = f"https://github.com/{repository}"
    branch = _publish_branch(version, project_fingerprint)

    with tempfile.TemporaryDirectory(prefix="connector-publish-") as temporary:
        staging_root = Path(temporary)
        snapshot = staging_root / "project-snapshot"
        _create_project_snapshot(project_root, snapshot)
        snapshot_fingerprint = _fingerprint(snapshot, "project_fingerprint_mismatch")
        if snapshot_fingerprint != project_fingerprint:
            raise GitHubPublishError(
                "project_fingerprint_mismatch",
                "The staged project does not match the validated E2E project fingerprint.",
            )
        _validate_git_compatible_modes(snapshot)

        _verify_authenticated_owner(command_runner, owner, staging_root)
        repository_info = _get_repository_info(command_runner, repository, staging_root)
        if repository_info is None:
            return _verify_source_unchanged(
                _create_repository(
                    command_runner,
                    snapshot,
                    staging_root / "new-repository",
                    repository,
                    repository_url,
                    connector_name,
                    version,
                    project_fingerprint,
                    visibility,
                ),
                project_root,
                project_fingerprint,
            )

        checkout = staging_root / "repository"
        try:
            _clone_main(command_runner, repository, checkout, staging_root)
            main_fingerprint = _fingerprint(checkout, "remote_project_invalid")
            main_commit = _command_output(
                command_runner,
                ("git", "rev-parse", "HEAD"),
                checkout,
                "git_command_failed",
            )
        except GitHubPublishError as exc:
            raise _error_with_state(
                exc,
                repository_url=repository_url,
                branch=BASE_BRANCH,
                commit_sha=None,
                repository_created=False,
                branch_created=False,
                pull_request_created=False,
                pull_request_url=None,
                operation_phase="main_verification",
                remote_state_verified=False,
                visibility=repository_info.visibility,
            ) from exc
        if main_fingerprint == project_fingerprint:
            try:
                _verify_remote_ref(
                    command_runner,
                    checkout,
                    BASE_BRANCH,
                    main_commit,
                    repository=repository,
                )
            except GitHubPublishError as exc:
                raise _error_with_state(
                    exc,
                    repository_url=repository_url,
                    branch=BASE_BRANCH,
                    commit_sha=main_commit,
                    repository_created=False,
                    branch_created=False,
                    pull_request_created=False,
                    pull_request_url=None,
                    main_fingerprint=main_fingerprint,
                    operation_phase="main_ref_verification",
                    remote_state_verified=False,
                    visibility=repository_info.visibility,
                ) from exc
            return _verify_source_unchanged(
                GitHubPublishResult(
                    repository_url=repository_url,
                    branch=BASE_BRANCH,
                    commit_sha=main_commit,
                    pull_request_url=None,
                    repository_created=False,
                    branch_created=False,
                    pull_request_created=False,
                    pending_approval=False,
                    no_changes=True,
                    main_fingerprint=main_fingerprint,
                    visibility=repository_info.visibility,
                ),
                project_root,
                project_fingerprint,
            )

        try:
            pull_requests = _list_pull_requests(
                command_runner,
                repository,
                owner,
                branch,
                staging_root,
            )
        except GitHubPublishError as exc:
            raise _error_with_state(
                exc,
                repository_url=repository_url,
                branch=branch,
                commit_sha=None,
                repository_created=False,
                branch_created=None,
                pull_request_created=False,
                pull_request_url=None,
                main_fingerprint=main_fingerprint,
                operation_phase="pull_request_query",
                remote_state_verified=False,
                visibility=repository_info.visibility,
            ) from exc
        closed = next(
            (request for request in pull_requests if request.state == "CLOSED" and not request.merged_at),
            None,
        )
        if closed is not None:
            raise GitHubPublishError(
                "closed_pull_request",
                f"A closed, unmerged pull request already owns branch {branch}: {closed.url}",
                state={
                    "repository_url": repository_url,
                    "branch": branch,
                    "commit_sha": closed.head_commit,
                    "repository_created": False,
                    "branch_created": None,
                    "pull_request_created": False,
                    "pull_request_url": closed.url,
                    "main_fingerprint": main_fingerprint,
                    "operation_phase": "pull_request_history",
                    "remote_state_verified": True,
                    "visibility": repository_info.visibility,
                },
            )
        open_request = next(
            (request for request in pull_requests if request.state == "OPEN"),
            None,
        )
        historical_request = next(
            (request for request in pull_requests if request.state != "OPEN"),
            None,
        )

        try:
            branch_exists = _remote_branch_exists(command_runner, checkout, branch)
        except GitHubPublishError as exc:
            raise _error_with_state(
                exc,
                repository_url=repository_url,
                branch=branch,
                commit_sha=None,
                repository_created=False,
                branch_created=None,
                pull_request_created=False,
                pull_request_url=(open_request or historical_request).url
                if (open_request or historical_request) is not None
                else None,
                main_fingerprint=main_fingerprint,
                operation_phase="branch_probe",
                remote_state_verified=False,
                visibility=repository_info.visibility,
            ) from exc
        if branch_exists:
            try:
                _checkout_remote_branch(command_runner, checkout, branch)
                branch_fingerprint = _fingerprint(checkout, "remote_project_invalid")
                commit_sha = _command_output(
                    command_runner,
                    ("git", "rev-parse", "HEAD"),
                    checkout,
                    "git_command_failed",
                )
            except GitHubPublishError as exc:
                raise _error_with_state(
                    exc,
                    repository_url=repository_url,
                    branch=branch,
                    commit_sha=None,
                    repository_created=False,
                    branch_created=False,
                    pull_request_created=False,
                    pull_request_url=open_request.url if open_request is not None else None,
                    main_fingerprint=main_fingerprint,
                    operation_phase="branch_inspection",
                    remote_state_verified=False,
                    visibility=repository_info.visibility,
                ) from exc
            if branch_fingerprint != project_fingerprint:
                raise GitHubPublishError(
                    "branch_content_conflict",
                    f"Remote branch {branch} exists with content that does not match the project.",
                    state={
                        "repository_url": repository_url,
                        "branch": branch,
                        "commit_sha": commit_sha,
                        "repository_created": False,
                        "branch_created": False,
                        "pull_request_created": False,
                        "pull_request_url": open_request.url if open_request is not None else None,
                        "main_fingerprint": main_fingerprint,
                        "operation_phase": "branch_content_verification",
                        "remote_state_verified": True,
                        "visibility": repository_info.visibility,
                    },
                )
            if open_request is not None:
                if open_request.head_commit != commit_sha:
                    raise GitHubPublishError(
                        "pull_request_identity_mismatch",
                        f"Open pull request {open_request.url} does not target the verified branch commit.",
                        state={
                            "repository_url": repository_url,
                            "branch": branch,
                            "commit_sha": commit_sha,
                            "repository_created": False,
                            "branch_created": False,
                            "pull_request_created": False,
                            "pull_request_url": open_request.url,
                            "main_fingerprint": main_fingerprint,
                            "operation_phase": "pull_request_head_verification",
                            "remote_state_verified": True,
                            "visibility": repository_info.visibility,
                        },
                    )
                try:
                    _verify_remote_branch(
                        command_runner,
                        repository,
                        branch,
                        commit_sha,
                        project_fingerprint,
                        staging_root,
                    )
                except GitHubPublishError as exc:
                    raise _error_with_state(
                        exc,
                        repository_url=repository_url,
                        branch=branch,
                        commit_sha=commit_sha,
                        repository_created=False,
                        branch_created=False,
                        pull_request_created=False,
                        pull_request_url=open_request.url,
                        operation_phase="pull_request_head_verification",
                        remote_state_verified=False,
                        visibility=repository_info.visibility,
                    ) from exc
                return _verify_source_unchanged(
                    GitHubPublishResult(
                        repository_url=repository_url,
                        branch=branch,
                        commit_sha=commit_sha,
                        pull_request_url=open_request.url,
                        repository_created=False,
                        branch_created=False,
                        pull_request_created=False,
                        pending_approval=True,
                        no_changes=False,
                        main_fingerprint=main_fingerprint,
                        visibility=repository_info.visibility,
                    ),
                    project_root,
                    project_fingerprint,
                )
            if historical_request is not None:
                raise GitHubPublishError(
                    "pull_request_history_conflict",
                    f"Branch {branch} is tied to a non-open pull request: {historical_request.url}",
                    state={
                        "repository_url": repository_url,
                        "branch": branch,
                        "commit_sha": commit_sha,
                        "repository_created": False,
                        "branch_created": False,
                        "pull_request_created": False,
                        "pull_request_url": historical_request.url,
                        "main_fingerprint": main_fingerprint,
                        "operation_phase": "pull_request_history",
                        "remote_state_verified": True,
                        "visibility": repository_info.visibility,
                    },
                )
            try:
                _verify_remote_branch(
                    command_runner,
                    repository,
                    branch,
                    commit_sha,
                    project_fingerprint,
                    staging_root,
                )
            except GitHubPublishError as exc:
                raise _error_with_state(
                    exc,
                    repository_url=repository_url,
                    branch=branch,
                    commit_sha=commit_sha,
                    repository_created=False,
                    branch_created=False,
                    pull_request_created=False,
                    pull_request_url=None,
                    operation_phase="branch_verification",
                    remote_state_verified=False,
                    visibility=repository_info.visibility,
                ) from exc
            try:
                pull_request_url, pull_request_created = _create_or_reuse_pull_request(
                    command_runner,
                    repository,
                    owner,
                    branch,
                    commit_sha,
                    connector_name,
                    version,
                    project_fingerprint,
                    staging_root,
                )
            except GitHubPublishError as exc:
                raise _error_with_state(
                    exc,
                    repository_url=repository_url,
                    branch=branch,
                    commit_sha=commit_sha,
                    repository_created=False,
                    branch_created=False,
                    pull_request_created=None,
                    pull_request_url=None,
                    operation_phase="pull_request_create",
                    remote_state_verified=False,
                    visibility=repository_info.visibility,
                ) from exc
            try:
                _verify_remote_ref(
                    command_runner,
                    checkout,
                    branch,
                    commit_sha,
                    repository=repository,
                    pull_request_url=pull_request_url,
                )
            except GitHubPublishError as exc:
                raise _error_with_state(
                    exc,
                    repository_url=repository_url,
                    branch=branch,
                    commit_sha=commit_sha,
                    repository_created=False,
                    branch_created=False,
                    pull_request_created=pull_request_created,
                    pull_request_url=pull_request_url,
                    operation_phase="pull_request_head_verification",
                    remote_state_verified=False,
                    visibility=repository_info.visibility,
                ) from exc
            return _verify_source_unchanged(
                GitHubPublishResult(
                    repository_url=repository_url,
                    branch=branch,
                    commit_sha=commit_sha,
                    pull_request_url=pull_request_url,
                    repository_created=False,
                    branch_created=False,
                    pull_request_created=pull_request_created,
                    pending_approval=True,
                    no_changes=False,
                    main_fingerprint=main_fingerprint,
                    visibility=repository_info.visibility,
                ),
                project_root,
                project_fingerprint,
            )

        if open_request is not None or historical_request is not None:
            request = open_request or historical_request
            raise GitHubPublishError(
                "pull_request_history_conflict",
                f"Pull request history exists for missing branch {branch}: {request.url}",
                state={
                    "repository_url": repository_url,
                    "branch": branch,
                    "commit_sha": request.head_commit,
                    "repository_created": False,
                    "branch_created": False,
                    "pull_request_created": False,
                    "pull_request_url": request.url,
                    "main_fingerprint": main_fingerprint,
                    "operation_phase": "pull_request_history",
                    "remote_state_verified": True,
                    "visibility": repository_info.visibility,
                },
            )

        _checked(
            command_runner,
            ("git", "checkout", "-b", branch, f"origin/{BASE_BRANCH}"),
            checkout,
            "git_command_failed",
        )
        _replace_worktree(checkout, snapshot)
        _stage_project(command_runner, checkout)
        staged = command_runner(("git", "diff", "--cached", "--quiet"), checkout)
        if staged.returncode == 0:
            raise GitHubPublishError(
                "project_fingerprint_mismatch",
                "Remote main differs by fingerprint but staging produced no Git changes.",
            )
        if staged.returncode != 1:
            _raise_command_error("git_command_failed", ("git", "diff", "--cached", "--quiet"), staged)

        _commit(command_runner, checkout, connector_name, version)
        commit_sha = _command_output(
            command_runner,
            ("git", "rev-parse", "HEAD"),
            checkout,
            "git_command_failed",
        )
        _verify_local_commit(
            command_runner,
            checkout,
            commit_sha,
            project_fingerprint,
        )
        _verify_origin_repository(command_runner, checkout, repository)
        try:
            _checked(
                command_runner,
                ("git", "push", "--set-upstream", "origin", branch),
                checkout,
                "branch_push_failed",
            )
        except GitHubPublishError as exc:
            raise _error_with_state(
                exc,
                repository_url=repository_url,
                branch=branch,
                commit_sha=commit_sha,
                repository_created=False,
                branch_created=None,
                pull_request_created=False,
                pull_request_url=None,
                operation_phase="branch_push",
                remote_state_verified=False,
                visibility=repository_info.visibility,
            ) from exc
        try:
            _verify_remote_branch(
                command_runner,
                repository,
                branch,
                commit_sha,
                project_fingerprint,
                staging_root,
            )
        except GitHubPublishError as exc:
            raise _error_with_state(
                exc,
                repository_url=repository_url,
                branch=branch,
                commit_sha=commit_sha,
                repository_created=False,
                branch_created=True,
                pull_request_created=False,
                pull_request_url=None,
                operation_phase="branch_verification",
                remote_state_verified=False,
                visibility=repository_info.visibility,
            ) from exc
        try:
            pull_request_url, pull_request_created = _create_or_reuse_pull_request(
                command_runner,
                repository,
                owner,
                branch,
                commit_sha,
                connector_name,
                version,
                project_fingerprint,
                staging_root,
            )
        except GitHubPublishError as exc:
            raise _error_with_state(
                exc,
                repository_url=repository_url,
                branch=branch,
                commit_sha=commit_sha,
                repository_created=False,
                branch_created=True,
                pull_request_created=None,
                pull_request_url=None,
                operation_phase="pull_request_create",
                remote_state_verified=False,
                visibility=repository_info.visibility,
            ) from exc
        try:
            _verify_remote_ref(
                command_runner,
                checkout,
                branch,
                commit_sha,
                repository=repository,
                pull_request_url=pull_request_url,
            )
        except GitHubPublishError as exc:
            raise _error_with_state(
                exc,
                repository_url=repository_url,
                branch=branch,
                commit_sha=commit_sha,
                repository_created=False,
                branch_created=True,
                pull_request_created=pull_request_created,
                pull_request_url=pull_request_url,
                operation_phase="pull_request_head_verification",
                remote_state_verified=False,
                visibility=repository_info.visibility,
            ) from exc
        return _verify_source_unchanged(
            GitHubPublishResult(
                repository_url=repository_url,
                branch=branch,
                commit_sha=commit_sha,
                pull_request_url=pull_request_url,
                repository_created=False,
                branch_created=True,
                pull_request_created=pull_request_created,
                pending_approval=True,
                no_changes=False,
                main_fingerprint=main_fingerprint,
                visibility=repository_info.visibility,
            ),
            project_root,
            project_fingerprint,
        )


def _validate_inputs(
    connector_name: str,
    owner: str,
    version: str,
    project_fingerprint: str,
    visibility: str,
) -> None:
    if _REPOSITORY_COMPONENT_PATTERN.fullmatch(connector_name) is None:
        raise GitHubPublishError("invalid_input", f"Invalid GitHub repository name: {connector_name!r}")
    if _REPOSITORY_COMPONENT_PATTERN.fullmatch(owner) is None:
        raise GitHubPublishError("invalid_input", f"Invalid GitHub owner: {owner!r}")
    if owner != DEFAULT_OWNER:
        raise GitHubPublishError(
            "invalid_input",
            f"GitHub owner must be fixed to {DEFAULT_OWNER!r}, got {owner!r}.",
        )
    if not version.strip():
        raise GitHubPublishError("invalid_input", "Connector version must not be empty.")
    if _FINGERPRINT_PATTERN.fullmatch(project_fingerprint) is None:
        raise GitHubPublishError("invalid_input", "Project fingerprint must be a lowercase SHA-256.")
    if visibility not in {"private", "public"}:
        raise GitHubPublishError("invalid_input", f"Unsupported repository visibility: {visibility!r}")


def _publish_branch(version: str, project_fingerprint: str) -> str:
    component = re.sub(r"[^A-Za-z0-9._-]+", "-", version.strip())
    component = re.sub(r"\.{2,}", ".", component)
    component = component[:80].strip("-.")
    if component.casefold().endswith(".lock"):
        component = f"{component[:-5]}-lock".strip("-.")
    if not component or component in {".", ".."}:
        raise GitHubPublishError("invalid_input", f"Version cannot form a Git branch: {version!r}")
    return f"publish/{component}-{project_fingerprint[:12]}"


def _create_project_snapshot(source: Path, destination: Path) -> None:
    requested = source.expanduser()
    if requested.is_symlink():
        raise GitHubPublishError("unsafe_project", f"Project root must not be a symlink: {source}")
    if not requested.is_dir():
        raise GitHubPublishError("unsafe_project", f"Project root is not a directory: {source}")
    _validate_project_entries(requested)
    try:
        shutil.copytree(requested, destination, ignore=_ignored_entries, copy_function=shutil.copy2)
    except OSError as exc:
        raise GitHubPublishError("unsafe_project", f"Could not stage project: {exc}") from exc
    _validate_project_entries(destination)


def _validate_project_entries(root: Path) -> None:
    for current, directory_names, file_names in os.walk(root, topdown=True, followlinks=False):
        current_path = Path(current)
        kept_directories: list[str] = []
        for name in directory_names:
            path = current_path / name
            if path.is_symlink():
                raise GitHubPublishError("unsafe_project", f"Project contains a symlink: {path}")
            if name not in EXCLUDED_DIRECTORY_NAMES:
                kept_directories.append(name)
        directory_names[:] = kept_directories
        for name in file_names:
            path = current_path / name
            if path.is_symlink():
                raise GitHubPublishError("unsafe_project", f"Project contains a symlink: {path}")
            if name == ".git":
                raise GitHubPublishError(
                    "unsafe_project",
                    f"Project contains a Git metadata pointer file: {path}",
                )
            if not path.is_file():
                raise GitHubPublishError("unsafe_project", f"Project contains a non-regular file: {path}")


def _validate_git_compatible_modes(root: Path) -> None:
    for entry in collect_project_files(root):
        if entry.mode not in {0o644, 0o755}:
            raise GitHubPublishError(
                "unsafe_project",
                "Project file mode cannot be represented exactly by Git: "
                f"{entry.relative_path} has mode {entry.mode:o}.",
            )


def _ignored_entries(directory: str, names: list[str]) -> set[str]:
    root = Path(directory)
    ignored: set[str] = set()
    for name in names:
        path = root / name
        if path.is_dir() and name in EXCLUDED_DIRECTORY_NAMES:
            ignored.add(name)
        elif path.is_file() and (
            name in EXCLUDED_FILE_NAMES or path.suffix.casefold() in EXCLUDED_FILE_SUFFIXES
        ):
            ignored.add(name)
    return ignored


def _get_repository_info(
    runner: CommandRunner,
    repository: str,
    cwd: Path,
) -> _RepositoryInfo | None:
    command = (
        "gh",
        "api",
        f"repos/{repository}",
        "--hostname",
        "github.com",
        "--jq",
        "{full_name: .full_name, visibility: .visibility}",
    )
    result = runner(command, cwd)
    statuses = _HTTP_STATUS_PATTERN.findall(f"{result.stdout}\n{result.stderr}")
    status = int(statuses[-1]) if statuses else None
    if result.returncode != 0:
        if status == 404:
            return None
        _raise_command_error("repository_probe_failed", command, result)
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise GitHubPublishError(
            "invalid_github_response",
            "GitHub repository query returned invalid JSON.",
        ) from exc
    if not isinstance(payload, dict):
        raise GitHubPublishError(
            "invalid_github_response",
            "GitHub repository query did not return an object.",
        )
    full_name = payload.get("full_name")
    visibility = payload.get("visibility")
    if not isinstance(full_name, str) or not isinstance(visibility, str):
        raise GitHubPublishError(
            "invalid_github_response",
            "GitHub repository query omitted full_name or visibility.",
        )
    if full_name != repository:
        raise GitHubPublishError(
            "repository_identity_mismatch",
            f"GitHub resolved {repository!r} to canonical repository {full_name!r}.",
        )
    if visibility not in {"private", "public"}:
        raise GitHubPublishError(
            "invalid_github_response",
            f"GitHub returned unsupported repository visibility {visibility!r}.",
        )
    return _RepositoryInfo(full_name=full_name, visibility=visibility)


def _verify_authenticated_owner(runner: CommandRunner, owner: str, cwd: Path) -> None:
    _checked(
        runner,
        ("gh", "auth", "status", "--hostname", "github.com"),
        cwd,
        "authentication_failed",
    )
    login = _command_output(
        runner,
        ("gh", "api", "user", "--hostname", "github.com", "--jq", ".login"),
        cwd,
        "authentication_failed",
    )
    if login.casefold() != owner.casefold():
        raise GitHubPublishError(
            "owner_mismatch",
            f"Authenticated GitHub user {login!r} does not match required owner {owner!r}.",
        )


def _create_repository(
    runner: CommandRunner,
    snapshot: Path,
    checkout: Path,
    repository: str,
    repository_url: str,
    connector_name: str,
    version: str,
    project_fingerprint: str,
    visibility: str,
) -> GitHubPublishResult:
    shutil.copytree(snapshot, checkout, copy_function=shutil.copy2)
    _checked(
        runner,
        ("git", "-c", "core.autocrlf=false", "init", "--initial-branch", BASE_BRANCH),
        checkout,
        "git_command_failed",
    )
    _stage_project(runner, checkout)
    _commit(runner, checkout, connector_name, version)
    commit_sha = _command_output(
        runner,
        ("git", "rev-parse", "HEAD"),
        checkout,
        "git_command_failed",
    )
    _verify_local_commit(runner, checkout, commit_sha, project_fingerprint)
    try:
        _checked(
            runner,
            (
                "gh",
                "repo",
                "create",
                repository,
                f"--{visibility}",
            ),
            checkout,
            "repository_create_failed",
        )
    except GitHubPublishError as exc:
        raise _error_with_state(
            exc,
            repository_url=repository_url,
            branch=BASE_BRANCH,
            commit_sha=commit_sha,
            repository_created=None,
            branch_created=None,
            pull_request_created=False,
            pull_request_url=None,
            operation_phase="repository_create",
            remote_state_verified=False,
            requested_visibility=visibility,
        ) from exc
    try:
        created_repository = _get_repository_info(runner, repository, checkout.parent)
        if created_repository is None:
            raise GitHubPublishError(
                "remote_project_mismatch",
                "The repository was not readable after GitHub reported successful creation.",
            )
        if created_repository.visibility != visibility:
            raise GitHubPublishError(
                "repository_visibility_mismatch",
                "The created repository visibility does not match the requested visibility: "
                f"expected {visibility!r}, got {created_repository.visibility!r}.",
            )
        _checked(
            runner,
            (
                "git",
                "remote",
                "add",
                "origin",
                f"https://github.com/{repository}.git",
            ),
            checkout,
            "repository_create_failed",
        )
        _verify_origin_repository(runner, checkout, repository)
    except GitHubPublishError as exc:
        raise _error_with_state(
            exc,
            repository_url=repository_url,
            branch=BASE_BRANCH,
            commit_sha=commit_sha,
            repository_created=True,
            branch_created=False,
            pull_request_created=False,
            pull_request_url=None,
            operation_phase="repository_pre_push_verification",
            remote_state_verified=False,
            requested_visibility=visibility,
        ) from exc
    try:
        _checked(
            runner,
            ("git", "push", "--set-upstream", "origin", BASE_BRANCH),
            checkout,
            "repository_create_failed",
        )
    except GitHubPublishError as exc:
        raise _error_with_state(
            exc,
            repository_url=repository_url,
            branch=BASE_BRANCH,
            commit_sha=commit_sha,
            repository_created=True,
            branch_created=None,
            pull_request_created=False,
            pull_request_url=None,
            operation_phase="repository_initial_push",
            remote_state_verified=False,
            requested_visibility=visibility,
        ) from exc
    try:
        verification_checkout = checkout.parent / "remote-verification"
        _clone_main(runner, repository, verification_checkout, checkout.parent)
        main_fingerprint = _fingerprint(verification_checkout, "remote_project_invalid")
        if main_fingerprint != project_fingerprint:
            raise GitHubPublishError(
                "remote_project_mismatch",
                "The new repository main branch does not match the validated project fingerprint.",
            )
        remote_commit = _command_output(
            runner,
            ("git", "rev-parse", "HEAD"),
            verification_checkout,
            "git_command_failed",
        )
        if remote_commit != commit_sha:
            raise GitHubPublishError(
                "remote_project_mismatch",
                "The new repository main commit is not the commit that was pushed.",
            )
        _verify_remote_ref(
            runner,
            verification_checkout,
            BASE_BRANCH,
            remote_commit,
            repository=repository,
        )
    except GitHubPublishError as exc:
        raise _error_with_state(
            exc,
            repository_url=repository_url,
            branch=BASE_BRANCH,
            commit_sha=commit_sha,
            repository_created=True,
            branch_created=True,
            pull_request_created=False,
            pull_request_url=None,
            operation_phase="repository_verification",
            remote_state_verified=False,
            requested_visibility=visibility,
        ) from exc
    return GitHubPublishResult(
        repository_url=repository_url,
        branch=BASE_BRANCH,
        commit_sha=remote_commit,
        pull_request_url=None,
        repository_created=True,
        branch_created=True,
        pull_request_created=False,
        pending_approval=False,
        no_changes=False,
        main_fingerprint=main_fingerprint,
        visibility=created_repository.visibility,
    )


def _verify_source_unchanged(
    result: GitHubPublishResult,
    project_root: Path,
    expected_fingerprint: str,
) -> GitHubPublishResult:
    try:
        current_fingerprint = _fingerprint(project_root, "source_project_changed")
    except GitHubPublishError as exc:
        raise _error_with_state(
            exc,
            **_result_state(result),
            operation_phase="source_revalidation",
        ) from exc
    if current_fingerprint != expected_fingerprint:
        raise GitHubPublishError(
            "source_project_changed",
            "The source project changed while GitHub publication was running.",
            state={
                **_result_state(result),
                "operation_phase": "source_revalidation",
            },
        )
    return result


def _clone_main(runner: CommandRunner, repository: str, checkout: Path, cwd: Path) -> None:
    _clone_branch(
        runner,
        repository,
        BASE_BRANCH,
        checkout,
        cwd,
        "repository_clone_failed",
    )


def _clone_branch(
    runner: CommandRunner,
    repository: str,
    branch: str,
    checkout: Path,
    cwd: Path,
    error_code: str,
) -> None:
    repository_url = f"https://github.com/{repository}.git"
    _verify_repository_url_expansion(runner, cwd, repository_url)
    _checked(
        runner,
        (
            "gh",
            "repo",
            "clone",
            repository_url,
            str(checkout),
            "--",
            "-c",
            "core.autocrlf=false",
            "--branch",
            branch,
            "--single-branch",
            "--no-tags",
        ),
        cwd,
        error_code,
    )
    _verify_origin_repository(runner, checkout, repository)


def _verify_repository_url_expansion(
    runner: CommandRunner,
    cwd: Path,
    repository_url: str,
) -> None:
    expanded_url = _command_output(
        runner,
        ("git", "ls-remote", "--get-url", repository_url),
        cwd,
        "repository_identity_mismatch",
    )
    if expanded_url != repository_url:
        raise GitHubPublishError(
            "repository_identity_mismatch",
            "Git URL rewriting changes the canonical GitHub clone target.",
        )


def _verify_remote_branch(
    runner: CommandRunner,
    repository: str,
    branch: str,
    expected_commit: str,
    expected_fingerprint: str,
    staging_root: Path,
) -> None:
    verification_checkout = staging_root / "branch-verification"
    _clone_branch(
        runner,
        repository,
        branch,
        verification_checkout,
        staging_root,
        "branch_probe_failed",
    )
    actual_commit = _command_output(
        runner,
        ("git", "rev-parse", "HEAD"),
        verification_checkout,
        "branch_probe_failed",
    )
    actual_fingerprint = _fingerprint(
        verification_checkout,
        "remote_project_invalid",
    )
    if actual_commit != expected_commit or actual_fingerprint != expected_fingerprint:
        raise GitHubPublishError(
            "branch_content_conflict",
            f"Remote branch {branch} changed or does not match the validated project.",
        )


def _list_pull_requests(
    runner: CommandRunner,
    repository: str,
    owner: str,
    branch: str,
    cwd: Path,
) -> list[_PullRequest]:
    command = (
        "gh",
        "pr",
        "list",
        "--repo",
        repository,
        "--base",
        BASE_BRANCH,
        "--head",
        branch,
        "--state",
        "all",
        "--limit",
        "100",
        "--json",
        (
            "url,state,mergedAt,headRefName,headRefOid,headRepositoryOwner,headRepository,"
            "baseRefName,isCrossRepository"
        ),
    )
    result = _checked(runner, command, cwd, "pull_request_query_failed")
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise GitHubPublishError("invalid_github_response", "GitHub returned invalid PR JSON.") from exc
    if not isinstance(payload, list):
        raise GitHubPublishError("invalid_github_response", "GitHub PR response is not a list.")

    requests: list[_PullRequest] = []
    for item in payload:
        if not isinstance(item, dict):
            raise GitHubPublishError("invalid_github_response", "GitHub PR entry is not an object.")
        url = item.get("url")
        state = item.get("state")
        merged_at = item.get("mergedAt")
        head_owner_payload = item.get("headRepositoryOwner")
        head_repository_payload = item.get("headRepository")
        head_owner = (
            head_owner_payload.get("login")
            if isinstance(head_owner_payload, dict)
            else None
        )
        head_repository_name = (
            head_repository_payload.get("name")
            if isinstance(head_repository_payload, dict)
            else None
        )
        head_branch = item.get("headRefName")
        head_commit = item.get("headRefOid")
        base_branch = item.get("baseRefName")
        is_cross_repository = item.get("isCrossRepository")
        if not isinstance(url, str) or not url or not isinstance(state, str):
            raise GitHubPublishError("invalid_github_response", "GitHub PR entry lacks URL or state.")
        if merged_at is not None and not isinstance(merged_at, str):
            raise GitHubPublishError("invalid_github_response", "GitHub PR mergedAt value is invalid.")
        if (
            not isinstance(head_owner, str)
            or not isinstance(head_repository_name, str)
            or not isinstance(head_branch, str)
            or not isinstance(head_commit, str)
            or not isinstance(base_branch, str)
            or not isinstance(is_cross_repository, bool)
        ):
            raise GitHubPublishError(
                "invalid_github_response",
                "GitHub PR entry lacks verifiable head or base identity.",
            )
        head_repository = f"{head_owner}/{head_repository_name}"
        if (
            head_owner != owner
            or head_repository != repository
            or head_branch != branch
            or base_branch != BASE_BRANCH
            or is_cross_repository
            or not url.startswith(f"https://github.com/{repository}/pull/")
        ):
            raise GitHubPublishError(
                "pull_request_identity_mismatch",
                f"Pull request {url} does not belong to the verified repository branch.",
                state={"pull_request_url": url},
            )
        requests.append(
            _PullRequest(
                url=url,
                state=state.upper(),
                merged_at=merged_at,
                head_owner=head_owner,
                head_repository=head_repository,
                head_branch=head_branch,
                head_commit=head_commit,
                base_branch=base_branch,
                is_cross_repository=is_cross_repository,
            )
        )
    return requests


def _remote_branch_exists(runner: CommandRunner, checkout: Path, branch: str) -> bool:
    command = (
        "git",
        "ls-remote",
        "--exit-code",
        "--heads",
        "origin",
        f"refs/heads/{branch}",
    )
    result = runner(command, checkout)
    if result.returncode == 0:
        return True
    if result.returncode == 2 and not result.stdout.strip():
        return False
    _raise_command_error("branch_probe_failed", command, result)


def _verify_remote_ref(
    runner: CommandRunner,
    checkout: Path,
    branch: str,
    expected_commit: str,
    *,
    repository: str,
    pull_request_url: str | None = None,
) -> None:
    _verify_origin_repository(runner, checkout, repository)
    reference = f"refs/heads/{branch}"
    command = (
        "git",
        "ls-remote",
        "--exit-code",
        "--heads",
        "origin",
        reference,
    )
    result = _checked(runner, command, checkout, "branch_probe_failed")
    matches = []
    for line in result.stdout.splitlines():
        fields = line.split()
        if len(fields) == 2 and fields[1] == reference:
            matches.append(fields[0])
    actual_commit = matches[0] if len(matches) == 1 else None
    if actual_commit != expected_commit:
        pr_context = f" for {pull_request_url}" if pull_request_url else ""
        raise GitHubPublishError(
            "branch_content_conflict",
            f"Remote branch {branch}{pr_context} changed during publication.",
        )


def _verify_origin_repository(
    runner: CommandRunner,
    checkout: Path,
    repository: str,
) -> None:
    allowed_urls = {
        f"https://github.com/{repository}",
        f"https://github.com/{repository}.git",
    }
    for label, command in (
        ("fetch", ("git", "remote", "get-url", "--all", "origin")),
        ("push", ("git", "remote", "get-url", "--push", "--all", "origin")),
    ):
        result = _checked(runner, command, checkout, "repository_identity_mismatch")
        urls = [line.strip() for line in result.stdout.splitlines() if line.strip()]
        if not urls or any(url not in allowed_urls for url in urls):
            raise GitHubPublishError(
                "repository_identity_mismatch",
                f"Expanded origin {label} URL does not exclusively target {repository}.",
            )


def _checkout_remote_branch(runner: CommandRunner, checkout: Path, branch: str) -> None:
    _checked(
        runner,
        (
            "git",
            "fetch",
            "--no-tags",
            "origin",
            f"refs/heads/{branch}:refs/remotes/origin/{branch}",
        ),
        checkout,
        "git_command_failed",
    )
    _checked(
        runner,
        ("git", "checkout", "--detach", f"origin/{branch}"),
        checkout,
        "git_command_failed",
    )


def _replace_worktree(checkout: Path, snapshot: Path) -> None:
    for child in checkout.iterdir():
        if child.name == ".git":
            continue
        if child.is_dir() and not child.is_symlink():
            shutil.rmtree(child)
        else:
            child.unlink()
    shutil.copytree(snapshot, checkout, dirs_exist_ok=True, copy_function=shutil.copy2)


def _stage_project(runner: CommandRunner, checkout: Path) -> None:
    _checked(runner, ("git", "add", "--all"), checkout, "git_command_failed")
    ignored = _checked(
        runner,
        (
            "git",
            "ls-files",
            "--cached",
            "--others",
            "--ignored",
            "--exclude-standard",
            "-z",
        ),
        checkout,
        "git_command_failed",
    )
    ignored_paths = [path for path in ignored.stdout.split("\0") if path]
    if ignored_paths:
        preview = ", ".join(ignored_paths[:5])
        suffix = " ..." if len(ignored_paths) > 5 else ""
        raise GitHubPublishError(
            "unsafe_project",
            "Git ignore rules exclude files covered by the E2E project fingerprint: "
            f"{preview}{suffix}",
        )
    untracked = _checked(
        runner,
        ("git", "ls-files", "--others", "--exclude-standard", "-z"),
        checkout,
        "git_command_failed",
    )
    if untracked.stdout:
        raise GitHubPublishError(
            "project_fingerprint_mismatch",
            "Git staging left project files untracked.",
        )


def _verify_local_commit(
    runner: CommandRunner,
    checkout: Path,
    commit_sha: str,
    expected_fingerprint: str,
) -> None:
    verification_checkout = checkout.parent / "local-commit-verification"
    _checked(
        runner,
        (
            "git",
            "-c",
            "core.autocrlf=false",
            "clone",
            "--no-hardlinks",
            "--no-checkout",
            str(checkout),
            str(verification_checkout),
        ),
        checkout.parent,
        "git_command_failed",
    )
    _checked(
        runner,
        ("git", "-c", "core.autocrlf=false", "checkout", "--detach", commit_sha),
        verification_checkout,
        "git_command_failed",
    )
    committed_fingerprint = _fingerprint(
        verification_checkout,
        "project_fingerprint_mismatch",
    )
    if committed_fingerprint != expected_fingerprint:
        raise GitHubPublishError(
            "project_fingerprint_mismatch",
            "The Git commit changes project content or file modes from the E2E snapshot.",
        )


def _commit(runner: CommandRunner, checkout: Path, connector_name: str, version: str) -> None:
    _checked(
        runner,
        (
            "git",
            "-c",
            "user.name=Connector Factory",
            "-c",
            "user.email=connector-factory@users.noreply.github.com",
            "-c",
            "commit.gpgsign=false",
            "-c",
            "core.hooksPath=/dev/null",
            "commit",
            "-m",
            f"Publish {connector_name} {version}",
        ),
        checkout,
        "git_command_failed",
    )


def _create_or_reuse_pull_request(
    runner: CommandRunner,
    repository: str,
    owner: str,
    branch: str,
    commit_sha: str,
    connector_name: str,
    version: str,
    project_fingerprint: str,
    cwd: Path,
) -> tuple[str, bool]:
    command = (
        "gh",
        "pr",
        "create",
        "--repo",
        repository,
        "--base",
        BASE_BRANCH,
        "--head",
        f"{owner}:{branch}",
        "--title",
        f"Publish {connector_name} {version}",
        "--body",
        "\n".join(
            (
                f"Publish the validated Maven project for `{connector_name}` version `{version}`.",
                "",
                f"Project fingerprint: `{project_fingerprint}`",
                "",
                "This pull request requires human approval and is not merged automatically.",
            )
        ),
    )
    result = runner(command, cwd)
    if result.returncode == 0:
        matches = _PULL_REQUEST_URL_PATTERN.findall(result.stdout)
        if not matches:
            raise GitHubPublishError(
                "invalid_github_response",
                "GitHub created a pull request but did not return its URL.",
            )
        pull_request_url = matches[-1]
        try:
            requests = _list_pull_requests(runner, repository, owner, branch, cwd)
        except GitHubPublishError as exc:
            raise _error_with_state(
                exc,
                pull_request_url=pull_request_url,
                pull_request_created=True,
                operation_phase="pull_request_identity_verification",
            ) from exc
        created_request = next(
            (
                request
                for request in requests
                if request.state == "OPEN" and request.url == pull_request_url
            ),
            None,
        )
        if created_request is None or created_request.head_commit != commit_sha:
            raise _error_with_state(
                GitHubPublishError(
                    "pull_request_identity_mismatch",
                    "The created pull request does not expose the verified branch commit.",
                ),
                pull_request_url=pull_request_url,
                pull_request_created=True,
                operation_phase="pull_request_identity_verification",
            )
        return pull_request_url, True

    # Another publisher may have created the same deterministic PR after the
    # initial query. Reuse only an open PR; every other failure stays visible.
    requests = _list_pull_requests(runner, repository, owner, branch, cwd)
    open_request = next((request for request in requests if request.state == "OPEN"), None)
    if open_request is not None:
        if open_request.head_commit != commit_sha:
            raise GitHubPublishError(
                "pull_request_identity_mismatch",
                f"Open pull request {open_request.url} does not expose the verified branch commit.",
            )
        return open_request.url, False
    _raise_command_error("pull_request_create_failed", command, result)


def _fingerprint(path: Path, error_code: str) -> str:
    try:
        return fingerprint_project(path)
    except (OSError, ValueError) as exc:
        raise GitHubPublishError(error_code, f"Could not fingerprint project at {path}: {exc}") from exc


def _error_with_state(
    error: GitHubPublishError,
    **state: object,
) -> GitHubPublishError:
    merged_state = dict(state)
    merged_state.update(error.state)
    return GitHubPublishError(error.code, str(error), state=merged_state)


def _result_state(result: GitHubPublishResult) -> dict[str, object]:
    return {
        "repository_url": result.repository_url,
        "branch": result.branch,
        "commit_sha": result.commit_sha,
        "pull_request_url": result.pull_request_url,
        "repository_created": result.repository_created,
        "branch_created": result.branch_created,
        "pull_request_created": result.pull_request_created,
        "pending_approval": result.pending_approval,
        "no_changes": result.no_changes,
        "main_fingerprint": result.main_fingerprint,
        "visibility": result.visibility,
        "remote_state_verified": True,
    }


def _command_output(
    runner: CommandRunner,
    command: Sequence[str],
    cwd: Path,
    error_code: str,
) -> str:
    result = _checked(runner, command, cwd, error_code)
    value = result.stdout.strip()
    if not value:
        raise GitHubPublishError(error_code, f"Command returned empty output: {_display_command(command)}")
    return value


def _checked(
    runner: CommandRunner,
    command: Sequence[str],
    cwd: Path,
    error_code: str,
) -> CommandResult:
    result = runner(command, cwd)
    if result.returncode != 0:
        _raise_command_error(error_code, command, result)
    return result


def _raise_command_error(code: str, command: Sequence[str], result: CommandResult) -> None:
    detail = result.stderr.strip() or result.stdout.strip() or f"exit status {result.returncode}"
    detail = _redact_sensitive_output(detail)
    if len(detail) > 2000:
        detail = f"{detail[:2000]}..."
    raise GitHubPublishError(code, f"Command failed ({_display_command(command)}): {detail}")


def _redact_sensitive_output(value: str) -> str:
    redacted = re.sub(
        r"(?im)^([<>]?\s*(?:authorization|x-oauth-token):)\s*.*$",
        r"\1 <redacted>",
        value,
    )
    redacted = re.sub(
        r"https://[^/@\s:]+:[^@\s]+@",
        "https://<redacted>@",
        redacted,
    )
    redacted = re.sub(
        r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b",
        "<redacted>",
        redacted,
    )
    return re.sub(
        r"(?i)(access_token|client_secret|token)=([^&\s]+)",
        r"\1=<redacted>",
        redacted,
    )


def _display_command(command: Sequence[str]) -> str:
    return " ".join(command)
