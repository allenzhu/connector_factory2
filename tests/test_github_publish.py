from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Sequence

import pytest


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
PUBLISH_SCRIPTS = REPOSITORY_ROOT / "skills/connector-publish/scripts"
sys.path.insert(0, str(PUBLISH_SCRIPTS))

import github_publish  # noqa: E402
from github_publish import (  # noqa: E402
    CommandResult,
    GitHubPublishError,
    GitHubPublishResult,
    SubprocessCommandRunner,
    _publish_branch,
    _redact_sensitive_output,
    _verify_origin_repository,
    _verify_repository_url_expansion,
    _verify_source_unchanged,
    publish_project_to_github,
)
from harness_core.fingerprinting import fingerprint_project  # noqa: E402


class FakeGitHubRunner:
    """Use real local Git while replacing every GitHub CLI operation."""

    def __init__(
        self,
        remote: Path,
        *,
        probe_status: int | None = None,
        authenticated_login: str = "allenzhu",
        authentication_succeeds: bool = True,
        repository_full_name: str = "allenzhu/demo",
        repository_visibility: str = "private",
        honor_created_visibility: bool = True,
        repository_create_status: int | None = None,
        push_succeeds: bool = True,
        pull_request_create_succeeds: bool = True,
        reported_remote_url: str = "https://github.com/allenzhu/demo.git",
        expanded_clone_url: str | None = None,
    ) -> None:
        self.remote = remote
        self.probe_status = probe_status
        self.authenticated_login = authenticated_login
        self.authentication_succeeds = authentication_succeeds
        self.repository_full_name = repository_full_name
        self.repository_visibility = repository_visibility
        self.honor_created_visibility = honor_created_visibility
        self.repository_create_status = repository_create_status
        self.push_succeeds = push_succeeds
        self.pull_request_create_succeeds = pull_request_create_succeeds
        self.reported_remote_url = reported_remote_url
        self.expanded_clone_url = expanded_clone_url
        self.calls: list[tuple[tuple[str, ...], Path]] = []
        self.pull_requests: list[dict[str, object]] = []

    def __call__(self, command: Sequence[str], cwd: Path) -> CommandResult:
        argv = tuple(command)
        self.calls.append((argv, cwd))
        if argv[0] == "git":
            return self._local(argv, cwd)
        if argv[:3] == ("gh", "auth", "status"):
            return CommandResult(
                returncode=0 if self.authentication_succeeds else 1,
                stderr="not authenticated\n" if not self.authentication_succeeds else "",
            )
        if argv[:3] == ("gh", "api", "user"):
            return CommandResult(returncode=0, stdout=f"{self.authenticated_login}\n")
        if argv[:2] == ("gh", "api"):
            if self.probe_status is not None:
                return CommandResult(
                    returncode=1,
                    stderr=f"gh: request rejected (HTTP {self.probe_status})\n",
                )
            if self.remote.exists():
                return CommandResult(
                    returncode=0,
                    stdout=json.dumps(
                        {
                            "full_name": self.repository_full_name,
                            "visibility": self.repository_visibility,
                        }
                    ),
                )
            return CommandResult(returncode=1, stderr="gh: Not Found (HTTP 404)\n")
        if argv[:3] == ("gh", "repo", "create"):
            return self._create_repository(argv, cwd)
        if argv[:3] == ("gh", "repo", "clone"):
            return self._clone_repository(argv, cwd)
        if argv[:3] == ("gh", "pr", "list"):
            head_branch = argv[argv.index("--head") + 1]
            matching_requests = [
                request
                for request in self.pull_requests
                if request.get("headRefName") == head_branch
            ]
            return CommandResult(returncode=0, stdout=json.dumps(matching_requests))
        if argv[:3] == ("gh", "pr", "create"):
            if not self.pull_request_create_succeeds:
                return CommandResult(returncode=1, stderr="PR creation failed\n")
            head = argv[argv.index("--head") + 1]
            branch = head.split(":", 1)[-1]
            head_commit = self._direct(
                ("git", "--git-dir", str(self.remote), "rev-parse", branch),
                cwd,
            ).stdout.strip()
            request = {
                "url": "https://github.com/allenzhu/demo/pull/17",
                "state": "OPEN",
                "mergedAt": None,
                "branch": branch,
                "headRepositoryOwner": {"login": "allenzhu"},
                "headRepository": {"name": "demo"},
                "headRefName": branch,
                "headRefOid": head_commit,
                "baseRefName": "main",
                "isCrossRepository": False,
            }
            self.pull_requests.append(request)
            return CommandResult(returncode=0, stdout=f"{request['url']}\n")
        raise AssertionError(f"Unexpected command: {argv}")

    def _create_repository(self, argv: tuple[str, ...], cwd: Path) -> CommandResult:
        assert argv[3] == "allenzhu/demo"
        if self.repository_create_status is not None:
            return CommandResult(
                returncode=1,
                stderr=f"gh: repository creation rejected (HTTP {self.repository_create_status})\n",
            )
        assert not self.remote.exists()
        assert "--push" not in argv
        assert "--source" not in argv
        assert "--remote" not in argv
        if self.honor_created_visibility:
            self.repository_visibility = "public" if "--public" in argv else "private"
        self.remote.parent.mkdir(parents=True, exist_ok=True)
        initialized = self._direct(
            ("git", "init", "--bare", "--initial-branch", "main", str(self.remote)),
            cwd,
        )
        if initialized.returncode != 0:
            return initialized
        return CommandResult(returncode=0)

    def _clone_repository(self, argv: tuple[str, ...], cwd: Path) -> CommandResult:
        assert argv[3] == "https://github.com/allenzhu/demo.git"
        destination = argv[4]
        separator = argv.index("--")
        clone_options = argv[separator + 1 :]
        return self._direct(
            ("git", "clone", *clone_options, str(self.remote), destination),
            cwd,
        )

    def _local(self, argv: tuple[str, ...], cwd: Path) -> CommandResult:
        if argv[:2] == ("git", "push") and not self.push_succeeds:
            return CommandResult(returncode=1, stderr="GitHub denied repository push permission\n")
        if argv[:3] == ("git", "ls-remote", "--get-url"):
            return CommandResult(
                returncode=0,
                stdout=f"{self.expanded_clone_url or argv[3]}\n",
            )
        if argv[:4] == ("git", "remote", "add", "origin"):
            assert argv[4] == "https://github.com/allenzhu/demo.git"
            return self._direct(("git", "remote", "add", "origin", str(self.remote)), cwd)
        if argv[:4] == ("git", "remote", "get-url", "--all"):
            return CommandResult(returncode=0, stdout=f"{self.reported_remote_url}\n")
        if argv[:5] == ("git", "remote", "get-url", "--push", "--all"):
            return CommandResult(returncode=0, stdout=f"{self.reported_remote_url}\n")
        return self._direct(argv, cwd)

    @staticmethod
    def _direct(argv: Sequence[str], cwd: Path) -> CommandResult:
        completed = subprocess.run(
            list(argv),
            cwd=cwd,
            text=True,
            capture_output=True,
            check=False,
        )
        return CommandResult(completed.returncode, completed.stdout, completed.stderr)


def _project(tmp_path: Path, content: str = "first") -> Path:
    project = tmp_path / "project" / "demo"
    (project / "src/main/java/example").mkdir(parents=True)
    (project / "pom.xml").write_text("<project/>\n", encoding="utf-8")
    (project / "src/main/java/example/Demo.java").write_text(content, encoding="utf-8")
    return project


def _publish(project: Path, runner: FakeGitHubRunner, **kwargs):
    return publish_project_to_github(
        project,
        "demo",
        "1.2.3",
        fingerprint_project(project),
        runner=runner,
        **kwargs,
    )


def _remote_files(remote: Path, ref: str) -> set[str]:
    completed = subprocess.run(
        ("git", "--git-dir", str(remote), "ls-tree", "-r", "--name-only", ref),
        text=True,
        capture_output=True,
        check=True,
    )
    return set(completed.stdout.splitlines())


def _direct_git_ref_missing(remote: Path, ref: str) -> bool:
    completed = subprocess.run(
        ("git", "--git-dir", str(remote), "rev-parse", "--verify", ref),
        text=True,
        capture_output=True,
        check=False,
    )
    return completed.returncode != 0


@pytest.mark.parametrize(
    ("version", "component"),
    [
        (".preview", "preview"),
        ("1..2", "1.2"),
        ("candidate.lock", "candidate-lock"),
    ],
)
def test_publish_branch_sanitizes_git_invalid_components(
    version: str,
    component: str,
) -> None:
    assert _publish_branch(version, "a" * 64) == f"publish/{component}-{'a' * 12}"


@pytest.mark.parametrize("authenticated_login", ["allenzhu", "collaborator"])
def test_missing_repository_is_created_private_from_staged_snapshot(
    tmp_path: Path,
    authenticated_login: str,
) -> None:
    project = _project(tmp_path)
    (project / ".git").mkdir()
    (project / ".git/config").write_text("source must stay untouched\n", encoding="utf-8")
    (project / "target").mkdir()
    (project / "target/demo.jar").write_bytes(b"build output")
    (project / ".idea").mkdir()
    (project / ".idea/workspace.xml").write_text("cache\n", encoding="utf-8")
    runner = FakeGitHubRunner(
        tmp_path / "github/demo.git",
        authenticated_login=authenticated_login,
    )

    result = _publish(project, runner)

    assert result.repository_url == "https://github.com/allenzhu/demo"
    assert result.branch == "main"
    assert len(result.commit_sha) == 40
    assert result.pull_request_url is None
    assert result.repository_created is True
    assert result.branch_created is True
    assert result.pull_request_created is False
    assert result.pending_approval is False
    assert result.no_changes is False
    assert result.visibility == "private"
    assert _remote_files(runner.remote, "main") == {
        "pom.xml",
        "src/main/java/example/Demo.java",
    }
    assert (project / ".git/config").read_text(encoding="utf-8") == "source must stay untouched\n"
    assert (project / "target/demo.jar").read_bytes() == b"build output"
    create_call = next(call for call, _ in runner.calls if call[:3] == ("gh", "repo", "create"))
    assert "--private" in create_call
    assert "--public" not in create_call


def test_public_visibility_requires_explicit_option(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")

    _publish(project, runner, visibility="public")

    create_call = next(call for call, _ in runner.calls if call[:3] == ("gh", "repo", "create"))
    assert "--public" in create_call
    assert "--private" not in create_call


def test_created_repository_visibility_is_verified(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(
        tmp_path / "github/demo.git",
        repository_visibility="public",
        honor_created_visibility=False,
    )

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "repository_visibility_mismatch"
    assert runner.remote.exists()


def test_expanded_origin_mismatch_stops_new_repository_before_push(tmp_path: Path) -> None:
    project = _project(tmp_path)
    remote_secret = "remote-credential-that-must-not-leak"
    runner = FakeGitHubRunner(
        tmp_path / "github/demo.git",
        reported_remote_url=(
            f"https://user:{remote_secret}@mirror.example/allenzhu/demo.git"
        ),
    )

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "repository_identity_mismatch"
    assert raised.value.state["repository_created"] is True
    assert raised.value.state["branch_created"] is False
    assert raised.value.state["operation_phase"] == "repository_pre_push_verification"
    assert remote_secret not in str(raised.value)
    assert not any(call[:2] == ("git", "push") for call, _ in runner.calls)
    assert runner.remote.exists()
    assert _direct_git_ref_missing(runner.remote, "main")


def test_gitignored_project_file_stops_before_remote_write(tmp_path: Path) -> None:
    project = _project(tmp_path)
    ignored_file = project / "src/main/resources/runtime.properties"
    ignored_file.parent.mkdir(parents=True)
    ignored_file.write_text("mode=validated\n", encoding="utf-8")
    (project / ".gitignore").write_text("runtime.properties\n", encoding="utf-8")
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "unsafe_project"
    assert not runner.remote.exists()
    assert not any(call[:3] == ("gh", "repo", "create") for call, _ in runner.calls)
    assert not any(call[:2] == ("git", "push") for call, _ in runner.calls)


def test_existing_matching_main_is_a_successful_no_op(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")
    first = _publish(project, runner)
    runner.calls.clear()

    result = _publish(project, runner)

    assert result.repository_created is False
    assert result.branch == "main"
    assert result.commit_sha == first.commit_sha
    assert result.no_changes is True
    assert result.pending_approval is False
    assert not any(call[:2] == ("git", "push") for call, _ in runner.calls)
    assert not any(call[:3] == ("gh", "pr", "create") for call, _ in runner.calls)


def test_clone_url_rewrite_stops_before_repository_clone(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")
    _publish(project, runner)
    runner.calls.clear()
    runner.expanded_clone_url = "https://mirror.example/allenzhu/demo.git"

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "repository_identity_mismatch"
    assert not any(call[:3] == ("gh", "repo", "clone") for call, _ in runner.calls)


def test_existing_repository_creates_then_reuses_deterministic_open_pr(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")
    _publish(project, runner)
    (project / "src/main/java/example/Demo.java").write_text("second", encoding="utf-8")
    fingerprint = fingerprint_project(project)
    runner.calls.clear()
    runner.authenticated_login = "collaborator-one"

    created = _publish(project, runner)

    assert created.branch == f"publish/1.2.3-{fingerprint[:12]}"
    assert created.repository_url == "https://github.com/allenzhu/demo"
    assert created.pull_request_url == "https://github.com/allenzhu/demo/pull/17"
    assert created.repository_created is False
    assert created.branch_created is True
    assert created.pull_request_created is True
    assert created.pending_approval is True
    assert created.no_changes is False
    assert _remote_files(runner.remote, created.branch) == {
        "pom.xml",
        "src/main/java/example/Demo.java",
    }

    runner.calls.clear()
    runner.authenticated_login = "collaborator-two"
    reused = _publish(project, runner)

    assert reused.branch == created.branch
    assert reused.commit_sha == created.commit_sha
    assert reused.pull_request_url == created.pull_request_url
    assert reused.branch_created is False
    assert reused.pull_request_created is False
    assert reused.pending_approval is True
    assert not any(call[:3] == ("gh", "repo", "create") for call, _ in runner.calls)
    assert not any(call[:3] == ("gh", "pr", "create") for call, _ in runner.calls)
    push_calls = [call for call, _ in runner.calls if call[:2] == ("git", "push")]
    assert all("--force" not in call and "-f" not in call for call in push_calls)
    assert all(not any(argument.startswith("+") for argument in call) for call in push_calls)
    all_arguments = [argument for call, _ in runner.calls for argument in call]
    assert "--delete" not in all_arguments
    assert "merge" not in all_arguments


def test_pr_creation_failure_preserves_branch_evidence_and_marks_remote_unverified(
    tmp_path: Path,
) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")
    _publish(project, runner)
    (project / "src/main/java/example/Demo.java").write_text(
        "second",
        encoding="utf-8",
    )
    runner.pull_request_create_succeeds = False
    runner.authenticated_login = "collaborator"

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "pull_request_create_failed"
    assert raised.value.state["branch_created"] is True
    assert raised.value.state["operation_phase"] == "pull_request_create"
    assert raised.value.state["remote_state_verified"] is False
    assert raised.value.state["branch"].startswith("publish/1.2.3-")
    assert len(raised.value.state["commit_sha"]) == 40


def test_created_pr_identity_failure_preserves_created_pr_state(tmp_path: Path) -> None:
    class MismatchedCreatedPullRequestRunner(FakeGitHubRunner):
        def __call__(self, command: Sequence[str], cwd: Path) -> CommandResult:
            argv = tuple(command)
            if argv[:3] == ("gh", "pr", "list") and self.pull_requests:
                mismatched = [dict(request) for request in self.pull_requests]
                mismatched[0]["headRefOid"] = "f" * 40
                self.calls.append((argv, cwd))
                return CommandResult(returncode=0, stdout=json.dumps(mismatched))
            return super().__call__(command, cwd)

    project = _project(tmp_path)
    runner = MismatchedCreatedPullRequestRunner(tmp_path / "github/demo.git")
    _publish(project, runner)
    (project / "src/main/java/example/Demo.java").write_text(
        "second",
        encoding="utf-8",
    )

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "pull_request_identity_mismatch"
    assert raised.value.state["pull_request_created"] is True
    assert raised.value.state["pull_request_url"] == (
        "https://github.com/allenzhu/demo/pull/17"
    )
    assert raised.value.state["operation_phase"] == "pull_request_identity_verification"
    assert raised.value.state["remote_state_verified"] is False


def test_source_revalidation_error_preserves_completed_remote_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = GitHubPublishResult(
        repository_url="https://github.com/allenzhu/demo",
        branch="publish/1.2.3-abc123abc123",
        commit_sha="a" * 40,
        pull_request_url="https://github.com/allenzhu/demo/pull/17",
        repository_created=False,
        branch_created=True,
        pull_request_created=True,
        pending_approval=True,
        no_changes=False,
        main_fingerprint="b" * 64,
        visibility="private",
    )

    def fail_fingerprint(_: Path, __: str) -> str:
        raise GitHubPublishError("source_project_changed", "source became unreadable")

    monkeypatch.setattr(github_publish, "_fingerprint", fail_fingerprint)

    with pytest.raises(GitHubPublishError) as raised:
        _verify_source_unchanged(result, tmp_path, "c" * 64)

    assert raised.value.code == "source_project_changed"
    assert raised.value.state["repository_url"] == result.repository_url
    assert raised.value.state["branch"] == result.branch
    assert raised.value.state["commit_sha"] == result.commit_sha
    assert raised.value.state["pull_request_url"] == result.pull_request_url
    assert raised.value.state["operation_phase"] == "source_revalidation"


def test_same_named_pull_request_from_fork_is_rejected(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")
    _publish(project, runner)
    (project / "src/main/java/example/Demo.java").write_text(
        "second",
        encoding="utf-8",
    )
    fingerprint = fingerprint_project(project)
    branch = f"publish/1.2.3-{fingerprint[:12]}"
    runner.pull_requests = [
        {
            "url": "https://github.com/allenzhu/demo/pull/99",
            "state": "OPEN",
            "mergedAt": None,
            "headRepositoryOwner": {"login": "attacker"},
            "headRepository": {"name": "demo"},
            "headRefName": branch,
            "headRefOid": "d" * 40,
            "baseRefName": "main",
            "isCrossRepository": True,
        }
    ]
    runner.calls.clear()

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "pull_request_identity_mismatch"
    assert raised.value.state["repository_url"] == "https://github.com/allenzhu/demo"
    assert raised.value.state["pull_request_url"] == (
        "https://github.com/allenzhu/demo/pull/99"
    )
    assert raised.value.state["visibility"] == "private"
    assert not any(call[:2] == ("git", "push") for call, _ in runner.calls)


def test_closed_unmerged_pr_is_a_classified_non_destructive_error(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")
    _publish(project, runner)
    (project / "src/main/java/example/Demo.java").write_text("second", encoding="utf-8")
    _publish(project, runner)
    runner.pull_requests[0]["state"] = "CLOSED"
    runner.calls.clear()

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "closed_pull_request"
    assert raised.value.state["repository_url"] == "https://github.com/allenzhu/demo"
    assert raised.value.state["pull_request_url"] == (
        "https://github.com/allenzhu/demo/pull/17"
    )
    assert raised.value.state["operation_phase"] == "pull_request_history"
    assert not any(call[:2] == ("git", "push") for call, _ in runner.calls)
    push_calls = [call for call, _ in runner.calls if call[:2] == ("git", "push")]
    assert all("--force" not in call and "-f" not in call for call in push_calls)
    assert all(not any(argument.startswith("+") for argument in call) for call in push_calls)
    all_arguments = [argument for call, _ in runner.calls for argument in call]
    assert "--delete" not in all_arguments


def test_repository_probe_only_treats_explicit_404_as_missing(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git", probe_status=403)

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "repository_probe_failed"
    assert not runner.remote.exists()
    assert not any(call[:3] == ("gh", "repo", "create") for call, _ in runner.calls)


def test_repository_redirect_or_transfer_is_rejected_before_write(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")
    _publish(project, runner)
    runner.repository_full_name = "different-owner/renamed-demo"
    runner.calls.clear()

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "repository_identity_mismatch"
    assert not any(call[:3] == ("gh", "repo", "clone") for call, _ in runner.calls)
    assert not any(call[:2] == ("git", "push") for call, _ in runner.calls)
    assert not any(call[:3] == ("gh", "pr", "create") for call, _ in runner.calls)


def test_collaborator_can_verify_matching_main_without_remote_write(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")
    first = _publish(project, runner)
    runner.authenticated_login = "collaborator"
    runner.calls.clear()

    result = _publish(project, runner)

    assert result.repository_url == "https://github.com/allenzhu/demo"
    assert result.commit_sha == first.commit_sha
    assert result.no_changes is True
    assert not any(call[:2] == ("git", "push") for call, _ in runner.calls)
    assert not any(call[:3] == ("gh", "repo", "create") for call, _ in runner.calls)
    assert not any(call[:3] == ("gh", "pr", "create") for call, _ in runner.calls)


@pytest.mark.parametrize("create_status", [403, 422])
def test_collaborator_repository_creation_denied_stops_without_changing_target(
    tmp_path: Path,
    create_status: int,
) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(
        tmp_path / "github/demo.git",
        authenticated_login="collaborator",
        repository_create_status=create_status,
    )

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "repository_create_failed"
    assert raised.value.state["repository_url"] == "https://github.com/allenzhu/demo"
    assert raised.value.state["operation_phase"] == "repository_create"
    create_calls = [call for call, _ in runner.calls if call[:3] == ("gh", "repo", "create")]
    assert create_calls == [
        ("gh", "repo", "create", "allenzhu/demo", "--private"),
    ]
    assert not runner.remote.exists()
    assert not any(call[:2] == ("git", "push") for call, _ in runner.calls)
    assert not any(call[:3] == ("gh", "pr", "create") for call, _ in runner.calls)


def test_collaborator_push_denied_preserves_main_and_does_not_create_pr(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")
    first = _publish(project, runner)
    (project / "src/main/java/example/Demo.java").write_text("second", encoding="utf-8")
    runner.authenticated_login = "collaborator"
    runner.push_succeeds = False
    runner.calls.clear()

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "branch_push_failed"
    main_commit = runner._direct(
        ("git", "--git-dir", str(runner.remote), "rev-parse", "main"),
        tmp_path,
    ).stdout.strip()
    assert main_commit == first.commit_sha
    assert _direct_git_ref_missing(runner.remote, _publish_branch("1.2.3", fingerprint_project(project)))
    assert not any(call[:3] == ("gh", "repo", "create") for call, _ in runner.calls)
    assert not any(call[:3] == ("gh", "pr", "create") for call, _ in runner.calls)


def test_authentication_failure_stops_before_remote_write(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(
        tmp_path / "github/demo.git",
        authentication_succeeds=False,
    )

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "authentication_failed"
    assert [call for call, _ in runner.calls] == [
        ("gh", "auth", "status", "--hostname", "github.com"),
    ]
    assert not runner.remote.exists()


def test_non_default_owner_is_rejected_before_any_command(tmp_path: Path) -> None:
    project = _project(tmp_path)
    runner = FakeGitHubRunner(
        tmp_path / "github/demo.git",
        authenticated_login="someone-else",
    )

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner, owner="someone-else")

    assert raised.value.code == "invalid_input"
    assert runner.calls == []
    assert not runner.remote.exists()


def test_git_metadata_pointer_is_rejected_before_any_command(tmp_path: Path) -> None:
    project = _project(tmp_path)
    external_git_dir = tmp_path / "external.git"
    external_git_dir.mkdir()
    marker = external_git_dir / "marker"
    marker.write_text("unchanged\n", encoding="utf-8")
    (project / ".git").write_text(f"gitdir: {external_git_dir}\n", encoding="utf-8")
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "unsafe_project"
    assert runner.calls == []
    assert marker.read_text(encoding="utf-8") == "unchanged\n"


def test_non_git_roundtrippable_mode_is_rejected_before_any_command(tmp_path: Path) -> None:
    project = _project(tmp_path)
    (project / "pom.xml").chmod(0o600)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")

    with pytest.raises(GitHubPublishError) as raised:
        _publish(project, runner)

    assert raised.value.code == "unsafe_project"
    assert runner.calls == []
    assert not runner.remote.exists()


def test_subprocess_runner_forces_github_dot_com_host(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_environment: dict[str, str] = {}

    def fake_run(command, **kwargs):
        captured_environment.update(kwargs["env"])
        return subprocess.CompletedProcess(command, 0, "", "")

    monkeypatch.setenv("GH_HOST", "github.enterprise.example")
    monkeypatch.setenv("GH_DEBUG", "api")
    monkeypatch.setenv("GIT_TRACE_CURL", "1")
    monkeypatch.setenv("GIT_CURL_VERBOSE", "1")
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "outside.git"))
    monkeypatch.setenv("GIT_WORK_TREE", str(tmp_path / "outside-worktree"))
    monkeypatch.setenv("GIT_INDEX_FILE", str(tmp_path / "outside.index"))
    monkeypatch.setenv("GIT_OBJECT_DIRECTORY", str(tmp_path / "outside-objects"))
    monkeypatch.setenv("GIT_COMMON_DIR", str(tmp_path / "outside-common"))
    monkeypatch.setenv("GIT_NAMESPACE", "outside")
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "core.hooksPath")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", str(tmp_path / "hooks"))
    monkeypatch.setenv("GIT_SSH", str(tmp_path / "fake-ssh"))
    monkeypatch.setenv("GIT_SSH_COMMAND", "ssh -o ProxyCommand=false")
    monkeypatch.setenv("GIT_SSH_VARIANT", "ssh")
    monkeypatch.setenv("GIT_EXEC_PATH", str(tmp_path / "git-exec"))
    monkeypatch.setenv("GIT_SSL_NO_VERIFY", "1")
    monkeypatch.setenv("GIT_TEMPLATE_DIR", str(tmp_path / "git-template"))
    monkeypatch.setenv("GIT_ASKPASS", str(tmp_path / "askpass"))
    monkeypatch.setenv("SSH_ASKPASS", str(tmp_path / "ssh-askpass"))
    monkeypatch.setattr(subprocess, "run", fake_run)

    result = SubprocessCommandRunner()(("gh", "api", "user"), tmp_path)

    assert result.returncode == 0
    assert captured_environment["GH_HOST"] == "github.com"
    assert captured_environment["GH_PROMPT_DISABLED"] == "1"
    assert captured_environment["GIT_TERMINAL_PROMPT"] == "0"
    assert captured_environment["GIT_ATTR_NOSYSTEM"] == "1"
    assert captured_environment["GIT_CONFIG_GLOBAL"] == os.devnull
    assert captured_environment["GIT_CONFIG_SYSTEM"] == os.devnull
    assert captured_environment["GIT_CONFIG_NOSYSTEM"] == "1"
    assert "GH_DEBUG" not in captured_environment
    assert "GIT_TRACE_CURL" not in captured_environment
    assert "GIT_CURL_VERBOSE" not in captured_environment
    assert "GIT_DIR" not in captured_environment
    assert "GIT_WORK_TREE" not in captured_environment
    assert "GIT_INDEX_FILE" not in captured_environment
    assert "GIT_OBJECT_DIRECTORY" not in captured_environment
    assert "GIT_COMMON_DIR" not in captured_environment
    assert "GIT_NAMESPACE" not in captured_environment
    assert captured_environment["GIT_CONFIG_COUNT"] == "2"
    assert captured_environment["GIT_CONFIG_KEY_0"] == (
        "credential.https://github.com.helper"
    )
    assert captured_environment["GIT_CONFIG_VALUE_0"] == ""
    assert captured_environment["GIT_CONFIG_KEY_1"] == (
        "credential.https://github.com.helper"
    )
    assert captured_environment["GIT_CONFIG_VALUE_1"] == "!gh auth git-credential"
    assert "GIT_SSH" not in captured_environment
    assert "GIT_SSH_COMMAND" not in captured_environment
    assert "GIT_SSH_VARIANT" not in captured_environment
    assert "GIT_EXEC_PATH" not in captured_environment
    assert "GIT_SSL_NO_VERIFY" not in captured_environment
    assert "GIT_TEMPLATE_DIR" not in captured_environment
    assert "GIT_ASKPASS" not in captured_environment
    assert "SSH_ASKPASS" not in captured_environment


@pytest.mark.parametrize(
    "rewrite_key",
    (
        "url.https://mirror.example/.insteadOf",
        "url.ssh://git@mirror.example/.pushInsteadOf",
    ),
)
def test_origin_validation_rejects_git_url_rewrites(
    tmp_path: Path,
    rewrite_key: str,
) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    subprocess.run(("git", "init"), cwd=checkout, check=True, capture_output=True)
    subprocess.run(
        ("git", "remote", "add", "origin", "https://github.com/allenzhu/demo.git"),
        cwd=checkout,
        check=True,
        capture_output=True,
    )
    subprocess.run(
        ("git", "config", "--local", rewrite_key, "https://github.com/"),
        cwd=checkout,
        check=True,
        capture_output=True,
    )

    with pytest.raises(GitHubPublishError) as raised:
        _verify_origin_repository(
            SubprocessCommandRunner(),
            checkout,
            "allenzhu/demo",
        )

    assert raised.value.code == "repository_identity_mismatch"


def test_clone_preflight_rejects_insteadof_before_network_access(tmp_path: Path) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    subprocess.run(("git", "init"), cwd=checkout, check=True, capture_output=True)
    subprocess.run(
        (
            "git",
            "config",
            "--local",
            "url.https://mirror.example/.insteadOf",
            "https://github.com/",
        ),
        cwd=checkout,
        check=True,
        capture_output=True,
    )

    with pytest.raises(GitHubPublishError) as raised:
        _verify_repository_url_expansion(
            SubprocessCommandRunner(),
            checkout,
            "https://github.com/allenzhu/demo.git",
        )

    assert raised.value.code == "repository_identity_mismatch"


def test_origin_validation_rejects_ssh_even_for_expected_repository(tmp_path: Path) -> None:
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    subprocess.run(("git", "init"), cwd=checkout, check=True, capture_output=True)
    subprocess.run(
        ("git", "remote", "add", "origin", "git@github.com:allenzhu/demo.git"),
        cwd=checkout,
        check=True,
        capture_output=True,
    )

    with pytest.raises(GitHubPublishError) as raised:
        _verify_origin_repository(
            SubprocessCommandRunner(),
            checkout,
            "allenzhu/demo",
        )

    assert raised.value.code == "repository_identity_mismatch"


def test_command_output_redacts_credentials_and_authorization_headers() -> None:
    secret = "ghp_abcdefghijklmnopqrstuvwxyz123456"
    output = (
        f"> Authorization: Bearer {secret}\n"
        f"fatal: https://user:{secret}@github.com/allenzhu/demo\n"
        f"request?access_token={secret}"
    )

    redacted = _redact_sensitive_output(output)

    assert secret not in redacted
    assert "Authorization: <redacted>" in redacted
    assert "https://<redacted>@github.com" in redacted
    assert "access_token=<redacted>" in redacted


def test_symlink_is_rejected_before_any_command_runs(tmp_path: Path) -> None:
    project = _project(tmp_path)
    project_fingerprint = fingerprint_project(project)
    outside = tmp_path / "outside.txt"
    outside.write_text("secret\n", encoding="utf-8")
    (project / "linked.txt").symlink_to(outside)
    runner = FakeGitHubRunner(tmp_path / "github/demo.git")

    with pytest.raises(GitHubPublishError) as raised:
        publish_project_to_github(
            project,
            "demo",
            "1.2.3",
            project_fingerprint,
            runner=runner,
        )

    assert raised.value.code == "unsafe_project"
    assert runner.calls == []
