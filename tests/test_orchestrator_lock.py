from __future__ import annotations

import importlib.util
import json
import multiprocessing
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest


REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
LOCK_SCRIPT = REPOSITORY_ROOT / "skills/connector-orchestrator/scripts/orchestration_lock.py"
TEST_LOCK_ROOT_ENV = "_CONNECTOR_ORCHESTRATOR_TEST_LOCK_ROOT"


@pytest.fixture(autouse=True)
def _isolated_repository_lock_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    lock_root = tmp_path / "repository-locks"
    monkeypatch.setenv(TEST_LOCK_ROOT_ENV, str(lock_root))
    return lock_root


def _run(*arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(LOCK_SCRIPT), *arguments],
        cwd=REPOSITORY_ROOT,
        check=False,
        capture_output=True,
        text=True,
    )


def _load_lock_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("orchestration_lock_under_test", LOCK_SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _create_work_item(
    work_root: Path,
    work_item_id: str = "demo-abc123",
    connector_name: str = "Demo Connector",
    normalized_name: str = "demo-connector",
    source_sha256: str = "a" * 64,
) -> None:
    work_item_dir = work_root / work_item_id
    work_item_dir.mkdir(parents=True)
    (work_item_dir / "work-item.yaml").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "work_item_id": work_item_id,
                "connector": {
                    "name": connector_name,
                    "normalized_name": normalized_name,
                    "version": "1.0.0",
                },
                "source": {"references": [], "sha256": source_sha256},
            },
            ensure_ascii=False,
        )
        + "\n",
        encoding="utf-8",
    )


def _lease_artifacts(work_root: Path) -> list[Path]:
    lock_root = work_root / ".locks"
    if not lock_root.exists():
        return []
    return [path for path in lock_root.iterdir() if not path.name.endswith(".guard")]


def test_acquire_init_requires_connector_name(tmp_path: Path) -> None:
    completed = _run(
        "acquire-init",
        "--work-root",
        str(tmp_path / "work-items"),
        "--run-id",
        "run-one",
    )

    assert completed.returncode == 2
    assert "--connector-name" in completed.stderr


def test_repository_lock_root_defaults_to_checkout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_lock_module()
    checkout_root = tmp_path / "checkout"
    work_root = tmp_path / "custom-items"
    monkeypatch.delenv(TEST_LOCK_ROOT_ENV)
    monkeypatch.setattr(module, "REPOSITORY_ROOT", checkout_root)

    code, payload = module.acquire_init(work_root, "Demo Connector", "default-root-run")

    expected_lock_root = checkout_root / "work-items" / ".locks"
    assert code == 0
    assert Path(payload["lock_path"]).parent == expected_lock_root
    assert module.release_init(
        work_root,
        "Demo Connector",
        "default-root-run",
        payload["token"],
    )[0] == 0


def test_test_lock_root_override_is_rejected_outside_pytest_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = _load_lock_module()
    monkeypatch.delenv("PYTEST_CURRENT_TEST")

    with pytest.raises(ValueError, match="仅供测试使用"):
        module._repository_lock_root(create=True)


def test_init_lease_is_connector_scoped_scriptable_and_owner_protected(
    tmp_path: Path,
    _isolated_repository_lock_root: Path,
) -> None:
    work_root = tmp_path / "work-items"
    connector_name = "Demo Connector"

    first = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
        "--run-id",
        "run-one",
    )
    assert first.returncode == 0, first.stderr or first.stdout
    first_payload = json.loads(first.stdout)
    assert first_payload["status"] == "ACQUIRED"
    assert first_payload["lease_scope"] == "connector"
    assert first_payload["connector_key"] == "demo-connector"
    assert Path(first_payload["lock_path"]).parent == _isolated_repository_lock_root
    assert first_payload["work_root"] == str(work_root)
    assert first_payload["run_id"] == "run-one"
    assert first_payload["token"]

    inspected = _run(
        "inspect-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
    )
    assert inspected.returncode == 0, inspected.stderr or inspected.stdout
    inspected_payload = json.loads(inspected.stdout)
    assert inspected_payload["status"] == "LOCKED"
    assert inspected_payload["lease_scope"] == "connector"
    assert inspected_payload["connector_key"] == "demo-connector"
    assert inspected_payload["lock_path"] == first_payload["lock_path"]
    assert inspected_payload["owner"]["run_id"] == "run-one"
    assert inspected_payload["owner"]["work_root"] == str(work_root)
    assert "token" not in inspected_payload["owner"]

    second = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
        "--run-id",
        "run-two",
    )
    assert second.returncode == 2
    second_payload = json.loads(second.stdout)
    assert second_payload["status"] == "LOCKED"
    assert second_payload["lease_scope"] == "connector"
    assert second_payload["connector_key"] == "demo-connector"
    assert second_payload["owner"]["run_id"] == "run-one"
    assert "token" not in second_payload["owner"]

    wrong_owner = _run(
        "release-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
        "--run-id",
        "run-one",
        "--token",
        "wrong-token",
    )
    assert wrong_owner.returncode == 2
    assert json.loads(wrong_owner.stdout)["status"] == "NOT_OWNER"

    released = _run(
        "release-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
        "--run-id",
        "run-one",
        "--token",
        first_payload["token"],
    )
    assert released.returncode == 0, released.stderr or released.stdout
    assert json.loads(released.stdout)["status"] == "RELEASED"
    final_state = _run(
        "inspect-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
    )
    assert json.loads(final_state.stdout)["status"] == "UNLOCKED"


def test_init_stale_break_requires_confirmation_and_matching_owner(tmp_path: Path) -> None:
    work_root = tmp_path / "work-items"
    connector_name = "Demo Connector"
    acquired = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
        "--run-id",
        "stale-run",
    )
    assert acquired.returncode == 0, acquired.stderr or acquired.stdout

    unconfirmed = _run(
        "break-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
        "--expected-run-id",
        "stale-run",
    )
    assert unconfirmed.returncode == 1
    assert json.loads(unconfirmed.stdout)["status"] == "CONFIRMATION_REQUIRED"

    wrong_owner = _run(
        "break-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
        "--expected-run-id",
        "different-run",
        "--confirm-stale",
    )
    assert wrong_owner.returncode == 2
    assert json.loads(wrong_owner.stdout)["status"] == "OWNER_CHANGED"

    broken = _run(
        "break-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        connector_name,
        "--expected-run-id",
        "stale-run",
        "--confirm-stale",
    )
    assert broken.returncode == 0, broken.stderr or broken.stdout
    assert json.loads(broken.stdout)["status"] == "BROKEN"


def test_init_lease_rejects_unsafe_identity_and_lock_root_symlink(tmp_path: Path) -> None:
    work_root = tmp_path / "work-items"
    invalid = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Demo Connector",
        "--run-id",
        "../escape",
    )
    assert invalid.returncode == 1
    assert json.loads(invalid.stdout)["status"] == "ERROR"
    assert _lease_artifacts(work_root) == []

    invalid_connector = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "___",
        "--run-id",
        "safe-run",
    )
    assert invalid_connector.returncode == 1
    assert json.loads(invalid_connector.stdout)["status"] == "ERROR"
    assert _lease_artifacts(work_root) == []

    work_root.mkdir(parents=True, exist_ok=True)
    outside = tmp_path / "outside-locks"
    outside.mkdir()
    (work_root / ".locks").symlink_to(outside, target_is_directory=True)
    redirected = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Demo Connector",
        "--run-id",
        "safe-run",
    )
    assert redirected.returncode == 1
    assert json.loads(redirected.stdout)["status"] == "ERROR"
    assert list(outside.iterdir()) == []


def test_repository_lock_root_rejects_symlink(
    tmp_path: Path,
    _isolated_repository_lock_root: Path,
) -> None:
    outside = tmp_path / "outside-repository-locks"
    outside.mkdir()
    _isolated_repository_lock_root.symlink_to(outside, target_is_directory=True)

    completed = _run(
        "acquire-init",
        "--work-root",
        str(tmp_path / "work-items"),
        "--connector-name",
        "Demo Connector",
        "--run-id",
        "safe-run",
    )

    assert completed.returncode == 1
    assert json.loads(completed.stdout)["status"] == "ERROR"
    assert list(outside.iterdir()) == []


def test_different_connector_init_leases_can_coexist(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    alpha_code, alpha = module.acquire_init(work_root, "Alpha Connector", "run-a")
    beta_code, beta = module.acquire_init(work_root, "Beta Connector", "run-b")

    assert alpha_code == beta_code == 0
    assert alpha["lease_scope"] == beta["lease_scope"] == "connector"
    assert alpha["connector_key"] == "alpha-connector"
    assert beta["connector_key"] == "beta-connector"
    assert alpha["lock_path"] != beta["lock_path"]
    assert module.inspect_init(work_root, "Alpha Connector")[1]["status"] == "LOCKED"
    assert module.inspect_init(work_root, "Beta Connector")[1]["status"] == "LOCKED"
    assert module.release_init(work_root, "Alpha Connector", "run-a", alpha["token"])[0] == 0
    assert module.release_init(work_root, "Beta Connector", "run-b", beta["token"])[0] == 0


def test_different_connector_work_item_leases_can_coexist(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    _create_work_item(work_root, "alpha-aaa111", "Alpha Connector", "alpha-connector")
    _create_work_item(work_root, "beta-bbb222", "Beta Connector", "beta-connector")

    alpha_code, alpha = module.acquire(work_root, "alpha-aaa111", "run-a")
    beta_code, beta = module.acquire(work_root, "beta-bbb222", "run-b")

    assert alpha_code == beta_code == 0
    assert alpha["connector_key"] == "alpha-connector"
    assert beta["connector_key"] == "beta-connector"
    assert alpha["lock_path"] != beta["lock_path"]
    assert module.release(work_root, "alpha-aaa111", "run-a", alpha["token"])[0] == 0
    assert module.release(work_root, "beta-bbb222", "run-b", beta["token"])[0] == 0


def test_different_connector_init_and_work_item_leases_can_coexist(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    _create_work_item(work_root, "beta-bbb222", "Beta Connector", "beta-connector")

    init_code, init_payload = module.acquire_init(work_root, "Alpha Connector", "run-a")
    work_code, work_payload = module.acquire(work_root, "beta-bbb222", "run-b")

    assert init_code == work_code == 0
    assert init_payload["connector_key"] == "alpha-connector"
    assert work_payload["connector_key"] == "beta-connector"
    assert module.release_init(
        work_root, "Alpha Connector", "run-a", init_payload["token"]
    )[0] == 0
    assert module.release(
        work_root, "beta-bbb222", "run-b", work_payload["token"]
    )[0] == 0


def test_different_connectors_can_coexist_across_work_roots(tmp_path: Path) -> None:
    module = _load_lock_module()
    alpha_root = tmp_path / "alpha-items"
    beta_root = tmp_path / "beta-items"
    _create_work_item(beta_root, "beta-bbb222", "Beta Connector", "beta-connector")

    alpha_code, alpha = module.acquire_init(alpha_root, "Alpha Connector", "run-a")
    beta_code, beta = module.acquire(beta_root, "beta-bbb222", "run-b")

    assert alpha_code == beta_code == 0
    assert alpha["connector_key"] == "alpha-connector"
    assert beta["connector_key"] == "beta-connector"
    assert alpha["lock_path"] != beta["lock_path"]
    assert module.release_init(
        alpha_root,
        "Alpha Connector",
        "run-a",
        alpha["token"],
    )[0] == 0
    assert module.release(
        beta_root,
        "beta-bbb222",
        "run-b",
        beta["token"],
    )[0] == 0


@pytest.mark.parametrize("first_entry", ["init", "work-item"])
def test_same_connector_conflicts_across_work_roots(
    tmp_path: Path,
    first_entry: str,
) -> None:
    module = _load_lock_module()
    first_root = tmp_path / "first-items"
    second_root = tmp_path / "second-items"
    work_item_id = "demo-abc123"
    _create_work_item(first_root, work_item_id)

    if first_entry == "init":
        first_code, first = module.acquire_init(
            second_root,
            "Demo Connector",
            "run-a",
        )
        second_code, second = module.acquire(first_root, work_item_id, "run-b")
    else:
        first_code, first = module.acquire(first_root, work_item_id, "run-a")
        second_code, second = module.acquire_init(
            second_root,
            "Demo Connector",
            "run-b",
        )

    assert first_code == 0
    assert second_code == 2
    assert first["connector_key"] == second["connector_key"] == "demo-connector"
    assert first["lock_path"] == second["lock_path"]
    assert second["owner"]["run_id"] == "run-a"
    assert second["owner"]["work_root"] == str(
        second_root if first_entry == "init" else first_root
    )
    assert not list(first_root.glob(".locks/*orchestrator-connector.lease"))
    assert not list(second_root.glob(".locks/*orchestrator-connector.lease"))

    if first_entry == "init":
        cleanup = module.release_init(
            second_root,
            "Demo Connector",
            "run-a",
            first["token"],
        )
    else:
        cleanup = module.release(
            first_root,
            work_item_id,
            "run-a",
            first["token"],
        )
    assert cleanup[0] == 0


def test_same_connector_work_items_conflict_across_work_roots(tmp_path: Path) -> None:
    module = _load_lock_module()
    first_root = tmp_path / "first-items"
    second_root = tmp_path / "second-items"
    _create_work_item(first_root, "first-work-item")
    _create_work_item(
        second_root,
        "second-work-item",
        source_sha256="b" * 64,
    )

    first_code, first = module.acquire(first_root, "first-work-item", "run-a")
    second_code, second = module.acquire(second_root, "second-work-item", "run-b")

    assert first_code == 0
    assert second_code == 2
    assert first["lock_path"] == second["lock_path"]
    assert second["owner"]["run_id"] == "run-a"
    assert module.release(
        first_root,
        "first-work-item",
        "run-a",
        first["token"],
    )[0] == 0


@pytest.mark.parametrize("first_entry", ["init", "work-item"])
def test_same_connector_init_and_work_item_entries_conflict(
    tmp_path: Path,
    first_entry: str,
) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    work_item_id = "demo-abc123"
    _create_work_item(work_root, work_item_id)

    if first_entry == "init":
        first_code, first = module.acquire_init(work_root, "Demo Connector", "run-a")
        second_code, second = module.acquire(work_root, work_item_id, "run-b")
    else:
        first_code, first = module.acquire(work_root, work_item_id, "run-a")
        second_code, second = module.acquire_init(work_root, "Demo Connector", "run-b")

    assert first_code == 0
    assert second_code == 2
    assert second["status"] == "LOCKED"
    assert second["lease_scope"] == "connector"
    assert second["connector_key"] == "demo-connector"
    assert second["owner"]["run_id"] == "run-a"
    assert "token" not in second["owner"]

    if first_entry == "init":
        cleanup = module.release_init(
            work_root, "Demo Connector", "run-a", first["token"]
        )
    else:
        cleanup = module.release(work_root, work_item_id, "run-a", first["token"])
    assert cleanup[0] == 0


def test_same_connector_different_work_items_conflict(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    _create_work_item(work_root, "first-work-item")
    _create_work_item(
        work_root,
        "second-work-item",
        source_sha256="b" * 64,
    )

    first_code, first = module.acquire(work_root, "first-work-item", "run-a")
    second_code, second = module.acquire(work_root, "second-work-item", "run-b")

    assert first_code == 0
    assert second_code == 2
    assert first["connector_key"] == second["connector_key"] == "demo-connector"
    assert first["lock_path"] == second["lock_path"]
    assert second["owner"]["run_id"] == "run-a"
    assert module.release(work_root, "first-work-item", "run-a", first["token"])[0] == 0


def test_normalized_connector_names_share_one_lease(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"

    first_code, first = module.acquire_init(work_root, "Demo Connector", "run-a")
    second_code, second = module.acquire_init(work_root, "  DEMO_connector  ", "run-b")

    assert first_code == 0
    assert second_code == 2
    assert first["connector_key"] == second["connector_key"] == "demo-connector"
    assert first["lock_path"] == second["lock_path"]
    assert module.inspect_init(work_root, "demo-connector")[1]["owner"]["run_id"] == "run-a"
    assert module.release_init(
        work_root, "demo.connector", "run-a", first["token"]
    )[0] == 0


def test_same_run_does_not_reacquire_connector_lease_after_init(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    work_item_id = "demo-abc123"
    _create_work_item(work_root, work_item_id)

    init_code, init_payload = module.acquire_init(work_root, "Demo Connector", "same-run")
    work_code, work_payload = module.acquire(work_root, work_item_id, "same-run")

    assert init_code == 0
    assert work_code == 2
    assert work_payload["status"] == "LOCKED"
    assert work_payload["owner"]["run_id"] == "same-run"
    assert module.release_init(
        work_root, "Demo Connector", "same-run", init_payload["token"]
    )[0] == 0


def test_legacy_work_item_lease_only_blocks_its_connector(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    alpha_work_item = "legacy-alpha-aaa111"
    alpha_sibling = "current-alpha-ccc333"
    _create_work_item(
        work_root,
        alpha_work_item,
        "Alpha Connector",
        "alpha-connector",
    )
    _create_work_item(
        work_root,
        alpha_sibling,
        "Alpha Connector",
        "alpha-connector",
        source_sha256="c" * 64,
    )
    _create_work_item(
        work_root,
        "current-beta-bbb222",
        "Beta Connector",
        "beta-connector",
        source_sha256="b" * 64,
    )
    lock_root = work_root / ".locks"
    lock_root.mkdir()
    legacy_token = "legacy-work-token"
    legacy_lock = lock_root / f"{alpha_work_item}.orchestrator.lock"
    legacy_lock.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "work_item_id": alpha_work_item,
                "run_id": "legacy-alpha-run",
                "acquired_at": "2026-10-01T00:00:00+00:00",
                "token": legacy_token,
            }
        ),
        encoding="utf-8",
    )

    inspected_init_code, inspected_init = module.inspect_init(
        work_root,
        "Alpha Connector",
    )
    inspected_work_code, inspected_work = module.inspect_lease(
        work_root,
        alpha_sibling,
    )
    beta_inspect_code, beta_inspect = module.inspect_init(
        work_root,
        "Beta Connector",
    )
    blocked_code, blocked = module.acquire_init(
        work_root,
        "Alpha Connector",
        "new-alpha-run",
    )
    beta_code, beta = module.acquire_init(
        work_root,
        "Beta Connector",
        "new-beta-run",
    )

    assert inspected_init_code == 0
    assert inspected_init["status"] == "LOCKED"
    assert inspected_init["blocking_legacy_leases"][0]["work_item_id"] == alpha_work_item
    assert inspected_work_code == 0
    assert inspected_work["status"] == "LOCKED"
    assert inspected_work["work_item_id"] == alpha_sibling
    assert inspected_work["blocking_legacy_leases"][0]["work_item_id"] == alpha_work_item
    assert beta_inspect_code == 0
    assert beta_inspect["status"] == "UNLOCKED"
    assert blocked_code == 2
    assert blocked["status"] == "LOCKED"
    assert blocked["connector_key"] == "alpha-connector"
    assert blocked["blocking_legacy_leases"][0]["work_item_id"] == alpha_work_item
    assert blocked["blocking_legacy_leases"][0]["owner"]["run_id"] == "legacy-alpha-run"
    assert "token" not in blocked["blocking_legacy_leases"][0]["owner"]
    assert beta_code == 0
    assert beta["connector_key"] == "beta-connector"
    assert module.release_init(
        work_root,
        "Beta Connector",
        "new-beta-run",
        beta["token"],
    )[0] == 0
    release_code, released = module.release(
        work_root,
        alpha_work_item,
        "legacy-alpha-run",
        legacy_token,
    )
    assert release_code == 0
    assert released["legacy_scope"] == "work-item"
    assert not legacy_lock.exists()


@pytest.mark.parametrize("command", ["release", "break"])
def test_named_work_item_cleanup_does_not_remove_legacy_lease(
    tmp_path: Path,
    command: str,
) -> None:
    work_root = tmp_path / "work-items"
    work_item_id = "legacy-work-item"
    _create_work_item(work_root, work_item_id)
    lock_root = work_root / ".locks"
    lock_root.mkdir(parents=True)
    legacy_lock = lock_root / f"{work_item_id}.orchestrator.lock"
    legacy_lock.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "work_item_id": work_item_id,
                "run_id": "legacy-run",
                "acquired_at": "2026-10-01T00:00:00+00:00",
                "token": "legacy-token",
            }
        ),
        encoding="utf-8",
    )

    arguments = [
        command,
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_id,
        "--connector-name",
        "demo-connector",
    ]
    if command == "release":
        arguments.extend(["--run-id", "legacy-run", "--token", "legacy-token"])
    else:
        arguments.extend(
            ["--expected-run-id", "legacy-run", "--confirm-stale"]
        )

    named_cleanup = _run(*arguments)

    assert named_cleanup.returncode == 1
    assert json.loads(named_cleanup.stdout)["status"] == "ERROR"
    assert legacy_lock.exists()
    assert _run(
        "release",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_id,
        "--run-id",
        "legacy-run",
        "--token",
        "legacy-token",
    ).returncode == 0


def test_legacy_global_init_lease_blocks_other_runs_and_can_be_released(
    tmp_path: Path,
) -> None:
    work_root = tmp_path / "work-items"
    work_item_id = "legacy-created-work-item"
    _create_work_item(
        work_root,
        work_item_id,
        "Legacy Connector",
        "legacy-connector",
    )
    lock_root = work_root / ".locks"
    lock_root.mkdir(parents=True)
    legacy_token = "legacy-init-token"
    legacy_lock = lock_root / "orchestrator-init.lease"
    legacy_lock.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "lease_scope": "init",
                "run_id": "legacy-init-run",
                "acquired_at": "2026-10-01T00:00:00+00:00",
                "token": legacy_token,
            }
        ),
        encoding="utf-8",
    )

    inspected = _run(
        "inspect-init",
        "--work-root",
        str(work_root),
    )
    assert inspected.returncode == 0, inspected.stderr or inspected.stdout
    inspected_payload = json.loads(inspected.stdout)
    assert inspected_payload["status"] == "LOCKED"
    assert inspected_payload["lease_scope"] == "init"
    assert inspected_payload["legacy_scope"] == "init"
    assert inspected_payload["owner"]["run_id"] == "legacy-init-run"
    assert "connector_key" not in inspected_payload
    assert "token" not in inspected_payload["owner"]

    named_inspection = _run(
        "inspect-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Different Connector",
    )
    assert named_inspection.returncode == 0, named_inspection.stderr or named_inspection.stdout
    named_inspection_payload = json.loads(named_inspection.stdout)
    assert named_inspection_payload["status"] == "LOCKED"
    assert named_inspection_payload["connector_key"] == "different-connector"
    assert named_inspection_payload["blocking_legacy_lease"]["legacy_scope"] == "init"
    assert named_inspection_payload["blocking_legacy_lease"]["owner"]["run_id"] == (
        "legacy-init-run"
    )

    named_release = _run(
        "release-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Different Connector",
        "--run-id",
        "legacy-init-run",
        "--token",
        legacy_token,
    )
    assert named_release.returncode == 1
    assert json.loads(named_release.stdout)["status"] == "ERROR"
    assert legacy_lock.exists()

    named_break = _run(
        "break-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Different Connector",
        "--expected-run-id",
        "legacy-init-run",
        "--confirm-stale",
    )
    assert named_break.returncode == 1
    assert json.loads(named_break.stdout)["status"] == "ERROR"
    assert legacy_lock.exists()

    unconfirmed_break = _run(
        "break-init",
        "--work-root",
        str(work_root),
        "--expected-run-id",
        "legacy-init-run",
    )
    assert unconfirmed_break.returncode == 1
    assert json.loads(unconfirmed_break.stdout)["status"] == "CONFIRMATION_REQUIRED"

    blocked = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Different Connector",
        "--run-id",
        "new-run",
    )
    assert blocked.returncode == 2
    blocked_payload = json.loads(blocked.stdout)
    assert blocked_payload["status"] == "LOCKED"
    assert blocked_payload["blocking_legacy_lease"]["legacy_scope"] == "init"
    assert blocked_payload["blocking_legacy_lease"]["owner"]["run_id"] == "legacy-init-run"
    assert "token" not in blocked_payload["blocking_legacy_lease"]["owner"]

    work_acquired = _run(
        "acquire",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_id,
        "--run-id",
        "legacy-init-run",
    )
    assert work_acquired.returncode == 0, work_acquired.stderr or work_acquired.stdout
    work_payload = json.loads(work_acquired.stdout)
    assert work_payload["status"] == "ACQUIRED"
    assert work_payload["lease_scope"] == "connector"
    assert work_payload["connector_key"] == "legacy-connector"

    released = _run(
        "release-init",
        "--work-root",
        str(work_root),
        "--run-id",
        "legacy-init-run",
        "--token",
        legacy_token,
    )
    assert released.returncode == 0, released.stderr or released.stdout
    released_payload = json.loads(released.stdout)
    assert released_payload["status"] == "RELEASED"
    assert released_payload["legacy_scope"] == "init"
    assert not legacy_lock.exists()

    legacy_state = _run(
        "inspect-init",
        "--work-root",
        str(work_root),
    )
    assert legacy_state.returncode == 0
    assert json.loads(legacy_state.stdout)["status"] == "UNLOCKED"

    work_state = _run(
        "inspect",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_id,
    )
    assert work_state.returncode == 0
    assert json.loads(work_state.stdout)["status"] == "LOCKED"

    work_released = _run(
        "release",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_id,
        "--run-id",
        "legacy-init-run",
        "--token",
        work_payload["token"],
    )
    assert work_released.returncode == 0, work_released.stderr or work_released.stdout
    assert json.loads(work_released.stdout)["status"] == "RELEASED"
    assert not Path(work_payload["lock_path"]).exists()


@pytest.mark.parametrize("removal", ["break", "release"])
def test_legacy_orphan_work_item_lease_remains_manageable(
    tmp_path: Path,
    removal: str,
) -> None:
    work_root = tmp_path / "work-items"
    work_item_id = "missing-work-item"
    lock_root = work_root / ".locks"
    lock_root.mkdir(parents=True)
    token = "orphan-token"
    lock_path = lock_root / f"{work_item_id}.orchestrator.lock"
    lock_path.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "work_item_id": work_item_id,
                "run_id": "orphan-run",
                "acquired_at": "2026-10-01T00:00:00+00:00",
                "token": token,
            }
        ),
        encoding="utf-8",
    )
    assert not (work_root / work_item_id / "work-item.yaml").exists()

    inspected = _run(
        "inspect",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_id,
    )
    assert inspected.returncode == 0, inspected.stderr or inspected.stdout
    inspected_payload = json.loads(inspected.stdout)
    assert inspected_payload["status"] == "LOCKED"
    assert inspected_payload["lease_scope"] == "work-item"
    assert inspected_payload["legacy_scope"] == "work-item"
    assert inspected_payload["owner"]["run_id"] == "orphan-run"
    assert "connector_key" not in inspected_payload
    assert "token" not in inspected_payload["owner"]

    if removal == "break":
        completed = _run(
            "break",
            "--work-root",
            str(work_root),
            "--work-item",
            work_item_id,
            "--expected-run-id",
            "orphan-run",
            "--confirm-stale",
        )
        expected_status = "BROKEN"
    else:
        completed = _run(
            "release",
            "--work-root",
            str(work_root),
            "--work-item",
            work_item_id,
            "--run-id",
            "orphan-run",
            "--token",
            token,
        )
        expected_status = "RELEASED"

    assert completed.returncode == 0, completed.stderr or completed.stdout
    assert json.loads(completed.stdout)["status"] == expected_status
    assert not lock_path.exists()


@pytest.mark.parametrize("metadata_failure", ["deleted", "corrupt"])
def test_work_item_lease_can_be_released_with_connector_name_after_metadata_failure(
    tmp_path: Path,
    metadata_failure: str,
) -> None:
    work_root = tmp_path / "work-items"
    work_item_id = "fragile-work-item"
    _create_work_item(work_root, work_item_id)
    acquired = _run(
        "acquire",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_id,
        "--run-id",
        "metadata-failure-run",
    )
    assert acquired.returncode == 0, acquired.stderr or acquired.stdout
    acquired_payload = json.loads(acquired.stdout)
    work_item_path = work_root / work_item_id / "work-item.yaml"
    if metadata_failure == "deleted":
        work_item_path.unlink()
    else:
        work_item_path.write_text("connector: [\n", encoding="utf-8")

    released = _run(
        "release",
        "--work-root",
        str(work_root),
        "--work-item",
        work_item_id,
        "--connector-name",
        acquired_payload["connector_key"],
        "--run-id",
        "metadata-failure-run",
        "--token",
        acquired_payload["token"],
    )
    assert released.returncode == 0, released.stderr or released.stdout
    released_payload = json.loads(released.stdout)
    assert released_payload["status"] == "RELEASED"
    assert released_payload["connector_key"] == acquired_payload["connector_key"]
    assert not Path(acquired_payload["lock_path"]).exists()


def test_bad_lease_only_blocks_its_connector(tmp_path: Path) -> None:
    work_root = tmp_path / "work-items"
    lock_root = work_root / ".locks"
    lock_root.mkdir(parents=True)
    (lock_root / "core.lock").write_text("", encoding="utf-8")
    (lock_root / ".demo.orchestrator.lock.guard").write_text("", encoding="utf-8")
    (lock_root / ".demo.orchestrator.lock.temporary").write_text("", encoding="utf-8")

    acquired = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Alpha Connector",
        "--run-id",
        "run-one",
    )
    assert acquired.returncode == 0, acquired.stderr or acquired.stdout
    acquired_payload = json.loads(acquired.stdout)
    released = _run(
        "release-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Alpha Connector",
        "--run-id",
        "run-one",
        "--token",
        acquired_payload["token"],
    )
    assert released.returncode == 0, released.stderr or released.stdout

    alpha_lock = Path(acquired_payload["lock_path"])
    alpha_lock.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "lease_scope": "connector",
                "connector_key": "different",
                "run_id": "run-owner",
                "acquired_at": "2026-10-01T00:00:00+00:00",
                "token": "do-not-leak",
            }
        ),
        encoding="utf-8",
    )
    corrupt = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Alpha Connector",
        "--run-id",
        "run-two",
    )
    assert corrupt.returncode == 1
    assert json.loads(corrupt.stdout)["status"] == "ERROR"
    assert "do-not-leak" not in corrupt.stdout
    unrelated = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Beta Connector",
        "--run-id",
        "run-beta",
    )
    assert unrelated.returncode == 0, unrelated.stderr or unrelated.stdout
    unrelated_payload = json.loads(unrelated.stdout)
    assert _run(
        "release-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Beta Connector",
        "--run-id",
        "run-beta",
        "--token",
        unrelated_payload["token"],
    ).returncode == 0

    alpha_lock.unlink()
    outside = tmp_path / "outside-lease"
    outside.write_text("not a lease", encoding="utf-8")
    alpha_lock.symlink_to(outside)
    linked = _run(
        "acquire-init",
        "--work-root",
        str(work_root),
        "--connector-name",
        "Alpha Connector",
        "--run-id",
        "run-three",
    )
    assert linked.returncode == 1
    assert json.loads(linked.stdout)["status"] == "ERROR"
    assert outside.read_text(encoding="utf-8") == "not a lease"


def test_concurrent_same_connector_across_work_roots_has_exactly_one_winner(
    tmp_path: Path,
) -> None:
    module = _load_lock_module()
    work_roots = [tmp_path / "first-items", tmp_path / "second-items"]
    try:
        context = multiprocessing.get_context("fork")
    except ValueError:  # pragma: no cover - the supported host model is POSIX.
        pytest.skip("race test requires the POSIX fork start method")

    ready = context.Queue()
    start = context.Event()
    results = context.Queue()

    def acquire_connector(work_root: Path, run_id: str) -> None:
        ready.put(run_id)
        if not start.wait(5):
            raise TimeoutError("test did not start connector lease contenders")
        code, payload = module.acquire_init(work_root, "Race Connector", run_id)
        results.put((run_id, code, payload))

    contenders = [
        context.Process(target=acquire_connector, args=(work_roots[0], "race-one")),
        context.Process(target=acquire_connector, args=(work_roots[1], "race-two")),
    ]
    for contender in contenders:
        contender.start()
    try:
        assert {ready.get(timeout=5), ready.get(timeout=5)} == {"race-one", "race-two"}
        start.set()
        for contender in contenders:
            contender.join(5)
            assert contender.exitcode == 0

        outcomes = [results.get(timeout=1), results.get(timeout=1)]
        assert sorted(code for _, code, _ in outcomes) == [0, 2]
        winner_run, _, winner = next(outcome for outcome in outcomes if outcome[1] == 0)
        _, _, blocked = next(outcome for outcome in outcomes if outcome[1] == 2)
        assert winner["status"] == "ACQUIRED"
        assert blocked["status"] == "LOCKED"
        assert winner["lease_scope"] == blocked["lease_scope"] == "connector"
        assert winner["connector_key"] == blocked["connector_key"] == "race-connector"
        assert winner["lock_path"] == blocked["lock_path"]
        assert blocked["owner"]["run_id"] == winner_run
        assert "token" not in blocked["owner"]
        assert module.release_init(
            work_roots[0],
            "Race Connector",
            winner_run,
            winner["token"],
        )[0] == 0
    finally:
        start.set()
        for contender in contenders:
            if contender.is_alive():
                contender.terminate()
            contender.join(1)


def test_concurrent_different_connector_acquires_both_succeed(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    try:
        context = multiprocessing.get_context("fork")
    except ValueError:  # pragma: no cover - the supported host model is POSIX.
        pytest.skip("race test requires the POSIX fork start method")

    ready = context.Queue()
    start = context.Event()
    results = context.Queue()

    def acquire_connector(connector_name: str, run_id: str) -> None:
        ready.put(run_id)
        if not start.wait(5):
            raise TimeoutError("test did not start connector lease contenders")
        code, payload = module.acquire_init(work_root, connector_name, run_id)
        results.put((connector_name, run_id, code, payload))

    contenders = [
        context.Process(
            target=acquire_connector,
            args=("Alpha Connector", "alpha-run"),
        ),
        context.Process(
            target=acquire_connector,
            args=("Beta Connector", "beta-run"),
        ),
    ]
    for contender in contenders:
        contender.start()
    outcomes: list[tuple[str, str, int, dict]] = []
    try:
        assert {ready.get(timeout=5), ready.get(timeout=5)} == {"alpha-run", "beta-run"}
        start.set()
        for contender in contenders:
            contender.join(5)
            assert contender.exitcode == 0

        outcomes = [results.get(timeout=1), results.get(timeout=1)]
        assert [code for _, _, code, _ in outcomes] == [0, 0]
        assert {payload["connector_key"] for _, _, _, payload in outcomes} == {
            "alpha-connector",
            "beta-connector",
        }
        assert len({payload["lock_path"] for _, _, _, payload in outcomes}) == 2
    finally:
        start.set()
        for contender in contenders:
            if contender.is_alive():
                contender.terminate()
            contender.join(1)
        for connector_name, run_id, code, payload in outcomes:
            if code == 0:
                assert module.release_init(
                    work_root,
                    connector_name,
                    run_id,
                    payload["token"],
                )[0] == 0


@pytest.mark.parametrize("entry_point", ["work-item", "init"])
@pytest.mark.parametrize("removal", ["release", "break"])
def test_owner_check_and_delete_are_atomic_with_reacquire(
    tmp_path: Path,
    entry_point: str,
    removal: str,
) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    reacquire_root = tmp_path / "reacquire-items"
    work_item_id = "demo-abc123"
    connector_name = "Demo Connector"
    if entry_point == "work-item":
        _create_work_item(work_root, work_item_id)
        _create_work_item(reacquire_root, work_item_id)
        first_code, first_payload = module.acquire(work_root, work_item_id, "old-run")
    else:
        first_code, first_payload = module.acquire_init(work_root, connector_name, "old-run")
    assert first_code == 0
    assert first_payload["lease_scope"] == "connector"
    assert first_payload["connector_key"] == "demo-connector"

    try:
        context = multiprocessing.get_context("fork")
    except ValueError:  # pragma: no cover - the supported host model is POSIX.
        pytest.skip("race test requires the POSIX fork start method")

    owner_read = context.Event()
    allow_delete = context.Event()
    acquire_started = context.Event()
    acquire_finished = context.Event()
    removal_results = context.Queue()
    acquire_results = context.Queue()
    original_read_lock = module._read_lock

    def pausing_read_lock(path: Path):
        owner = original_read_lock(path)
        if getattr(module, "_pause_after_owner_read", False):
            owner_read.set()
            if not allow_delete.wait(5):
                raise TimeoutError("test did not permit lease deletion")
        return owner

    module._read_lock = pausing_read_lock

    def remove_old_lease() -> None:
        module._pause_after_owner_read = True
        if entry_point == "work-item" and removal == "release":
            result = module.release(
                work_root,
                work_item_id,
                "old-run",
                first_payload["token"],
            )
        elif entry_point == "work-item":
            result = module.break_stale(work_root, work_item_id, "old-run", True)
        elif removal == "release":
            result = module.release_init(
                work_root,
                connector_name,
                "old-run",
                first_payload["token"],
            )
        else:
            result = module.break_stale_init(
                work_root,
                connector_name,
                "old-run",
                True,
            )
        removal_results.put(result)

    def acquire_new_lease() -> None:
        acquire_started.set()
        if entry_point == "work-item":
            result = module.acquire(reacquire_root, work_item_id, "new-run")
        else:
            result = module.acquire_init(reacquire_root, connector_name, "new-run")
        acquire_results.put(result)
        acquire_finished.set()

    remover = context.Process(target=remove_old_lease)
    acquirer = context.Process(target=acquire_new_lease)
    remover.start()
    try:
        assert owner_read.wait(5), "remover did not reach the owner-check/delete boundary"
        acquirer.start()
        assert acquire_started.wait(5), "reacquire process did not start"
        assert not acquire_finished.wait(0.3), "reacquire bypassed the shared guard"
        allow_delete.set()
        remover.join(5)
        acquirer.join(5)
        assert remover.exitcode == 0
        assert acquirer.exitcode == 0
        removal_code, removal_payload = removal_results.get(timeout=1)
        acquire_code, acquire_payload = acquire_results.get(timeout=1)
        assert removal_code == 0, removal_payload
        assert acquire_code == 0, acquire_payload

        if entry_point == "work-item":
            _, final_payload = module.inspect_lease(reacquire_root, work_item_id)
            cleanup_code, _ = module.release(
                reacquire_root,
                work_item_id,
                "new-run",
                acquire_payload["token"],
            )
        else:
            _, final_payload = module.inspect_init(reacquire_root, connector_name)
            cleanup_code, _ = module.release_init(
                reacquire_root,
                connector_name,
                "new-run",
                acquire_payload["token"],
            )
        assert final_payload["status"] == "LOCKED"
        assert final_payload["lease_scope"] == "connector"
        assert final_payload["connector_key"] == "demo-connector"
        assert final_payload["owner"]["run_id"] == "new-run"
        assert cleanup_code == 0
    finally:
        allow_delete.set()
        for process in (remover, acquirer):
            if process.pid is not None and process.is_alive():
                process.terminate()
            if process.pid is not None:
                process.join(1)
