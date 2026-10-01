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


def _create_work_item(work_root: Path, work_item_id: str = "demo-abc123") -> None:
    work_item_dir = work_root / work_item_id
    work_item_dir.mkdir(parents=True)
    (work_item_dir / "work-item.yaml").write_text("schema_version: 1\n", encoding="utf-8")


def test_init_lease_is_global_scriptable_and_owner_protected(tmp_path: Path) -> None:
    work_root = tmp_path / "work-items"

    first = _run("acquire-init", "--work-root", str(work_root), "--run-id", "run-one")
    assert first.returncode == 0, first.stderr or first.stdout
    first_payload = json.loads(first.stdout)
    assert first_payload["status"] == "ACQUIRED"
    assert first_payload["lease_scope"] == "init"
    assert Path(first_payload["lock_path"]).parent == work_root / ".locks"
    assert first_payload["run_id"] == "run-one"
    assert first_payload["token"]

    inspected = _run("inspect-init", "--work-root", str(work_root))
    assert inspected.returncode == 0, inspected.stderr or inspected.stdout
    inspected_payload = json.loads(inspected.stdout)
    assert inspected_payload == {
        "status": "LOCKED",
        "lease_scope": "init",
        "lock_path": first_payload["lock_path"],
        "owner": {
            "run_id": "run-one",
            "acquired_at": inspected_payload["owner"]["acquired_at"],
        },
    }
    assert "token" not in inspected_payload["owner"]

    second = _run("acquire-init", "--work-root", str(work_root), "--run-id", "run-two")
    assert second.returncode == 2
    second_payload = json.loads(second.stdout)
    assert second_payload["status"] == "LOCKED"
    assert second_payload["owner"]["run_id"] == "run-one"
    assert "token" not in second_payload["owner"]

    wrong_owner = _run(
        "release-init",
        "--work-root",
        str(work_root),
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
        "--run-id",
        "run-one",
        "--token",
        first_payload["token"],
    )
    assert released.returncode == 0, released.stderr or released.stdout
    assert json.loads(released.stdout)["status"] == "RELEASED"
    assert json.loads(_run("inspect-init", "--work-root", str(work_root)).stdout)["status"] == "UNLOCKED"


def test_init_stale_break_requires_confirmation_and_matching_owner(tmp_path: Path) -> None:
    work_root = tmp_path / "work-items"
    acquired = _run("acquire-init", "--work-root", str(work_root), "--run-id", "stale-run")
    assert acquired.returncode == 0, acquired.stderr or acquired.stdout

    unconfirmed = _run(
        "break-init",
        "--work-root",
        str(work_root),
        "--expected-run-id",
        "stale-run",
    )
    assert unconfirmed.returncode == 1
    assert json.loads(unconfirmed.stdout)["status"] == "CONFIRMATION_REQUIRED"

    wrong_owner = _run(
        "break-init",
        "--work-root",
        str(work_root),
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
        "--expected-run-id",
        "stale-run",
        "--confirm-stale",
    )
    assert broken.returncode == 0, broken.stderr or broken.stdout
    assert json.loads(broken.stdout)["status"] == "BROKEN"


def test_init_lease_rejects_unsafe_identity_and_lock_root_symlink(tmp_path: Path) -> None:
    work_root = tmp_path / "work-items"
    invalid = _run("acquire-init", "--work-root", str(work_root), "--run-id", "../escape")
    assert invalid.returncode == 1
    assert json.loads(invalid.stdout)["status"] == "ERROR"
    assert not (work_root / ".locks" / "orchestrator-init.lease").exists()

    work_root.mkdir(parents=True, exist_ok=True)
    outside = tmp_path / "outside-locks"
    outside.mkdir()
    (work_root / ".locks").symlink_to(outside, target_is_directory=True)
    redirected = _run("acquire-init", "--work-root", str(work_root), "--run-id", "safe-run")
    assert redirected.returncode == 1
    assert json.loads(redirected.stdout)["status"] == "ERROR"
    assert list(outside.iterdir()) == []


def test_work_item_lease_blocks_another_run_from_acquiring_init_lease(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    work_item_id = "demo-abc123"
    _create_work_item(work_root, work_item_id)
    work_code, work_payload = module.acquire(work_root, work_item_id, "run-a")
    assert work_code == 0

    init_code, init_payload = module.acquire_init(work_root, "run-b")
    assert init_code == 2
    assert init_payload["status"] == "LOCKED"
    assert init_payload["blocking_work_item_leases"] == [
        {
            "work_item_id": work_item_id,
            "lock_path": work_payload["lock_path"],
            "owner": {
                "run_id": "run-a",
                "acquired_at": init_payload["blocking_work_item_leases"][0]["owner"]["acquired_at"],
            },
        }
    ]
    assert "token" not in init_payload["blocking_work_item_leases"][0]["owner"]
    assert module.release(work_root, work_item_id, "run-a", work_payload["token"])[0] == 0


def test_init_lease_blocks_another_run_from_acquiring_work_item_lease(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    work_item_id = "demo-abc123"
    _create_work_item(work_root, work_item_id)
    init_code, init_payload = module.acquire_init(work_root, "run-b")
    assert init_code == 0

    work_code, work_payload = module.acquire(work_root, work_item_id, "run-a")
    assert work_code == 2
    assert work_payload["status"] == "LOCKED"
    assert work_payload["blocking_lease"]["lease_scope"] == "init"
    assert work_payload["blocking_lease"]["owner"]["run_id"] == "run-b"
    assert "token" not in work_payload["blocking_lease"]["owner"]
    assert not Path(work_payload["lock_path"]).exists()
    assert module.release_init(work_root, "run-b", init_payload["token"])[0] == 0


def test_same_run_can_handoff_from_init_to_work_item_lease(tmp_path: Path) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    work_item_id = "demo-abc123"
    _create_work_item(work_root, work_item_id)
    init_code, init_payload = module.acquire_init(work_root, "handoff-run")
    assert init_code == 0

    work_code, work_payload = module.acquire(work_root, work_item_id, "handoff-run")
    assert work_code == 0, work_payload
    assert module.release_init(work_root, "handoff-run", init_payload["token"])[0] == 0
    inspected_code, inspected_payload = module.inspect_lease(work_root, work_item_id)
    assert inspected_code == 0
    assert inspected_payload["owner"]["run_id"] == "handoff-run"
    assert module.release(work_root, work_item_id, "handoff-run", work_payload["token"])[0] == 0


def test_barrier_ignores_non_lease_files_but_fails_closed_for_bad_leases(tmp_path: Path) -> None:
    work_root = tmp_path / "work-items"
    lock_root = work_root / ".locks"
    lock_root.mkdir(parents=True)
    (lock_root / "core.lock").write_text("", encoding="utf-8")
    (lock_root / ".demo.orchestrator.lock.guard").write_text("", encoding="utf-8")
    (lock_root / ".demo.orchestrator.lock.temporary").write_text("", encoding="utf-8")

    acquired = _run("acquire-init", "--work-root", str(work_root), "--run-id", "run-one")
    assert acquired.returncode == 0, acquired.stderr or acquired.stdout
    acquired_payload = json.loads(acquired.stdout)
    released = _run(
        "release-init",
        "--work-root",
        str(work_root),
        "--run-id",
        "run-one",
        "--token",
        acquired_payload["token"],
    )
    assert released.returncode == 0, released.stderr or released.stdout

    bad_work_lock = lock_root / "broken.orchestrator.lock"
    bad_work_lock.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "work_item_id": "different",
                "run_id": "run-owner",
                "acquired_at": "2026-10-01T00:00:00+00:00",
                "token": "do-not-leak",
            }
        ),
        encoding="utf-8",
    )
    corrupt = _run("acquire-init", "--work-root", str(work_root), "--run-id", "run-two")
    assert corrupt.returncode == 1
    assert json.loads(corrupt.stdout)["status"] == "ERROR"
    assert "do-not-leak" not in corrupt.stdout
    assert not (lock_root / "orchestrator-init.lease").exists()

    bad_work_lock.unlink()
    outside = tmp_path / "outside-lease"
    outside.write_text("not a lease", encoding="utf-8")
    bad_work_lock.symlink_to(outside)
    linked = _run("acquire-init", "--work-root", str(work_root), "--run-id", "run-three")
    assert linked.returncode == 1
    assert json.loads(linked.stdout)["status"] == "ERROR"
    assert not (lock_root / "orchestrator-init.lease").exists()


@pytest.mark.parametrize("lease_scope", ["work-item", "init"])
@pytest.mark.parametrize("removal", ["release", "break"])
def test_owner_check_and_delete_are_atomic_with_reacquire(
    tmp_path: Path,
    lease_scope: str,
    removal: str,
) -> None:
    module = _load_lock_module()
    work_root = tmp_path / "work-items"
    work_item_id = "demo-abc123"
    if lease_scope == "work-item":
        _create_work_item(work_root, work_item_id)
        first_code, first_payload = module.acquire(work_root, work_item_id, "old-run")
    else:
        first_code, first_payload = module.acquire_init(work_root, "old-run")
    assert first_code == 0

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
        if lease_scope == "work-item" and removal == "release":
            result = module.release(
                work_root,
                work_item_id,
                "old-run",
                first_payload["token"],
            )
        elif lease_scope == "work-item":
            result = module.break_stale(work_root, work_item_id, "old-run", True)
        elif removal == "release":
            result = module.release_init(work_root, "old-run", first_payload["token"])
        else:
            result = module.break_stale_init(work_root, "old-run", True)
        removal_results.put(result)

    def acquire_new_lease() -> None:
        acquire_started.set()
        if lease_scope == "work-item":
            result = module.acquire(work_root, work_item_id, "new-run")
        else:
            result = module.acquire_init(work_root, "new-run")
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

        if lease_scope == "work-item":
            _, final_payload = module.inspect_lease(work_root, work_item_id)
            cleanup_code, _ = module.release(
                work_root,
                work_item_id,
                "new-run",
                acquire_payload["token"],
            )
        else:
            _, final_payload = module.inspect_init(work_root)
            cleanup_code, _ = module.release_init(
                work_root,
                "new-run",
                acquire_payload["token"],
            )
        assert final_payload["status"] == "LOCKED"
        assert final_payload["owner"]["run_id"] == "new-run"
        assert cleanup_code == 0
    finally:
        allow_delete.set()
        for process in (remover, acquirer):
            if process.pid is not None and process.is_alive():
                process.terminate()
            if process.pid is not None:
                process.join(1)
