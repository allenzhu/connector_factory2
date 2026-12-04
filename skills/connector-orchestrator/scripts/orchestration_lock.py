#!/usr/bin/env python3
"""Manage connector-scoped immutable-token orchestration leases."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import hmac
import json
import os
import re
import secrets
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.errors import HarnessError  # noqa: E402
from harness_core.locking import exclusive_lock  # noqa: E402
from harness_core.models import WorkItem  # noqa: E402
from harness_core.paths import normalize_connector_name  # noqa: E402
from harness_core.yamlio import load_model  # noqa: E402


SAFE_TOKEN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
CONNECTOR_LOCK_PREFIX = "connector-"
CONNECTOR_LOCK_SUFFIX = ".orchestrator-connector.lease"
GLOBAL_GUARD_NAME = ".orchestrator-leases.guard"
TEST_LOCK_ROOT_ENV = "_CONNECTOR_ORCHESTRATOR_TEST_LOCK_ROOT"

# Version 1 used a global Init lease and one lease per work item. Keep reading
# both formats so an in-flight run cannot be bypassed during an upgrade.
LEGACY_INIT_LOCK_NAME = "orchestrator-init.lease"
LEGACY_WORK_ITEM_LOCK_SUFFIX = ".orchestrator.lock"


def _validate_run_id(run_id: str) -> None:
    if not SAFE_TOKEN.fullmatch(run_id):
        raise ValueError("run-id 只能包含字母、数字、点、下划线和连字符")


def _validate_work_item_id(work_item_id: str) -> None:
    if not work_item_id or Path(work_item_id).name != work_item_id or work_item_id in {".", ".."}:
        raise ValueError(f"工作项 ID 无效：{work_item_id!r}")


def _lock_root(work_root: Path, *, create: bool) -> tuple[Path, Path]:
    resolved_root = work_root.expanduser().resolve()
    lock_root = resolved_root / ".locks"
    if lock_root.is_symlink():
        raise ValueError("work-root 下的 .locks 不得是符号链接")
    if create:
        lock_root.mkdir(parents=True, exist_ok=True)
    return resolved_root, lock_root


def _repository_lock_root(*, create: bool) -> Path:
    configured_root = os.environ.get(TEST_LOCK_ROOT_ENV)
    if configured_root is None:
        candidate = REPOSITORY_ROOT / "work-items" / ".locks"
    else:
        if "PYTEST_CURRENT_TEST" not in os.environ:
            raise ValueError(f"{TEST_LOCK_ROOT_ENV} 仅供测试使用")
        candidate = Path(configured_root).expanduser()
        if not candidate.is_absolute():
            raise ValueError(f"{TEST_LOCK_ROOT_ENV} 必须是绝对路径")
    if candidate.is_symlink():
        raise ValueError("仓库级编排锁目录不得是符号链接")
    lock_root = candidate.resolve()
    if create:
        lock_root.mkdir(parents=True, exist_ok=True)
    return lock_root


def _connector_key(connector_name: str) -> str:
    return normalize_connector_name(connector_name)


def _connector_lock_path(lock_root: Path, connector_key: str) -> Path:
    digest = hashlib.sha256(connector_key.encode("utf-8")).hexdigest()
    return lock_root / f"{CONNECTOR_LOCK_PREFIX}{digest}{CONNECTOR_LOCK_SUFFIX}"


def _legacy_work_item_lock_path(lock_root: Path, work_item_id: str) -> Path:
    return lock_root / f"{work_item_id}{LEGACY_WORK_ITEM_LOCK_SUFFIX}"


def _work_item_context(
    work_root: Path,
    work_item_id: str,
    run_id: str | None = None,
    *,
    create_lock_root: bool = True,
) -> tuple[Path, Path, str, Path, Path]:
    _validate_work_item_id(work_item_id)
    if run_id is not None:
        _validate_run_id(run_id)

    resolved_root, lock_root = _lock_root(work_root, create=create_lock_root)
    repository_lock_root = _repository_lock_root(create=create_lock_root)
    work_item_candidate = resolved_root / work_item_id
    if work_item_candidate.is_symlink():
        raise ValueError("工作项目录不得是符号链接")
    work_item_dir = work_item_candidate.resolve()
    if work_item_dir.parent != resolved_root:
        raise ValueError("工作项目录必须直接位于 work-root 下")

    work_item_path = work_item_dir / "work-item.yaml"
    if work_item_path.is_symlink() or not work_item_path.is_file():
        raise ValueError(f"工作项不存在或 work-item.yaml 不是普通文件：{work_item_dir}")
    work_item = load_model(work_item_path, WorkItem)
    if work_item.work_item_id != work_item_id:
        raise ValueError(f"work-item.yaml 的工作项身份不匹配：{work_item_path}")

    connector_key = work_item.connector.normalized_name
    if _connector_key(connector_key) != connector_key:
        raise ValueError(f"work-item.yaml 的规范化连接器名称无效：{work_item_path}")

    return (
        work_item_dir,
        lock_root,
        connector_key,
        _connector_lock_path(repository_lock_root, connector_key),
        _legacy_work_item_lock_path(lock_root, work_item_id),
    )


def _work_item_connector_key(resolved_root: Path, work_item_id: str) -> str:
    _validate_work_item_id(work_item_id)
    work_item_dir = resolved_root / work_item_id
    if work_item_dir.is_symlink() or work_item_dir.resolve().parent != resolved_root:
        raise ValueError(f"遗留编排锁引用了无效工作项：{work_item_id}")
    work_item_path = work_item_dir / "work-item.yaml"
    if work_item_path.is_symlink() or not work_item_path.is_file():
        raise ValueError(f"无法确定遗留编排锁的连接器，必须人工检查：{work_item_id}")
    work_item = load_model(work_item_path, WorkItem)
    if work_item.work_item_id != work_item_id:
        raise ValueError(f"遗留编排锁的工作项身份不匹配：{work_item_path}")
    connector_key = work_item.connector.normalized_name
    if _connector_key(connector_key) != connector_key:
        raise ValueError(f"遗留编排锁引用的连接器名称无效：{work_item_path}")
    return connector_key


def _work_item_action_paths(
    work_root: Path,
    work_item_id: str,
    run_id: str | None = None,
    connector_name: str | None = None,
) -> tuple[Path, str | None, Path | None, Path]:
    _validate_work_item_id(work_item_id)
    if run_id is not None:
        _validate_run_id(run_id)
    _, lock_root = _lock_root(work_root, create=False)
    repository_lock_root = _repository_lock_root(create=False)
    legacy_path = _legacy_work_item_lock_path(lock_root, work_item_id)

    if connector_name is not None:
        connector_key = _connector_key(connector_name)
        return (
            lock_root,
            connector_key,
            _connector_lock_path(repository_lock_root, connector_key),
            legacy_path,
        )

    try:
        _, _, connector_key, lock_path, _ = _work_item_context(
            work_root,
            work_item_id,
            run_id,
            create_lock_root=False,
        )
    except (HarnessError, ValueError):
        if legacy_path.exists() or legacy_path.is_symlink():
            return lock_root, None, None, legacy_path
        raise
    return lock_root, connector_key, lock_path, legacy_path


def _read_lock(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"编排锁不是普通文件：{path}")
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"编排锁内容无效，必须人工检查：{path}") from exc
    if not isinstance(payload, dict):
        raise ValueError(f"编排锁内容无效，必须人工检查：{path}")
    return payload


def _guard_path(lock_root: Path) -> Path:
    guard_path = lock_root / GLOBAL_GUARD_NAME
    if guard_path.is_symlink():
        raise ValueError(f"编排锁 guard 不得是符号链接：{guard_path}")
    return guard_path


@contextlib.contextmanager
def _lease_guards(
    repository_lock_root: Path | None,
    legacy_lock_root: Path | None = None,
) -> Iterator[None]:
    """Hold the repository guard before the optional work-root legacy guard."""

    roots: list[Path] = []
    for lock_root in (repository_lock_root, legacy_lock_root):
        if lock_root is not None and lock_root not in roots:
            roots.append(lock_root)
    with contextlib.ExitStack() as stack:
        for lock_root in roots:
            stack.enter_context(exclusive_lock(_guard_path(lock_root)))
        yield


def _load_connector_lease(
    lock_path: Path,
    connector_key: str,
) -> dict[str, Any] | None:
    if not lock_path.exists() and not lock_path.is_symlink():
        return None
    owner = _read_lock(lock_path)
    _validate_connector_owner(owner, lock_path, connector_key)
    return owner


def _validate_connector_owner(
    owner: dict[str, Any],
    lock_path: Path,
    connector_key: str,
) -> None:
    _owner_credentials(owner, lock_path)
    if (
        owner.get("schema_version") != 2
        or owner.get("lease_scope") != "connector"
        or owner.get("connector_key") != connector_key
        or owner.get("acquired_via") not in {"init", "work-item"}
    ):
        raise ValueError(f"连接器编排锁身份无效，必须人工检查：{lock_path}")
    work_item_id = owner.get("work_item_id")
    if work_item_id is not None:
        if not isinstance(work_item_id, str):
            raise ValueError(f"连接器编排锁的工作项身份无效：{lock_path}")
        _validate_work_item_id(work_item_id)


def _load_legacy_init_lease(lock_path: Path) -> dict[str, Any] | None:
    if not lock_path.exists() and not lock_path.is_symlink():
        return None
    owner = _read_lock(lock_path)
    _owner_credentials(owner, lock_path)
    if owner.get("schema_version") != 1 or owner.get("lease_scope") != "init":
        raise ValueError(f"遗留 Init 编排锁范围无效，必须人工检查：{lock_path}")
    return owner


def _load_legacy_work_item_lease(
    lock_path: Path,
    work_item_id: str,
) -> dict[str, Any] | None:
    if not lock_path.exists() and not lock_path.is_symlink():
        return None
    owner = _read_lock(lock_path)
    _owner_credentials(owner, lock_path)
    if owner.get("schema_version") != 1 or owner.get("work_item_id") != work_item_id:
        raise ValueError(f"遗留工作项编排锁身份无效，必须人工检查：{lock_path}")
    return owner


def _matching_legacy_work_item_leases(
    resolved_root: Path,
    lock_root: Path,
    connector_key: str,
) -> list[dict[str, Any]]:
    if not lock_root.exists():
        return []
    leases: list[dict[str, Any]] = []
    for lock_path in sorted(lock_root.iterdir(), key=lambda path: path.name):
        if not lock_path.name.endswith(LEGACY_WORK_ITEM_LOCK_SUFFIX):
            continue
        work_item_id = lock_path.name[: -len(LEGACY_WORK_ITEM_LOCK_SUFFIX)]
        if not work_item_id:
            raise ValueError(f"遗留工作项编排锁文件名无效，必须人工检查：{lock_path}")
        try:
            legacy_connector_key = _work_item_connector_key(resolved_root, work_item_id)
        except (HarnessError, ValueError) as exc:
            owner = _load_legacy_work_item_lease(lock_path, work_item_id)
            if owner is not None:
                leases.append(
                    {
                        "legacy_scope": "work-item",
                        "work_item_id": work_item_id,
                        "lock_path": str(lock_path),
                        "owner": _public_owner(owner),
                        "classification_error": str(exc),
                    }
                )
            continue
        if legacy_connector_key != connector_key:
            continue
        owner = _load_legacy_work_item_lease(lock_path, work_item_id)
        if owner is not None:
            leases.append(
                {
                    "legacy_scope": "work-item",
                    "work_item_id": work_item_id,
                    "lock_path": str(lock_path),
                    "owner": _public_owner(owner),
                }
            )
    return leases


def acquire_init(
    work_root: Path,
    connector_name: str,
    run_id: str,
) -> tuple[int, dict[str, Any]]:
    _validate_run_id(run_id)
    connector_key = _connector_key(connector_name)
    resolved_root, legacy_lock_root = _lock_root(work_root, create=True)
    repository_lock_root = _repository_lock_root(create=True)
    lock_path = _connector_lock_path(repository_lock_root, connector_key)
    with _lease_guards(repository_lock_root, legacy_lock_root):
        owner = _load_connector_lease(lock_path, connector_key)
        if owner is not None:
            return 2, _locked_payload(connector_key, lock_path, owner=owner)
        blocker = _legacy_init_blocker(legacy_lock_root, run_id)
        if blocker is not None:
            return 2, _locked_payload(connector_key, lock_path, blocker=blocker)
        blockers = _matching_legacy_work_item_leases(
            resolved_root,
            legacy_lock_root,
            connector_key,
        )
        if blockers:
            return 2, _locked_payload(
                connector_key,
                lock_path,
                blocking_legacy_leases=blockers,
            )
        return _acquire_connector_locked(
            lock_path,
            connector_key,
            run_id,
            acquired_via="init",
            work_root=resolved_root,
        )


def acquire(work_root: Path, work_item_id: str, run_id: str) -> tuple[int, dict[str, Any]]:
    work_item_dir, lock_root, connector_key, lock_path, _ = _work_item_context(
        work_root,
        work_item_id,
        run_id,
    )
    resolved_root = work_item_dir.parent
    with _lease_guards(lock_path.parent, lock_root):
        owner = _load_connector_lease(lock_path, connector_key)
        if owner is not None:
            return 2, _locked_payload(
                connector_key,
                lock_path,
                work_item_id=work_item_id,
                owner=owner,
            )
        blocker = _legacy_init_blocker(lock_root, run_id)
        if blocker is not None:
            return 2, _locked_payload(
                connector_key,
                lock_path,
                work_item_id=work_item_id,
                blocker=blocker,
            )
        blockers = _matching_legacy_work_item_leases(resolved_root, lock_root, connector_key)
        if blockers:
            return 2, _locked_payload(
                connector_key,
                lock_path,
                work_item_id=work_item_id,
                blocking_legacy_leases=blockers,
            )
        code, payload = _acquire_connector_locked(
            lock_path,
            connector_key,
            run_id,
            acquired_via="work-item",
            work_item_id=work_item_id,
            work_root=resolved_root,
        )
        if code == 0:
            payload["work_item_dir"] = str(work_item_dir)
        return code, payload


def _legacy_init_blocker(
    lock_root: Path,
    run_id: str | None = None,
) -> dict[str, Any] | None:
    lock_path = lock_root / LEGACY_INIT_LOCK_NAME
    owner = _load_legacy_init_lease(lock_path)
    if owner is None or (run_id is not None and owner["run_id"] == run_id):
        return None
    return {
        "legacy_scope": "init",
        "lock_path": str(lock_path),
        "owner": _public_owner(owner),
    }


def _acquire_connector_locked(
    lock_path: Path,
    connector_key: str,
    run_id: str,
    *,
    acquired_via: str,
    work_root: Path,
    work_item_id: str | None = None,
) -> tuple[int, dict[str, Any]]:
    existing_owner = _load_connector_lease(lock_path, connector_key)
    if existing_owner is not None:
        return 2, _locked_payload(
            connector_key,
            lock_path,
            work_item_id=work_item_id,
            owner=existing_owner,
        )

    token = secrets.token_hex(32)
    owner_payload: dict[str, Any] = {
        "schema_version": 2,
        "lease_scope": "connector",
        "connector_key": connector_key,
        "acquired_via": acquired_via,
        "work_root": str(work_root),
        "run_id": run_id,
        "acquired_at": datetime.now(timezone.utc).isoformat(),
        "token": token,
    }
    if work_item_id is not None:
        owner_payload["work_item_id"] = work_item_id

    code, conflict = _create_lease_locked(lock_path, owner_payload)
    if code == 2:
        owner = conflict["owner"]
        _validate_connector_owner(owner, lock_path, connector_key)
        return code, _locked_payload(
            connector_key,
            lock_path,
            work_item_id=work_item_id,
            owner=owner,
        )

    payload: dict[str, Any] = {
        "status": "ACQUIRED",
        "lease_scope": "connector",
        "connector_key": connector_key,
        "lock_path": str(lock_path),
        "run_id": run_id,
        "token": token,
        "work_root": str(work_root),
    }
    if work_item_id is not None:
        payload["work_item_id"] = work_item_id
    return 0, payload


def _locked_payload(
    connector_key: str,
    lock_path: Path,
    *,
    work_item_id: str | None = None,
    owner: dict[str, Any] | None = None,
    blocker: dict[str, Any] | None = None,
    blocking_legacy_leases: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "status": "LOCKED",
        "lease_scope": "connector",
        "connector_key": connector_key,
        "lock_path": str(lock_path),
    }
    if work_item_id is not None:
        payload["work_item_id"] = work_item_id
    if owner is not None:
        payload["owner"] = _public_owner(owner)
    if blocker is not None:
        payload["blocking_legacy_lease"] = blocker
    if blocking_legacy_leases:
        payload["blocking_legacy_leases"] = blocking_legacy_leases
    return payload


def _create_lease_locked(
    lock_path: Path,
    owner_payload: dict[str, Any],
) -> tuple[int, dict[str, Any]]:
    descriptor, temporary_name = tempfile.mkstemp(prefix=f".{lock_path.name}.", dir=lock_path.parent)
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(owner_payload, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(temporary_path, lock_path)
        except FileExistsError:
            return 2, {"owner": _read_lock(lock_path)}
    finally:
        temporary_path.unlink(missing_ok=True)
    return 0, {}


def release_init(
    work_root: Path,
    connector_name: str,
    run_id: str,
    token: str,
) -> tuple[int, dict[str, Any]]:
    _validate_run_id(run_id)
    connector_key = _connector_key(connector_name)
    repository_lock_root = _repository_lock_root(create=False)
    lock_path = _connector_lock_path(repository_lock_root, connector_key)
    with _lease_guards(repository_lock_root):
        owner = _load_connector_lease(lock_path, connector_key)
        if owner is None:
            return 1, {
                "status": "ERROR",
                "error": f"连接器编排锁不存在：{lock_path}",
            }
        return _release_locked(
            lock_path,
            owner,
            connector_key,
            run_id,
            token,
        )


def release_legacy_init(
    work_root: Path,
    run_id: str,
    token: str,
) -> tuple[int, dict[str, Any]]:
    _validate_run_id(run_id)
    _, lock_root = _lock_root(work_root, create=False)
    lock_path = lock_root / LEGACY_INIT_LOCK_NAME
    with exclusive_lock(_guard_path(lock_root)):
        owner = _load_legacy_init_lease(lock_path)
        if owner is None:
            return 1, {
                "status": "ERROR",
                "error": f"遗留全局 Init 编排锁不存在：{lock_path}",
            }
        return _release_locked(
            lock_path,
            owner,
            None,
            run_id,
            token,
            legacy_scope="init",
        )


def release(
    work_root: Path,
    work_item_id: str,
    run_id: str,
    token: str,
    connector_name: str | None = None,
) -> tuple[int, dict[str, Any]]:
    lock_root, connector_key, lock_path, legacy_path = _work_item_action_paths(
        work_root,
        work_item_id,
        run_id,
        connector_name,
    )
    include_legacy = connector_name is None
    repository_lock_root = lock_path.parent if lock_path is not None else None
    with _lease_guards(
        repository_lock_root,
        lock_root if include_legacy else None,
    ):
        selected = _select_work_item_lease(
            lock_path,
            connector_key,
            legacy_path,
            work_item_id,
            include_legacy=include_legacy,
        )
        if selected is None:
            expected_path = lock_path or legacy_path
            return 1, {
                "status": "ERROR",
                "error": f"连接器编排锁不存在：{expected_path}",
            }
        selected_path, owner, legacy_scope = selected
        return _release_locked(
            selected_path,
            owner,
            connector_key,
            run_id,
            token,
            work_item_id=work_item_id,
            legacy_scope=legacy_scope,
        )


def _release_locked(
    lock_path: Path,
    owner: dict[str, Any],
    connector_key: str | None,
    run_id: str,
    token: str,
    *,
    work_item_id: str | None = None,
    legacy_scope: str | None = None,
) -> tuple[int, dict[str, Any]]:
    owner_run_id, owner_token = _owner_credentials(owner, lock_path)
    if owner_run_id != run_id or not hmac.compare_digest(owner_token, token):
        return 2, _owner_action_payload(
            "NOT_OWNER",
            connector_key,
            lock_path,
            owner,
            work_item_id=work_item_id,
            legacy_scope=legacy_scope,
        )
    lock_path.unlink()
    payload = _owner_action_payload(
        "RELEASED",
        connector_key,
        lock_path,
        None,
        work_item_id=work_item_id,
        legacy_scope=legacy_scope,
    )
    payload["run_id"] = run_id
    return 0, payload


def _owner_credentials(owner: dict[str, Any], lock_path: Path) -> tuple[str, str]:
    owner_run_id = owner.get("run_id")
    owner_token = owner.get("token")
    acquired_at = owner.get("acquired_at")
    if (
        not isinstance(owner_run_id, str)
        or not SAFE_TOKEN.fullmatch(owner_run_id)
        or not isinstance(owner_token, str)
        or not owner_token
        or not isinstance(acquired_at, str)
        or not acquired_at
    ):
        raise ValueError(f"编排锁缺少所有者信息，必须人工检查：{lock_path}")
    return owner_run_id, owner_token


def _public_owner(owner: dict[str, Any]) -> dict[str, Any]:
    public = {
        "run_id": owner.get("run_id"),
        "acquired_at": owner.get("acquired_at"),
    }
    for key in ("acquired_via", "work_item_id", "work_root"):
        value = owner.get(key)
        if isinstance(value, str):
            public[key] = value
    return public


def _select_work_item_lease(
    lock_path: Path | None,
    connector_key: str | None,
    legacy_path: Path,
    work_item_id: str,
    *,
    include_legacy: bool = True,
) -> tuple[Path, dict[str, Any], str | None] | None:
    owner = (
        _load_connector_lease(lock_path, connector_key)
        if lock_path is not None and connector_key is not None
        else None
    )
    legacy_owner = (
        _load_legacy_work_item_lease(legacy_path, work_item_id)
        if include_legacy
        else None
    )
    if owner is not None and legacy_owner is not None:
        raise ValueError("同时存在连接器租约和遗留工作项租约，必须人工检查")
    if owner is not None:
        return lock_path, owner, None
    if legacy_owner is not None:
        return legacy_path, legacy_owner, "work-item"
    return None


def inspect_lease(
    work_root: Path,
    work_item_id: str,
    connector_name: str | None = None,
) -> tuple[int, dict[str, Any]]:
    resolved_root, _ = _lock_root(work_root, create=False)
    lock_root, connector_key, lock_path, legacy_path = _work_item_action_paths(
        work_root,
        work_item_id,
        connector_name=connector_name,
    )
    repository_lock_root = lock_path.parent if lock_path is not None else None
    with _lease_guards(repository_lock_root, lock_root):
        selected = _select_work_item_lease(
            lock_path,
            connector_key,
            legacy_path,
            work_item_id,
        )
        if selected is not None:
            selected_path, owner, legacy_scope = selected
            return 0, _owner_action_payload(
                "LOCKED",
                connector_key,
                selected_path,
                owner,
                work_item_id=work_item_id,
                legacy_scope=legacy_scope,
            )

        if connector_key is not None and lock_path is not None:
            blocker = _legacy_init_blocker(lock_root)
            if blocker is not None:
                return 0, _locked_payload(
                    connector_key,
                    lock_path,
                    work_item_id=work_item_id,
                    blocker=blocker,
                )
            blockers = _matching_legacy_work_item_leases(
                resolved_root,
                lock_root,
                connector_key,
            )
            if blockers:
                return 0, _locked_payload(
                    connector_key,
                    lock_path,
                    work_item_id=work_item_id,
                    blocking_legacy_leases=blockers,
                )

        expected_path = lock_path or legacy_path
        return 0, _owner_action_payload(
            "UNLOCKED",
            connector_key,
            expected_path,
            None,
            work_item_id=work_item_id,
        )


def inspect_init(work_root: Path, connector_name: str) -> tuple[int, dict[str, Any]]:
    connector_key = _connector_key(connector_name)
    resolved_root, legacy_lock_root = _lock_root(work_root, create=False)
    repository_lock_root = _repository_lock_root(create=False)
    lock_path = _connector_lock_path(repository_lock_root, connector_key)
    with _lease_guards(repository_lock_root, legacy_lock_root):
        owner = _load_connector_lease(lock_path, connector_key)
        if owner is not None:
            return 0, _owner_action_payload(
                "LOCKED",
                connector_key,
                lock_path,
                owner,
            )

        blocker = _legacy_init_blocker(legacy_lock_root)
        if blocker is not None:
            return 0, _locked_payload(
                connector_key,
                lock_path,
                blocker=blocker,
            )
        blockers = _matching_legacy_work_item_leases(
            resolved_root,
            legacy_lock_root,
            connector_key,
        )
        if blockers:
            return 0, _locked_payload(
                connector_key,
                lock_path,
                blocking_legacy_leases=blockers,
            )
        return 0, _owner_action_payload(
            "UNLOCKED",
            connector_key,
            lock_path,
            None,
        )


def inspect_legacy_init(work_root: Path) -> tuple[int, dict[str, Any]]:
    _, lock_root = _lock_root(work_root, create=False)
    lock_path = lock_root / LEGACY_INIT_LOCK_NAME
    with exclusive_lock(_guard_path(lock_root)):
        owner = _load_legacy_init_lease(lock_path)
        if owner is None:
            return 0, _owner_action_payload(
                "UNLOCKED",
                None,
                lock_path,
                None,
                legacy_scope="init",
            )
        return 0, _owner_action_payload(
            "LOCKED",
            None,
            lock_path,
            owner,
            legacy_scope="init",
        )


def _owner_action_payload(
    status: str,
    connector_key: str | None,
    lock_path: Path,
    owner: dict[str, Any] | None,
    *,
    work_item_id: str | None = None,
    legacy_scope: str | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "status": status,
        "lease_scope": (
            "connector" if connector_key is not None else (legacy_scope or "work-item")
        ),
        "lock_path": str(lock_path),
    }
    if connector_key is not None:
        payload["connector_key"] = connector_key
    if work_item_id is not None:
        payload["work_item_id"] = work_item_id
    if owner is not None:
        payload["owner"] = _public_owner(owner)
    if legacy_scope is not None:
        payload["legacy_scope"] = legacy_scope
    return payload


def break_stale(
    work_root: Path,
    work_item_id: str,
    expected_run_id: str,
    confirm_stale: bool,
    connector_name: str | None = None,
) -> tuple[int, dict[str, Any]]:
    lock_root, connector_key, lock_path, legacy_path = _work_item_action_paths(
        work_root,
        work_item_id,
        expected_run_id,
        connector_name,
    )
    include_legacy = connector_name is None
    repository_lock_root = lock_path.parent if lock_path is not None else None
    with _lease_guards(
        repository_lock_root,
        lock_root if include_legacy else None,
    ):
        selected = _select_work_item_lease(
            lock_path,
            connector_key,
            legacy_path,
            work_item_id,
            include_legacy=include_legacy,
        )
        if selected is None:
            expected_path = lock_path or legacy_path
            return 1, {"status": "ERROR", "error": f"连接器编排锁不存在：{expected_path}"}
        selected_path, owner, legacy_scope = selected
        return _break_stale_locked(
            selected_path,
            owner,
            connector_key,
            expected_run_id,
            confirm_stale,
            work_item_id=work_item_id,
            legacy_scope=legacy_scope,
        )


def break_stale_init(
    work_root: Path,
    connector_name: str,
    expected_run_id: str,
    confirm_stale: bool,
) -> tuple[int, dict[str, Any]]:
    _validate_run_id(expected_run_id)
    connector_key = _connector_key(connector_name)
    repository_lock_root = _repository_lock_root(create=False)
    lock_path = _connector_lock_path(repository_lock_root, connector_key)
    with _lease_guards(repository_lock_root):
        owner = _load_connector_lease(lock_path, connector_key)
        if owner is None:
            return 1, {"status": "ERROR", "error": f"连接器编排锁不存在：{lock_path}"}
        return _break_stale_locked(
            lock_path,
            owner,
            connector_key,
            expected_run_id,
            confirm_stale,
        )


def break_stale_legacy_init(
    work_root: Path,
    expected_run_id: str,
    confirm_stale: bool,
) -> tuple[int, dict[str, Any]]:
    _validate_run_id(expected_run_id)
    _, lock_root = _lock_root(work_root, create=False)
    lock_path = lock_root / LEGACY_INIT_LOCK_NAME
    with exclusive_lock(_guard_path(lock_root)):
        owner = _load_legacy_init_lease(lock_path)
        if owner is None:
            return 1, {
                "status": "ERROR",
                "error": f"遗留全局 Init 编排锁不存在：{lock_path}",
            }
        return _break_stale_locked(
            lock_path,
            owner,
            None,
            expected_run_id,
            confirm_stale,
            legacy_scope="init",
        )


def _break_stale_locked(
    lock_path: Path,
    owner: dict[str, Any],
    connector_key: str | None,
    expected_run_id: str,
    confirm_stale: bool,
    *,
    work_item_id: str | None = None,
    legacy_scope: str | None = None,
) -> tuple[int, dict[str, Any]]:
    owner_run_id = owner.get("run_id")
    if owner_run_id != expected_run_id:
        return 2, _owner_action_payload(
            "OWNER_CHANGED",
            connector_key,
            lock_path,
            owner,
            work_item_id=work_item_id,
            legacy_scope=legacy_scope,
        )
    if not confirm_stale:
        return 1, _owner_action_payload(
            "CONFIRMATION_REQUIRED",
            connector_key,
            lock_path,
            owner,
            work_item_id=work_item_id,
            legacy_scope=legacy_scope,
        )
    lock_path.unlink()
    payload = _owner_action_payload(
        "BROKEN",
        connector_key,
        lock_path,
        None,
        work_item_id=work_item_id,
        legacy_scope=legacy_scope,
    )
    payload["run_id"] = expected_run_id
    return 0, payload


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)
    acquire_parser = subparsers.add_parser("acquire")
    release_parser = subparsers.add_parser("release")
    inspect_parser = subparsers.add_parser("inspect")
    break_parser = subparsers.add_parser("break")
    acquire_init_parser = subparsers.add_parser("acquire-init")
    release_init_parser = subparsers.add_parser("release-init")
    inspect_init_parser = subparsers.add_parser("inspect-init")
    break_init_parser = subparsers.add_parser("break-init")

    for subparser in (acquire_parser, release_parser, inspect_parser, break_parser):
        subparser.add_argument("--work-item", required=True)
        subparser.add_argument("--work-root", type=Path, default=Path("work-items"))
    acquire_init_parser.add_argument(
        "--connector-name",
        "--name",
        dest="connector_name",
        required=True,
    )
    for subparser in (release_init_parser, inspect_init_parser, break_init_parser):
        subparser.add_argument("--connector-name", "--name", dest="connector_name")
        subparser.add_argument("--work-root", type=Path, default=Path("work-items"))
    acquire_init_parser.add_argument("--work-root", type=Path, default=Path("work-items"))

    for subparser in (release_parser, inspect_parser, break_parser):
        subparser.add_argument("--connector-name", "--name", dest="connector_name")

    acquire_parser.add_argument("--run-id", required=True)
    release_parser.add_argument("--run-id", required=True)
    release_parser.add_argument("--token", required=True)
    break_parser.add_argument("--expected-run-id", required=True)
    break_parser.add_argument("--confirm-stale", action="store_true")
    acquire_init_parser.add_argument("--run-id", required=True)
    release_init_parser.add_argument("--run-id", required=True)
    release_init_parser.add_argument("--token", required=True)
    break_init_parser.add_argument("--expected-run-id", required=True)
    break_init_parser.add_argument("--confirm-stale", action="store_true")
    args = parser.parse_args()

    try:
        if args.command == "acquire":
            code, payload = acquire(args.work_root, args.work_item, args.run_id)
        elif args.command == "release":
            code, payload = release(
                args.work_root,
                args.work_item,
                args.run_id,
                args.token,
                args.connector_name,
            )
        elif args.command == "inspect":
            code, payload = inspect_lease(
                args.work_root,
                args.work_item,
                args.connector_name,
            )
        elif args.command == "break":
            code, payload = break_stale(
                args.work_root,
                args.work_item,
                args.expected_run_id,
                args.confirm_stale,
                args.connector_name,
            )
        elif args.command == "acquire-init":
            code, payload = acquire_init(
                args.work_root,
                args.connector_name,
                args.run_id,
            )
        elif args.command == "release-init":
            if args.connector_name is None:
                code, payload = release_legacy_init(args.work_root, args.run_id, args.token)
            else:
                code, payload = release_init(
                    args.work_root,
                    args.connector_name,
                    args.run_id,
                    args.token,
                )
        elif args.command == "inspect-init":
            if args.connector_name is None:
                code, payload = inspect_legacy_init(args.work_root)
            else:
                code, payload = inspect_init(args.work_root, args.connector_name)
        else:
            if args.connector_name is None:
                code, payload = break_stale_legacy_init(
                    args.work_root,
                    args.expected_run_id,
                    args.confirm_stale,
                )
            else:
                code, payload = break_stale_init(
                    args.work_root,
                    args.connector_name,
                    args.expected_run_id,
                    args.confirm_stale,
                )
    except (HarnessError, OSError, ValueError) as exc:
        code, payload = 1, {"status": "ERROR", "error": str(exc)}
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
