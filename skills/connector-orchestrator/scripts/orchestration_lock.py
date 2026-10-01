#!/usr/bin/env python3
"""Manage immutable-token orchestration leases for Init and work items."""

from __future__ import annotations

import argparse
import hmac
import json
import os
import re
import secrets
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PACKAGE_ROOT = REPOSITORY_ROOT / "harness-core" / "src"
sys.path.insert(0, str(PACKAGE_ROOT))

from harness_core.locking import exclusive_lock  # noqa: E402


SAFE_TOKEN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
INIT_LOCK_NAME = "orchestrator-init.lease"
WORK_ITEM_LOCK_SUFFIX = ".orchestrator.lock"
GLOBAL_GUARD_NAME = ".orchestrator-leases.guard"


def _validate_run_id(run_id: str) -> None:
    if not SAFE_TOKEN.fullmatch(run_id):
        raise ValueError("run-id 只能包含字母、数字、点、下划线和连字符")


def _lock_root(work_root: Path, *, create: bool) -> tuple[Path, Path]:
    resolved_root = work_root.expanduser().resolve()
    lock_root = resolved_root / ".locks"
    if lock_root.is_symlink():
        raise ValueError("work-root 下的 .locks 不得是符号链接")
    if create:
        lock_root.mkdir(parents=True, exist_ok=True)
    return resolved_root, lock_root


def _validate_identity(
    work_root: Path,
    work_item_id: str,
    run_id: str | None = None,
    *,
    require_work_item: bool = True,
    create_lock_root: bool = True,
) -> tuple[Path, Path]:
    if not work_item_id or Path(work_item_id).name != work_item_id or work_item_id in {".", ".."}:
        raise ValueError(f"工作项 ID 无效：{work_item_id!r}")
    if run_id is not None:
        _validate_run_id(run_id)
    resolved_root, lock_root = _lock_root(work_root, create=create_lock_root)
    work_item_candidate = resolved_root / work_item_id
    if work_item_candidate.is_symlink():
        raise ValueError("工作项目录不得是符号链接")
    work_item_dir = work_item_candidate.resolve()
    if work_item_dir.parent != resolved_root:
        raise ValueError("工作项目录必须直接位于 work-root 下")
    work_item_path = work_item_dir / "work-item.yaml"
    if require_work_item and (work_item_path.is_symlink() or not work_item_path.is_file()):
        raise ValueError(f"工作项不存在或 work-item.yaml 不是普通文件：{work_item_dir}")
    return work_item_dir, lock_root / f"{work_item_id}{WORK_ITEM_LOCK_SUFFIX}"


def _init_lock_path(
    work_root: Path,
    run_id: str | None = None,
    *,
    create_lock_root: bool = True,
) -> Path:
    if run_id is not None:
        _validate_run_id(run_id)
    _, lock_root = _lock_root(work_root, create=create_lock_root)
    return lock_root / INIT_LOCK_NAME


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


def _guard_path(lock_path: Path) -> Path:
    guard_path = lock_path.parent / GLOBAL_GUARD_NAME
    if guard_path.is_symlink():
        raise ValueError(f"编排锁 guard 不得是符号链接：{guard_path}")
    return guard_path


def _load_init_lease(lock_path: Path) -> dict[str, Any] | None:
    if not lock_path.exists() and not lock_path.is_symlink():
        return None
    owner = _read_lock(lock_path)
    _validate_init_owner(owner, lock_path)
    return owner


def _load_work_item_lease(
    lock_path: Path,
    work_item_id: str,
) -> dict[str, Any] | None:
    if not lock_path.exists() and not lock_path.is_symlink():
        return None
    owner = _read_lock(lock_path)
    _validate_work_item_owner(owner, lock_path, work_item_id)
    return owner


def _validate_init_owner(owner: dict[str, Any], lock_path: Path) -> None:
    _owner_credentials(owner, lock_path)
    if owner.get("schema_version") != 1 or owner.get("lease_scope") != "init":
        raise ValueError(f"Init 编排锁范围无效，必须人工检查：{lock_path}")


def _validate_work_item_owner(
    owner: dict[str, Any],
    lock_path: Path,
    work_item_id: str,
) -> None:
    _owner_credentials(owner, lock_path)
    if owner.get("schema_version") != 1 or owner.get("work_item_id") != work_item_id:
        raise ValueError(f"工作项编排锁身份无效，必须人工检查：{lock_path}")


def _active_work_item_leases(lock_root: Path) -> list[dict[str, Any]]:
    if not lock_root.exists():
        return []
    leases: list[dict[str, Any]] = []
    for lock_path in sorted(lock_root.iterdir(), key=lambda path: path.name):
        if not lock_path.name.endswith(WORK_ITEM_LOCK_SUFFIX):
            continue
        work_item_id = lock_path.name[: -len(WORK_ITEM_LOCK_SUFFIX)]
        if not work_item_id:
            raise ValueError(f"工作项编排锁文件名无效，必须人工检查：{lock_path}")
        owner = _load_work_item_lease(lock_path, work_item_id)
        if owner is None:
            continue
        leases.append(
            {
                "work_item_id": work_item_id,
                "lock_path": str(lock_path),
                "owner": _public_owner(owner),
            }
        )
    return leases


def acquire_init(work_root: Path, run_id: str) -> tuple[int, dict[str, Any]]:
    lock_path = _init_lock_path(work_root, run_id)
    with exclusive_lock(_guard_path(lock_path)):
        blockers = _active_work_item_leases(lock_path.parent)
        if blockers:
            return 2, {
                "status": "LOCKED",
                "lease_scope": "init",
                "lock_path": str(lock_path),
                "blocking_work_item_leases": blockers,
            }
        existing_owner = _load_init_lease(lock_path)
        if existing_owner is not None:
            return 2, {
                "status": "LOCKED",
                "lease_scope": "init",
                "lock_path": str(lock_path),
                "owner": _public_owner(existing_owner),
            }
        token = secrets.token_hex(32)
        owner_payload = {
            "schema_version": 1,
            "lease_scope": "init",
            "run_id": run_id,
            "acquired_at": datetime.now(timezone.utc).isoformat(),
            "token": token,
        }
        code, payload = _create_lease_locked(lock_path, owner_payload)
        if code == 2:
            owner = payload["owner"]
            _validate_init_owner(owner, lock_path)
            return code, {
                "status": "LOCKED",
                "lease_scope": "init",
                "lock_path": str(lock_path),
                "owner": _public_owner(owner),
            }
    return 0, {
        "status": "ACQUIRED",
        "lease_scope": "init",
        "lock_path": str(lock_path),
        "run_id": run_id,
        "token": token,
    }


def acquire(work_root: Path, work_item_id: str, run_id: str) -> tuple[int, dict[str, Any]]:
    work_item_dir, lock_path = _validate_identity(work_root, work_item_id, run_id)
    with exclusive_lock(_guard_path(lock_path)):
        init_lock_path = lock_path.parent / INIT_LOCK_NAME
        init_owner = _load_init_lease(init_lock_path)
        if init_owner is not None and init_owner["run_id"] != run_id:
            return 2, {
                "status": "LOCKED",
                "work_item_id": work_item_id,
                "lock_path": str(lock_path),
                "blocking_lease": {
                    "lease_scope": "init",
                    "lock_path": str(init_lock_path),
                    "owner": _public_owner(init_owner),
                },
            }
        return _acquire_locked(work_item_dir, lock_path, work_item_id, run_id)


def _acquire_locked(
    work_item_dir: Path,
    lock_path: Path,
    work_item_id: str,
    run_id: str,
) -> tuple[int, dict[str, Any]]:
    existing_owner = _load_work_item_lease(lock_path, work_item_id)
    if existing_owner is not None:
        return 2, {
            "status": "LOCKED",
            "work_item_id": work_item_id,
            "lock_path": str(lock_path),
            "owner": _public_owner(existing_owner),
        }
    token = secrets.token_hex(32)
    payload = {
        "schema_version": 1,
        "work_item_id": work_item_id,
        "run_id": run_id,
        "acquired_at": datetime.now(timezone.utc).isoformat(),
        "token": token,
    }
    code, conflict = _create_lease_locked(lock_path, payload)
    if code == 2:
        owner = conflict["owner"]
        _validate_work_item_owner(owner, lock_path, work_item_id)
        return code, {
            "status": "LOCKED",
            "work_item_id": work_item_id,
            "lock_path": str(lock_path),
            "owner": _public_owner(owner),
        }
    return 0, {
        "status": "ACQUIRED",
        "work_item_id": work_item_id,
        "work_item_dir": str(work_item_dir),
        "lock_path": str(lock_path),
        "run_id": run_id,
        "token": token,
    }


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
            owner = _read_lock(lock_path)
            return 2, {"owner": owner}
    finally:
        temporary_path.unlink(missing_ok=True)
    return 0, {}


def release_init(
    work_root: Path,
    run_id: str,
    token: str,
) -> tuple[int, dict[str, Any]]:
    lock_path = _init_lock_path(
        work_root,
        run_id,
        create_lock_root=False,
    )
    with exclusive_lock(_guard_path(lock_path)):
        owner = _load_init_lease(lock_path)
        if owner is None:
            return 1, {
                "status": "ERROR",
                "error": f"Init 编排锁不存在：{lock_path}",
            }
        owner_run_id, owner_token = _owner_credentials(owner, lock_path)
        if owner_run_id != run_id or not hmac.compare_digest(owner_token, token):
            return 2, {
                "status": "NOT_OWNER",
                "lease_scope": "init",
                "lock_path": str(lock_path),
                "owner": _public_owner(owner),
            }
        lock_path.unlink()
    return 0, {
        "status": "RELEASED",
        "lease_scope": "init",
        "lock_path": str(lock_path),
        "run_id": run_id,
    }


def release(
    work_root: Path,
    work_item_id: str,
    run_id: str,
    token: str,
) -> tuple[int, dict[str, Any]]:
    _, lock_path = _validate_identity(
        work_root,
        work_item_id,
        run_id,
        require_work_item=False,
        create_lock_root=False,
    )
    with exclusive_lock(_guard_path(lock_path)):
        return _release_locked(lock_path, work_item_id, run_id, token)


def _release_locked(
    lock_path: Path,
    work_item_id: str,
    run_id: str,
    token: str,
) -> tuple[int, dict[str, Any]]:
    owner = _load_work_item_lease(lock_path, work_item_id)
    if owner is None:
        return 1, {
            "status": "ERROR",
            "error": f"编排锁不存在：{lock_path}",
        }
    owner_run_id, owner_token = _owner_credentials(owner, lock_path)
    if owner_run_id != run_id or not hmac.compare_digest(owner_token, token):
        return 2, {
            "status": "NOT_OWNER",
            "work_item_id": work_item_id,
            "lock_path": str(lock_path),
            "owner": _public_owner(owner),
        }
    lock_path.unlink()
    return 0, {
        "status": "RELEASED",
        "work_item_id": work_item_id,
        "lock_path": str(lock_path),
        "run_id": run_id,
    }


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
    return {
        "run_id": owner.get("run_id"),
        "acquired_at": owner.get("acquired_at"),
    }


def inspect_lease(work_root: Path, work_item_id: str) -> tuple[int, dict[str, Any]]:
    _, lock_path = _validate_identity(
        work_root,
        work_item_id,
        require_work_item=False,
        create_lock_root=False,
    )
    with exclusive_lock(_guard_path(lock_path)):
        owner = _load_work_item_lease(lock_path, work_item_id)
        if owner is None:
            return 0, {
                "status": "UNLOCKED",
                "work_item_id": work_item_id,
                "lock_path": str(lock_path),
            }
        return 0, {
            "status": "LOCKED",
            "work_item_id": work_item_id,
            "lock_path": str(lock_path),
            "owner": _public_owner(owner),
        }


def inspect_init(work_root: Path) -> tuple[int, dict[str, Any]]:
    lock_path = _init_lock_path(work_root, create_lock_root=False)
    with exclusive_lock(_guard_path(lock_path)):
        owner = _load_init_lease(lock_path)
        if owner is None:
            return 0, {
                "status": "UNLOCKED",
                "lease_scope": "init",
                "lock_path": str(lock_path),
            }
        return 0, {
            "status": "LOCKED",
            "lease_scope": "init",
            "lock_path": str(lock_path),
            "owner": _public_owner(owner),
        }


def break_stale(
    work_root: Path,
    work_item_id: str,
    expected_run_id: str,
    confirm_stale: bool,
) -> tuple[int, dict[str, Any]]:
    _, lock_path = _validate_identity(
        work_root,
        work_item_id,
        expected_run_id,
        require_work_item=False,
        create_lock_root=False,
    )
    with exclusive_lock(_guard_path(lock_path)):
        return _break_stale_locked(
            lock_path,
            work_item_id,
            expected_run_id,
            confirm_stale,
        )


def _break_stale_locked(
    lock_path: Path,
    work_item_id: str,
    expected_run_id: str,
    confirm_stale: bool,
) -> tuple[int, dict[str, Any]]:
    owner = _load_work_item_lease(lock_path, work_item_id)
    if owner is None:
        return 1, {"status": "ERROR", "error": f"编排锁不存在：{lock_path}"}
    owner_run_id = owner.get("run_id")
    if owner_run_id != expected_run_id:
        return 2, {
            "status": "OWNER_CHANGED",
            "work_item_id": work_item_id,
            "lock_path": str(lock_path),
            "owner": _public_owner(owner),
        }
    if not confirm_stale:
        return 1, {
            "status": "CONFIRMATION_REQUIRED",
            "work_item_id": work_item_id,
            "lock_path": str(lock_path),
            "owner": _public_owner(owner),
        }
    lock_path.unlink()
    return 0, {
        "status": "BROKEN",
        "work_item_id": work_item_id,
        "lock_path": str(lock_path),
        "run_id": expected_run_id,
    }


def break_stale_init(
    work_root: Path,
    expected_run_id: str,
    confirm_stale: bool,
) -> tuple[int, dict[str, Any]]:
    lock_path = _init_lock_path(
        work_root,
        expected_run_id,
        create_lock_root=False,
    )
    with exclusive_lock(_guard_path(lock_path)):
        owner = _load_init_lease(lock_path)
        if owner is None:
            return 1, {"status": "ERROR", "error": f"Init 编排锁不存在：{lock_path}"}
        owner_run_id = owner.get("run_id")
        if owner_run_id != expected_run_id:
            return 2, {
                "status": "OWNER_CHANGED",
                "lease_scope": "init",
                "lock_path": str(lock_path),
                "owner": _public_owner(owner),
            }
        if not confirm_stale:
            return 1, {
                "status": "CONFIRMATION_REQUIRED",
                "lease_scope": "init",
                "lock_path": str(lock_path),
                "owner": _public_owner(owner),
            }
        lock_path.unlink()
    return 0, {
        "status": "BROKEN",
        "lease_scope": "init",
        "lock_path": str(lock_path),
        "run_id": expected_run_id,
    }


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
    for subparser in (
        acquire_init_parser,
        release_init_parser,
        inspect_init_parser,
        break_init_parser,
    ):
        subparser.add_argument("--work-root", type=Path, default=Path("work-items"))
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
            )
        elif args.command == "inspect":
            code, payload = inspect_lease(args.work_root, args.work_item)
        elif args.command == "break":
            code, payload = break_stale(
                args.work_root,
                args.work_item,
                args.expected_run_id,
                args.confirm_stale,
            )
        elif args.command == "acquire-init":
            code, payload = acquire_init(args.work_root, args.run_id)
        elif args.command == "release-init":
            code, payload = release_init(args.work_root, args.run_id, args.token)
        elif args.command == "inspect-init":
            code, payload = inspect_init(args.work_root)
        else:
            code, payload = break_stale_init(
                args.work_root,
                args.expected_run_id,
                args.confirm_stale,
            )
    except (OSError, ValueError) as exc:
        code, payload = 1, {"status": "ERROR", "error": str(exc)}
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
