#!/usr/bin/env python3
"""Safely remove a temporary connector-e2e runtime directory."""

from __future__ import annotations

import argparse
import json
import shutil
import tempfile
from pathlib import Path


RUNTIME_PREFIX = "connector-factory2-e2e-"


def cleanup_runtime(runtime_dir: Path) -> None:
    """Remove only a runtime created below the host temporary directory."""

    candidate = runtime_dir.expanduser().resolve()
    temp_root = Path(tempfile.gettempdir()).resolve()
    try:
        candidate.relative_to(temp_root)
    except ValueError as exc:
        raise ValueError("只允许清理系统临时目录内的 E2E runtime") from exc
    if not candidate.name.startswith(RUNTIME_PREFIX):
        raise ValueError("runtime 目录名称不符合 connector-e2e 约定")
    metadata_path = candidate / "runtime.json"
    if not metadata_path.is_file():
        raise ValueError("runtime.json 不存在，拒绝清理未知目录")
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError("runtime.json 无法读取") from exc
    if metadata.get("schema_version") != 1:
        raise ValueError("runtime.json schema_version 无效")
    if metadata.get("stage") not in {None, "e2e"}:
        raise ValueError("runtime.json stage 不是 e2e")
    shutil.rmtree(candidate)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        cleanup_runtime(args.runtime_dir)
    except (OSError, ValueError) as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False))
        raise SystemExit(1)
    print(
        json.dumps(
            {"status": "CLEANED", "runtime_dir": str(args.runtime_dir)},
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    main()
