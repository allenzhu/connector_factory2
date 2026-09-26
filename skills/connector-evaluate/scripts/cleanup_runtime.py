#!/usr/bin/env python3
"""Remove a connector-evaluate temporary runtime directory after use."""

from __future__ import annotations

import argparse
import json
import shutil
import tempfile
from pathlib import Path


def cleanup_runtime(runtime_dir: Path) -> None:
    candidate = runtime_dir.expanduser().resolve()
    temp_root = Path(tempfile.gettempdir()).resolve()
    try:
        candidate.relative_to(temp_root)
    except ValueError as exc:
        raise ValueError("只允许清理系统临时目录内的 Evaluate runtime") from exc
    if not candidate.name.startswith("connector-factory2-evaluate-"):
        raise ValueError("runtime 目录名称不符合 connector-evaluate 约定")
    metadata_path = candidate / "runtime.json"
    if not metadata_path.is_file():
        raise ValueError("runtime.json 不存在，拒绝清理未知目录")
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    if metadata.get("schema_version") != 1:
        raise ValueError("runtime.json schema_version 无效")
    source_zip = Path(str(metadata.get("source_zip", ""))).resolve()
    try:
        source_zip.relative_to(candidate)
    except ValueError as exc:
        raise ValueError("runtime.json 中的 source_zip 不在 runtime 目录内") from exc
    shutil.rmtree(candidate)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        cleanup_runtime(args.runtime_dir)
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, ensure_ascii=False))
        raise SystemExit(1)
    print(json.dumps({"status": "CLEANED", "runtime_dir": str(args.runtime_dir)}, ensure_ascii=False))


if __name__ == "__main__":
    main()
