"""Deterministic fingerprints for editable connector projects."""

from __future__ import annotations

import hashlib
import os
import stat
from dataclasses import dataclass
from pathlib import Path


EXCLUDED_DIRECTORY_NAMES = {
    ".git",
    ".idea",
    ".pytest_cache",
    ".venv",
    "__pycache__",
    "target",
}
EXCLUDED_FILE_NAMES = {".DS_Store"}
EXCLUDED_FILE_SUFFIXES = {".log", ".swp", ".tmp"}


@dataclass(frozen=True)
class ProjectFile:
    """The file metadata included in a project fingerprint."""

    relative_path: str
    size_bytes: int
    mode: int
    sha256: str


def collect_project_files(root: Path) -> list[ProjectFile]:
    """Collect build-relevant files below ``root`` in stable path order.

    Build output and local-machine metadata are intentionally excluded. Symlinks
    are rejected instead of followed so a fingerprint cannot escape the project.
    """

    project_root = root.expanduser().resolve()
    if not project_root.is_dir():
        raise ValueError(f"project root is not a directory: {root}")
    if root.is_symlink():
        raise ValueError(f"project root must not be a symlink: {root}")

    collected: list[ProjectFile] = []
    for current, directory_names, file_names in os.walk(project_root, topdown=True, followlinks=False):
        current_path = Path(current)
        kept_directories: list[str] = []
        for name in sorted(directory_names):
            path = current_path / name
            if path.is_symlink():
                raise ValueError(f"project must not contain symlinks: {path}")
            if name in EXCLUDED_DIRECTORY_NAMES:
                continue
            kept_directories.append(name)
        directory_names[:] = kept_directories

        for name in sorted(file_names):
            path = current_path / name
            if path.is_symlink():
                raise ValueError(f"project must not contain symlinks: {path}")
            if name in EXCLUDED_FILE_NAMES or path.suffix.casefold() in EXCLUDED_FILE_SUFFIXES:
                continue
            if not path.is_file():
                continue
            relative_path = path.relative_to(project_root).as_posix()
            file_stat = path.stat()
            collected.append(
                ProjectFile(
                    relative_path=relative_path,
                    size_bytes=file_stat.st_size,
                    mode=stat.S_IMODE(file_stat.st_mode),
                    sha256=_sha256_file(path),
                )
            )

    return sorted(collected, key=lambda item: item.relative_path)


def fingerprint_project(root: Path) -> str:
    """Return a stable SHA-256 over the build-relevant project file manifest."""

    digest = hashlib.sha256()
    for entry in collect_project_files(root):
        digest.update(
            f"{entry.relative_path}\t{entry.size_bytes}\t{entry.mode:o}\t{entry.sha256}\n".encode(
                "utf-8"
            )
        )
    return digest.hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()
