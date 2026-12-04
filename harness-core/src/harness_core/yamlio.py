"""YAML 原子持久化和文件内容指纹辅助函数。"""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any, Type, TypeVar

import yaml
from pydantic import BaseModel, ValidationError

from .errors import ContractError


ModelT = TypeVar("ModelT", bound=BaseModel)


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_path, path)
        _fsync_directory(path.parent)
    finally:
        temporary_path.unlink(missing_ok=True)


def atomic_write_yaml(path: Path, value: Any) -> None:
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json", exclude_none=False)
    content = yaml.safe_dump(value, sort_keys=False, allow_unicode=True, default_flow_style=False)
    atomic_write_text(path, content)


def atomic_copy_file(source: Path, destination: Path) -> None:
    """Copy a file and expose the new bytes with one atomic rename."""

    if not source.is_file() or source.is_symlink():
        raise ContractError(f"原子复制源必须是普通文件：{source}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{destination.name}.", suffix=".tmp", dir=destination.parent
    )
    temporary_path = Path(temporary_name)
    try:
        with os.fdopen(fd, "wb") as output_handle:
            with source.open("rb") as input_handle:
                shutil.copyfileobj(input_handle, output_handle, length=1024 * 1024)
                output_handle.flush()
                os.fsync(output_handle.fileno())
        os.replace(temporary_path, destination)
        _fsync_directory(destination.parent)
    finally:
        temporary_path.unlink(missing_ok=True)


def read_yaml(path: Path) -> dict[str, Any]:
    try:
        with path.open("r", encoding="utf-8") as handle:
            value = yaml.safe_load(handle) or {}
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise ContractError(f"无法读取 YAML 文件：{path}") from exc
    if not isinstance(value, dict):
        raise ContractError(f"YAML 根节点必须是映射：{path}")
    return value


def load_model(path: Path, model_type: Type[ModelT]) -> ModelT:
    try:
        return model_type.model_validate(read_yaml(path))
    except ValidationError as exc:
        raise ContractError(f"{path} 中的 {model_type.__name__} 无效：{exc}") from exc


def _fsync_directory(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)
