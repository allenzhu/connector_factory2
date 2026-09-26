"""工作项和 attempt 的稳定文件布局辅助函数。"""

from __future__ import annotations

import re
import unicodedata
from pathlib import Path
from typing import Iterable, Optional

from .errors import ContractError


STAGE_DIRS = {
    "init": "01-init",
    "evaluate": "02-evaluate",
    "magic": "03-magic",
    "optimize": "04-optimize",
    "e2e": "05-e2e",
    "publish": "06-publish",
}

STAGE_PREREQUISITES = {
    "init": [],
    "evaluate": ["init"],
    "magic": ["evaluate"],
    "optimize": ["magic"],
    "e2e": ["magic"],
    "publish": ["e2e"],
}


def normalize_connector_name(name: str) -> str:
    normalized_input = unicodedata.normalize("NFKC", name).strip().casefold()
    normalized = "".join(character if character.isalnum() else "-" for character in normalized_input)
    normalized = re.sub(r"-+", "-", normalized).strip("-")
    if not normalized:
        raise ContractError("连接器名称必须至少包含一个字母或数字字符")
    return normalized


def validate_stage(stage: str) -> str:
    if stage not in STAGE_DIRS:
        choices = ", ".join(STAGE_DIRS)
        raise ContractError(f"未知阶段 {stage!r}；可选值：{choices}")
    return stage


def validate_work_item_id(work_item_id: str) -> str:
    if not work_item_id or Path(work_item_id).name != work_item_id or work_item_id in {".", ".."}:
        raise ContractError(f"工作项 ID 无效：{work_item_id!r}")
    return work_item_id


def validate_attempt_id(attempt_id: str) -> str:
    if not attempt_id or Path(attempt_id).name != attempt_id or attempt_id in {".", ".."}:
        raise ContractError(f"尝试 ID 无效：{attempt_id!r}")
    return attempt_id


class HarnessPaths:
    """以仓库的 ``work-items`` 目录为根的路径集合。"""

    def __init__(self, work_items_root: Path):
        self.work_items_root = work_items_root.expanduser().resolve()
        self.lock_root = self.work_items_root / ".locks"

    def ensure_layout(self) -> None:
        self.work_items_root.mkdir(parents=True, exist_ok=True)
        self.lock_root.mkdir(parents=True, exist_ok=True)

    def lock_path(self) -> Path:
        return self.lock_root / "core.lock"

    def work_item_dir(self, work_item_id: str) -> Path:
        validate_work_item_id(work_item_id)
        return self.work_items_root / work_item_id

    def work_item_file(self, work_item_id: str) -> Path:
        return self.work_item_dir(work_item_id) / "work-item.yaml"

    def pipeline_file(self, work_item_id: str) -> Path:
        return self.work_item_dir(work_item_id) / "pipeline.yaml"

    def project_dir(self, work_item_id: str) -> Path:
        """Return the editable project root for a work item."""

        return self.work_item_dir(work_item_id) / "project"

    def connector_project_dir(self, work_item_id: str, normalized_name: str) -> Path:
        """Return the stable project directory for one connector."""

        _validate_path_component(normalized_name, "规范化连接器名称")
        return self.project_dir(work_item_id) / normalized_name

    def releases_dir(self, work_item_id: str) -> Path:
        """Return the release root for a work item."""

        return self.work_item_dir(work_item_id) / "releases"

    def connector_release_dir(self, work_item_id: str, normalized_name: str) -> Path:
        """Return the stable release directory for one connector."""

        _validate_path_component(normalized_name, "规范化连接器名称")
        return self.releases_dir(work_item_id) / normalized_name

    def stage_dir(self, work_item_id: str, stage: str) -> Path:
        validate_stage(stage)
        return self.work_item_dir(work_item_id) / "stages" / STAGE_DIRS[stage]

    def attempts_dir(self, work_item_id: str, stage: str) -> Path:
        return self.stage_dir(work_item_id, stage) / "attempts"

    def attempt_dir(self, work_item_id: str, stage: str, attempt_id: str) -> Path:
        validate_attempt_id(attempt_id)
        return self.attempts_dir(work_item_id, stage) / attempt_id

    def iter_work_item_ids(self) -> Iterable[str]:
        if not self.work_items_root.exists():
            return []
        return (
            child.name
            for child in self.work_items_root.iterdir()
            if child.is_dir() and child.name != ".locks" and (child / "work-item.yaml").is_file()
        )

    def find_by_identity(self, normalized_name: str, sha256: str) -> Optional[str]:
        from .models import WorkItem
        from .yamlio import load_model

        for work_item_id in self.iter_work_item_ids():
            path = self.work_item_file(work_item_id)
            try:
                work_item = load_model(path, WorkItem)
            except ContractError:
                continue
            if work_item.connector.normalized_name == normalized_name and work_item.source.sha256 == sha256:
                return work_item_id
        return None

    def next_attempt_id(self, work_item_id: str, stage: str) -> str:
        attempts_dir = self.attempts_dir(work_item_id, stage)
        attempts_dir.mkdir(parents=True, exist_ok=True)
        prefix = f"{stage}-"
        highest = 0
        for child in attempts_dir.iterdir():
            if not child.is_dir() or not child.name.startswith(prefix):
                continue
            suffix = child.name[len(prefix) :]
            if suffix.isdigit():
                highest = max(highest, int(suffix))
        return f"{stage}-{highest + 1:04d}"


def assert_relative_path(value: str) -> Path:
    path = Path(value)
    if path.is_absolute() or ".." in path.parts:
        raise ContractError(f"路径必须是相对路径且保持在当前 attempt 内：{value!r}")
    return path


def _validate_path_component(value: str, label: str) -> str:
    if not value or value in {".", ".."} or Path(value).name != value:
        raise ContractError(f"{label}无效：{value!r}")
    return value
