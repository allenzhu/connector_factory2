"""Init 阶段使用的只读 ZIP/JAR 检查逻辑。"""

from __future__ import annotations

import json
import os
import re
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Iterable, List, Tuple

from .errors import ArchiveError
from .models import ArchiveFile, ArchiveManifest, Component, ComponentInventory, VersionCandidate
from .paths import normalize_connector_name


DESCRIPTOR_NAMES = {"manifest.json", "plugin.json", "connector.json"}
MAX_METADATA_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True)
class ArchiveInspection:
    manifest: ArchiveManifest
    inventory: ComponentInventory
    version_candidates: List[VersionCandidate]


def inspect_archive(
    archive_path: Path,
    archive_sha256: str,
    archive_size_bytes: int,
    normalized_name: str,
) -> ArchiveInspection:
    try:
        archive = zipfile.ZipFile(archive_path, "r")
    except (OSError, zipfile.BadZipFile) as exc:
        raise ArchiveError("源不是可读取的 ZIP 归档") from exc

    with archive:
        try:
            broken_entry = archive.testzip()
        except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
            raise ArchiveError("ZIP 完整性检查失败") from exc
        if broken_entry is not None:
            raise ArchiveError(f"ZIP 完整性检查失败，位置：{broken_entry!r}")

        entries: List[ArchiveFile] = []
        nested_jars: List[str] = []
        root_manifest: Dict[str, str] = {}
        root_pom_properties: List[Dict[str, str]] = []
        root_services: List[str] = []
        root_descriptors: List[str] = []
        version_candidates: List[VersionCandidate] = []
        components: List[Component] = []
        seen_paths: set[str] = set()
        jar_infos: List[zipfile.ZipInfo] = []

        for info in archive.infolist():
            path = _validate_member_path(info.filename)
            if path in seen_paths:
                raise ArchiveError(f"ZIP 包含重复条目：{path}")
            seen_paths.add(path)
            if info.is_dir():
                continue

            entry_hash = _hash_zip_entry(archive, info)
            entries.append(
                ArchiveFile(
                    path=path,
                    size_bytes=info.file_size,
                    sha256=entry_hash,
                    kind="file",
                    compression_method=info.compress_type,
                )
            )
            lower_path = path.lower()
            if lower_path.endswith(".jar"):
                nested_jars.append(path)
                jar_infos.append(info)

            if lower_path.startswith("meta-inf/services/"):
                root_services.append(path)
            if Path(path).name.lower() in DESCRIPTOR_NAMES:
                root_descriptors.append(path)
                descriptor_bytes = _read_zip_entry_limited(archive, info)
                version_candidates.extend(_descriptor_candidates(path, descriptor_bytes))
            if lower_path == "meta-inf/manifest.mf" or Path(path).name.lower() == "manifest.mf":
                manifest_bytes = _read_zip_entry_limited(archive, info)
                root_manifest.update(_parse_manifest(manifest_bytes))
                version_candidates.extend(_manifest_candidates(path, root_manifest))
            if lower_path.startswith("meta-inf/maven/") and lower_path.endswith("/pom.properties"):
                properties_bytes = _read_zip_entry_limited(archive, info)
                properties = _parse_properties(properties_bytes)
                root_pom_properties.append(properties)
                if properties.get("version"):
                    version_candidates.append(
                        VersionCandidate(
                            source="pom.properties",
                            path=path,
                            key="version",
                            value=properties["version"],
                            priority=80,
                            scope="archive",
                        )
                    )

        for info in jar_infos:
            path = _validate_member_path(info.filename)
            plugin_like = _looks_like_plugin_jar(path, normalized_name, len(jar_infos))
            component, nested_candidates = _inspect_nested_jar(
                archive,
                info,
                plugin_like=plugin_like,
            )
            components.append(component)
            version_candidates.extend(nested_candidates)

        if root_manifest:
            components.insert(
                0,
                Component(
                    path="<archive>",
                    kind="archive",
                    size_bytes=archive_size_bytes,
                    sha256=archive_sha256,
                    manifest=root_manifest,
                    pom_properties=root_pom_properties,
                    service_loader_files=root_services,
                    descriptor_files=root_descriptors,
                ),
            )
        else:
            components.insert(
                0,
                Component(
                    path="<archive>",
                    kind="archive",
                    size_bytes=archive_size_bytes,
                    sha256=archive_sha256,
                    pom_properties=root_pom_properties,
                    service_loader_files=root_services,
                    descriptor_files=root_descriptors,
                ),
            )

        return ArchiveInspection(
            manifest=ArchiveManifest(
                archive_sha256=archive_sha256,
                size_bytes=archive_size_bytes,
                file_count=len(entries),
                files=entries,
                nested_jars=nested_jars,
            ),
            inventory=ComponentInventory(archive_sha256=archive_sha256, components=components),
            version_candidates=version_candidates,
        )


def _validate_member_path(value: str) -> str:
    normalized = value.replace("\\", "/")
    normalized = normalized.rstrip("/")
    if not normalized or normalized.startswith("/") or "\x00" in normalized:
        raise ArchiveError(f"ZIP 包含不安全的条目路径：{value!r}")
    parts = normalized.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise ArchiveError(f"ZIP 包含不安全的条目路径：{value!r}")
    return normalized


def _hash_zip_entry(archive: zipfile.ZipFile, info: zipfile.ZipInfo) -> str:
    import hashlib

    digest = hashlib.sha256()
    try:
        with archive.open(info, "r") as source:
            while chunk := source.read(1024 * 1024):
                digest.update(chunk)
    except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
        raise ArchiveError(f"无法读取 ZIP 条目：{info.filename!r}") from exc
    return digest.hexdigest()


def _read_zip_entry_limited(archive: zipfile.ZipFile, info: zipfile.ZipInfo) -> bytes:
    if info.file_size > MAX_METADATA_BYTES:
        return b""
    try:
        with archive.open(info, "r") as source:
            return source.read(MAX_METADATA_BYTES + 1)[:MAX_METADATA_BYTES]
    except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
        raise ArchiveError(f"无法读取元数据条目：{info.filename!r}") from exc


def _inspect_nested_jar(
    outer_archive: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    plugin_like: bool,
) -> Tuple[Component, List[VersionCandidate]]:
    path = _validate_member_path(info.filename)
    descriptor_files: List[str] = []
    service_files: List[str] = []
    manifest: Dict[str, str] = {}
    pom_properties: List[Dict[str, str]] = []
    candidates: List[VersionCandidate] = []

    descriptor, temporary_name = tempfile.mkstemp(prefix="connector-factory2-jar-", suffix=".jar")
    os.close(descriptor)
    temporary_path = Path(temporary_name)
    try:
        with outer_archive.open(info, "r") as source, temporary_path.open("wb") as target:
            while chunk := source.read(1024 * 1024):
                target.write(chunk)
        try:
            nested_archive = zipfile.ZipFile(temporary_path, "r")
        except (OSError, zipfile.BadZipFile) as exc:
            raise ArchiveError(f"嵌套 JAR 不可读取：{path}") from exc
        with nested_archive:
            try:
                broken_entry = nested_archive.testzip()
            except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
                raise ArchiveError(f"嵌套 JAR 完整性检查失败：{path}") from exc
            if broken_entry is not None:
                raise ArchiveError(f"嵌套 JAR 完整性检查失败，位置：{path}!/{broken_entry}")
            for nested_info in nested_archive.infolist():
                nested_path = _validate_member_path(nested_info.filename)
                if nested_info.is_dir():
                    continue
                lower_path = nested_path.lower()
                if lower_path.startswith("meta-inf/services/"):
                    service_files.append(nested_path)
                if Path(nested_path).name.lower() in DESCRIPTOR_NAMES:
                    descriptor_files.append(nested_path)
                if lower_path == "meta-inf/manifest.mf" or Path(nested_path).name.lower() == "manifest.mf":
                    manifest.update(_parse_manifest(_read_zip_entry_limited(nested_archive, nested_info)))
                if lower_path.startswith("meta-inf/maven/") and lower_path.endswith("/pom.properties"):
                    properties = _parse_properties(_read_zip_entry_limited(nested_archive, nested_info))
                    pom_properties.append(properties)
                    if plugin_like and properties.get("version"):
                        candidates.append(
                            VersionCandidate(
                                source="nested-pom.properties",
                                path=f"{path}!/{nested_path}",
                                key="version",
                                value=properties["version"],
                                priority=80,
                                scope="nested-jar",
                            )
                        )
                if plugin_like and Path(nested_path).name.lower() in DESCRIPTOR_NAMES:
                    candidates.extend(
                        candidate.model_copy(
                            update={"path": f"{path}!/{candidate.path}", "scope": "nested-jar"}
                        )
                        for candidate in _descriptor_candidates(
                            nested_path,
                            _read_zip_entry_limited(nested_archive, nested_info),
                        )
                    )
                if plugin_like and (lower_path == "meta-inf/manifest.mf" or Path(nested_path).name.lower() == "manifest.mf"):
                    candidates.extend(
                        candidate.model_copy(
                            update={"path": f"{path}!/{candidate.path}", "scope": "nested-jar"}
                        )
                        for candidate in _manifest_candidates(nested_path, manifest)
                    )
    finally:
        temporary_path.unlink(missing_ok=True)

    component = Component(
        path=path,
        kind="nested-jar",
        size_bytes=info.file_size,
        sha256=_hash_zip_entry(outer_archive, info),
        manifest=manifest,
        pom_properties=pom_properties,
        service_loader_files=service_files,
        descriptor_files=descriptor_files,
    )
    return component, candidates


def _parse_manifest(data: bytes) -> Dict[str, str]:
    if not data:
        return {}
    text = data.decode("latin-1", errors="replace")
    unfolded: List[str] = []
    for line in text.splitlines():
        if line.startswith(" ") and unfolded:
            unfolded[-1] += line[1:]
        else:
            unfolded.append(line)
    result: Dict[str, str] = {}
    for line in unfolded:
        if ":" not in line:
            continue
        key, value = line.split(":", 1)
        result[key.strip()] = value.strip()
    return result


def _parse_properties(data: bytes) -> Dict[str, str]:
    result: Dict[str, str] = {}
    text = data.decode("utf-8", errors="replace")
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or line.startswith("!"):
            continue
        match = re.match(r"([^:=\s]+)\s*[:=]\s*(.*)$", line)
        if match:
            result[match.group(1)] = match.group(2).strip()
    return result


def _descriptor_candidates(path: str, data: bytes) -> List[VersionCandidate]:
    if not data:
        return []
    try:
        value = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return []
    candidates: List[VersionCandidate] = []
    for key_path, key, value_text in _walk_version_values(value):
        candidates.append(
            VersionCandidate(
                source="plugin-descriptor",
                path=path,
                key=key_path or key,
                value=value_text,
                priority=100,
                scope="archive",
            )
        )
    return candidates


def _walk_version_values(value: Any, prefix: str = "") -> Iterable[Tuple[str, str, str]]:
    if isinstance(value, dict):
        for key, child in value.items():
            key_text = str(key)
            path = f"{prefix}.{key_text}" if prefix else key_text
            if key_text.lower() in {"version", "pluginversion", "connectorversion"}:
                if isinstance(child, (str, int, float)) and str(child).strip():
                    yield path, key_text, str(child).strip()
            yield from _walk_version_values(child, path)
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from _walk_version_values(child, f"{prefix}[{index}]")


def _manifest_candidates(path: str, manifest: Dict[str, str]) -> List[VersionCandidate]:
    candidates: List[VersionCandidate] = []
    for key in ("Implementation-Version", "Bundle-Version"):
        value = manifest.get(key)
        if value:
            candidates.append(
                VersionCandidate(
                    source="manifest",
                    path=path,
                    key=key,
                    value=value,
                    priority=60,
                    scope="archive",
                )
            )
    return candidates


def _looks_like_plugin_jar(path: str, normalized_name: str, jar_count: int) -> bool:
    stem = Path(path).stem
    try:
        normalized_stem = normalize_connector_name(stem)
    except Exception:
        normalized_stem = stem.lower()
    return jar_count == 1 or normalized_name in normalized_stem or normalized_stem in normalized_name
