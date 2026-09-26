"""Init 阶段的版本候选选择逻辑。"""

from __future__ import annotations

import re
from typing import Iterable, List, Optional
from urllib.parse import unquote, urlparse

from .models import VersionCandidate, VersionDetection


VERSION_PATTERN = re.compile(r"(?<![0-9])v?(\d+(?:\.\d+)+(?:[-+._][0-9A-Za-z.-]+)?)")

SOURCE_DISPLAY_NAMES = {
    "plugin-descriptor": "插件描述文件",
    "pom.properties": "Maven pom.properties",
    "nested-pom.properties": "嵌套 JAR 中的 Maven pom.properties",
    "manifest": "Manifest",
    "manual-override": "人工覆盖值",
    "zip-filename": "ZIP 文件名",
}


def detect_version(
    candidates: Iterable[VersionCandidate],
    source_uri: str,
    manual_override: Optional[str] = None,
    alternate_uris: Iterable[str] = (),
) -> VersionDetection:
    all_candidates = list(candidates)
    filename_candidates = [candidate for candidate in (_filename_candidate(uri) for uri in (source_uri, *alternate_uris)) if candidate]
    all_candidates.extend(filename_candidates)

    if manual_override is not None:
        value = manual_override.strip()
        if not value:
            return VersionDetection(
                candidates=all_candidates,
                conflicts=["人工版本覆盖值为空"],
                manual_override=manual_override,
            )
        all_candidates.append(
            VersionCandidate(
                source="manual-override",
                path="<command-line>",
                key="version",
                value=value,
                priority=110,
                scope="manual",
            )
        )
        return VersionDetection(
            selected_version=value,
            selection_reason="使用人工确认的版本覆盖值",
            candidates=all_candidates,
            manual_override=value,
        )

    archive_candidates = [candidate for candidate in all_candidates if candidate.scope == "archive"]
    nested_candidates = [candidate for candidate in all_candidates if candidate.scope == "nested-jar"]
    if archive_candidates:
        selected_pool = archive_candidates
    elif nested_candidates:
        selected_pool = nested_candidates
    elif filename_candidates:
        selected_pool = filename_candidates
    else:
        selected_pool = []

    values = {candidate.value.strip() for candidate in selected_pool if candidate.value.strip()}
    if not values:
        return VersionDetection(
            candidates=all_candidates,
            conflicts=["没有找到可用的版本候选值"],
        )
    if len(values) > 1:
        descriptions = [
            _candidate_description(candidate)
            for candidate in selected_pool
        ]
        return VersionDetection(
            candidates=all_candidates,
            conflicts=["版本候选值冲突：" + "；".join(descriptions)],
        )

    selected = next(iter(values))
    return VersionDetection(
        selected_version=selected,
        selection_reason=_selection_reason(selected_pool),
        candidates=all_candidates,
    )


def _filename_candidate(source_uri: str) -> Optional[VersionCandidate]:
    name = unquote(urlparse(source_uri).path.rsplit("/", 1)[-1])
    if not name:
        return None
    stem = re.sub(r"\.zip$", "", name, flags=re.IGNORECASE)
    match = VERSION_PATTERN.search(stem)
    if match is None:
        return None
    return VersionCandidate(
        source="zip-filename",
        path=name,
        key=None,
        value=match.group(1),
        priority=40,
        scope="filename",
    )


def _selection_reason(candidates: List[VersionCandidate]) -> str:
    highest = max(candidate.priority for candidate in candidates)
    sources = sorted(
        {
            SOURCE_DISPLAY_NAMES.get(candidate.source, candidate.source)
            for candidate in candidates
            if candidate.priority == highest
        }
    )
    return "已从以下来源选择：" + "、".join(sources)


def _candidate_description(candidate: VersionCandidate) -> str:
    source = SOURCE_DISPLAY_NAMES.get(candidate.source, candidate.source)
    return f"{source}：{candidate.path}={candidate.value}"
