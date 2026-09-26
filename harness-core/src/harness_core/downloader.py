"""HTTP(S) 源归档下载。"""

from __future__ import annotations

import hashlib
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from .errors import DownloadError


@dataclass(frozen=True)
class DownloadResult:
    requested_uri: str
    resolved_uri: str
    status_code: int
    content_type: Optional[str]
    etag: Optional[str]
    last_modified: Optional[str]
    size_bytes: int
    sha256: str
    temporary_path: Path


class _TransientDownloadError(DownloadError):
    pass


def download_source(uri: str, timeout_seconds: float = 30.0, max_attempts: int = 3) -> DownloadResult:
    parsed = urlparse(uri)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise DownloadError("源 URI 必须使用 http:// 或 https://")
    if max_attempts < 1:
        raise DownloadError("max_attempts 必须至少为 1")

    for attempt in range(max_attempts):
        try:
            return _download_once(uri, timeout_seconds)
        except _TransientDownloadError as exc:
            if attempt + 1 >= max_attempts:
                raise DownloadError(str(exc)) from exc
            time.sleep(min(0.25 * (2**attempt), 2.0))
    raise AssertionError("下载重试循环未返回结果或抛出异常")


def _download_once(uri: str, timeout_seconds: float) -> DownloadResult:

    request = Request(
        uri,
        headers={
            "Accept": "application/zip, application/octet-stream, */*",
            "User-Agent": "connector-factory2/0.1",
        },
        method="GET",
    )
    descriptor, temporary_name = tempfile.mkstemp(prefix="connector-factory2-", suffix=".zip")
    os.close(descriptor)
    temporary_path = Path(temporary_name)
    digest = hashlib.sha256()
    size_bytes = 0
    try:
        try:
            response = urlopen(request, timeout=timeout_seconds)
        except HTTPError as exc:
            if 500 <= exc.code < 600:
                raise _TransientDownloadError(f"源下载返回 HTTP {exc.code}") from exc
            raise DownloadError(f"源下载返回 HTTP {exc.code}") from exc
        except URLError as exc:
            raise _TransientDownloadError(f"源下载失败：{exc.reason}") from exc
        except OSError as exc:
            raise _TransientDownloadError("源下载失败") from exc

        with response:
            status_code = int(getattr(response, "status", 200) or 200)
            if 500 <= status_code < 600:
                raise _TransientDownloadError(f"源下载返回 HTTP {status_code}")
            with temporary_path.open("wb") as output:
                while chunk := response.read(1024 * 1024):
                    output.write(chunk)
                    digest.update(chunk)
                    size_bytes += len(chunk)
            resolved_uri = response.geturl()
            content_type = response.headers.get("Content-Type")
            etag = response.headers.get("ETag")
            last_modified = response.headers.get("Last-Modified")
    except Exception:
        temporary_path.unlink(missing_ok=True)
        raise

    return DownloadResult(
        requested_uri=uri,
        resolved_uri=resolved_uri,
        status_code=status_code,
        content_type=content_type,
        etag=etag,
        last_modified=last_modified,
        size_bytes=size_bytes,
        sha256=digest.hexdigest(),
        temporary_path=temporary_path,
    )
