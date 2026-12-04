from __future__ import annotations

import io
import json
import subprocess
import sys
import threading
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Iterator

import pytest
import yaml

from harness_core.archive import inspect_archive
from harness_core.core import HarnessCore
from harness_core.downloader import DownloadResult, download_source
from harness_core.errors import ArchiveError, ContractError, DownloadError, PrerequisiteError
from harness_core.init_stage import execute_init
from harness_core.models import ResultStatus, SourceReference
from harness_core.yamlio import atomic_write_yaml


class _PayloadHandler(BaseHTTPRequestHandler):
    payloads: dict[str, bytes] = {}

    def do_GET(self) -> None:  # noqa: N802
        payload = self.payloads.get(self.path)
        if payload is None:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/zip")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("ETag", '"fixture"')
        self.send_header("Last-Modified", "Sat, 26 Sep 2026 00:00:00 GMT")
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        return


@pytest.fixture()
def source_server() -> Iterator[tuple[str, callable]]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _PayloadHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_uri = f"http://127.0.0.1:{server.server_port}"

    def publish(path: str, payload: bytes) -> str:
        _PayloadHandler.payloads[path] = payload
        return f"{base_uri}{path}"

    try:
        yield base_uri, publish
    finally:
        server.shutdown()
        thread.join(timeout=5)
        _PayloadHandler.payloads.clear()


def _plugin_zip(version: str | None = "1.2.3") -> bytes:
    nested_buffer = io.BytesIO()
    with zipfile.ZipFile(nested_buffer, "w") as nested:
        nested.writestr(
            "META-INF/MANIFEST.MF",
            (
                f"Manifest-Version: 1.0\nImplementation-Version: {version}\n\n"
                if version is not None
                else "Manifest-Version: 1.0\n\n"
            ),
        )
        if version is not None:
            nested.writestr(
                "META-INF/maven/example/demo/pom.properties",
                f"groupId=example\nartifactId=demo\nversion={version}\n",
            )
        nested.writestr("META-INF/services/example.Connector", "example.DemoConnector\n")
        nested.writestr("example/DemoConnector.class", b"class-bytes")

    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("lib/", b"")
        if version is not None:
            archive.writestr("manifest.json", json.dumps({"name": "demo", "version": version}))
            archive.writestr(
                "META-INF/MANIFEST.MF",
                f"Manifest-Version: 1.0\nImplementation-Version: {version}\n\n",
            )
            archive.writestr(
                "META-INF/maven/example/demo/pom.properties",
                f"groupId=example\nartifactId=demo\nversion={version}\n",
            )
        archive.writestr("META-INF/services/example.Connector", "example.DemoConnector\n")
        archive.writestr("lib/demo-connector.jar", nested_buffer.getvalue())
        archive.writestr("README.txt", "fixture")
    return output.getvalue()


def _run_init(core: HarnessCore, name: str, uri: str, version: str | None = None):
    download = download_source(uri)
    try:
        work_item, created = core.create_or_locate_work_item(name, download)
        task = core.prepare_attempt(work_item.work_item_id, "init")
        result = execute_init(core, task, download, manual_version=version)
        return work_item, created, result
    finally:
        download.temporary_path.unlink(missing_ok=True)


def test_init_success_records_inventory_and_never_persists_zip(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    uri = publish("/demo-1.2.3.zip", _plugin_zip())
    core = HarnessCore(tmp_path / "work-items")

    work_item, created, result = _run_init(core, "Demo Connector", uri)

    assert created is True
    assert result.status == ResultStatus.SUCCEEDED
    assert core.load_work_item(work_item.work_item_id).connector.version == "1.2.3"
    attempt_dir = core.paths.attempt_dir(work_item.work_item_id, "init", result.attempt_id)
    assert (attempt_dir / "outputs/archive-manifest.yaml").is_file()
    assert (attempt_dir / "outputs/component-inventory.yaml").is_file()
    assert (attempt_dir / "outputs/version-detection.yaml").is_file()
    manifest = yaml.safe_load((attempt_dir / "outputs/archive-manifest.yaml").read_text())
    assert "lib/demo-connector.jar" in manifest["nested_jars"]
    detection = yaml.safe_load((attempt_dir / "outputs/version-detection.yaml").read_text())
    assert detection["selection_reason"] == "已从以下来源选择：插件描述文件"
    report = (attempt_dir / "report.md").read_text()
    evidence = (attempt_dir / "evidence/init-summary.txt").read_text()
    assert "# 初始化尝试（Init）：" in report
    assert "尝试 ID:" in evidence
    assert "attempt ID:" not in evidence
    assert not list((tmp_path / "work-items").rglob("*.zip"))


def test_init_cli_records_orchestrated_trigger(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    uri = publish("/orchestrated-demo-1.2.3.zip", _plugin_zip())
    work_root = tmp_path / "work-items"
    run_init = (
        Path(__file__).resolve().parents[1]
        / "skills/connector-init/scripts/run_init.py"
    )

    completed = subprocess.run(
        [
            sys.executable,
            str(run_init),
            "init",
            "--name",
            "Demo Connector",
            "--zip",
            uri,
            "--work-root",
            str(work_root),
            "--trigger-mode",
            "orchestrated",
            "--requested-by",
            "connector-orchestrator:run-123",
            "--json",
        ],
        check=True,
        capture_output=True,
        text=True,
    )

    payload = json.loads(completed.stdout)
    task = HarnessCore(work_root).load_task(
        payload["work_item_id"], payload["attempt_id"], "init"
    )
    assert task.trigger.mode == "orchestrated"
    assert task.trigger.requested_by == "connector-orchestrator:run-123"


def test_same_name_and_bytes_reuse_work_item_but_create_new_attempt(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    uri = publish("/demo-1.2.3.zip", _plugin_zip())
    core = HarnessCore(tmp_path / "work-items")

    first_item, first_created, first_result = _run_init(core, "demo", uri)
    second_item, second_created, second_result = _run_init(core, "demo", uri)

    assert first_created is True
    assert second_created is False
    assert second_item.work_item_id == first_item.work_item_id
    assert first_result.attempt_id == "init-0001"
    assert second_result.attempt_id == "init-0002"
    pipeline = core.load_pipeline(first_item.work_item_id)
    assert pipeline.stages["init"].attempts == ["init-0001", "init-0002"]
    assert pipeline.stages["init"].latest_successful_attempt == "init-0002"


def test_same_name_and_bytes_from_different_urls_append_source_reference(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    payload = _plugin_zip()
    first_uri = publish("/first-1.2.3.zip", payload)
    second_uri = publish("/mirror-1.2.3.zip", payload)
    core = HarnessCore(tmp_path / "work-items")

    item, _, _ = _run_init(core, "demo", first_uri)
    mirrored_item, created, _ = _run_init(core, "demo", second_uri)

    assert created is False
    assert mirrored_item.work_item_id == item.work_item_id
    references = core.load_work_item(item.work_item_id).source.references
    assert [reference.uri for reference in references] == [first_uri, second_uri]


def test_same_bytes_with_different_names_create_independent_work_items(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    uri = publish("/demo-1.2.3.zip", _plugin_zip())
    core = HarnessCore(tmp_path / "work-items")

    first_item, _, _ = _run_init(core, "source-demo", uri)
    second_item, second_created, _ = _run_init(core, "renamed-demo", uri)

    assert second_created is True
    assert first_item.work_item_id != second_item.work_item_id
    assert len(list(core.paths.iter_work_item_ids())) == 2


def test_unicode_connector_name_is_supported(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    uri = publish("/demo-1.2.3.zip", _plugin_zip())
    core = HarnessCore(tmp_path / "work-items")

    item, created, result = _run_init(core, "演示连接器", uri)

    assert created is True
    assert result.status == ResultStatus.SUCCEEDED
    assert item.connector.normalized_name == "演示连接器"
    assert item.work_item_id.startswith("演示连接器-")


def test_missing_version_returns_needs_human_and_can_be_retried_with_override(
    tmp_path: Path, source_server
) -> None:
    _, publish = source_server
    uri = publish("/demo-without-version.zip", _plugin_zip(version=None))
    core = HarnessCore(tmp_path / "work-items")

    item, _, first_result = _run_init(core, "demo", uri)
    assert first_result.status == ResultStatus.NEEDS_HUMAN
    assert core.load_work_item(item.work_item_id).connector.version is None

    second_item, created, second_result = _run_init(core, "demo", uri, version="9.9.9")
    assert created is False
    assert second_item.work_item_id == item.work_item_id
    assert second_result.status == ResultStatus.SUCCEEDED
    assert core.load_work_item(item.work_item_id).connector.version == "9.9.9"
    detection = yaml.safe_load(
        (
            core.paths.attempt_dir(item.work_item_id, "init", second_result.attempt_id)
            / "outputs/version-detection.yaml"
        ).read_text()
    )
    assert detection["selection_reason"] == "使用人工确认的版本覆盖值"


def test_invalid_zip_returns_failed_and_keeps_only_metadata(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    uri = publish("/not-a-zip.zip", b"not a zip")
    core = HarnessCore(tmp_path / "work-items")

    item, _, result = _run_init(core, "broken", uri)

    assert result.status == ResultStatus.FAILED
    attempt_dir = core.paths.attempt_dir(item.work_item_id, "init", result.attempt_id)
    assert (attempt_dir / "outputs/error.yaml").is_file()
    assert not list((tmp_path / "work-items").rglob("*.zip"))


def test_stage_prepare_enforces_successful_prerequisites(tmp_path: Path) -> None:
    core = HarnessCore(tmp_path / "work-items")
    source_path = tmp_path / "source.zip"
    source_path.write_bytes(b"placeholder")
    item, _ = core.create_or_locate_work_item(
        "demo",
        DownloadResult(
            requested_uri="https://example.test/demo.zip",
            resolved_uri="https://example.test/demo.zip",
            status_code=200,
            content_type="application/zip",
            etag=None,
            last_modified=None,
            size_bytes=source_path.stat().st_size,
            sha256="a" * 64,
            temporary_path=source_path,
        ),
    )
    with pytest.raises(PrerequisiteError):
        core.prepare_attempt(item.work_item_id, "evaluate")


def test_archive_inspection_rejects_path_traversal(tmp_path: Path) -> None:
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as handle:
        handle.writestr("../escape.txt", "bad")
    path = tmp_path / "connector-factory2-test.zip"
    path.write_bytes(archive.getvalue())
    try:
        with pytest.raises(ArchiveError):
            inspect_archive(path, "a" * 64, path.stat().st_size, "demo")
    finally:
        path.unlink(missing_ok=True)


def test_work_item_paths_reject_traversal(tmp_path: Path) -> None:
    core = HarnessCore(tmp_path / "work-items")
    with pytest.raises(ContractError):
        core.status("../outside")


def test_downloader_accepts_only_http_and_https() -> None:
    with pytest.raises(DownloadError):
        download_source("file:///tmp/plugin.zip")


def test_acquire_source_falls_back_to_later_reference(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    uri = publish("/demo-1.2.3.zip", _plugin_zip())
    core = HarnessCore(tmp_path / "work-items")
    item, _, _ = _run_init(core, "demo", uri)

    work_item = core.load_work_item(item.work_item_id)
    work_item.source.references.insert(
        0,
        SourceReference(uri=uri.replace("demo-1.2.3.zip", "missing.zip"), kind="mirror"),
    )
    atomic_write_yaml(core.paths.work_item_file(item.work_item_id), work_item)

    download = core.acquire_source(item.work_item_id, max_attempts=1)
    try:
        assert download.sha256 == item.source.sha256
        assert download.requested_uri == uri
    finally:
        download.temporary_path.unlink(missing_ok=True)


def test_acquire_source_rejects_changed_content(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    uri = publish("/demo-1.2.3.zip", _plugin_zip())
    core = HarnessCore(tmp_path / "work-items")
    item, _, _ = _run_init(core, "demo", uri)
    publish("/demo-1.2.3.zip", _plugin_zip(version="9.9.9"))

    with pytest.raises(DownloadError, match="内容指纹不匹配"):
        core.acquire_source(item.work_item_id, max_attempts=1)


def test_prepare_evaluate_keeps_source_outside_work_item(tmp_path: Path, source_server) -> None:
    _, publish = source_server
    uri = publish("/demo-1.2.3.zip", _plugin_zip())
    work_root = tmp_path / "work-items"
    core = HarnessCore(work_root)
    item, _, _ = _run_init(core, "demo", uri)
    repository_root = Path(__file__).resolve().parents[1]
    prepare_script = repository_root / "skills/connector-evaluate/scripts/prepare_evaluate.py"
    cleanup_script = repository_root / "skills/connector-evaluate/scripts/cleanup_runtime.py"

    completed = subprocess.run(
        [
            sys.executable,
            str(prepare_script),
            "--work-item",
            item.work_item_id,
            "--work-root",
            str(work_root),
            "--trigger-mode",
            "orchestrated",
            "--requested-by",
            "connector-orchestrator:run-123",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    payload = json.loads(completed.stdout)
    source_zip = Path(payload["source_zip"])
    runtime_dir = Path(payload["runtime_dir"])
    try:
        assert payload["status"] == "READY"
        assert source_zip.is_file()
        assert not source_zip.is_relative_to(core.paths.work_item_dir(item.work_item_id))
        task = core.load_task(item.work_item_id, payload["attempt_id"], "evaluate")
        assert task.trigger.mode == "orchestrated"
        assert task.trigger.requested_by == "connector-orchestrator:run-123"
        assert task.inputs["archive_manifest"].endswith("outputs/archive-manifest.yaml")
        assert task.inputs["component_inventory"].endswith("outputs/component-inventory.yaml")
        assert (
            task.runtime["original_evaluation"]["confluent_image"]
            == "confluentinc/cp-kafka-connect:7.9.6"
        )
        assert task.runtime["rewritten_e2e"]["kafka_connect_version"] == "3.9.1"
        assert not list(core.paths.work_item_dir(item.work_item_id).rglob("*.zip"))
    finally:
        subprocess.run(
            [sys.executable, str(cleanup_script), "--runtime-dir", str(runtime_dir)],
            check=True,
            capture_output=True,
            text=True,
        )
    assert not runtime_dir.exists()
