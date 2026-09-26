"""各 Skill 共用的确定性持久化和 attempt 生命周期 API。"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable, Optional, Tuple, Union

from .downloader import DownloadResult, download_source
from .errors import AttemptError, ContractError, DownloadError, PrerequisiteError
from .locking import exclusive_lock
from .models import (
    ConnectorInfo,
    DocumentReference,
    Pipeline,
    Prerequisite,
    Result,
    ResultStatus,
    SourceMetadata,
    SourceReference,
    StageSummary,
    Task,
    TaskPaths,
    Trigger,
    WorkItem,
    utc_now,
)
from .paths import HarnessPaths, STAGE_DIRS, STAGE_PREREQUISITES, normalize_connector_name, validate_stage
from .yamlio import atomic_write_yaml, load_model, sha256_file


class HarnessCore:
    """基于文件的 Core 实现。

    ``work_items_root`` 指向包含各工作项目录的目录，通常是
    ``<repository>/work-items``。
    """

    def __init__(self, work_items_root: Path):
        self.paths = HarnessPaths(work_items_root)
        self.paths.ensure_layout()

    def create_or_locate_work_item(
        self,
        name: str,
        download: DownloadResult,
        documents: Optional[Iterable[str]] = None,
    ) -> Tuple[WorkItem, bool]:
        """创建或查找由规范化名称和 ZIP 指纹确定的工作项。"""

        normalized_name = normalize_connector_name(name)
        with exclusive_lock(self.paths.lock_path()):
            existing_id = self.paths.find_by_identity(normalized_name, download.sha256)
            if existing_id is not None:
                work_item = self.load_work_item(existing_id)
                self._merge_source_metadata(work_item, download)
                self._merge_documents(work_item, documents or [])
                atomic_write_yaml(self.paths.work_item_file(existing_id), work_item)
                self._ensure_pipeline(existing_id)
                return work_item, False

            work_item_id = self._allocate_work_item_id(normalized_name, download.sha256)
            source = SourceMetadata(
                references=[SourceReference(uri=download.requested_uri, kind="original")],
                resolved_uri=download.resolved_uri,
                sha256=download.sha256,
                size_bytes=download.size_bytes,
                etag=download.etag,
                last_modified=download.last_modified,
                verified_at=utc_now(),
            )
            work_item = WorkItem(
                work_item_id=work_item_id,
                connector=ConnectorInfo(name=name, normalized_name=normalized_name),
                source=source,
                documents=[DocumentReference(uri=uri, kind="official_documentation") for uri in documents or []],
            )
            work_item_dir = self.paths.work_item_dir(work_item_id)
            work_item_dir.mkdir(parents=True, exist_ok=False)
            atomic_write_yaml(self.paths.work_item_file(work_item_id), work_item)
            self._write_initial_pipeline(work_item_id)
            return work_item, True

    def load_work_item(self, work_item_id: str) -> WorkItem:
        return load_model(self.paths.work_item_file(work_item_id), WorkItem)

    def load_pipeline(self, work_item_id: str) -> Pipeline:
        return load_model(self.paths.pipeline_file(work_item_id), Pipeline)

    def acquire_source(
        self,
        work_item_id: str,
        timeout_seconds: float = 30.0,
        max_attempts: int = 3,
    ) -> DownloadResult:
        """下载第一个可访问且内容指纹与工作项一致的源归档。"""

        work_item = self.load_work_item(work_item_id)
        expected_sha256 = work_item.source.sha256
        if not expected_sha256:
            raise ContractError("工作项缺少源 ZIP SHA-256，无法重新获取原始归档")

        candidate_uris: list[str] = []
        for reference in work_item.source.references:
            if reference.uri not in candidate_uris:
                candidate_uris.append(reference.uri)
        if work_item.source.resolved_uri and work_item.source.resolved_uri not in candidate_uris:
            candidate_uris.append(work_item.source.resolved_uri)
        if not candidate_uris:
            raise DownloadError("工作项没有可用于重新获取源 ZIP 的引用")

        failures: list[str] = []
        for index, uri in enumerate(candidate_uris, start=1):
            try:
                download = download_source(
                    uri,
                    timeout_seconds=timeout_seconds,
                    max_attempts=max_attempts,
                )
            except DownloadError as exc:
                failures.append(f"引用 #{index} 下载失败：{exc}")
                continue

            if download.sha256 != expected_sha256:
                download.temporary_path.unlink(missing_ok=True)
                failures.append(
                    f"引用 #{index} 内容指纹不匹配：期望 {expected_sha256}，实际 {download.sha256}"
                )
                continue

            try:
                with exclusive_lock(self.paths.lock_path()):
                    current = self.load_work_item(work_item_id)
                    if current.source.sha256 != expected_sha256:
                        raise ContractError("获取源 ZIP 期间工作项内容指纹发生变化")
                    self._merge_source_metadata(current, download)
                    atomic_write_yaml(self.paths.work_item_file(work_item_id), current)
            except Exception:
                download.temporary_path.unlink(missing_ok=True)
                raise
            return download

        detail = "；".join(failures) if failures else "没有可用引用"
        raise DownloadError(f"无法获取与工作项内容指纹一致的源 ZIP：{detail}")

    def update_connector_version(self, work_item_id: str, version: str) -> WorkItem:
        """设置此前未知的版本，不覆盖已有冲突。"""

        cleaned = version.strip()
        if not cleaned or any(character in cleaned for character in "\r\n"):
            raise ContractError("连接器版本必须是非空的单行值")
        with exclusive_lock(self.paths.lock_path()):
            work_item = self.load_work_item(work_item_id)
            current = work_item.connector.version
            if current is not None and current != cleaned:
                raise ContractError(f"工作项已有版本 {current!r}，无法替换为 {cleaned!r}")
            work_item.connector.version = cleaned
            atomic_write_yaml(self.paths.work_item_file(work_item_id), work_item)
            return work_item

    def prepare_attempt(
        self,
        work_item_id: str,
        stage: str,
        trigger: Optional[Union[Trigger, dict[str, Any]]] = None,
        inputs: Optional[dict[str, Any]] = None,
        runtime: Optional[dict[str, Any]] = None,
    ) -> Task:
        """校验前置条件并创建不可变的 task 描述。"""

        validate_stage(stage)
        supplied_trigger = Trigger.model_validate(trigger or {"mode": "manual", "requested_by": "user"})
        with exclusive_lock(self.paths.lock_path()):
            work_item = self.load_work_item(work_item_id)
            pipeline = self.load_pipeline(work_item_id)
            prerequisites = self._resolve_prerequisites(work_item_id, pipeline, stage)
            attempt_id = self.paths.next_attempt_id(work_item_id, stage)
            attempt_dir = self.paths.attempt_dir(work_item_id, stage, attempt_id)
            attempt_dir.mkdir(parents=True, exist_ok=False)
            (attempt_dir / "outputs").mkdir()
            (attempt_dir / "evidence").mkdir()

            task_trigger = supplied_trigger.model_copy(update={"stage": stage, "attempt_id": attempt_id})
            task_inputs = dict(inputs or {})
            task_inputs.setdefault(
                "source",
                {"metadata": "work-item.yaml", "expected_sha256": work_item.source.sha256},
            )
            for prerequisite in prerequisites:
                key = f"{prerequisite.stage}_result"
                task_inputs.setdefault(key, prerequisite.result)
            task = Task(
                work_item_id=work_item_id,
                attempt_id=attempt_id,
                stage=stage,
                trigger=task_trigger,
                skill={"name": f"connector-{stage}", "version": 1},
                paths=TaskPaths(attempt=self._relative_to_work_item(work_item_id, attempt_dir)),
                inputs=task_inputs,
                prerequisites=prerequisites,
                runtime=runtime or {"kafka_version": "3.9.1", "kafka_connect_version": "3.9.1"},
            )
            atomic_write_yaml(attempt_dir / "task.yaml", task)
            return task

    def load_task(self, work_item_id: str, attempt_id: str, stage: str) -> Task:
        return load_model(self.paths.attempt_dir(work_item_id, stage, attempt_id) / "task.yaml", Task)

    def commit_result(self, result: Result) -> Result:
        """校验并登记结果，然后更新流水线摘要。"""

        validate_stage(result.stage)
        with exclusive_lock(self.paths.lock_path()):
            attempt_dir = self.paths.attempt_dir(result.work_item_id, result.stage, result.attempt_id)
            task_path = attempt_dir / "task.yaml"
            if not task_path.is_file():
                raise AttemptError(f"尝试任务文件不存在：{task_path}")
            task = load_model(task_path, Task)
            if task.work_item_id != result.work_item_id or task.stage != result.stage or task.attempt_id != result.attempt_id:
                raise AttemptError("结果身份与任务描述不匹配")
            result_path = attempt_dir / "result.yaml"
            if result_path.exists():
                raise AttemptError(f"该尝试已经存在结果：{result_path}")

            self._validate_result_files(attempt_dir, result)
            if result.status != ResultStatus.SUCCEEDED and not result.issues:
                raise ContractError(f"{result.status.value} 结果至少必须包含一个问题")
            atomic_write_yaml(result_path, result)

            pipeline = self.load_pipeline(result.work_item_id)
            summary = pipeline.stages.setdefault(result.stage, StageSummary())
            if result.attempt_id not in summary.attempts:
                summary.attempts.append(result.attempt_id)
            summary.latest_attempt = result.attempt_id
            summary.status = result.status
            if result.status == ResultStatus.SUCCEEDED:
                summary.latest_successful_attempt = result.attempt_id
            pipeline.pipeline_version += 1
            pipeline.updated_at = utc_now()
            pipeline.last_trigger = task.trigger
            atomic_write_yaml(self.paths.pipeline_file(result.work_item_id), pipeline)
            return result

    def latest_successful_attempt(self, work_item_id: str, stage: str) -> Optional[str]:
        validate_stage(stage)
        return self.load_pipeline(work_item_id).stages[stage].latest_successful_attempt

    def status(self, work_item_id: str) -> dict[str, Any]:
        """返回当前工作项的机器可读摘要。"""

        work_item = self.load_work_item(work_item_id)
        pipeline = self.load_pipeline(work_item_id)
        return {
            "work_item": work_item.model_dump(mode="json", exclude_none=False),
            "pipeline": pipeline.model_dump(mode="json", exclude_none=False),
        }

    def _resolve_prerequisites(self, work_item_id: str, pipeline: Pipeline, stage: str) -> list[Prerequisite]:
        prerequisites: list[Prerequisite] = []
        for prerequisite_stage in STAGE_PREREQUISITES[stage]:
            summary = pipeline.stages[prerequisite_stage]
            if summary.latest_successful_attempt is None:
                raise PrerequisiteError(
                    f"阶段 {stage!r} 必须先存在成功的 {prerequisite_stage!r} attempt"
                )
            attempt_id = summary.latest_successful_attempt
            result_path = self._relative_to_work_item(
                work_item_id,
                self.paths.attempt_dir(work_item_id, prerequisite_stage, attempt_id) / "result.yaml",
            )
            prerequisites.append(
                Prerequisite(stage=prerequisite_stage, attempt_id=attempt_id, result=result_path)
            )
        return prerequisites

    def _merge_source_metadata(self, work_item: WorkItem, download: DownloadResult) -> None:
        if work_item.source.sha256 != download.sha256:
            raise ContractError("下载源与现有工作项内容指纹不匹配")
        if not any(reference.uri == download.requested_uri for reference in work_item.source.references):
            work_item.source.references.append(SourceReference(uri=download.requested_uri, kind="original"))
        work_item.source.resolved_uri = download.resolved_uri
        work_item.source.size_bytes = download.size_bytes
        work_item.source.etag = download.etag
        work_item.source.last_modified = download.last_modified
        work_item.source.verified_at = utc_now()

    def _merge_documents(self, work_item: WorkItem, documents: Iterable[str]) -> None:
        existing = {document.uri for document in work_item.documents}
        for uri in documents:
            if uri not in existing:
                work_item.documents.append(DocumentReference(uri=uri, kind="official_documentation"))
                existing.add(uri)

    def _write_initial_pipeline(self, work_item_id: str) -> None:
        pipeline = Pipeline(
            work_item_id=work_item_id,
            stages={stage: StageSummary() for stage in STAGE_DIRS},
        )
        atomic_write_yaml(self.paths.pipeline_file(work_item_id), pipeline)

    def _ensure_pipeline(self, work_item_id: str) -> None:
        pipeline_path = self.paths.pipeline_file(work_item_id)
        if not pipeline_path.exists():
            self._write_initial_pipeline(work_item_id)

    def _allocate_work_item_id(self, normalized_name: str, sha256: str) -> str:
        for length in (12, 16, 20, 32, 64):
            candidate = f"{normalized_name}-{sha256[:length]}"
            if not self.paths.work_item_dir(candidate).exists():
                return candidate
        suffix = 2
        base = f"{normalized_name}-{sha256}"
        while self.paths.work_item_dir(f"{base}-{suffix}").exists():
            suffix += 1
        return f"{base}-{suffix}"

    def _relative_to_work_item(self, work_item_id: str, path: Path) -> str:
        return path.relative_to(self.paths.work_item_dir(work_item_id)).as_posix()

    def _validate_result_files(self, attempt_dir: Path, result: Result) -> None:
        if not (attempt_dir / "report.md").is_file():
            raise ContractError("每个已提交的 attempt 都必须包含 report.md")
        for output in result.outputs:
            relative = _validate_result_path(output.path, "outputs")
            path = attempt_dir / relative
            if not path.is_file():
                raise ContractError(f"声明的输出文件不存在：{output.path}")
            if output.sha256 is not None and sha256_file(path) != output.sha256:
                raise ContractError(f"声明的输出文件校验和不匹配：{output.path}")
        for evidence in result.evidence:
            relative = _validate_result_path(evidence.path, "evidence")
            if not (attempt_dir / relative).exists():
                raise ContractError(f"声明的证据不存在：{evidence.path}")


def _validate_result_path(value: str, expected_root: str) -> Path:
    path = Path(value)
    if path.is_absolute() or ".." in path.parts or not path.parts or path.parts[0] != expected_root:
        raise ContractError(f"结果路径必须位于 {expected_root}/ 下：{value!r}")
    return path
