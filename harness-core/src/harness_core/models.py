"""DESIGN.md 所定义文件契约的 Pydantic 模型。"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator


SCHEMA_VERSION = 1
ORCHESTRATOR_REQUESTER = re.compile(
    r"^connector-orchestrator:[A-Za-z0-9][A-Za-z0-9._-]*$"
)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class ContractModel(BaseModel):
    """允许增加字段，以兼容未来版本文件的基础模型。"""

    model_config = ConfigDict(extra="allow", populate_by_name=True)


class ResultStatus(str, Enum):
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    NEEDS_HUMAN = "NEEDS_HUMAN"
    UNSUPPORTED = "UNSUPPORTED"


class SourceReference(ContractModel):
    uri: str
    kind: str = "original"
    added_at: datetime = Field(default_factory=utc_now)


class DocumentReference(ContractModel):
    uri: str
    kind: str = "supplemental"
    added_at: datetime = Field(default_factory=utc_now)


class ConnectorInfo(ContractModel):
    name: str
    normalized_name: str
    version: Optional[str] = None


class SourceMetadata(ContractModel):
    references: List[SourceReference] = Field(default_factory=list)
    resolved_uri: Optional[str] = None
    sha256: Optional[str] = None
    size_bytes: Optional[int] = None
    etag: Optional[str] = None
    last_modified: Optional[str] = None
    verified_at: Optional[datetime] = None


class ExecutionAssumptions(ContractModel):
    trust_model: str = "trusted_single_user"
    execution_mode: str = "host"


class WorkItem(ContractModel):
    schema_version: int = SCHEMA_VERSION
    work_item_id: str
    created_at: datetime = Field(default_factory=utc_now)
    connector: ConnectorInfo
    source: SourceMetadata
    documents: List[DocumentReference] = Field(default_factory=list)
    execution_assumptions: ExecutionAssumptions = Field(default_factory=ExecutionAssumptions)


class Trigger(ContractModel):
    mode: str = "manual"
    requested_by: Optional[str] = "user"
    stage: Optional[str] = None
    attempt_id: Optional[str] = None

    @model_validator(mode="after")
    def validate_orchestration_identity(self) -> "Trigger":
        requester = self.requested_by or ""
        if self.mode == "orchestrated":
            if ORCHESTRATOR_REQUESTER.fullmatch(requester) is None:
                raise ValueError(
                    "orchestrated trigger.requested_by 必须使用 "
                    "connector-orchestrator:<run_id>"
                )
        elif requester.startswith("connector-orchestrator:"):
            raise ValueError("connector-orchestrator requester 必须使用 orchestrated mode")
        return self


class StageSummary(ContractModel):
    latest_attempt: Optional[str] = None
    latest_successful_attempt: Optional[str] = None
    attempts: List[str] = Field(default_factory=list)
    status: Optional[ResultStatus] = None


class Pipeline(ContractModel):
    schema_version: int = SCHEMA_VERSION
    work_item_id: str
    pipeline_version: int = 1
    updated_at: datetime = Field(default_factory=utc_now)
    last_trigger: Optional[Trigger] = None
    stages: Dict[str, StageSummary]


class TaskPaths(ContractModel):
    work_item: str = "."
    attempt: str


class SkillReference(ContractModel):
    name: str
    version: int = 1


class Prerequisite(ContractModel):
    stage: str
    attempt_id: str
    result: str


class Task(ContractModel):
    schema_version: int = SCHEMA_VERSION
    work_item_id: str
    attempt_id: str
    stage: str
    created_at: datetime = Field(default_factory=utc_now)
    trigger: Trigger = Field(default_factory=Trigger)
    skill: SkillReference
    paths: TaskPaths
    inputs: Dict[str, Any] = Field(default_factory=dict)
    prerequisites: List[Prerequisite] = Field(default_factory=list)
    runtime: Dict[str, Any] = Field(default_factory=lambda: {"kafka_version": "3.9.1", "kafka_connect_version": "3.9.1"})


class OutputReference(ContractModel):
    path: str
    sha256: Optional[str] = None


class EvidenceReference(ContractModel):
    path: str


class Issue(ContractModel):
    id: str
    category: str
    severity: str = "error"
    summary: str
    expected: Optional[str] = None
    actual: Optional[str] = None
    reproducible: Optional[bool] = None
    evidence: List[str] = Field(default_factory=list)
    suggested_action: Optional[str] = None


class Result(ContractModel):
    schema_version: int = SCHEMA_VERSION
    work_item_id: str
    attempt_id: str
    stage: str
    status: ResultStatus
    started_at: datetime
    finished_at: datetime
    summary: str
    outputs: List[OutputReference] = Field(default_factory=list)
    evidence: List[EvidenceReference] = Field(default_factory=list)
    issues: List[Issue] = Field(default_factory=list)
    project_fingerprint: Optional[str] = None


class ArchiveFile(ContractModel):
    path: str
    size_bytes: int
    sha256: Optional[str] = None
    kind: str = "file"
    compression_method: Optional[int] = None


class ArchiveManifest(ContractModel):
    schema_version: int = SCHEMA_VERSION
    archive_sha256: str
    size_bytes: int
    file_count: int
    files: List[ArchiveFile] = Field(default_factory=list)
    nested_jars: List[str] = Field(default_factory=list)


class VersionCandidate(ContractModel):
    source: str
    path: str
    key: Optional[str] = None
    value: str
    priority: int
    scope: str = "archive"


class VersionDetection(ContractModel):
    schema_version: int = SCHEMA_VERSION
    selected_version: Optional[str] = None
    selection_reason: Optional[str] = None
    candidates: List[VersionCandidate] = Field(default_factory=list)
    conflicts: List[str] = Field(default_factory=list)
    manual_override: Optional[str] = None


class SourceResolution(ContractModel):
    schema_version: int = SCHEMA_VERSION
    requested_uri: str
    resolved_uri: str
    status_code: int
    content_type: Optional[str] = None
    etag: Optional[str] = None
    last_modified: Optional[str] = None
    size_bytes: int
    sha256: str
    verified_at: datetime = Field(default_factory=utc_now)


class Component(ContractModel):
    path: str
    kind: str
    size_bytes: int
    sha256: str
    manifest: Dict[str, str] = Field(default_factory=dict)
    pom_properties: List[Dict[str, str]] = Field(default_factory=list)
    service_loader_files: List[str] = Field(default_factory=list)
    descriptor_files: List[str] = Field(default_factory=list)


class ComponentInventory(ContractModel):
    schema_version: int = SCHEMA_VERSION
    archive_sha256: str
    components: List[Component] = Field(default_factory=list)
