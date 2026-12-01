from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import Enum
from typing import Any
from uuid import UUID, uuid4


def utc_now() -> datetime:
    return datetime.now(UTC)

class RunStatus(str, Enum):
    PENDING= "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

class TaskStatus(str, Enum): 
    PENDING= "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"

@dataclass
class BatchRun: #Tracks one chunk of records
    task_run_id: UUID
    batch_number: int
    id: UUID = field(default_factory=uuid4)
    status: TaskStatus = TaskStatus.PENDING
    records_read: int = 0
    records_written: int = 0

@dataclass
class TaskRun: #Tracks one execution stage
    run_id: UUID
    task_name: str
    id: UUID = field(default_factory=uuid4)
    status: TaskStatus = TaskStatus.PENDING
    started_at: datetime = None
    finished_at: datetime = None
    batch_runs: list[BatchRun] = field(default_factory=list)

@dataclass
class PipelineRun: #Tracks one complete execution
    pipeline_name: str
    id: UUID = field(default_factory=uuid4)
    status: RunStatus = RunStatus.PENDING
    started_at: datetime = None
    finished_at: datetime = None
    task_runs: list[TaskRun] = field(default_factory=list)

@dataclass
class Checkpoint: #Stores recovery position
    task_run_id: UUID
    sequence: int
    cursor: dict[str, Any]
    updated_at: datetime = field(default_factory=utc_now)

@dataclass
class ExecutionEvent: #Records what happened and when
    run_id: UUID
    event_type: str
    message: str
    id: UUID = field(default_factory=uuid4)
    task_run_id: UUID | None = None
    batch_run_id: UUID | None = None
    timestamp: datetime = field(default_factory=utc_now)
    details: dict[str, Any] = field(default_factory=dict)