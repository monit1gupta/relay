
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SourceConfig(StrictModel):
    type: Literal["postgres", "rest"]
    connection: str


class DestinationConfig(StrictModel):
    type: Literal["postgres", "s3"]
    connection: str | None = None
    bucket: str | None = None


class ExecutionConfig(StrictModel):
    batch_size: int = Field(default=1000, gt=0)
    retries: int = Field(default=3, ge=0)
    timeout_seconds: int = Field(default=300, gt=0)


class PipelineConfig(StrictModel):
    name: str
    source: SourceConfig
    destination: DestinationConfig
    execution: ExecutionConfig = Field(
        default_factory=ExecutionConfig
    )
