
import pytest

from relay.config.schema import (
    PipelineConfig,
    SourceConfig,
    DestinationConfig,
    ExecutionConfig,
)
from relay.engine.context import ExecutionContext
from relay.engine.events import EventRecorder
from relay.engine.task_executor import TaskExecutor
from relay.models.domain import PipelineRun, RunStatus


@pytest.fixture
def sample_config():
    return PipelineConfig(
        name="test-pipeline",
        source=SourceConfig(
            type="postgres",
            connection="source_db",
        ),
        destination=DestinationConfig(
            type="s3",
            bucket="test-bucket",
        ),
        execution=ExecutionConfig(
            batch_size=100,
            retries=2,
            timeout_seconds=60,
        ),
    )


@pytest.fixture
def execution_context(sample_config):
    run = PipelineRun(
        pipeline_name=sample_config.name,
        status=RunStatus.RUNNING,
    )

    return ExecutionContext(
        config=sample_config,
        run=run,
    )


@pytest.fixture
def event_recorder():
    return EventRecorder()


@pytest.fixture
def task_executor(event_recorder):
    return TaskExecutor(event_recorder=event_recorder)
