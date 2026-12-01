
from relay.models.domain import (
    PipelineRun,
    TaskRun,
    BatchRun,
    Checkpoint,
    ExecutionEvent,
    RunStatus,
    TaskStatus,
)


def test_pipeline_run_creation():
    run = PipelineRun(pipeline_name="postgres-to-s3")

    assert run.pipeline_name == "postgres-to-s3"
    assert run.status == RunStatus.PENDING
    assert run.id is not None


def test_task_belongs_to_pipeline_run():
    run = PipelineRun(pipeline_name="test")
    task = TaskRun(run_id=run.id, task_name="extract")

    assert task.run_id == run.id
    assert task.status == TaskStatus.PENDING


def test_batch_belongs_to_task():
    run = PipelineRun(pipeline_name="test")
    task = TaskRun(run_id=run.id, task_name="extract")
    batch = BatchRun(task_run_id=task.id, batch_number=1)

    assert batch.task_run_id == task.id
    assert batch.records_read == 0


def test_checkpoint_creation():
    run = PipelineRun(pipeline_name="test")
    task = TaskRun(run_id=run.id, task_name="extract")

    checkpoint = Checkpoint(
        task_run_id=task.id,
        sequence=1,
        cursor={"last_id": 100},
    )

    assert checkpoint.cursor["last_id"] == 100


def test_execution_event_creation():
    run = PipelineRun(pipeline_name="test")

    event = ExecutionEvent(
        run_id=run.id,
        event_type="pipeline.started",
        message="Pipeline execution started",
    )

    assert event.run_id == run.id
    assert event.event_type == "pipeline.started"
