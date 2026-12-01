
from relay.config.schema import PipelineConfig
from relay.engine.events import EventRecorder
from relay.engine.executor import PipelineExecutor
from relay.engine.task import Task
from relay.models.domain import RunStatus, TaskStatus


def make_config():
    return PipelineConfig.model_validate({
        "name": "test-pipeline",
        "source": {
            "type": "postgres",
            "connection": "source_db",
        },
        "destination": {
            "type": "s3",
            "bucket": "test-bucket",
        },
    })


def test_pipeline_execution_success():
    config = make_config()
    recorder = EventRecorder()
    executor = PipelineExecutor(event_recorder=recorder)

    run = executor.execute(
        config,
        tasks=[Task(name="extract", operation=lambda context, task_run: None)],
    )

    assert run.status == RunStatus.SUCCEEDED
    assert run.started_at is not None
    assert run.finished_at is not None


def test_pipeline_execution_failure():
    config = make_config()
    recorder = EventRecorder()
    executor = PipelineExecutor(event_recorder=recorder)

    def failing_operation(context, task_run):
        raise RuntimeError("Simulated failure")

    run = executor.execute(
        config,
        tasks=[Task(name="extract", operation=failing_operation)],
    )

    assert run.status == RunStatus.FAILED
    assert run.finished_at is not None

    events = recorder.get_events(run.id)

    failure_events = [
        event for event in events
        if event.event_type == "pipeline.failed"
    ]

    assert len(failure_events) == 1
    assert failure_events[0].details["error_type"] == "RuntimeError"
    assert failure_events[0].details["error_message"] == "Simulated failure"


def test_pipeline_execution_records_lifecycle():
    config = make_config()
    recorder = EventRecorder()
    executor = PipelineExecutor(event_recorder=recorder)

    run = executor.execute(
        config,
        tasks=[Task(name="extract", operation=lambda context, task_run: None)],
    )

    events = recorder.get_events(run.id)
    event_types = [event.event_type for event in events]

    assert event_types == [
        "pipeline.created",
        "pipeline.started",
        "task.created",
        "task.started",
        "task.succeeded",
        "pipeline.succeeded",
    ]


def test_operation_receives_execution_context():
    config = make_config()
    executor = PipelineExecutor()

    received_context = {}

    def operation(context, task_run):
        received_context["context"] = context

    run = executor.execute(
        config,
        tasks=[Task(name="capture-context", operation=operation)],
    )

    assert received_context["context"].run_id == run.id
    assert received_context["context"].pipeline_name == config.name


def test_pipeline_executes_tasks_in_order_and_retains_task_runs():
    config = make_config()
    recorder = EventRecorder()
    executor = PipelineExecutor(event_recorder=recorder)
    execution_order = []

    tasks = [
        Task(name="extract", operation=lambda context, task_run: execution_order.append("extract")),
        Task(name="transform", operation=lambda context, task_run: execution_order.append("transform")),
    ]

    run = executor.execute(config, tasks=tasks)

    assert execution_order == ["extract", "transform"]
    assert run.status == RunStatus.SUCCEEDED
    assert [task_run.task_name for task_run in run.task_runs] == [
        "extract",
        "transform",
    ]
    assert all(task_run.status == TaskStatus.SUCCEEDED for task_run in run.task_runs)
    assert all(task_run.run_id == run.id for task_run in run.task_runs)

    events = recorder.get_events(run.id)
    assert [event.event_type for event in events] == [
        "pipeline.created",
        "pipeline.started",
        "task.created",
        "task.started",
        "task.succeeded",
        "task.created",
        "task.started",
        "task.succeeded",
        "pipeline.succeeded",
    ]
    task_events = [event for event in events if event.task_run_id is not None]
    assert all(
        event.task_run_id == run.task_runs[index // 3].id
        for index, event in enumerate(task_events)
    )


def test_failed_task_stops_pipeline_and_retains_failed_task_run():
    config = make_config()
    recorder = EventRecorder()
    executor = PipelineExecutor(event_recorder=recorder)
    execution_order = []

    def fail_transform(context, task_run):
        execution_order.append("transform")
        raise ValueError("Invalid input")

    tasks = [
        Task(name="extract", operation=lambda context, task_run: execution_order.append("extract")),
        Task(name="transform", operation=fail_transform),
        Task(name="load", operation=lambda context, task_run: execution_order.append("load")),
    ]

    run = executor.execute(config, tasks=tasks)

    assert execution_order == ["extract", "transform"]
    assert run.status == RunStatus.FAILED
    assert [task_run.task_name for task_run in run.task_runs] == [
        "extract",
        "transform",
    ]
    assert [task_run.status for task_run in run.task_runs] == [
        TaskStatus.SUCCEEDED,
        TaskStatus.FAILED,
    ]
    assert all(task_run.run_id == run.id for task_run in run.task_runs)

    events = recorder.get_events(run.id)
    event_types = [event.event_type for event in events]
    assert event_types[-4:] == [
        "task.created",
        "task.started",
        "task.failed",
        "pipeline.failed",
    ]
    failed_task_run = run.task_runs[-1]
    assert any(
        event.event_type == "task.failed"
        and event.task_run_id == failed_task_run.id
        and event.details["error_type"] == "ValueError"
        and event.details["error_message"] == "Invalid input"
        for event in events
    )

