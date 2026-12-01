
import pytest

from relay.engine.task import Task
from relay.models.domain import TaskStatus


def test_task_execution_success(
    execution_context,
    event_recorder,
    task_executor,
):
    received_task_runs = []

    def operation(context, task_run):
        received_task_runs.append(task_run)

    task_run = task_executor.execute(
        context=execution_context,
        task=Task(name="extract", operation=operation),
    )

    assert task_run.task_name == "extract"
    assert task_run.run_id == execution_context.run_id
    assert task_run.status == TaskStatus.SUCCEEDED
    assert task_run.started_at is not None
    assert task_run.finished_at is not None
    assert received_task_runs == [task_run]


def test_task_execution_failure(
    execution_context,
    event_recorder,
    task_executor,
):
    def operation(context, task_run):
        raise ValueError("Something went wrong")

    with pytest.raises(ValueError, match="Something went wrong"):
        task_executor.execute(
            context=execution_context,
            task=Task(name="extract", operation=operation),
        )

    assert execution_context.run.task_runs[0].status == TaskStatus.FAILED

    events = event_recorder.get_events(execution_context.run_id)

    failed_event = next(
        event for event in events
        if event.event_type == "task.failed"
    )

    assert failed_event.details["error_type"] == "ValueError"
    assert failed_event.details["error_message"] == "Something went wrong"


def test_task_events_are_recorded(
    execution_context,
    event_recorder,
    task_executor,
):
    def operation(context, task_run):
        pass

    task_run = task_executor.execute(
        context=execution_context,
        task=Task(name="extract", operation=operation),
    )

    events = event_recorder.get_events(execution_context.run_id)

    assert [event.event_type for event in events] == [
        "task.created",
        "task.started",
        "task.succeeded",
    ]

    assert all(
        event.task_run_id == task_run.id
        for event in events
    )


def test_task_failure_propagates(
    execution_context,
    event_recorder,
    task_executor,
):
    def operation(context, task_run):
        raise RuntimeError("Task failed")

    with pytest.raises(RuntimeError, match="Task failed"):
        task_executor.execute(
            context=execution_context,
            task=Task(name="transform", operation=operation),
        )

    events = event_recorder.get_events(execution_context.run_id)

    assert events[-1].event_type == "task.failed"
