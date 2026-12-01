from collections.abc import Iterator

import pytest

from relay.connectors.base import BatchWriteResult
from relay.engine.batch import Batch
from relay.engine.batch_executor import BatchExecutor
from relay.engine.context import ExecutionContext
from relay.engine.task import Task
from relay.models.domain import TaskRun, TaskStatus


class InMemorySource:
    def __init__(self, batches: list[Batch]):
        self.batches = batches
        self.requested_batch_size: int | None = None
        self.batches_yielded = 0

    def read_batches(self, batch_size: int) -> Iterator[Batch]:
        self.requested_batch_size = batch_size
        for batch in self.batches:
            self.batches_yielded += 1
            yield batch


class InMemoryDestination:
    def __init__(self, fail_on_batch_number: int | None = None):
        self.fail_on_batch_number = fail_on_batch_number
        self.attempted_batch_numbers: list[int] = []

    def write_batch(self, batch: Batch) -> BatchWriteResult:
        self.attempted_batch_numbers.append(batch.batch_number)
        if batch.batch_number == self.fail_on_batch_number:
            raise OSError("Destination write failed")
        return BatchWriteResult(records_written=len(batch.records))


def make_task_run(context: ExecutionContext) -> TaskRun:
    task_run = TaskRun(run_id=context.run_id, task_name="extract")
    context.run.task_runs.append(task_run)
    return task_run


def test_batch_executor_processes_and_records_each_batch(
    execution_context,
    event_recorder,
):
    batches = [
        Batch(batch_number=1, records=[{"id": 1}, {"id": 2}]),
        Batch(batch_number=2, records=[{"id": 3}]),
    ]
    source = InMemorySource(batches)
    destination = InMemoryDestination()
    task_run = make_task_run(execution_context)
    executor = BatchExecutor(event_recorder=event_recorder)

    executor.execute(
        context=execution_context,
        task_run=task_run,
        source=source,
        destination=destination,
    )

    assert source.requested_batch_size == execution_context.config.execution.batch_size
    assert destination.attempted_batch_numbers == [1, 2]
    assert [batch.batch_number for batch in batches] == [1, 2]
    assert [batch_run.batch_number for batch_run in task_run.batch_runs] == [1, 2]
    assert [batch_run.records_read for batch_run in task_run.batch_runs] == [2, 1]
    assert [batch_run.records_written for batch_run in task_run.batch_runs] == [2, 1]
    assert all(
        batch_run.status == TaskStatus.SUCCEEDED
        and batch_run.task_run_id == task_run.id
        for batch_run in task_run.batch_runs
    )
    events = event_recorder.get_events(execution_context.run_id)
    assert [event.event_type for event in events] == [
        "batch.created",
        "batch.started",
        "batch.succeeded",
        "batch.created",
        "batch.started",
        "batch.succeeded",
    ]
    assert all(
        event.task_run_id == task_run.id
        and event.batch_run_id == task_run.batch_runs[index // 3].id
        for index, event in enumerate(events)
    )


def test_batch_executor_marks_failed_write_and_stops(
    execution_context,
    event_recorder,
):
    batches = [
        Batch(batch_number=1, records=[{"id": 1}]),
        Batch(batch_number=2, records=[{"id": 2}]),
        Batch(batch_number=3, records=[{"id": 3}]),
    ]
    source = InMemorySource(batches)
    destination = InMemoryDestination(fail_on_batch_number=2)
    task_run = make_task_run(execution_context)
    executor = BatchExecutor(event_recorder=event_recorder)

    with pytest.raises(OSError, match="Destination write failed"):
        executor.execute(
            context=execution_context,
            task_run=task_run,
            source=source,
            destination=destination,
        )

    assert destination.attempted_batch_numbers == [1, 2]
    assert [batch.batch_number for batch in batches] == [1, 2, 3]
    assert [batch_run.batch_number for batch_run in task_run.batch_runs] == [1, 2]
    assert [batch_run.status for batch_run in task_run.batch_runs] == [
        TaskStatus.SUCCEEDED,
        TaskStatus.FAILED,
    ]
    events = event_recorder.get_events(execution_context.run_id)
    assert [event.event_type for event in events] == [
        "batch.created",
        "batch.started",
        "batch.succeeded",
        "batch.created",
        "batch.started",
        "batch.failed",
    ]
    failed_event = events[-1]
    assert failed_event.task_run_id == task_run.id
    assert failed_event.batch_run_id == task_run.batch_runs[-1].id
    assert failed_event.details == {
        "error_type": "OSError",
        "error_message": "Destination write failed",
    }


def test_batch_executor_handles_empty_source(execution_context, event_recorder):
    source = InMemorySource([])
    destination = InMemoryDestination()
    task_run = make_task_run(execution_context)
    executor = BatchExecutor(event_recorder=event_recorder)

    executor.execute(
        context=execution_context,
        task_run=task_run,
        source=source,
        destination=destination,
    )

    assert task_run.batch_runs == []
    assert destination.attempted_batch_numbers == []


def test_task_processes_batches_incrementally(
    execution_context,
    event_recorder,
    task_executor,
):
    observed_order = []

    class LazySource:
        def read_batches(self, batch_size: int) -> Iterator[Batch]:
            assert batch_size == execution_context.config.execution.batch_size
            observed_order.append("yield-1")
            yield Batch(batch_number=1, records=[{"id": 1}])
            observed_order.append("yield-2")
            yield Batch(batch_number=2, records=[{"id": 2}])

    class RecordingDestination:
        def write_batch(self, batch: Batch) -> BatchWriteResult:
            observed_order.append(f"write-{batch.batch_number}")
            return BatchWriteResult(records_written=len(batch.records))

    batch_executor = BatchExecutor(event_recorder=event_recorder)
    source = LazySource()
    destination = RecordingDestination()

    def operation(context, task_run):
        batch_executor.execute(
            context=context,
            task_run=task_run,
            source=source,
            destination=destination,
        )

    task_run = task_executor.execute(
        context=execution_context,
        task=Task(name="extract", operation=operation),
    )

    assert observed_order == ["yield-1", "write-1", "yield-2", "write-2"]
    assert execution_context.run.task_runs == [task_run]
    assert [batch_run.batch_number for batch_run in task_run.batch_runs] == [1, 2]
    assert all(batch_run.task_run_id == task_run.id for batch_run in task_run.batch_runs)
