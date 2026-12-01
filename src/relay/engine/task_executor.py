from datetime import UTC, datetime

from relay.engine.context import ExecutionContext
from relay.engine.events import EventRecorder
from relay.engine.task import Task
from relay.models.domain import TaskRun, TaskStatus


class TaskExecutor:

    def __init__(
        self,
        event_recorder: EventRecorder,
    ):
        self.event_recorder = event_recorder

    def execute(
        self,
        context: ExecutionContext,
        task: Task,
    ) -> TaskRun:

        task_run = TaskRun(
            run_id=context.run_id,
            task_name=task.name,
        )

        context.run.task_runs.append(task_run)

        self.event_recorder.record(
            run_id=context.run_id,
            event_type="task.created",
            message=f"Task '{task.name}' created",
            task_run_id=task_run.id,
        )

        try:
            task_run.status = TaskStatus.RUNNING
            task_run.started_at = datetime.now(UTC)

            self.event_recorder.record(
                run_id=context.run_id,
                event_type="task.started",
                message=f"Task '{task.name}' started",
                task_run_id=task_run.id,
            )

            task.operation(context, task_run)

            task_run.status = TaskStatus.SUCCEEDED

            self.event_recorder.record(
                run_id=context.run_id,
                event_type="task.succeeded",
                message=f"Task '{task.name}' completed successfully",
                task_run_id=task_run.id,
            )

        except Exception as e:
            task_run.status = TaskStatus.FAILED

            self.event_recorder.record(
                run_id=context.run_id,
                event_type="task.failed",
                message=f"Task '{task.name}' failed",
                task_run_id=task_run.id,
                details={
                    "error_type": type(e).__name__,
                    "error_message": str(e),
                },
            )

            raise

        finally:
            task_run.finished_at = datetime.now(UTC)

        return task_run