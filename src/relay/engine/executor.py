from datetime import UTC, datetime

from relay.config.schema import PipelineConfig
from relay.engine.context import ExecutionContext
from relay.engine.events import EventRecorder
from relay.engine.task import Task
from relay.engine.task_executor import TaskExecutor
from relay.models.domain import PipelineRun, RunStatus


class PipelineExecutor:
    def __init__(self, event_recorder: EventRecorder | None = None):
        self.event_recorder = event_recorder or EventRecorder()

    def execute(self, config: PipelineConfig, tasks: list[Task]) -> PipelineRun:
        run = PipelineRun(pipeline_name=config.name)
        context = ExecutionContext(config=config, run=run)

        self.event_recorder.record(
            run_id=run.id,
            event_type="pipeline.created",
            message="Pipeline run created."
        )

        run.status = RunStatus.RUNNING
        run.started_at = datetime.now(UTC)

        self.event_recorder.record(
            run_id=run.id,
            event_type="pipeline.started",
            message="Pipeline execution started."
        )

        # Capture task failures to mark the parent run and record its failure.
        for task in tasks:
            try:
                task_executor = TaskExecutor(event_recorder=self.event_recorder)
                task_executor.execute(context=context, task=task)
            except Exception as e:  # noqa: BLE001
                run.status = RunStatus.FAILED
                self.event_recorder.record(
                    run_id=run.id,
                    event_type="pipeline.failed",
                    message="Pipeline execution failed",
                    details={
                        "error_type": type(e).__name__,
                        "error_message": str(e),
                    }
                )
                run.finished_at = datetime.now(UTC)
                break

        if run.status != RunStatus.FAILED:
            run.status = RunStatus.SUCCEEDED

            self.event_recorder.record(
                run_id=run.id,
                event_type="pipeline.succeeded",
                message="Pipeline execution succeeded."
            )

        run.finished_at = datetime.now(UTC)

        return run