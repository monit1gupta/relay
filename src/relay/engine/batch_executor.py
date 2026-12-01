from relay.connectors.base import Destination, Source
from relay.connectors.errors import SourceError
from relay.engine.context import ExecutionContext
from relay.engine.events import EventRecorder
from relay.models.domain import BatchRun, TaskRun, TaskStatus


class BatchExecutor:
    def __init__(self, event_recorder: EventRecorder):
        self.event_recorder = event_recorder

    def execute(
        self,
        context: ExecutionContext,
        task_run: TaskRun,
        source: Source,
        destination: Destination,
    ) -> None:
        source.open()

        try: 
            batch_size = context.config.execution.batch_size

            for batch in source.read_batches(batch_size):
                batch_run = BatchRun(
                    task_run_id=task_run.id,
                    batch_number=batch.batch_number,
                )
                task_run.batch_runs.append(batch_run)

                self.event_recorder.record(
                    run_id=context.run_id,
                    event_type="batch.created",
                    message=f"Batch '{batch.batch_number}' created",
                    task_run_id=task_run.id,
                    batch_run_id=batch_run.id,
                )

                batch_run.status = TaskStatus.RUNNING
                batch_run.records_read = len(batch.records)
                self.event_recorder.record(
                    run_id=context.run_id,
                    event_type="batch.started",
                    message=f"Batch '{batch.batch_number}' started",
                    task_run_id=task_run.id,
                    batch_run_id=batch_run.id,
                )

                try:
                    write_result = destination.write_batch(batch)
                    
                # Record arbitrary destination failures before propagating them.
                except Exception as error:
                    batch_run.status = TaskStatus.FAILED
                    self.event_recorder.record(
                        run_id=context.run_id,
                        event_type="batch.failed",
                        message=f"Batch '{batch.batch_number}' failed",
                        task_run_id=task_run.id,
                        batch_run_id=batch_run.id,
                        details={
                            "error_type": type(error).__name__,
                            "error_message": str(error),
                        },
                    )
                    raise (f"Failed to write changes to destination: {destination.name}, exception: {error}")

        except Exception as error: 
                batch_run.status = TaskStatus.FAILED
                self.event_recorder.record(
                    run_id=context.run_id,
                    event_type="batch.failed",
                    message=f"Batch '{batch.batch_number}' failed",
                    task_run_id=task_run.id,
                    batch_run_id=batch_run.id,
                    details={
                        "error_type": type(error).__name__,
                        "error_message": str(error),
                    },
                )
                raise (f"Failed to close source: {source.name}, exception: {error}")

            
        finally:
            source.close()

        batch_run.records_written = write_result.records_written
        batch_run.status = TaskStatus.SUCCEEDED
        self.event_recorder.record(
            run_id=context.run_id,
            event_type="batch.succeeded",
            message=f"Batch '{batch.batch_number}' completed successfully",
            task_run_id=task_run.id,
            batch_run_id=batch_run.id,
        )
