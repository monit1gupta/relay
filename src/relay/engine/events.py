


from dataclasses import dataclass, field
from uuid import UUID

from relay.models.domain import ExecutionEvent


@dataclass
class EventRecorder:
    events: list[ExecutionEvent] = field(default_factory=list) 

    def record(
            self,
            run_id: UUID,
            event_type: str,
            message: str,
            task_run_id: UUID | None = None,
            batch_run_id: UUID | None = None,
            details: dict | None = None
    ) -> ExecutionEvent:
        event = ExecutionEvent(
            run_id=run_id,
            event_type=event_type,
            message=message,
            task_run_id=task_run_id,
            batch_run_id=batch_run_id,
            details=details or {}
        )
        self.events.append(event)
        return event

    def get_events(self, run_id: UUID
                   ) -> list[ExecutionEvent]:
        return [event for event in self.events if event.run_id == run_id]