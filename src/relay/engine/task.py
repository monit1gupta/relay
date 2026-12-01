from collections.abc import Callable
from dataclasses import dataclass

from relay.engine.context import ExecutionContext
from relay.models.domain import TaskRun


@dataclass
class Task:
    name: str
    operation: Callable[[ExecutionContext, TaskRun], None]
