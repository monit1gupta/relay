from dataclasses import dataclass, field
from typing import Any


@dataclass
class Batch: 
    batch_number: int
    records: list[dict[str, Any]] = field(default_factory=list)
    cursor_metadata: dict[str, Any] = field(default_factory=dict)
