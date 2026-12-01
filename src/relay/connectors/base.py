from collections.abc import Iterator
from dataclasses import dataclass
from typing import Protocol

from relay.engine.batch import Batch


@dataclass
class BatchWriteResult:
    records_written: int

@dataclass(frozen=True)
class SourceCapabilities:
    supports_cursor: bool

@dataclass(frozen=True)
class DestinationCapabilities:
    supports_idempotent_write: bool

class Source(Protocol):
    name: str
    capabilities: SourceCapabilities
    def open(self) -> None:
        ...
    #raises SourceError.
    def close(self) -> None:
        ...
    def read_batches(self, batch_size: int) -> Iterator[Batch]:
        ...

class Destination(Protocol):
    name: str
    capabilities: DestinationCapabilities
    def write_batch(self, batch: Batch) -> BatchWriteResult:
        ...