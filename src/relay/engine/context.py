

from dataclasses import dataclass, field

from relay.config.schema import PipelineConfig
from relay.models.domain import PipelineRun


@dataclass
class ExecutionContext:
    config: PipelineConfig
    run: PipelineRun
    metadata: dict = field(default_factory=dict)

    @property
    def run_id(self) -> str:
        return self.run.id

    @property
    def pipeline_name(self) -> str:
        return self.config.name

    def set_metadata(self, key: str, value: object) -> None:
        self.metadata[key] = value

    def get_metadata(self, key: str, default=None) -> object | None:
        return self.metadata.get(key, default)
    