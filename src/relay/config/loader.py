from pathlib import Path
from relay.config.schema import PipelineConfig
import yaml

class ConfigLoadError(Exception):
    """Raised when there is an error loading the configuration."""
    pass

def load_pipeline(path: str| Path) -> PipelineConfig:
    """Load a pipeline configuration from a YAML file."""
    path = Path(path)

    if not path.exists():
        raise ConfigLoadError(f"Configuration file {path} does not exist.")

    try:
        with path.open("r", encoding="utf-8") as file:
            raw_config = yaml.safe_load(file)

            if not isinstance(raw_config, dict):
                raise ConfigLoadError(f"Configuration file {path} is not a valid YAML mapping.")

            return PipelineConfig.model_validate(raw_config)
    except yaml.YAMLError as e:
        raise ConfigLoadError(f"Error parsing YAML file {path}: {e}")
    except Exception as e:
        raise ConfigLoadError(f"Invalid pipeline configuration from {path}: {e}")
    
