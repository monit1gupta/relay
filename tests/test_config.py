
import pytest

from relay.config.loader import load_pipeline, ConfigLoadError
from relay.config.schema import PipelineConfig


def test_valid_pipeline_config(tmp_path):
    config_file = tmp_path / "pipeline.yaml"

    config_file.write_text("""
name: test-pipeline
source:
  type: postgres
  connection: source_db
destination:
  type: s3
  bucket: test-bucket
execution:
  batch_size: 500
  retries: 2
""")

    config = load_pipeline(config_file)

    assert isinstance(config, PipelineConfig)
    assert config.name == "test-pipeline"
    assert config.execution.batch_size == 500


def test_default_execution_config():
    config = PipelineConfig.model_validate({
        "name": "test",
        "source": {
            "type": "postgres",
            "connection": "source_db",
        },
        "destination": {
            "type": "s3",
            "bucket": "test-bucket",
        },
    })

    assert config.execution.batch_size == 1000
    assert config.execution.retries == 3


def test_invalid_connector_type(tmp_path):
    config_file = tmp_path / "invalid.yaml"

    config_file.write_text("""
name: test
source:
  type: mysql
  connection: source_db
destination:
  type: s3
  bucket: test-bucket
""")

    with pytest.raises(ConfigLoadError):
        load_pipeline(config_file)


def test_missing_file():
    with pytest.raises(ConfigLoadError):
        load_pipeline("does-not-exist.yaml")


def test_unknown_config_field(tmp_path):
    config_file = tmp_path / "unknown.yaml"

    config_file.write_text("""
name: test
source:
  type: postgres
  connection: source_db
destination:
  type: s3
  bucket: test-bucket
unknown_field: true
""")

    with pytest.raises(ConfigLoadError):
        load_pipeline(config_file)