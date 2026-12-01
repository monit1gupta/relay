
from relay.config.schema import PipelineConfig
from relay.models.domain import PipelineRun
from relay.engine.context import ExecutionContext
from relay.engine.events import EventRecorder


def make_config():
    return PipelineConfig.model_validate({
        "name": "test-pipeline",
        "source": {
            "type": "postgres",
            "connection": "source_db",
        },
        "destination": {
            "type": "s3",
            "bucket": "test-bucket",
        },
    })


def test_execution_context():
    config = make_config()
    run = PipelineRun(pipeline_name=config.name)

    context = ExecutionContext(config=config, run=run)

    assert context.run_id == run.id
    assert context.pipeline_name == "test-pipeline"


def test_execution_context_metadata():
    config = make_config()
    run = PipelineRun(pipeline_name=config.name)

    context = ExecutionContext(config=config, run=run)

    context.set_metadata("environment", "development")

    assert context.get_metadata("environment") == "development"
    assert context.get_metadata("missing", "default") == "default"


def test_event_recorder():
    run = PipelineRun(pipeline_name="test-pipeline")
    recorder = EventRecorder()

    event = recorder.record(
        run_id=run.id,
        event_type="pipeline.started",
        message="Pipeline execution started",
    )

    assert event.run_id == run.id
    assert event.event_type == "pipeline.started"
    assert len(recorder.get_events(run.id)) == 1


def test_event_recorder_isolates_runs():
    run1 = PipelineRun(pipeline_name="pipeline-1")
    run2 = PipelineRun(pipeline_name="pipeline-2")

    recorder = EventRecorder()

    recorder.record(run1.id, "pipeline.started", "Started pipeline 1")
    recorder.record(run2.id, "pipeline.started", "Started pipeline 2")

    assert len(recorder.get_events(run1.id)) == 1
    assert len(recorder.get_events(run2.id)) == 1
