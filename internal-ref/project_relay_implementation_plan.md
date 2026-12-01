# Project Relay --- Implementation Plan

**Version:** 1.0\
**Status:** Active implementation plan\
**Current implementation stage:** Execution engine foundations ---
pipeline and task executors implemented independently; integration is
next.

------------------------------------------------------------------------

## 1. Product objective

Relay is a self-hosted, portable, glass-box ETL platform. It is intended
to give teams control over data movement and, critically, enough
execution transparency to understand failures and recover safely without
depending on a vendor support ticket.

Relay is not merely a connector runner. Its core product value is the
combination of:

-   **Control:** customer-managed deployment, configuration, execution
    and recovery.
-   **Transparency:** structured execution history from pipeline down to
    task and batch.
-   **Diagnosability:** useful error context, batch-level outcomes and
    eventually record-level diagnostics.
-   **Recoverability:** deliberate retry and resume semantics backed by
    durable checkpoints.
-   **Portability:** avoid coupling the core engine to AWS, a particular
    scheduler, or a particular deployment environment.

### Product success milestone

A user can define and execute a pipeline, inspect what happened at every
meaningful execution level, identify why a specific batch or set of
records failed, and recover safely without blindly restarting the entire
pipeline.

A successful PostgreSQL-to-S3 demo is useful, but the stronger milestone
is demonstrating transparent failure diagnosis and correct recovery.

------------------------------------------------------------------------

## 2. Product and architecture decisions

These are the decisions that guide implementation unless later evidence
gives us a reason to revisit them.

  -----------------------------------------------------------------------
  Area                                Decision
  ----------------------------------- -----------------------------------
  Product                             Self-hosted, glass-box ETL / ELT
                                      platform

  Deployment                          Customer-controlled; portable
                                      across environments

  Initial deployment target           AWS can be the first deployment
                                      target, not a core dependency

  Language                            Python

  API                                 FastAPI, later

  CLI                                 Typer, later

  Configuration                       YAML, validated with Pydantic

  Metadata persistence                PostgreSQL, through a storage
                                      abstraction

  ORM / database access               SQLAlchemy

  Processing                          Evaluate Arrow / Polars for
                                      efficient batch processing

  Execution model                     Workers

  Transformations                     Declarative

  Orchestration                       Internal orchestration

  Core design                         Execution engine independent of
                                      API, CLI, storage and concrete
                                      connectors

  Initial development strategy        Build and test the local core
                                      engine before adding infrastructure
  -----------------------------------------------------------------------

Do not introduce Celery, Kafka, Redis, or an external orchestration
framework without a concrete requirement. Do not make the core engine
AWS-specific.

------------------------------------------------------------------------

## 3. System architecture --- how the pieces connect

``` text
                         USER / OPERATOR
                                |
                  +-------------+-------------+
                  |                           |
               CLI (Typer)                REST API
                  |                         (FastAPI)
                  +-------------+-------------+
                                |
                         Application layer
                  - load and validate config
                  - create / inspect / control runs
                  - authorize operations
                                |
                         Orchestrator
                  - create PipelineRun
                  - determine task order / dependencies
                  - submit executable work
                  - coordinate task and pipeline state
                                |
                       Execution runtime
                  +-------------+-------------+
                  |                           |
             Worker process              Worker process
                  |                           |
                  +-------------+-------------+
                                |
                         Execution engine
                  - PipelineExecutor
                  - TaskExecutor
                  - BatchExecutor
                  - Retry policy
                  - Checkpoint coordination
                                |
                  +-------------+-------------+
                  |             |             |
               Sources     Transformations  Destinations
             PostgreSQL       Declarative       S3
             REST API          Arrow/Polars   PostgreSQL
                  |             |             |
                  +-------------+-------------+
                                |
                     State / observability ports
                  +-------------+-------------+
                  |             |             |
              Event store  Run/task/batch   Checkpoint
                           metadata store    store
                  |             |             |
                  +-------------+-------------+
                                |
                       Inspection interfaces
                  - run history and status
                  - task and batch timeline
                  - structured errors
                  - record diagnostics
                  - retry / resume actions
```

This is the target architecture, not a requirement to implement every
box immediately. The initial implementation is in-process and
synchronous. The worker and API layers come after execution semantics
are sound.

### Architectural boundaries

1.  **Domain layer:** entities, statuses, configuration-independent
    concepts and invariants.
2.  **Engine layer:** executes work and manages lifecycle transitions.
    It should not depend on FastAPI, Typer, PostgreSQL or AWS SDKs.
3.  **Connector layer:** source and destination implementations behind
    stable interfaces.
4.  **Persistence layer:** stores runs, tasks, batches, events and
    checkpoints through interfaces.
5.  **Application layer:** use cases invoked by the API and CLI.
6.  **Runtime / deployment layer:** worker processes, packaging, Docker
    and infrastructure.

The dependency direction should point inward: outer layers adapt to the
core; the core should not import outer-layer implementations.

------------------------------------------------------------------------

## 4. Execution model and lifecycle hierarchy

The central execution hierarchy is:

``` text
Pipeline
  |
  +-- PipelineRun
        |
        +-- TaskRun: extract
        |     |
        |     +-- BatchRun 1
        |     +-- BatchRun 2
        |     +-- BatchRun 3
        |
        +-- TaskRun: transform
        |     |
        |     +-- BatchRun 1
        |     +-- BatchRun 2
        |
        +-- TaskRun: load
              |
              +-- BatchRun 1
              +-- BatchRun 2
```

  -----------------------------------------------------------------------
  Entity                  Meaning                 Owns
  ----------------------- ----------------------- -----------------------
  Pipeline                User-defined workflow   Configuration and task
                                                  graph

  PipelineRun             One attempt to execute  Overall status and
                          a pipeline              timestamps

  Task                    One named logical       Operation definition
                          operation               and task settings

  TaskRun                 One execution of a task Task status, timestamps
                          within a pipeline run   and error outcome

  BatchRun                One unit/chunk of task  Batch status and record
                          processing              counts

  Checkpoint              Durable                 Cursor or other
                          progress/recovery       source-specific
                          position                progress

  ExecutionEvent          An immutable fact about Event type, timestamp,
                          execution               references and details
  -----------------------------------------------------------------------

A `Pipeline` is a definition; a `PipelineRun` is an execution instance.
Likewise, a `Task` is a definition and a `TaskRun` is one execution of
it.

### Statuses

Pipeline status currently includes:

-   `PENDING`
-   `RUNNING`
-   `SUCCEEDED`
-   `FAILED`
-   `CANCELLED`

Task status currently includes:

-   `PENDING`
-   `RUNNING`
-   `SUCCEEDED`
-   `FAILED`
-   `SKIPPED`

Batch status can initially reuse task-like lifecycle values, but should
be reviewed when batch-specific states and partial outcomes are
introduced.

Define legal state transitions explicitly. For example, a completed run
should not silently transition back to running. A retry or resumed
execution should have clearly defined identity and history semantics.

------------------------------------------------------------------------

## 5. Observability and recovery model

Observability is a core execution capability, not a dashboard feature
added at the end.

### 5.1 Execution events --- what happened?

Events form an append-only timeline of facts.

Example event sequence:

``` text
pipeline.created
pipeline.started
task.created
task.started
batch.started
batch.succeeded
batch.started
batch.failed
task.failed
pipeline.failed
```

An event should carry, where applicable:

-   event ID and timestamp
-   pipeline run ID
-   task run ID
-   batch run ID
-   event type and human-readable message
-   structured details, including error category and diagnostic metadata

Events explain what happened. They are not the source of truth for the
latest recovery cursor.

### 5.2 Checkpoints --- where can execution resume?

A checkpoint represents durable progress, such as a source cursor,
offset, primary-key watermark or page token.

Checkpoint design must answer:

-   Which task and source does it belong to?
-   What unit of progress does it represent?
-   When is it safe to commit?
-   How is it kept consistent with destination writes?
-   How are duplicate or partially committed batches handled?
-   Can the checkpoint be advanced atomically with the relevant state?

Do not treat "last successful event" as a checkpoint.

### 5.3 Structured diagnostics --- why did it fail?

Capture useful context at pipeline, task and batch levels:

-   exception class and sanitized message
-   connector and operation
-   batch sequence / cursor range
-   source and destination references
-   records read, transformed, written, rejected
-   retry attempt and elapsed time
-   safe record identifiers or diagnostic references

Avoid indiscriminately storing raw customer records or secrets in logs
and event details. Sensitive values must be redacted or excluded.

### 5.4 Recovery actions --- what can the operator do?

Keep these concepts separate:

-   **Retry:** attempt a failed operation again.
-   **Resume:** continue from a valid checkpoint.
-   **Reprocess:** deliberately process data again, potentially
    including previously successful work.
-   **Restart:** create a new execution from the beginning.

Recovery requires idempotency strategy, destination write semantics,
checkpoint consistency and clear audit history. Do not implement a
generic "retry everything" mechanism and call it recovery.

------------------------------------------------------------------------

## 6. Implementation roadmap

The phases below are ordered by dependency. Each phase has an outcome
and a testable exit criterion.

### Phase 1 --- Execution engine foundations

**Status: In progress**

Goal: establish reliable in-process execution and lifecycle semantics
before introducing real connectors or infrastructure.

Implementation:

1.  Domain models:
    -   `PipelineRun`
    -   `TaskRun`
    -   `BatchRun`
    -   `Checkpoint`
    -   `ExecutionEvent`
    -   status enums and timestamps
2.  Configuration:
    -   strict Pydantic schemas
    -   YAML loader
    -   useful configuration errors
    -   reject unknown fields and invalid values
3.  Execution context:
    -   validated pipeline configuration
    -   current `PipelineRun`
    -   shared run-scoped metadata
4.  Event recorder:
    -   record structured events
    -   query events by run
    -   preserve event ordering
5.  `PipelineExecutor`:
    -   create and transition a pipeline run
    -   record pipeline lifecycle events
    -   mark success or failure
    -   preserve failure information
6.  `Task` definition:
    -   task name
    -   operation callable
7.  `TaskExecutor`:
    -   create `TaskRun`
    -   record task lifecycle events
    -   mark success or failure
    -   re-raise operation failures
8.  Integrate pipeline and task execution:
    -   execute named tasks in order
    -   stop after a task failure
    -   propagate failure to pipeline lifecycle
    -   retain task-run results
9.  Test shared execution context and event correlation.

Exit criteria:

-   A pipeline with multiple named tasks executes in deterministic
    order.
-   Each task has its own `TaskRun` and events.
-   A failed task is marked failed and its exception propagates.
-   Subsequent tasks do not run after failure.
-   The parent pipeline is marked failed.
-   Existing tests and new integration tests pass.

**Immediate next engineering step:** integrate the independently tested
`TaskExecutor` into `PipelineExecutor`. Add tests for ordering,
successful multi-task execution, failure propagation and skipped
downstream work.

### Phase 2 --- Batch processing and connector contracts

Goal: process real data in bounded chunks without coupling execution
logic to a particular database or cloud.

Implementation:

1.  Define source interface:
    -   establish / close connection or session
    -   read or yield bounded batches
    -   expose cursor / continuation information
2.  Define destination interface:
    -   write a batch
    -   report write outcome
    -   define transaction / idempotency capabilities
3.  Define a batch abstraction:
    -   records or columnar data
    -   sequence number
    -   source cursor metadata
    -   record counts
4.  Implement `BatchExecutor`:
    -   create `BatchRun`
    -   emit batch lifecycle events
    -   track records read and written
    -   capture batch failure details
5.  Add bounded-memory processing:
    -   never require loading the entire dataset into memory
    -   make batch size configurable
6.  Define connector errors and capability metadata.
7.  Add fake / in-memory source and destination implementations for
    deterministic tests.

Exit criteria:

-   A task can process multiple batches through connector interfaces.
-   Batch outcomes correlate to the parent task and pipeline run.
-   Record counts are correct.
-   A failing batch produces a useful structured error.
-   Tests prove that large input is consumed incrementally.

### Phase 3 --- Checkpointing, retries and recovery semantics

Goal: make failures recoverable without risking silent data loss or
uncontrolled duplication.

Implementation:

1.  Define checkpoint interface and model.
2.  Implement an in-memory checkpoint store for engine tests.
3.  Define source cursor contract and checkpoint serialization.
4.  Define when checkpoint advancement is safe.
5.  Design destination idempotency / upsert / deduplication contract.
6.  Add configurable retry policy:
    -   retryable versus non-retryable errors
    -   maximum attempts
    -   backoff
    -   timeout behavior
7.  Distinguish retrying a batch from resuming a task.
8.  Implement resume from a valid checkpoint.
9.  Preserve attempts and recovery actions in execution history.
10. Test worker-like interruption between batches and restart behavior.

Exit criteria:

-   A simulated failure after several successful batches can resume from
    the correct progress point.
-   A failed write cannot cause the checkpoint to advance prematurely.
-   Retried writes do not create unintended duplicates under the
    declared destination semantics.
-   Non-retryable errors fail promptly.
-   Recovery actions are visible and auditable.

### Phase 4 --- First end-to-end ETL pipeline

Goal: demonstrate Relay moving and transforming real data through the
engine.

Initial vertical slice:

-   PostgreSQL source.
-   S3 destination.
-   Declarative transformation specification.
-   Configurable batch size.
-   Structured task and batch events.
-   Failure injection and recovery demonstration.

Implementation:

1.  Implement PostgreSQL source connector.
2.  Implement S3 destination connector.
3.  Add credential resolution through environment / secret references,
    never committed secrets.
4.  Add declarative transformation schema and validation.
5.  Evaluate and integrate Arrow / Polars where justified.
6.  Implement a small useful set of transformations.
7.  Run an end-to-end pipeline locally, initially using containers where
    useful.
8.  Add integration tests against disposable services or controlled test
    environments.
9.  Inject realistic failures and verify diagnosis and recovery.

Exit criteria:

-   A user can run a configured PostgreSQL-to-S3 pipeline.
-   Data is transferred in bounded batches.
-   Transformations are validated and applied.
-   A failure produces traceable task / batch diagnostics.
-   Recovery behavior is demonstrated and tested.

### Phase 5 --- Durable persistence and observability

Goal: make execution history survive process restarts and be inspectable
after the fact.

Implementation:

1.  Define storage interfaces for:
    -   pipeline runs
    -   task runs
    -   batch runs
    -   execution events
    -   checkpoints
2.  Implement PostgreSQL-backed repositories using SQLAlchemy.
3.  Add schema migrations.
4.  Persist lifecycle transitions and event history.
5.  Define transaction boundaries and consistency requirements.
6.  Add run / task / batch inspection queries.
7.  Add structured logging, metrics and correlation IDs.
8.  Add data retention and cleanup policy.
9.  Define redaction and access controls for sensitive diagnostics.

Exit criteria:

-   Run history and checkpoints survive process restarts.
-   An operator can inspect a run and reconstruct its execution
    timeline.
-   Event and metadata relationships are consistent.
-   Sensitive data is not exposed through logs or diagnostics.

### Phase 6 --- Application interface, API, CLI and worker runtime

Goal: expose the engine through usable interfaces and execute work in
isolated worker processes.

Implementation:

1.  Application use cases:
    -   validate pipeline
    -   submit pipeline
    -   inspect run
    -   inspect events
    -   request retry / resume / cancellation
2.  Typer CLI:
    -   validate configuration
    -   run pipeline
    -   list / inspect runs
    -   inspect task and batch details
3.  FastAPI:
    -   submit and validate pipelines
    -   query run status and history
    -   inspect task / batch / event details
    -   expose controlled recovery actions
4.  Internal orchestration:
    -   work submission and dispatch
    -   task ordering / dependencies
    -   worker assignment
    -   cancellation and shutdown semantics
5.  Worker process:
    -   claim work
    -   execute through the same engine
    -   report outcomes
    -   handle graceful shutdown
    -   recover from process interruption
6.  Add concurrency limits, leases / heartbeats and duplicate-work
    protection where required.
7.  Keep the execution engine usable without the API.

Exit criteria:

-   CLI and API invoke the same application services.
-   Workers execute jobs without embedding orchestration policy in
    connectors.
-   Worker crashes are detectable and recoverable.
-   Duplicate dispatch does not create uncontrolled duplicate execution.
-   The system remains deployable as a single-process development setup.

### Phase 7 --- Deployment and operational readiness

Goal: package Relay for customer-controlled deployment.

Implementation:

1.  Docker images and Compose-based local deployment.
2.  Environment-specific configuration and secret injection.
3.  Health and readiness checks.
4.  Resource limits and worker configuration.
5.  Terraform for an initial AWS deployment.
6.  Document the portable deployment contract and infrastructure
    requirements.
7.  Add backup / restore guidance for metadata and checkpoints.
8.  Add upgrade and migration procedure.
9.  Add security review: credentials, network access, encryption,
    permissions and auditability.
10. Add operational documentation and example pipelines.

Exit criteria:

-   A user can deploy Relay in a documented environment.
-   The core product is not coupled to AWS-specific services.
-   State can be backed up and restored.
-   Upgrades and configuration changes are documented.
-   A deployment can be operated and diagnosed without developer
    intervention.

------------------------------------------------------------------------

## 7. Suggested repository structure

The exact layout can evolve, but keep domain, engine, connectors and
adapters separated.

``` text
relay/
├── pyproject.toml
├── README.md
├── configs/
│   └── examples/
├── migrations/
├── src/
│   └── relay/
│       ├── models/
│       │   └── domain.py
│       ├── config/
│       │   ├── schema.py
│       │   └── loader.py
│       ├── engine/
│       │   ├── context.py
│       │   ├── events.py
│       │   ├── task.py
│       │   ├── executor.py
│       │   ├── task_executor.py
│       │   ├── batch_executor.py
│       │   ├── retry.py
│       │   └── checkpoints.py
│       ├── connectors/
│       │   ├── base.py
│       │   ├── sources/
│       │   └── destinations/
│       ├── transformations/
│       ├── orchestration/
│       ├── storage/
│       │   ├── interfaces.py
│       │   └── postgres/
│       ├── application/
│       ├── api/
│       ├── cli/
│       └── workers/
└── tests/
    ├── conftest.py
    ├── test_domain.py
    ├── test_config.py
    ├── test_engine.py
    ├── test_executor.py
    ├── test_task_executor.py
    ├── connectors/
    ├── integration/
    └── recovery/
```

Do not create all these modules now. Add each module when its phase
begins. The structure is a map of intended boundaries, not a request to
create empty files.

------------------------------------------------------------------------

## 8. Testing strategy

Testing should grow alongside each capability.

  -----------------------------------------------------------------------
  Test level                          What it proves
  ----------------------------------- -----------------------------------
  Unit tests                          Models, validation, state
                                      transitions, event recording and
                                      retry policy

  Engine tests                        Pipeline / task / batch
                                      orchestration and failure
                                      propagation

  Connector contract tests            Each connector obeys source /
                                      destination interfaces

  Integration tests                   Real components work together,
                                      including persistence

  Recovery tests                      Checkpoint, retry, idempotency and
                                      interruption semantics are correct

  End-to-end tests                    A configured pipeline moves data
                                      and can be diagnosed and recovered
  -----------------------------------------------------------------------

Important failure scenarios to test deliberately:

-   A task throws an exception.
-   A batch fails after earlier batches succeeded.
-   A destination write partially succeeds.
-   A process exits after writing but before checkpoint advancement.
-   A worker disappears while holding work.
-   The same work is dispatched twice.
-   A source cursor becomes invalid.
-   A retry encounters a non-retryable error.
-   A pipeline is cancelled during execution.

Prefer deterministic fake connectors for most engine tests. Use real
services for a smaller number of integration tests.

------------------------------------------------------------------------

## 9. Key design risks and decisions to resolve deliberately

### Delivery and duplicate semantics

A destination write and checkpoint update may not share one transaction.
Define the consistency strategy and idempotency guarantees per
connector. Do not promise exactly-once processing without a defensible
mechanism.

### Record-level diagnostics

Record-level error inspection is a product differentiator, but raw
record retention creates privacy, security and storage risks. Prefer
safe identifiers and diagnostic references, with explicit retention and
access controls.

### Event volume

Batch- and record-level events can grow rapidly. Decide which facts
deserve durable events, which belong in logs or metrics, and what
retention controls are needed.

### Concurrency

Parallel batches introduce ordering, checkpoint coordination and
destination write conflicts. Start sequentially; introduce parallelism
only after correctness and recovery semantics are tested.

### Configuration evolution

Version the configuration contract when breaking changes become likely.
Validate early and produce actionable errors.

### Connector capability differences

Not every source supports the same cursor, snapshot or transaction
behavior. Model capabilities explicitly rather than assuming every
connector can resume identically.

------------------------------------------------------------------------

## 10. Scope boundaries --- what not to build prematurely

Until the core execution and recovery model is proven, avoid:

-   A sophisticated web dashboard.
-   A large catalog of connectors.
-   Distributed scheduling infrastructure.
-   Kafka / Redis / Celery without demonstrated need.
-   Cloud-specific assumptions in the engine.
-   Complex DAG scheduling before sequential task execution is reliable.
-   Advanced transformation language features before a simple
    declarative contract works.
-   Claims of exactly-once delivery without end-to-end guarantees.

The objective is to prove the glass-box execution and recovery model
with a narrow, complete vertical slice.

------------------------------------------------------------------------

## 11. Immediate work queue

The current codebase already has domain models, configuration loading,
execution context, an in-memory event recorder, a pipeline executor and
a task executor, with tests for these foundations.

The next work should be:

1.  Review the current `executor.py` and `task_executor.py`.
2.  Add a `Task` definition containing a name and operation.
3.  Integrate `TaskExecutor` into `PipelineExecutor`.
4.  Have the pipeline execute an ordered sequence of named tasks.
5.  Ensure a failed task stops downstream tasks and marks the pipeline
    failed.
6.  Preserve task-run results and event correlation.
7.  Add tests for:
    -   multiple tasks succeeding in order
    -   task execution order
    -   failure in the middle of a pipeline
    -   downstream task not executing after failure
    -   pipeline and task statuses after failure
    -   event sequence and parent / child IDs
8.  Run the complete test suite before starting batch execution.

**Working rule:** implement one coherent capability at a time, write
tests for both success and failure paths, run the full suite, and only
then move to the next layer.

------------------------------------------------------------------------

## 12. Definition of the first meaningful Relay release

The first meaningful release is not "a script that copies PostgreSQL
rows to S3."

It is a self-hostable system that can:

1.  Accept a validated pipeline configuration.
2.  Execute a pipeline composed of named tasks.
3.  Process data in bounded batches.
4.  Persist execution history and checkpoints.
5.  Explain failures at task and batch level.
6.  Identify affected records safely where possible.
7.  Retry or resume using explicit, tested semantics.
8.  Run a real PostgreSQL-to-S3 pipeline.
9.  Expose inspection and recovery through a CLI or API.
10. Be deployed in customer-controlled infrastructure.

That is the implementation target. The phases above are the path to get
there without prematurely building infrastructure around an unproven
execution engine.
