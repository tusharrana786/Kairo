# Kairo

Build and run durable workflows as directed acyclic graphs (DAGs). The engine is written in Python. PostgreSQL stores execution state, Redis delivers runnable tasks to workers, and React is planned for the dashboard.

## Phase 1

Submit a workflow over HTTP and retrieve its execution graph by UUID. A submission creates one workflow execution, its tasks, and their dependency edges in a single PostgreSQL transaction. The workflow starts as `pending`. Root tasks start as `ready`, and tasks with prerequisites start as `blocked`.

## Phase 2

The scheduler publishes ready tasks to Redis queues by task type, including ready tasks from Phase 1. Workers register their supported types in Redis with expiring presence records and claim matching tasks atomically in PostgreSQL. Each worker runs one task at a time, so multiple workers can run independent tasks concurrently. A child becomes ready after every parent succeeds.

## Phase 3

Each task accepts `max_attempts` (default 3, including the initial attempt) and `timeout_seconds` (default 300 per attempt). Handler exceptions, timeouts, and lost leases consume an attempt and retry after 1, 2, 4 seconds and so on, capped at 60 seconds. During backoff the task is `ready` and its `available_at` gives the earliest claim time. The workflow read endpoint includes each attempt's timestamps and outcome.

Workers renew their 30-second leases every 10 seconds, up to the attempt deadline. The scheduler recovers expired tasks on each poll. A replacement worker can claim a retry after its backoff. Committed successes and dependency transitions survive a worker crash, and completions from superseded attempts are ignored. When a task exhausts its attempts, it becomes `failed`, its descendants stay blocked, and independent branches can finish before the workflow becomes `failed`.

Handlers run with at-least-once semantics across retries. A timed-out Python handler can continue executing while a retry starts. For external writes, pass `context.idempotency_key` to a destination that performs atomic deduplication. The key is stable across attempts of the same task and unique across workflow executions and task keys.

For an existing Phase 2 deployment, stop old workers and schedulers before running `python -m engine.store`. The migration makes previously running tasks eligible for a new claim and preserves committed successes.

## Phase 4

PostgreSQL records a transactional outbox entry when a root task is submitted, a join becomes ready, or a retry is scheduled. A claim removes its entry and records the new attempt in the same transaction. Completions serialize per workflow so simultaneous parent completions make a join ready exactly once.

Concurrent schedulers lock due outbox rows with `FOR UPDATE SKIP LOCKED` and publish them to Redis. If a publish fails or its acknowledgment is lost, the database transaction rolls back and the entry is eligible for another relay. After a successful publish, any still-unclaimed entry becomes eligible again in five seconds, covering a worker crash after popping a message. Each delivery identifies a specific attempt, so a replay cannot claim a later retry.

To upgrade an existing deployment, stop old schedulers and workers and run `python -m engine.store` before starting the updated processes. The migration backfills ready tasks, including those in retry backoff. Updated workers discard legacy messages and the outbox supplies replacement deliveries.

## Run locally

Use Python 3.11 or newer and Docker Compose. You can also use existing PostgreSQL and Redis services by setting `DATABASE_URL` and `REDIS_URL`. Run these PowerShell commands from the repository root.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d --wait postgres redis
$env:DATABASE_URL = 'postgresql://workflow:workflow@127.0.0.1:5432/workflow'
.\.venv\Scripts\python.exe -m engine.store
.\.venv\Scripts\python.exe -m uvicorn engine.api:app
```

Compose starts PostgreSQL 16 and stores its data in a named volume. The schema bootstrap runs separately from API startup. The local API exposes [interactive documentation](http://127.0.0.1:8000/docs).

Start the scheduler in another terminal and a worker in each of two more terminals. Set `DATABASE_URL` as above in each terminal. The scheduler and workers default to `REDIS_URL=redis://127.0.0.1:6379/0`.

```powershell
# Scheduler terminal
.\.venv\Scripts\python.exe -m engine.scheduler

# Run in each worker terminal
.\.venv\Scripts\python.exe -m engine.worker
```

The default worker handles `noop`. To run application tasks, pass `--handlers your_module`. The module must export a `HANDLERS` dictionary mapping task types to synchronous callables with the signature `handler(task_input, context)`. `task_input` is the task's JSON input. `context` is an `engine.task_context.TaskContext` with `workflow_id`, `task_key`, `attempt` (starting at 1), and `idempotency_key`. A normal return marks the task successful if the attempt still holds its lease. Existing one-argument handlers must add a second parameter, even if they only use the input.

## Submit and inspect a workflow

This example creates a graph that branches after `fetch` and joins at `publish`. Run it in a second PowerShell terminal.

```powershell
$body = @{
    name = 'report'
    tasks = @(
        @{ key = 'fetch'; type = 'noop'; input = @{ report_id = 42 } }
        @{ key = 'analyze'; type = 'noop'; depends_on = @('fetch') }
        @{ key = 'format'; type = 'noop'; depends_on = @('fetch') }
        @{ key = 'publish'; type = 'noop'; depends_on = @('analyze', 'format') }
    )
} | ConvertTo-Json -Depth 8

$api = 'http://127.0.0.1:8000'
$run = Invoke-RestMethod "$api/workflows" -Method Post -ContentType 'application/json' -Body $body
Invoke-RestMethod "$api/workflows/$($run.id)" | ConvertTo-Json -Depth 8
```

| Endpoint | Result |
| --- | --- |
| `POST /workflows` | Returns HTTP 201 with the execution UUID and `pending` status. Invalid payloads or DAGs return HTTP 422. |
| `GET /workflows/{workflow_id}` | Returns the workflow, creation timestamp, tasks, inputs, and dependency keys. An unknown UUID returns HTTP 404. |

Task keys are unique within a workflow. Tasks can appear in any order in the submission. Duplicate edges, missing prerequisites, self-dependencies, and cycles are rejected. Omitted `depends_on` and `input` default to an empty list and object, respectively. Each successful submission creates a new execution UUID.

## Run tests

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

Graph tests run without services. Set `TEST_DATABASE_URL` to a dedicated PostgreSQL test database to include the persistence and task transition tests. Also set `TEST_REDIS_URL` to a dedicated Redis test database to verify worker registration, concurrent execution, join eligibility, and duplicate delivery. The suite creates its schema in the test database.

## Roadmap

| Phase | Scope | Acceptance check |
| --- | --- | --- |
| 1 · Weeks 1–2 | DAG validation, execution schemas, atomic submission, and readback | A graph survives an API restart, and a failed write leaves no partial execution. |
| 2 | Redis scheduling, Python workers, and dependency transitions | Independent tasks can run concurrently, and a join becomes runnable after all prerequisites succeed. |
| 3 | Attempt history, retries, timeouts, leases, task idempotency, and crash recovery | A replacement worker retries interrupted tasks and preserves committed progress. |
| 4 | Transactional outbox, atomic transitions, and concurrent schedulers | Concurrent schedulers recover unclaimed deliveries, and duplicate or stale messages cannot claim an attempt twice. |
| 5 | React dashboard for execution lists, graph status, and history | A user can follow a workflow and inspect task attempts and failures. |





