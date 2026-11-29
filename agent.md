# Durable Workflow Engine agent handoff

## Project state

The user chose Python for the engine and React for the frontend and dashboard. Phase 1 covers DAG modeling, validation, PostgreSQL persistence, and HTTP submission and readback. Phase 2 adds dependency transitions, Redis dispatch, worker registration, and parallel task execution. See [the README](readme.md) for setup and verification commands.

## Where to work

| Path | Responsibility |
| --- | --- |
| [engine/api.py](engine/api.py) | FastAPI app at `engine.api:app`, Pydantic request and response models, and HTTP error mapping. |
| [engine/graph.py](engine/graph.py) | Immutable task records, initial task status, and iterative topological validation. This module uses only the Python standard library. |
| [engine/store.py](engine/store.py) | Psycopg connection using `DATABASE_URL`, schema bootstrap, atomic inserts, and execution readback. |
| [engine/schema.sql](engine/schema.sql) | PostgreSQL schema and repeatable dispatch migration. |
| [engine/execution.py](engine/execution.py) | Atomic claims, task completion, dependency transitions, and workflow status updates. |
| [engine/scheduler.py](engine/scheduler.py) | Relays due outbox rows to Redis with concurrent scheduler locking. |
| [engine/worker.py](engine/worker.py) | Redis registration and delivery, handler loading, and task execution. |
| [compose.yaml](compose.yaml) | Local PostgreSQL and Redis services. |
| [tests/test_graph.py](tests/test_graph.py) | Branch and join validation, input order independence, initial states, and invalid graph cases. |
| [tests/test_store.py](tests/test_store.py) | PostgreSQL tests for graph readback and rollback after a task insert failure. |
| [tests/test_execution.py](tests/test_execution.py) | Dependency, failure, parallel worker, registration, and duplicate and lost delivery integration coverage. |

## Contracts and invariants

- `POST /workflows` accepts a `name` and a nonempty `tasks` list. Each task has `key`, `type`, optional `depends_on`, and optional JSON `input`. The API validates the request shape, then the store validates the graph before opening a connection. Invalid requests return HTTP 422.
- The workflow execution UUID is generated per submission. The task identity is `(workflow_id, task_key)`. A dependency row means `task_key` depends on `depends_on`. Both foreign keys include `workflow_id`, so every link stays inside one execution.
- Submission writes the workflow, tasks, and edges on one connection. The connection context commits on success and rolls back on error. The API returns HTTP 201 after that transaction exits.
- `GET /workflows/{workflow_id}` returns a graph snapshot in a single query. Task keys and dependency keys are sorted for readback. A valid UUID with no matching execution returns HTTP 404.
- Claim and completion transactions lock the workflow row before writing task state. This prevents concurrent parent completions from missing a join. Handlers execute outside those transactions.
- PostgreSQL atomically maintains one outbox row per ready task. Concurrent schedulers skip locked outbox rows. The relay republishes until the task is claimed, and the delivery's attempt number fences stale messages.
- A failed task leaves its descendants blocked. Other branches can run until the workflow reaches its terminal state.

## Verification to pick up

1. Install the dependencies from `requirements.txt` and run `python -m unittest discover -s tests -v` from the repository root.
2. Set `TEST_DATABASE_URL` and `TEST_REDIS_URL` to dedicated test services and rerun. The integration tests skip without their required variables.
3. Bootstrap the API database with `python -m engine.store`, start the API, scheduler, and two workers, then submit the example in the README. Poll the execution until it reaches `succeeded`.

## Phase 5

The React dashboard source is in `dashboard/`. FastAPI serves its production build at `/dashboard/` when `dashboard/dist/` exists at startup. The API lists execution summaries, returns per-attempt logs, and supports retry and cancellation.

Retry and cancellation serialize on the workflow row with worker transitions. Retry preserves attempt numbers and successful tasks and resets the retry budget for failed tasks. Cancellation closes active attempts, clears leases, and removes ready outbox entries via the existing trigger. Handler log writes check the active lease under the same workflow lock.

## Phase 6

[The verification guide](docs/phase-6.md) describes the full Compose stack, isolated integration suite, live worker crash drill, load methodology, and release gate. The fault-injection handler is loaded explicitly by the showcase runner in an independent worker process. Normal workers register only their normal task types.

`GET /metrics` reports low-cardinality gauges from one PostgreSQL snapshot. `GET /healthz` checks access to the migrated database and the Redis broker. The release validation workflow publishes crash and load reports, metrics, and service logs.
