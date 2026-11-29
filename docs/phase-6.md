# Phase 6 verification guide

Kairo stores the execution record and ready-task outbox in PostgreSQL. Redis delivers work to Python workers. This guide exercises the same API, scheduler, worker, and dashboard used by the packaged release.

## Verified local results

All 17 tests passed with PostgreSQL and Redis enabled. In the live drill, a worker exited after durably claiming the left branch. The replacement attempt started 31.847 seconds after the first attempt started, and the runner observed workflow success 32.635 seconds after the crash. The remaining tasks each completed on their first attempt. An API restart had no effect on the recorded outcomes or the first attempt's log. [Crash report](phase-6-crash.json)

The load benchmark completed **600 of 600 measured workflows** and **2,400 tasks** across six trials. Each worker configuration ran three trials of 100 workflows at concurrency 8, after a 20-workflow warm-up. The table reports medians of the three trial values and includes the throughput range.

| Workers | Successful workflows | Workflows/sec, median (range) | Client-observed p95 | Durable p95 |
| --- | ---: | ---: | ---: | ---: |
| 2 | 300/300 | 4.071 (3.987–4.178) | 2.624 s | 2.369 s |
| 4 | 300/300 | 4.376 (4.140–4.473) | 2.042 s | 1.790 s |

Four workers raised median throughput by 7.5% and lowered median durable p95 by 24.5% on this workload. The throughput ranges overlap across trials. The final scrape recorded 641 successful workflows, including warm-ups and the crash drill, 2,564 successful tasks, one expired lease, and zero pending outbox entries. [Two-worker trials](phase-6-load-2.json) · [Four-worker trials](phase-6-load-4.json) · [Metrics snapshot](phase-6-metrics.prom)

Measured November 29, 2026 on Docker Desktop for Windows, with 8 visible vCPUs and 3.47 GiB of Docker VM memory. Docker Engine 29.9.3, Compose 5.7.1, Python 3.12.16, PostgreSQL 16.16, Redis 7.4.12, and one API process and scheduler. The tested Phase 6 working tree was based on revision `55074bd`.

## Start the release candidate

From the repository root with Docker Desktop running in Linux container mode, or Docker Engine with the Compose plugin, run:

```sh
docker compose -p kairo-release config --quiet
docker compose -p kairo-release build api
docker compose -p kairo-release up -d --wait --scale worker=2 api scheduler worker
```

One migration container initializes the schema before the API, scheduler, and workers start. The API health check verifies the migrated outbox table and Redis connectivity. Open the [dashboard](http://127.0.0.1:8000/dashboard/), [OpenAPI UI](http://127.0.0.1:8000/docs), or [readiness endpoint](http://127.0.0.1:8000/healthz). Set `KAIRO_PORT` to change the host API port. The development data services bind PostgreSQL and Redis to loopback on ports 5432 and 6379.

The release build uses image digests, Python constraints, and the dashboard's npm lockfile. The manual Python setup continues to use `requirements.txt`.

Run the full test suite against separate disposable PostgreSQL and Redis services:

```sh
docker compose -p kairo-release run -T --rm test
```

The suite covers transactional submission and rollback, concurrent joins, loss of a Redis publish acknowledgment, a delivery lost before claim, duplicate and stale deliveries, post-claim crashes, retries and timeouts, cancellation, attempt logs, and metrics.

| Fault injected | Invariant checked |
| --- | --- |
| Completion transaction aborts after making its child ready | The attempt stays open and the child outbox entry rolls back. |
| Redis publishes but the relay loses the acknowledgment | PostgreSQL keeps the original outbox schedule and a later publish leaves one queue member. |
| A consumer removes a Redis delivery before claiming it | The scheduler republishes from the PostgreSQL outbox after the delivery delay. |
| A worker exits after the durable claim | The scheduler closes the expired attempt, a replacement retries, and prior successes are preserved. |
| A late completion arrives after a replacement claim | The attempt number fences the completion and protects the replacement's state. |

## Demo a worker crash

```sh
docker compose -p kairo-release run -T --rm --no-deps showcase
```

Use the workflow ID printed in the terminal to open `/dashboard/?run=WORKFLOW_ID` while the drill is running. The graph starts with one task, splits into two branches, then joins. An experiment-only worker claims the left branch, writes a durable log entry, and exits with code 42 before recording completion. The runner starts a replacement worker for that branch. The scheduler observes the natural 30-second lease expiry and schedules attempt 2 after retry backoff.

The drill passes when the left branch records `lease_expired → succeeded`, the other three tasks each have one successful attempt, the join starts after both branches finish, and the first-attempt log is still available. The JSON report includes the workflow ID, all attempt outcomes, elapsed time between attempts, and time from observed worker exit to observed workflow success. The last measurement includes polling and terminal-read overhead. Browse both left-branch attempts in the dashboard.

## Measure load

Run against a dedicated stack with no other workloads. Keep the same project and configuration for repeated runs. Use the first small run as a warm-up. Verify the actual worker count with `docker compose -p kairo-release ps worker`. The runner records `--worker-count` as metadata.

```sh
docker compose -p kairo-release run -T --rm --no-deps showcase python -m tools.showcase load --workflows 20 --concurrency 8 --worker-count 2
docker compose -p kairo-release run -T --rm --no-deps showcase python -m tools.showcase load --workflows 100 --concurrency 8 --worker-count 2 > load-2-workers.json
docker compose -p kairo-release up -d --wait --scale worker=4 api scheduler worker
docker compose -p kairo-release run -T --rm --no-deps showcase python -m tools.showcase load --workflows 20 --concurrency 8 --worker-count 4
docker compose -p kairo-release run -T --rm --no-deps showcase python -m tools.showcase load --workflows 100 --concurrency 8 --worker-count 4 > load-4-workers.json
```

Each simulated client submits a four-task diamond and waits for success before submitting another. The default poll interval is 200 ms and the per-workflow timeout is 90 seconds, including submission. The runner verifies all four successful attempts and the ordering of each dependency. It emits JSON and exits nonzero on any error, timeout, or invariant violation.

| Report field | Measurement |
| --- | --- |
| Successful workflows or tasks per second | Verified successes divided by total wall-clock time. Each successful workflow contributes four tasks. |
| Submission latency | Client clock from request start to receipt of the accepted workflow ID. |
| Observed completion latency | Client clock from submission start to the terminal read. Includes polling delay and HTTP overhead. |
| Durable execution latency | PostgreSQL workflow creation timestamp to the join attempt's finish timestamp. |
| p50, p95, p99, p100 | Nearest-rank percentiles in milliseconds. Completion percentiles use verified successful runs. |

Repeat measurements and record the host, container resource limits, dependency versions, worker count, request concurrency, and revision with the JSON. Compare results from the same host and configuration. The no-op workload measures orchestration overhead, including the scheduler polling cadence and the database and HTTP paths. It gives no estimate of application handler throughput.

## Inspect metrics

```sh
curl http://127.0.0.1:8000/metrics
```

Scrape `/metrics` with Prometheus using the API's reachable address and a 15-second interval. The endpoint reports workflow and task counts by status, attempts by outcome, and total and due outbox entries. Every series is a gauge over retained PostgreSQL rows. Identify crash recovery through the `lease_expired` outcome and inspect backlog with `kairo_outbox_pending` and `kairo_outbox_due`. No workflow IDs or task keys appear as metric labels.

The scrape queries retained rows, so monitor query cost before increasing the scrape frequency on a large history. Use the benchmark JSON for throughput and latency. Readiness checks dependency access. It does not report the number of live workers or schedulers.

## Release gate

The GitHub workflow builds the candidate, runs integration tests, checks the packaged dashboard and readiness, runs the crash drill and a load smoke test, and uploads JSON reports, metrics, and service logs as the `release-evidence` artifact. The load gate verifies correctness under concurrent traffic. Hardware-specific latency and throughput are recorded measurements.

The local stack uses development credentials and loopback ports. For any external deployment, provide authentication and TLS and manage database credentials outside Compose. Task handlers use at-least-once execution, so external writes need destination-side deduplication.

If a drill stalls, use `docker compose -p kairo-release ps -a` and `docker compose -p kairo-release logs migrate api scheduler worker`. A failed migration appears as a nonzero exit and prevents its dependents from starting. For pending tasks, inspect the task's type, availability time, attempt history, and outbox gauges. A worker must register for the task's type before it can claim its deliveries.

```sh
docker compose -p kairo-release down
```

The workflow database volume survives `down`. Use `down -v` only when you intend to delete the project's database and demo history.
