"""Prometheus snapshots of durable workflow state."""

from fastapi import APIRouter, HTTPException, Response
import psycopg

from .dispatch import connect_redis
from .store import connect
from redis.exceptions import RedisError

router = APIRouter()

SERIES = (
    ("kairo_workflows", "Workflow executions retained in PostgreSQL.", "status",
     ("pending", "running", "succeeded", "failed", "cancelled")),
    ("kairo_tasks", "Task executions retained in PostgreSQL.", "status",
     ("blocked", "ready", "running", "succeeded", "failed", "cancelled")),
    ("kairo_attempts", "Task attempts retained in PostgreSQL.", "outcome",
     ("running", "succeeded", "failed", "timed_out", "lease_expired", "cancelled")),
)


@router.get("/healthz", include_in_schema=False)
def health() -> dict:
    try:
        with connect() as connection:
            connection.execute("SELECT 1 FROM task_outbox LIMIT 1")
        with connect_redis() as redis:
            redis.ping()
    except (psycopg.Error, RedisError, KeyError) as error:
        raise HTTPException(503, "Workflow dependencies unavailable") from error
    return {"status": "ready"}


@router.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    try:
        with connect() as connection:
            rows = connection.execute("""
                SELECT 'kairo_workflows' AS metric, status AS label, count(*) AS value
                FROM workflow_executions GROUP BY status
                UNION ALL
                SELECT 'kairo_tasks', status, count(*) FROM task_executions GROUP BY status
                UNION ALL
                SELECT 'kairo_attempts', coalesce(outcome, 'running'), count(*)
                FROM task_attempts GROUP BY outcome
                UNION ALL
                SELECT 'kairo_outbox', 'total', count(*) FROM task_outbox
                UNION ALL
                SELECT 'kairo_outbox', 'due', count(*) FROM task_outbox
                WHERE publish_after <= statement_timestamp()
            """)
            counts = {(row["metric"], row["label"]): row["value"] for row in rows}
    except (psycopg.Error, KeyError) as error:
        raise HTTPException(503, "Metrics storage unavailable") from error
    lines = []
    for metric, description, label, values in SERIES:
        lines.extend((f"# HELP {metric} {description}", f"# TYPE {metric} gauge"))
        lines.extend(
            f'{metric}{{{label}="{value}"}} {counts.get((metric, value), 0)}'
            for value in values
        )
    for label, name, description in (
        ("total", "kairo_outbox_pending", "Ready tasks awaiting a durable claim."),
        ("due", "kairo_outbox_due", "Unclaimed outbox entries eligible for publishing now."),
    ):
        lines.extend((f"# HELP {name} {description}", f"# TYPE {name} gauge",
                      f"{name} {counts[('kairo_outbox', label)]}"))
    return Response("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")
