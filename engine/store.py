import os
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .graph import Task, validate_graph


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row)


def migrate() -> None:
    schema = Path(__file__).with_name("schema.sql").read_text(encoding="utf-8")
    with connect() as connection:
        connection.execute(schema)


def submit_workflow(name: str, tasks: list[Task]) -> UUID:
    validate_graph(tasks)
    workflow_id = uuid4()
    with connect() as connection, connection.cursor() as cursor:
        cursor.execute(
            "INSERT INTO workflow_executions (id, name, status) VALUES (%s, %s, 'pending')",
            (workflow_id, name),
        )
        cursor.executemany(
            """INSERT INTO task_executions
                   (workflow_id, task_key, task_type, input, status, max_attempts, timeout_seconds)
               VALUES (%s, %s, %s, %s, %s, %s, %s)""",
            [(workflow_id, task.key, task.type, Jsonb(task.input), task.initial_status,
              task.max_attempts, task.timeout_seconds)
             for task in tasks],
        )
        cursor.executemany(
            """INSERT INTO task_dependencies (workflow_id, task_key, depends_on)
               VALUES (%s, %s, %s)""",
            [(workflow_id, task.key, parent) for task in tasks for parent in task.depends_on],
        )
    return workflow_id


def get_workflow(workflow_id: UUID) -> dict | None:
    with connect() as connection:
        return connection.execute(
            """SELECT w.*, COALESCE((
                   SELECT jsonb_agg(jsonb_build_object(
                       'key', t.task_key, 'type', t.task_type, 'status', t.status,
                       'input', t.input, 'max_attempts', t.max_attempts,
                       'timeout_seconds', t.timeout_seconds, 'available_at', t.available_at,
                       'attempts', COALESCE((
                           SELECT jsonb_agg(jsonb_build_object(
                               'number', a.attempt, 'started_at', a.started_at,
                               'finished_at', a.finished_at, 'outcome', a.outcome
                           ) ORDER BY a.attempt)
                           FROM task_attempts a
                           WHERE (a.workflow_id, a.task_key) = (t.workflow_id, t.task_key)
                       ), '[]'::jsonb),
                       'depends_on', ARRAY(
                           SELECT d.depends_on FROM task_dependencies d
                           WHERE d.workflow_id = t.workflow_id AND d.task_key = t.task_key
                           ORDER BY d.depends_on
                       )
                   ) ORDER BY t.task_key)
                   FROM task_executions t WHERE t.workflow_id = w.id
               ), '[]'::jsonb) AS tasks
               FROM workflow_executions w WHERE w.id = %s""",
            (workflow_id,),
        ).fetchone()


def list_workflows(limit: int, offset: int) -> list[dict]:
    with connect() as connection:
        return connection.execute(
            """SELECT id, name, status, created_at FROM workflow_executions
               ORDER BY created_at DESC, id DESC LIMIT %s OFFSET %s""",
            (limit, offset),
        ).fetchall()


def get_attempt_logs(workflow_id: UUID, task_key: str, attempt: int) -> list[dict] | None:
    with connect() as connection:
        row = connection.execute(
            """SELECT ARRAY(
                   SELECT jsonb_build_object('created_at', created_at, 'level', level, 'message', message)
                   FROM task_logs WHERE (workflow_id, task_key, attempt) =
                       (a.workflow_id, a.task_key, a.attempt) ORDER BY id
               ) AS logs FROM task_attempts a
               WHERE (a.workflow_id, a.task_key, a.attempt) = (%s, %s, %s)""",
            (workflow_id, task_key, attempt),
        ).fetchone()
        return row["logs"] if row is not None else None


if __name__ == "__main__":
    migrate()
