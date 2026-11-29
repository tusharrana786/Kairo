from uuid import UUID

from .store import connect

LEASE_SECONDS = 30


def lock_workflow(connection, workflow_id: UUID) -> None:
    connection.execute(
        "SELECT id FROM workflow_executions WHERE id = %s FOR UPDATE", (workflow_id,)
    )


def claim_task(
    workflow_id: UUID, task_key: str, task_type: str, *, expected_attempt: int | None = None
) -> dict | None:
    with connect() as connection:
        # All transitions in one workflow serialize on this row. Handlers run
        # outside the transaction, so sibling tasks can execute concurrently.
        lock_workflow(connection, workflow_id)
        task = connection.execute(
            """UPDATE task_executions SET status = 'running', attempt = attempt + 1,
                   deadline = statement_timestamp() + timeout_seconds * interval '1 second',
                   lease_until = statement_timestamp()
                       + least(timeout_seconds, %s) * interval '1 second'
               WHERE workflow_id = %s AND task_key = %s AND task_type = %s AND status = 'ready'
                 AND available_at <= statement_timestamp()
                 AND (%s::integer IS NULL OR attempt + 1 = %s)
               RETURNING input, attempt, timeout_seconds""",
            (LEASE_SECONDS, workflow_id, task_key, task_type, expected_attempt, expected_attempt),
        ).fetchone()
        if task is not None:
            connection.execute(
                """INSERT INTO task_attempts (workflow_id, task_key, attempt, started_at)
                   VALUES (%s, %s, %s, statement_timestamp())""",
                (workflow_id, task_key, task["attempt"]),
            )
            connection.execute(
                "UPDATE workflow_executions SET status = 'running' WHERE id = %s AND status = 'pending'",
                (workflow_id,),
            )
        return task


def renew_lease(workflow_id: UUID, task_key: str, attempt: int) -> bool:
    with connect() as connection:
        lock_workflow(connection, workflow_id)
        result = connection.execute(
            """UPDATE task_executions SET lease_until = least(
                   deadline, statement_timestamp() + %s * interval '1 second')
               WHERE workflow_id = %s AND task_key = %s AND attempt = %s
                 AND status = 'running' AND lease_until > statement_timestamp()""",
            (LEASE_SECONDS, workflow_id, task_key, attempt),
        )
        return bool(result.rowcount)


def finish_task(workflow_id: UUID, task_key: str, *, attempt: int, succeeded: bool,
                error: str | None = None) -> bool:
    with connect() as connection:
        lock_workflow(connection, workflow_id)
        return settle_attempt(
            connection, workflow_id, task_key, attempt, "succeeded" if succeeded else "failed",
            error,
        )


def recover_expired_tasks() -> int:
    with connect() as connection:
        expired = connection.execute(
            """SELECT workflow_id, task_key, attempt FROM task_executions
               WHERE status = 'running' AND lease_until <= statement_timestamp()
               ORDER BY lease_until, workflow_id, task_key LIMIT 100"""
        ).fetchall()
    recovered = 0
    for task in expired:
        with connect() as connection:
            workflow = connection.execute(
                "SELECT id FROM workflow_executions WHERE id = %s FOR UPDATE SKIP LOCKED",
                (task["workflow_id"],),
            ).fetchone()
            if workflow is None:
                continue
            recovered += settle_attempt(
                connection, task["workflow_id"], task["task_key"], task["attempt"], None
            )
    return recovered


def settle_attempt(connection, workflow_id: UUID, task_key: str, attempt: int,
                   reported_outcome: str | None, error: str | None = None) -> bool:
    task = connection.execute(
        """SELECT max_attempts, retry_base, CASE
                   WHEN lease_until > statement_timestamp() THEN %s
                   WHEN deadline = lease_until THEN 'timed_out'
                   ELSE 'lease_expired'
               END AS outcome
           FROM task_executions
           WHERE workflow_id = %s AND task_key = %s AND attempt = %s AND status = 'running'""",
        (reported_outcome, workflow_id, task_key, attempt),
    ).fetchone()
    if task is None or task["outcome"] is None:
        return False
    outcome = task["outcome"]
    succeeded = outcome == "succeeded"
    cycle_attempt = attempt - task["retry_base"]
    retry = not succeeded and cycle_attempt < task["max_attempts"]
    delay = min(60, 2 ** (cycle_attempt - 1)) if retry else 0
    status = "succeeded" if succeeded else "failed"
    if retry:
        status = "ready"
    connection.execute(
        """UPDATE task_executions SET status = %s, lease_until = NULL, deadline = NULL,
               available_at = statement_timestamp() + %s * interval '1 second'
           WHERE workflow_id = %s AND task_key = %s""",
        (status, delay, workflow_id, task_key),
    )
    connection.execute(
        """UPDATE task_attempts SET outcome = %s, finished_at = statement_timestamp()
           WHERE workflow_id = %s AND task_key = %s AND attempt = %s""",
        (outcome, workflow_id, task_key, attempt),
    )
    if outcome == "failed" and error:
        insert_log(connection, workflow_id, task_key, attempt, "error", error)
    if retry:
        return True
    update_dependents_and_workflow(connection, workflow_id, task_key, succeeded)
    return True


def insert_log(connection, workflow_id, task_key, attempt, level, message) -> None:
    connection.execute(
        """INSERT INTO task_logs (workflow_id, task_key, attempt, level, message)
           VALUES (%s, %s, %s, %s, %s)""",
        (workflow_id, task_key, attempt, level, message.replace("\0", "\uFFFD")[:4000]),
    )


def log_task(workflow_id: UUID, task_key: str, attempt: int, level: str, message: str) -> None:
    if level not in {"debug", "info", "warning", "error"}:
        raise ValueError("Invalid task log level")
    with connect() as connection:
        lock_workflow(connection, workflow_id)
        active = connection.execute(
            """SELECT 1 FROM task_executions WHERE workflow_id = %s AND task_key = %s
               AND attempt = %s AND status = 'running' AND lease_until > statement_timestamp()
               AND (SELECT count(*) FROM task_logs
                    WHERE workflow_id = %s AND task_key = %s AND attempt = %s) < 999""",
            (workflow_id, task_key, attempt, workflow_id, task_key, attempt),
        ).fetchone()
        if active:
            insert_log(connection, workflow_id, task_key, attempt, level, message)


class InvalidTransition(ValueError):
    pass


def control_workflow(workflow_id: UUID, action: str) -> dict | None:
    with connect() as connection:
        workflow = connection.execute(
            "SELECT id, status FROM workflow_executions WHERE id = %s FOR UPDATE", (workflow_id,),
        ).fetchone()
        if workflow is None:
            return None
        status = workflow["status"]
        if action == "cancel":
            if status == "cancelled":
                return workflow
            if status not in {"pending", "running"}:
                raise InvalidTransition("Only pending or running workflows can be cancelled")
            connection.execute(
                """UPDATE task_attempts SET outcome = 'cancelled', finished_at = statement_timestamp()
                   WHERE workflow_id = %s AND finished_at IS NULL""", (workflow_id,),
            )
            connection.execute(
                """UPDATE task_executions SET status = 'cancelled', lease_until = NULL, deadline = NULL
                   WHERE workflow_id = %s AND status IN ('blocked', 'ready', 'running')""",
                (workflow_id,),
            )
            status = "cancelled"
        else:
            if status != "failed":
                raise InvalidTransition("Only failed workflows can be retried")
            connection.execute(
                """UPDATE task_executions SET status = 'ready', retry_base = attempt,
                       available_at = statement_timestamp()
                   WHERE workflow_id = %s AND status = 'failed'""", (workflow_id,),
            )
            status = "pending"
        return connection.execute(
            "UPDATE workflow_executions SET status = %s WHERE id = %s RETURNING id, status",
            (status, workflow_id),
        ).fetchone()


def update_dependents_and_workflow(connection, workflow_id: UUID, task_key: str,
                                   succeeded: bool) -> None:
    if succeeded:
        connection.execute(
            """UPDATE task_executions AS child SET status = 'ready'
               FROM task_dependencies AS edge
               WHERE edge.workflow_id = %s AND edge.depends_on = %s
                 AND (child.workflow_id, child.task_key) = (edge.workflow_id, edge.task_key)
                 AND child.status = 'blocked'
                 AND NOT EXISTS (
                     SELECT 1 FROM task_dependencies AS dependency
                     JOIN task_executions AS parent
                       ON (parent.workflow_id, parent.task_key) =
                          (dependency.workflow_id, dependency.depends_on)
                     WHERE (dependency.workflow_id, dependency.task_key) =
                           (child.workflow_id, child.task_key)
                       AND parent.status <> 'succeeded'
                 )""",
            (workflow_id, task_key),
        )
    connection.execute(
        """UPDATE workflow_executions AS workflow
           SET status = (
               SELECT CASE WHEN bool_and(task.status = 'succeeded') THEN 'succeeded' ELSE 'failed' END
               FROM task_executions AS task WHERE task.workflow_id = workflow.id
           )
           WHERE workflow.id = %s AND NOT EXISTS (
               SELECT 1 FROM task_executions AS task
               WHERE task.workflow_id = workflow.id AND task.status IN ('ready', 'running')
           )""",
        (workflow_id,),
    )
