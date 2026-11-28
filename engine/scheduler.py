import json
import logging
import time

import psycopg
from redis import Redis
from redis.exceptions import RedisError

from .dispatch import connect_redis, queue_key
from .execution import recover_expired_tasks
from .store import connect

logger = logging.getLogger(__name__)


def dispatch_ready(redis: Redis) -> int:
    recover_expired_tasks()
    with connect() as connection:
        # Keep outbox locks through publishing. A Redis error rolls back the
        # delay, and the same member can be published again after lost acknowledgments.
        tasks = connection.execute(
            """WITH due AS (
                   SELECT workflow_id, task_key FROM task_outbox
                   WHERE publish_after <= statement_timestamp()
                   ORDER BY publish_after, workflow_id, task_key
                   LIMIT 100 FOR UPDATE SKIP LOCKED
               )
               UPDATE task_outbox AS message
               SET publish_after = statement_timestamp() + interval '5 seconds'
               FROM due WHERE (message.workflow_id, message.task_key) = (due.workflow_id, due.task_key)
               RETURNING message.workflow_id, message.task_key, message.task_type, message.attempt""",
        ).fetchall()
        if tasks:
            with redis.pipeline(transaction=False) as pipeline:
                score = time.time()
                for task in tasks:
                    member = json.dumps([str(task["workflow_id"]), task["task_key"], task["attempt"]])
                    pipeline.zadd(queue_key(task["task_type"]), {member: score}, nx=True)
                pipeline.execute()
        return len(tasks)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    with connect_redis() as redis:
        while True:
            try:
                if dispatch_ready(redis) == 100:
                    continue
            except (psycopg.OperationalError, RedisError):
                logger.exception("Dispatch failed")
            time.sleep(0.5)


if __name__ == "__main__":
    main()
