import json
import os
import subprocess
import sys
import unittest
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from time import monotonic, sleep
from unittest.mock import Mock
from uuid import uuid4

from engine.graph import Task
from test_store import DatabaseTestCase


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "Set TEST_DATABASE_URL to a test database")
class ExecutionTests(DatabaseTestCase):
    def submit(self, tasks):
        workflow_id = self.store.submit_workflow("execution test", tasks)
        self.addCleanup(self.delete_workflow, workflow_id)
        return workflow_id

    def states(self, workflow_id):
        workflow = self.store.get_workflow(workflow_id)
        return workflow["status"], {task["key"]: task["status"] for task in workflow["tasks"]}

    def outbox(self, workflow_id):
        with self.store.connect() as connection:
            return connection.execute(
                """SELECT task_key, attempt, publish_after FROM task_outbox
                   WHERE workflow_id = %s ORDER BY task_key""",
                (workflow_id,),
            ).fetchall()

    def test_concurrent_parent_completions_create_one_join_delivery(self):
        from engine.execution import claim_task, finish_task

        workflow_id = self.submit([
            Task("a", "work"), Task("b", "work"), Task("join", "work", ("a", "b"))
        ])
        self.assertEqual([row["task_key"] for row in self.outbox(workflow_id)], ["a", "b"])
        for key in ("a", "b"):
            self.assertIsNotNone(claim_task(workflow_id, key, "work", expected_attempt=1))
        self.assertEqual(self.outbox(workflow_id), [])

        def race(operation, inputs):
            start = Barrier(len(inputs), timeout=5)

            def run(value):
                start.wait()
                return operation(value)

            with ThreadPoolExecutor(max_workers=len(inputs)) as pool:
                return list(pool.map(run, inputs))

        self.assertEqual(race(
            lambda key: finish_task(workflow_id, key, attempt=1, succeeded=True), ("a", "b")
        ), [True, True])
        self.assertEqual([(row["task_key"], row["attempt"]) for row in self.outbox(workflow_id)],
                         [("join", 1)])
        claims = race(lambda _: claim_task(workflow_id, "join", "work", expected_attempt=1),
                      range(4))
        self.assertEqual(sum(claim is not None for claim in claims), 1)
        self.assertEqual(self.outbox(workflow_id), [])
        self.assertTrue(finish_task(workflow_id, "join", attempt=1, succeeded=True))
        self.assertFalse(finish_task(workflow_id, "join", attempt=1, succeeded=False))
        self.assertEqual(self.states(workflow_id)[0], "succeeded")

    def test_completion_rollback_preserves_attempt_and_removes_child_delivery(self):
        from engine.execution import claim_task, lock_workflow, settle_attempt

        workflow_id = self.submit([Task("a", "work"), Task("b", "work", ("a",))])
        claim_task(workflow_id, "a", "work")
        with self.assertRaisesRegex(RuntimeError, "abort completion"):
            with self.store.connect() as connection:
                lock_workflow(connection, workflow_id)
                self.assertTrue(settle_attempt(connection, workflow_id, "a", 1, "succeeded"))
                self.assertEqual(connection.execute(
                    "SELECT task_key FROM task_outbox WHERE workflow_id = %s", (workflow_id,)
                ).fetchone()["task_key"], "b")
                raise RuntimeError("abort completion")
        self.assertEqual(self.outbox(workflow_id), [])
        self.assertEqual(self.states(workflow_id), ("running", {"a": "running", "b": "blocked"}))
        self.assertIsNone(self.store.get_workflow(workflow_id)["tasks"][0]["attempts"][0]["outcome"])

    def test_migration_backfills_ready_retry_and_is_repeatable(self):
        from engine.execution import claim_task, finish_task

        workflow_id = self.submit([Task("a", "work"), Task("b", "work", ("a",))])
        claim_task(workflow_id, "a", "work")
        self.assertTrue(finish_task(workflow_id, "a", attempt=1, succeeded=False))
        retry = self.outbox(workflow_id)
        self.assertEqual([(row["task_key"], row["attempt"]) for row in retry], [("a", 2)])
        with self.store.connect() as connection:
            connection.execute("DELETE FROM task_outbox WHERE workflow_id = %s", (workflow_id,))
        self.store.migrate()
        self.assertEqual(self.outbox(workflow_id), retry)
        self.store.migrate()
        self.assertEqual(self.outbox(workflow_id), retry)

    @unittest.skipUnless(os.getenv("TEST_REDIS_URL"), "Set TEST_REDIS_URL to a test Redis database")
    def test_concurrent_relays_and_publish_ack_loss(self):
        from redis import Redis
        from redis.exceptions import TimeoutError as RedisTimeout

        from engine.dispatch import queue_key
        from engine.scheduler import dispatch_ready

        task_type = str(uuid4())
        queue = queue_key(task_type)
        workflow_id = self.submit([Task("a", task_type)])
        initial_outbox = self.outbox(workflow_id)
        self.addCleanup(self.delete_queue, queue)
        published, release = Event(), Event()
        member = json.dumps([str(workflow_id), "a", 1])

        with Redis.from_url(os.environ["TEST_REDIS_URL"], decode_responses=True) as redis:
            interrupted = Mock()
            with redis.pipeline(transaction=False) as pipeline:
                interrupted.pipeline.return_value.__enter__ = Mock(return_value=pipeline)
                interrupted.pipeline.return_value.__exit__ = Mock(return_value=False)
                execute = pipeline.execute

                def lose_ack():
                    execute()
                    published.set()
                    if not release.wait(10):
                        raise AssertionError("Concurrent scheduler did not return")
                    raise RedisTimeout("Publish acknowledgment lost")

                pipeline.execute = lose_ack
                with ThreadPoolExecutor(max_workers=2) as pool:
                    first = pool.submit(dispatch_ready, interrupted)
                    try:
                        self.assertTrue(published.wait(5))
                        second = pool.submit(dispatch_ready, redis)
                        second.result(timeout=5)
                        self.assertEqual(redis.zrange(queue, 0, -1), [member])
                    finally:
                        release.set()
                    with self.assertRaises(RedisTimeout):
                        first.result(timeout=5)
            self.assertEqual(self.outbox(workflow_id), initial_outbox)
            dispatch_ready(redis)
            self.assertGreater(self.outbox(workflow_id)[0]["publish_after"],
                               initial_outbox[0]["publish_after"])
            self.assertEqual(redis.zrange(queue, 0, -1), [member])

    def test_failure_keeps_descendants_blocked_and_independent_tasks_can_finish(self):
        from engine.execution import claim_task, finish_task

        workflow_id = self.submit([
            Task("parent", "work", max_attempts=1),
            Task("child", "work", ("parent",)), Task("sibling", "work")
        ])
        self.assertIsNone(claim_task(workflow_id, "child", "work"))
        parent = claim_task(workflow_id, "parent", "work")
        finish_task(workflow_id, "parent", attempt=parent["attempt"], succeeded=False)
        self.assertEqual(self.states(workflow_id)[0], "running")
        sibling = claim_task(workflow_id, "sibling", "work")
        finish_task(workflow_id, "sibling", attempt=sibling["attempt"], succeeded=True)
        self.assertEqual(self.states(workflow_id), (
            "failed", {"parent": "failed", "child": "blocked", "sibling": "succeeded"}
        ))

    def test_recovery_preserves_committed_progress_and_fences_old_attempt(self):
        from engine.execution import claim_task, finish_task, recover_expired_tasks, renew_lease

        workflow_id = self.submit([Task("first", "work"), Task("second", "work", ("first",))])
        first = claim_task(workflow_id, "first", "work")
        finish_task(workflow_id, "first", attempt=first["attempt"], succeeded=True)
        crash = subprocess.run(
            [sys.executable, "-c", """
import json
import os
import sys
from collections import deque
from unittest.mock import Mock
from engine.dispatch import queue_key
from engine.worker import execute_next

queue = queue_key("work")
redis = Mock()
redis.bzpopmin.return_value = (queue, json.dumps([sys.argv[1], "second", 1]), 0)
execute_next(redis, deque([queue]), {"work": lambda _input, _context: os._exit(42)})
""", str(workflow_id)],
            timeout=10,
        )
        self.assertEqual(crash.returncode, 42)
        self.assertTrue(renew_lease(workflow_id, "second", 1))
        with self.store.connect() as connection:
            connection.execute(
                """UPDATE task_executions SET lease_until = now() - interval '1 second'
                   WHERE workflow_id = %s AND task_key = 'second'""", (workflow_id,)
            )
        recover_expired_tasks()
        self.assertEqual(self.states(workflow_id), ("running", {"first": "succeeded", "second": "ready"}))
        self.assertIsNone(claim_task(workflow_id, "first", "work"))
        self.assertIsNone(claim_task(workflow_id, "second", "work"))
        self.make_retry_due(workflow_id, "second")
        replacement = claim_task(workflow_id, "second", "work")
        self.assertEqual(replacement["attempt"], 2)
        self.assertFalse(renew_lease(workflow_id, "second", 1))
        self.assertFalse(finish_task(workflow_id, "second", attempt=1, succeeded=True))
        self.assertTrue(finish_task(workflow_id, "second", attempt=replacement["attempt"], succeeded=True))
        workflow = self.store.get_workflow(workflow_id)
        self.assertEqual(workflow["status"], "succeeded")
        self.assertEqual([a["outcome"] for a in workflow["tasks"][1]["attempts"]],
                         ["lease_expired", "succeeded"])

    def test_retries_back_off_and_timeout_exhausts_attempts(self):
        from engine.execution import claim_task, finish_task, recover_expired_tasks

        workflow_id = self.submit([Task("work", "work", timeout_seconds=1)])
        for attempt, expected_delay in [(1, 1), (2, 2)]:
            claim = claim_task(workflow_id, "work", "work")
            self.assertEqual(claim["attempt"], attempt)
            self.assertTrue(finish_task(workflow_id, "work", attempt=attempt, succeeded=False))
            with self.store.connect() as connection:
                row = connection.execute(
                    """SELECT extract(epoch FROM t.available_at - a.finished_at) AS delay
                       FROM task_executions t JOIN task_attempts a USING (workflow_id, task_key, attempt)
                       WHERE t.workflow_id = %s""", (workflow_id,)
                ).fetchone()
            self.assertAlmostEqual(float(row["delay"]), expected_delay, delta=0.1)
            self.make_retry_due(workflow_id, "work")
        claim_task(workflow_id, "work", "work")
        with self.store.connect() as connection:
            connection.execute(
                """UPDATE task_executions SET lease_until = now(), deadline = now()
                   WHERE workflow_id = %s""", (workflow_id,)
            )
        recover_expired_tasks()
        workflow = self.store.get_workflow(workflow_id)
        self.assertEqual(workflow["status"], "failed")
        self.assertEqual([a["outcome"] for a in workflow["tasks"][0]["attempts"]],
                         ["failed", "failed", "timed_out"])

    def test_worker_times_out_and_reuses_idempotency_key_on_retry(self):
        from engine.dispatch import queue_key
        from engine.execution import recover_expired_tasks
        from engine.task_context import TaskContext
        from engine.worker import execute_next

        workflow_id = self.submit([Task("work", "work", timeout_seconds=1)])
        queue = queue_key("work")
        redis = Mock()
        redis.bzpopmin.return_value = (queue, json.dumps([str(workflow_id), "work", 1]), 0)
        calls = []
        release = Event()
        self.addCleanup(release.set)

        def handle(_input, context):
            calls.append(context)
            if len(calls) == 1:
                release.wait(10)

        self.assertTrue(execute_next(redis, deque([queue]), {"work": handle}))
        recovery_deadline = monotonic() + 5
        while not recover_expired_tasks() and monotonic() < recovery_deadline:
            sleep(0.05)
        self.assertEqual(self.states(workflow_id), ("running", {"work": "ready"}))
        self.make_retry_due(workflow_id, "work")
        self.assertFalse(execute_next(redis, deque([queue]), {"work": handle}))
        redis.bzpopmin.return_value = (queue, json.dumps([str(workflow_id), "work", 2]), 0)
        self.assertTrue(execute_next(redis, deque([queue]), {"work": handle}))
        self.assertEqual(calls, [TaskContext(workflow_id, "work", 1), TaskContext(workflow_id, "work", 2)])
        self.assertEqual(calls[0].idempotency_key, calls[1].idempotency_key)
        workflow = self.store.get_workflow(workflow_id)
        self.assertEqual(workflow["status"], "succeeded")
        self.assertEqual([a["outcome"] for a in workflow["tasks"][0]["attempts"]],
                         ["timed_out", "succeeded"])

    def make_retry_due(self, workflow_id, task_key):
        with self.store.connect() as connection:
            connection.execute(
                "UPDATE task_executions SET available_at = now() WHERE workflow_id = %s AND task_key = %s",
                (workflow_id, task_key),
            )

    @unittest.skipUnless(os.getenv("TEST_REDIS_URL"), "Set TEST_REDIS_URL to a test Redis database")
    def test_parallel_workers_join_and_duplicate_delivery(self):
        from redis import Redis

        from engine.dispatch import queue_key
        from engine.scheduler import dispatch_ready
        from engine.worker import run_worker

        task_type = str(uuid4())
        queue = queue_key(task_type)
        workflow_id = self.submit([
            Task("a", task_type, input="a"), Task("b", task_type, input="b"),
            Task("join", task_type, ("a", "b"), "join"),
        ])
        parents_started = Barrier(3, timeout=10)
        release_a, release_b, joined, stop = (Event() for _ in range(4))
        calls = []

        def handle(value, _context):
            calls.append(value)
            if value == "join":
                joined.set()
                return
            parents_started.wait()
            release = release_a if value == "a" else release_b
            if not release.wait(10):
                raise TimeoutError(value)

        with Redis.from_url(os.environ["TEST_REDIS_URL"], decode_responses=True) as redis:
            self.addCleanup(self.delete_queue, queue)
            while dispatch_ready(redis) == 100:
                pass
            # Simulate a consumer disappearing after delivery and before claim.
            self.assertIsNotNone(redis.zpopmin(queue))
            deadline = monotonic() + 10
            while redis.zcard(queue) < 2 and monotonic() < deadline:
                dispatch_ready(redis)
                sleep(0.05)
            self.assertEqual(redis.zcard(queue), 2)
            with ThreadPoolExecutor(max_workers=2) as workers:
                futures = [workers.submit(run_worker, redis, {task_type: handle}, stop) for _ in range(2)]
                try:
                    parents_started.wait()
                    self.assertEqual(self.states(workflow_id), (
                        "running", {"a": "running", "b": "running", "join": "blocked"}
                    ))
                    registrations = [
                        redis.get(key) for key in redis.scan_iter("workflow:worker:*")
                    ]
                    self.assertEqual(sum(
                        value is not None and json.loads(value)["task_types"] == [task_type]
                        for value in registrations
                    ), 2)
                    release_a.set()
                    self.wait_for_state(workflow_id, "a", "succeeded")
                    self.assertEqual(self.states(workflow_id)[1]["join"], "blocked")
                    release_b.set()
                    self.wait_for_state(workflow_id, "join", "ready")
                    member = json.dumps([str(workflow_id), "a", 1])
                    redis.zadd(queue, {member: 0})
                    while dispatch_ready(redis) == 100:
                        pass
                    self.assertTrue(joined.wait(10))
                finally:
                    release_a.set()
                    release_b.set()
                    stop.set()
                    for future in futures:
                        future.result(timeout=10)
        self.assertCountEqual(calls, ["a", "b", "join"])
        self.assertEqual(self.states(workflow_id)[0], "succeeded")

    def delete_queue(self, queue):
        from redis import Redis

        with Redis.from_url(os.environ["TEST_REDIS_URL"]) as redis:
            redis.delete(queue)

    def wait_for_state(self, workflow_id, task_key, status):
        deadline = monotonic() + 10
        while monotonic() < deadline:
            actual = self.states(workflow_id)[1][task_key]
            if actual == status:
                return
            sleep(0.05)
        self.assertEqual(actual, status)
