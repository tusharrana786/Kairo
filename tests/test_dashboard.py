import os
import unittest

from fastapi import HTTPException

from engine import api
from engine.execution import claim_task, finish_task, renew_lease
from engine.task_context import TaskContext
from test_store import DatabaseTestCase


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "Set TEST_DATABASE_URL to a test database")
class DashboardTests(DatabaseTestCase):
    def submit(self, *tasks):
        run = api.submit(api.WorkflowSpec(name="dashboard test", tasks=list(tasks)))
        self.addCleanup(self.delete_workflow, run.id)
        return run.id

    def test_retry_preserves_successes_and_attempt_logs(self):
        workflow = self.submit(
            api.TaskSpec(key="source", type="work"),
            api.TaskSpec(key="branch/fail", type="work", depends_on=["source"], max_attempts=1),
            api.TaskSpec(key="join", type="work", depends_on=["branch/fail"]),
        )
        claim_task(workflow, "source", "work")
        finish_task(workflow, "source", attempt=1, succeeded=True)
        claim_task(workflow, "branch/fail", "work")
        TaskContext(workflow, "branch/fail", 1).log("Processing")
        finish_task(workflow, "branch/fail", attempt=1, succeeded=False, error="Broken")
        self.assertEqual(api.read(workflow)["status"], "failed")
        self.assertEqual([entry["message"] for entry in api.logs(workflow, "branch/fail", 1)],
                         ["Processing", "Broken"])

        self.assertEqual(api.retry(workflow)["status"], "pending")
        with self.assertRaises(HTTPException) as conflict:
            api.retry(workflow)
        self.assertEqual(conflict.exception.status_code, 409)
        self.assertIsNone(claim_task(workflow, "source", "work"))
        self.assertIsNone(claim_task(workflow, "join", "work"))
        self.assertIsNone(claim_task(workflow, "branch/fail", "work", expected_attempt=1))
        self.assertEqual(claim_task(workflow, "branch/fail", "work", expected_attempt=2)["attempt"], 2)
        finish_task(workflow, "branch/fail", attempt=2, succeeded=True)
        self.assertIsNotNone(claim_task(workflow, "join", "work"))
        finish_task(workflow, "join", attempt=1, succeeded=True)
        self.assertEqual(api.read(workflow)["status"], "succeeded")
        self.assertEqual(api.history(limit=1, offset=0)[0]["id"], workflow)
        self.assertEqual(api.logs(workflow, "branch/fail", 2), [])

    def test_cancel_fences_active_attempt_and_removes_ready_delivery(self):
        workflow = self.submit(
            api.TaskSpec(key="active", type="work"),
            api.TaskSpec(key="queued", type="work"),
            api.TaskSpec(key="blocked", type="work", depends_on=["active"]),
        )
        claim_task(workflow, "active", "work")
        context = TaskContext(workflow, "active", 1)
        context.log("Started")
        self.assertEqual(api.cancel(workflow)["status"], "cancelled")
        self.assertEqual(api.cancel(workflow)["status"], "cancelled")
        self.assertFalse(renew_lease(workflow, "active", 1))
        self.assertFalse(finish_task(workflow, "active", attempt=1, succeeded=True))
        self.assertIsNone(claim_task(workflow, "queued", "work", expected_attempt=1))
        context.log("Late")
        self.assertEqual([entry["message"] for entry in api.logs(workflow, "active", 1)], ["Started"])
        with self.store.connect() as connection:
            self.assertIsNone(connection.execute(
                "SELECT 1 FROM task_outbox WHERE workflow_id = %s", (workflow,),
            ).fetchone())
        tasks = {task["key"]: task for task in api.read(workflow)["tasks"]}
        self.assertEqual({task["status"] for task in tasks.values()}, {"cancelled"})
        self.assertEqual(tasks["active"]["attempts"][0]["outcome"], "cancelled")
        with self.assertRaises(HTTPException) as missing:
            api.logs(workflow, "queued", 1)
        self.assertEqual(missing.exception.status_code, 404)
