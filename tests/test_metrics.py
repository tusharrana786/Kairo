import os
import unittest
from unittest.mock import patch

import psycopg
from fastapi import HTTPException

from engine.graph import Task
from engine.metrics import health, metrics
from test_store import DatabaseTestCase


class MetricsUnavailableTests(unittest.TestCase):
    def test_unavailable_database_returns_503(self):
        with patch("engine.metrics.connect", side_effect=psycopg.OperationalError):
            for endpoint in (health, metrics):
                with self.subTest(endpoint=endpoint.__name__):
                    with self.assertRaises(HTTPException) as error:
                        endpoint()
                    self.assertEqual(error.exception.status_code, 503)


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "Set TEST_DATABASE_URL to a test database")
class MetricsTests(DatabaseTestCase):
    def test_snapshot_tracks_claim_and_finish(self):
        from engine.execution import claim_task, finish_task

        def snapshot():
            response = metrics()
            self.assertIn("version=0.0.4", response.headers["content-type"])
            return {key: int(value) for key, value in (
                line.split() for line in response.body.decode().splitlines()
                if line and not line.startswith("#")
            )}

        baseline = snapshot()
        workflow_id = self.store.submit_workflow("metrics test", [Task("work", "noop")])
        self.addCleanup(self.delete_workflow, workflow_id)
        initial = snapshot()
        for name in ('kairo_workflows{status="pending"}', 'kairo_tasks{status="ready"}',
                     "kairo_outbox_pending", "kairo_outbox_due"):
            self.assertEqual(initial[name], baseline[name] + 1, name)
        self.assertIsNotNone(claim_task(workflow_id, "work", "noop"))
        active = snapshot()
        self.assertEqual(active['kairo_attempts{outcome="running"}'],
                         baseline['kairo_attempts{outcome="running"}'] + 1)
        self.assertEqual(active["kairo_outbox_pending"], baseline["kairo_outbox_pending"])
        self.assertTrue(finish_task(workflow_id, "work", attempt=1, succeeded=True))
        finished = snapshot()
        for name in ('kairo_workflows{status="succeeded"}', 'kairo_tasks{status="succeeded"}',
                     'kairo_attempts{outcome="succeeded"}'):
            self.assertEqual(finished[name], baseline[name] + 1, name)
