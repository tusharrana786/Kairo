"""Run a real crash drill or a closed-loop HTTP load benchmark."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
import math
import os
import subprocess
import sys
import time
from urllib.request import Request, urlopen
from uuid import uuid4

from .crash_handlers import CRASH_EXIT_CODE


TERMINAL = {"succeeded", "failed", "cancelled"}


class Api:
    def __init__(self, base_url):
        self.base_url = base_url.rstrip("/")

    def request(self, path, body=None, timeout=5):
        data = json.dumps(body).encode() if body is not None else None
        request = Request(self.base_url + path, data=data, headers={
            "Content-Type": "application/json",
        })
        with urlopen(request, timeout=timeout) as response:
            return json.load(response)

    def wait(self, path, deadline, interval):
        while (remaining := deadline - time.monotonic()) > 0:
            workflow = self.request(path, timeout=min(5, remaining))
            if workflow["status"] in TERMINAL:
                return workflow
            time.sleep(min(interval, max(0, deadline - time.monotonic())))
        raise TimeoutError(f"{path} did not reach a terminal state")


def diamond(name, branch_type="noop"):
    return {"name": name, "tasks": [
        {"key": "start", "type": "noop"},
        {"key": "left", "type": branch_type, "depends_on": ["start"], "max_attempts": 2},
        {"key": "right", "type": "noop", "depends_on": ["start"]},
        {"key": "join", "type": "noop", "depends_on": ["left", "right"]},
    ]}


def validate(workflow, retry_key=None):
    expected_edges = {"start": [], "left": ["start"], "right": ["start"],
                      "join": ["left", "right"]}
    tasks = {task["key"]: task for task in workflow["tasks"]}
    if workflow["status"] != "succeeded" or tasks.keys() != expected_edges.keys():
        raise ValueError(f"Unexpected workflow state: {workflow['status']}")
    for key, task in tasks.items():
        outcomes = ["lease_expired", "succeeded"] if key == retry_key else ["succeeded"]
        attempts = task["attempts"]
        if (task["status"] != "succeeded" or task["depends_on"] != expected_edges[key]
                or [a["outcome"] for a in attempts] != outcomes
                or [a["number"] for a in attempts] != list(range(1, len(outcomes) + 1))):
            raise ValueError(f"Unexpected attempts or dependencies for {key}: {task}")
        for parent in expected_edges[key]:
            parent_finished = datetime.fromisoformat(tasks[parent]["attempts"][-1]["finished_at"])
            if datetime.fromisoformat(attempts[0]["started_at"]) < parent_finished:
                raise ValueError(f"{key} started before {parent} finished")
    return tasks


def demo(api, timeout, interval):
    task_type = f"showcase-crash-{uuid4()}"
    worker_command = [sys.executable, "-m", "engine.worker", "--handlers", "tools.crash_handlers"]
    environment = dict(os.environ, KAIRO_CRASH_TASK=task_type)
    workflow_id = api.request("/workflows", diamond("Showcase: worker crash", task_type))["id"]
    path = f"/workflows/{workflow_id}"
    print(f"Workflow {workflow_id} submitted. Waiting for worker crash.", file=sys.stderr)
    with subprocess.Popen(worker_command, env=environment) as worker:
        try:
            exit_code = worker.wait(timeout=timeout)
        finally:
            if worker.poll() is None:
                worker.kill()
    crashed = time.monotonic()
    if exit_code != CRASH_EXIT_CODE:
        raise RuntimeError(f"Expected injected exit {CRASH_EXIT_CODE}, got {exit_code}")
    print("Worker exited. Starting replacement and waiting for lease recovery.", file=sys.stderr)
    with subprocess.Popen(worker_command, env=environment) as replacement:
        try:
            workflow = api.wait(path, crashed + timeout, interval)
            observed_recovery = time.monotonic() - crashed
        finally:
            if replacement.poll() is None:
                replacement.kill()
    tasks = validate(workflow, retry_key="left")
    logs = api.request(f"{path}/logs?task_key=left&attempt=1")
    if not any(entry["message"] == "Entered showcase handler" for entry in logs):
        raise ValueError("Missing durable crash marker")
    first, second = tasks["left"]["attempts"]
    lease_recovery = (datetime.fromisoformat(second["started_at"])
                      - datetime.fromisoformat(first["started_at"])).total_seconds()
    return {
        "scenario": "worker exits after durable claim and before completion",
        "workflow_id": workflow_id,
        "status": workflow["status"],
        "worker_exit_code": exit_code,
        "seconds_between_attempt_starts": round(lease_recovery, 3),
        "seconds_from_observed_exit_to_observed_success": round(observed_recovery, 3),
        "attempts": {key: [a["outcome"] for a in task["attempts"]] for key, task in tasks.items()},
        "passed": True,
    }


def summarize(samples):
    if not samples:
        return None
    ordered = sorted(samples)
    return {f"p{percentile}": round(ordered[math.ceil(len(ordered) * percentile / 100) - 1], 3)
            for percentile in (50, 95, 99, 100)}


def load(api, args):
    run_id = str(uuid4())

    def execute(index):
        started = time.monotonic()
        workflow_id = None
        submit_ms = None
        try:
            deadline = started + args.timeout
            workflow_id = api.request("/workflows", diamond(f"Load {run_id} #{index}"),
                                      timeout=min(5, args.timeout))["id"]
            submit_ms = (time.monotonic() - started) * 1000
            workflow = api.wait(f"/workflows/{workflow_id}", deadline, args.poll_interval)
            observed_ms = (time.monotonic() - started) * 1000
            tasks = validate(workflow)
            created = datetime.fromisoformat(workflow["created_at"])
            finished = datetime.fromisoformat(tasks["join"]["attempts"][0]["finished_at"])
            return submit_ms, observed_ms, (finished - created).total_seconds() * 1000, None
        except (OSError, ValueError, KeyError) as error:
            return submit_ms, None, None, {
                "index": index, "workflow_id": workflow_id,
                "type": type(error).__name__, "message": str(error),
            }

    start = time.monotonic()
    with ThreadPoolExecutor(max_workers=args.concurrency) as clients:
        results = list(clients.map(execute, range(1, args.workflows + 1)))
    elapsed = time.monotonic() - start
    errors = [error for _, _, _, error in results if error is not None]
    succeeded = args.workflows - len(errors)
    return {
        "scenario": "closed-loop HTTP, four noop tasks per workflow",
        "run_id": run_id,
        "requested_workflows": args.workflows,
        "client_concurrency": args.concurrency,
        "worker_count": args.worker_count,
        "poll_interval_seconds": args.poll_interval,
        "per_workflow_timeout_seconds": args.timeout,
        "elapsed_seconds": round(elapsed, 3),
        "accepted_workflows": sum(submit is not None for submit, _, _, _ in results),
        "succeeded_workflows": succeeded,
        "successful_workflows_per_second": round(succeeded / elapsed, 3),
        "successful_tasks_per_second": round(4 * succeeded / elapsed, 3),
        "submission_latency_ms": summarize([a for a, _, _, _ in results if a is not None]),
        "observed_completion_latency_ms": summarize([b for _, b, _, _ in results if b is not None]),
        "durable_execution_latency_ms": summarize([c for _, _, c, _ in results if c is not None]),
        "errors_by_type": dict(Counter(error["type"] for error in errors)),
        "first_errors": errors[:10],
        "passed": not errors,
    }


def positive(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("enter a finite positive number")
    return number


def positive_int(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("enter a positive integer")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("demo", "load"):
        options = commands.add_parser(command)
        options.add_argument("--api", default=os.getenv("KAIRO_API_URL", "http://127.0.0.1:8000"))
        options.add_argument("--timeout", type=positive, default=90)
        options.add_argument("--poll-interval", type=positive, default=0.2)
        if command == "load":
            options.add_argument("--workflows", type=positive_int, default=100)
            options.add_argument("--concurrency", type=positive_int, default=8)
            options.add_argument("--worker-count", type=positive_int, help="record worker count as metadata")
    args = parser.parse_args()
    api = Api(args.api)
    try:
        api.request("/healthz")
        report = demo(api, args.timeout, args.poll_interval) if args.command == "demo" else load(api, args)
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.TimeoutExpired) as error:
        report = {"passed": False, "error": f"{type(error).__name__}: {error}"}
    print(json.dumps(report, indent=2))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
