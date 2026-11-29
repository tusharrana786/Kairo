from datetime import datetime
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query
from fastapi.staticfiles import StaticFiles
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, JsonValue, StringConstraints

from .graph import InvalidGraph, Task
from .execution import InvalidTransition, control_workflow
from .metrics import router as metrics_router
from .store import get_attempt_logs, get_workflow, list_workflows, submit_workflow

def reject_null_character(value: str) -> str:
    if "\0" in value:
        raise ValueError("Null characters are not supported")
    return value


Label = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=200),
    AfterValidator(reject_null_character),
]
TaskStatus = Literal["blocked", "ready", "running", "succeeded", "failed", "cancelled"]
WorkflowStatus = Literal["pending", "running", "succeeded", "failed", "cancelled"]


class TaskSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    key: Label
    type: Label
    depends_on: list[Label] = Field(default_factory=list)
    input: JsonValue = Field(default_factory=dict)
    max_attempts: int = Field(default=3, ge=1, le=20)
    timeout_seconds: int = Field(default=300, ge=1, le=86400)

class WorkflowSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: Label
    tasks: list[TaskSpec] = Field(min_length=1)

class SubmittedWorkflow(BaseModel):
    id: UUID
    status: Literal["pending"] = "pending"


class TaskAttempt(BaseModel):
    number: int
    started_at: datetime
    finished_at: datetime | None
    outcome: Literal["succeeded", "failed", "timed_out", "lease_expired", "cancelled"] | None


class TaskExecution(TaskSpec):
    status: TaskStatus
    available_at: datetime
    attempts: list[TaskAttempt]


class WorkflowState(BaseModel):
    id: UUID
    status: WorkflowStatus


class WorkflowSummary(WorkflowState):
    name: str
    created_at: datetime


class WorkflowExecution(WorkflowSummary):
    tasks: list[TaskExecution]


class TaskLog(BaseModel):
    created_at: datetime
    level: Literal["debug", "info", "warning", "error"]
    message: str


app = FastAPI(title="Durable Workflow Engine")
app.include_router(metrics_router)


@app.post("/workflows", response_model=SubmittedWorkflow, status_code=201)
def submit(spec: WorkflowSpec) -> SubmittedWorkflow:
    tasks = [
        Task(task.key, task.type, tuple(task.depends_on), task.input,
             task.max_attempts, task.timeout_seconds)
        for task in spec.tasks
    ]
    try:
        return SubmittedWorkflow(id=submit_workflow(spec.name, tasks))
    except InvalidGraph as error:
        raise HTTPException(status_code=422, detail=str(error)) from error


@app.get("/workflows", response_model=list[WorkflowSummary])
def history(limit: Annotated[int, Query(ge=1, le=100)] = 25,
            offset: Annotated[int, Query(ge=0, le=2_147_483_647)] = 0) -> list[dict]:
    return list_workflows(limit, offset)


@app.get("/workflows/{workflow_id}", response_model=WorkflowExecution)
def read(workflow_id: UUID) -> dict:
    workflow = get_workflow(workflow_id)
    if workflow is None:
        raise HTTPException(status_code=404, detail="Workflow execution not found")
    return workflow


@app.get("/workflows/{workflow_id}/logs", response_model=list[TaskLog])
def logs(workflow_id: UUID, task_key: Label,
         attempt: Annotated[int, Query(ge=1, le=2_147_483_647)]) -> list[dict]:
    entries = get_attempt_logs(workflow_id, task_key, attempt)
    if entries is None:
        raise HTTPException(status_code=404, detail="Task attempt not found")
    return entries


def transition(workflow_id: UUID, action: Literal["cancel", "retry"]) -> dict:
    try:
        workflow = control_workflow(workflow_id, action)
    except InvalidTransition as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    if workflow is None:
        raise HTTPException(status_code=404, detail="Workflow execution not found")
    return workflow


@app.post("/workflows/{workflow_id}/cancel", response_model=WorkflowState)
def cancel(workflow_id: UUID) -> dict:
    return transition(workflow_id, "cancel")


@app.post("/workflows/{workflow_id}/retry", response_model=WorkflowState)
def retry(workflow_id: UUID) -> dict:
    return transition(workflow_id, "retry")


dashboard = Path(__file__).resolve().parents[1] / "dashboard" / "dist"
if dashboard.is_dir():
    app.mount("/dashboard", StaticFiles(directory=dashboard, html=True), name="dashboard")
