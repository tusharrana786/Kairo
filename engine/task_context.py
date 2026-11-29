import json
from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True)
class TaskContext:
    """Execution metadata passed to a task handler."""

    workflow_id: UUID
    task_key: str
    attempt: int

    def log(self, message: str, *, level: str = "info") -> None:
        """Record a message in this attempt's dashboard log."""
        from .execution import log_task

        log_task(self.workflow_id, self.task_key, self.attempt, level, message)

    @property
    def idempotency_key(self) -> str:
        """Return the same key for every attempt of this task execution."""
        return json.dumps([str(self.workflow_id), self.task_key])
