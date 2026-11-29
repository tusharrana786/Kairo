"""Fault injection handlers used only by the showcase worker."""

import os

from engine.task_context import TaskContext

CRASH_EXIT_CODE = 42


def crash_once(_input: object, context: TaskContext) -> None:
    context.log("Entered showcase handler")
    if context.attempt == 1:
        os._exit(CRASH_EXIT_CODE)


HANDLERS = {os.environ["KAIRO_CRASH_TASK"]: crash_once} if "KAIRO_CRASH_TASK" in os.environ else {}
