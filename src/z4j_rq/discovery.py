"""Discover the user's RQ task surface.

RQ has no task registry: a function becomes an RQ task only when
something enqueues it, and RQ keeps a job's function name only inside
the job's encoded payload. There is no plain field to read it from.

Reading that payload means decoding job data that anyone with write
access to the Redis server can change, so discovery reads no jobs at
all and returns an empty list. Task names reach the brain from job
events instead: a task is listed once it has been enqueued or run
under an instrumented worker, which is how the dashboard has always
filled in RQ tasks.
"""

from __future__ import annotations

from typing import Any

from z4j_core.models import TaskDefinition


def discover_runtime(rq_app: Any) -> list[TaskDefinition]:
    """Return no task definitions; RQ task names come from job events.

    The argument is accepted and ignored so callers keep working. No
    queue, registry or job is read.
    """
    return []


__all__ = ["discover_runtime"]
