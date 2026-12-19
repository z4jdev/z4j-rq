"""The :class:`RqEngineAdapter` - z4j's RQ queue engine adapter.

Implements :class:`z4j_core.protocols.QueueEngineAdapter` on top of
the user's RQ install. Wires up:

- The worker-wrap event-capture path
  (:class:`z4j_rq.events.worker_wrap.RqWorkerHook`) plus the optional
  per-job callback path (:mod:`z4j_rq.events.callbacks`).
- Discovery via :func:`z4j_rq.discovery.discover_runtime`, which reads
  no jobs: task names come from job events.
- Reconciliation from plain job fields only (status, end time, failure
  text); encoded job data is never decoded in the agent.
- Data-plane action implementations for retry, cancel, queue purge, bounded
  bulk retry, and failed-registry requeue. Remote worker restart, rate-limit,
  and pool operations are absent; see :mod:`z4j_rq.capabilities`.

Constructor arg ``rq_app`` is duck-typed:

- Most users will pass an ``rq.Queue`` instance - the queue knows
  its connection and the adapter can derive everything else.
- Users running multiple queues can pass a ``redis.Redis`` instance
  directly; the adapter will discover queues via ``Queue.all(...)``.
- Tests pass a minimal fake exposing the few methods the adapter
  reads.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import logging
import os
import threading
import zlib
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

from z4j_core.errors import NotFoundError
from z4j_core.models import (
    CommandResult,
    DeadLetterPage,
    DiscoveryHints,
    Event,
    Queue,
    Task,
    TaskDefinition,
    TaskRegistryDelta,
    Worker,
)
from z4j_core.redaction.engine import RedactionEngine
from z4j_core.version import PROTOCOL_VERSION

from z4j_rq._offload import OffloadTimeoutError, indeterminate_timeout_result, offload
from z4j_rq.actions import (
    bulk_retry_action,
    cancel_task_action,
    list_dead_letters_action,
    purge_queue_action,
    requeue_dead_letter_action,
    retry_task_action,
)
from z4j_rq.capabilities import DEFAULT_CAPABILITIES
from z4j_rq.discovery import discover_runtime
from z4j_rq.events.callbacks import install as install_callbacks
from z4j_rq.events.callbacks import uninstall as uninstall_callbacks
from z4j_rq.events.mapper import RQ_ENGINE_NAME
from z4j_rq.events.worker_wrap import RqWorkerHook

logger = logging.getLogger("z4j.adapter.rq.engine")

# Bound the wait without claiming that an in-flight broker publish was cancelled.
_SUBMIT_TIMEOUT = 10.0

# Reconciliation reads only these plain fields of a job. The job hash and
# its result stream also hold encoded fields (the call, meta, the return
# value) that RQ decodes with the job serializer; anyone who can write to
# the Redis server can change them, so the agent never reads them.
_FAILURE_TEXT_CHARS = 2000
_FAILURE_TEXT_MAX_BYTES = 16384
# A stored failure text bigger than this, before inflating or base64
# decoding, is not read at all.
_FAILURE_INPUT_MAX_BYTES = 1 << 20
# A job's status and end time are short; a longer stored value is not read.
_SHORT_FIELD_MAX_BYTES = 64
_RESULTS_KEY_PREFIX = "rq:results:"


def _as_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bytes | bytearray):
        return bytes(value).decode("utf-8", errors="replace")
    return str(value)


def _failure_text(compressed: bytes, *, plain_fallback: bool) -> str | None:
    """Inflate a zlib-compressed failure text, never past a fixed size."""
    try:
        raw = zlib.decompressobj().decompress(compressed, _FAILURE_TEXT_MAX_BYTES)
    except zlib.error:
        if not plain_fallback:
            return None
        raw = compressed[:_FAILURE_TEXT_MAX_BYTES]
    return raw.decode("utf-8", errors="replace")[:_FAILURE_TEXT_CHARS] or None


def _read_failure_text(connection: Any, key: Any, job_id: str) -> str | None:
    """The failure text from the job hash, else the newest result entry.

    The hash field's stored length is checked before it is read, and a
    result entry's encoded text before it is decoded.
    """
    if int(connection.hstrlen(key, "exc_info") or 0) <= _FAILURE_INPUT_MAX_BYTES:
        hash_value = connection.hget(key, "exc_info")
        if hash_value:
            data = hash_value if isinstance(hash_value, bytes) else str(hash_value).encode()
            text = _failure_text(data, plain_fallback=True)
            if text:
                return text
    entries = connection.xrevrange(f"{_RESULTS_KEY_PREFIX}{job_id}", "+", "-", count=1)
    if not entries:
        return None
    _entry_id, fields = entries[0]
    encoded = fields.get(b"exc_string", fields.get("exc_string"))
    if not encoded or len(encoded) > _FAILURE_INPUT_MAX_BYTES:
        return None
    try:
        compressed = base64.b64decode(encoded, validate=False)
    except (binascii.Error, ValueError):
        return None
    return _failure_text(compressed, plain_fallback=False)


def _parse_ended_at(value: Any) -> str | None:
    text = _as_text(value)
    if not text:
        return None
    try:
        ended = datetime.fromisoformat(text)
    except ValueError:
        return None
    if ended.tzinfo is None:
        ended = ended.replace(tzinfo=UTC)  # RQ stores UTC
    return ended.isoformat()


class RqEngineAdapter:
    """Queue-engine adapter for RQ.

    Args:
        rq_app: An ``rq.Queue`` instance, an ``rq.Connection`` /
                ``redis.Redis`` instance, or any object exposing
                ``connection``, ``queues``, ``queue_for(job)``,
                ``queue_for_name(name)``, ``fetch_job(id)`` (tests).
        redaction: Optional shared :class:`RedactionEngine`. The
                   agent runtime's own engine is passed in production
                   so per-project config propagates.
    """

    name: str = RQ_ENGINE_NAME
    protocol_version: str = PROTOCOL_VERSION
    # Boundary A (1.8.0): adapter-owned proof. RQ retry resolves the owned
    # job by id/name and fails closed; it does not replay redacted arguments.
    safe_retry_by_reference: bool = True

    def __init__(
        self,
        *,
        rq_app: Any,
        redaction: RedactionEngine | None = None,
    ) -> None:
        self.rq_app = rq_app
        self.redaction = redaction or RedactionEngine()
        self._event_queue: asyncio.Queue[Event] = asyncio.Queue(maxsize=10_000)
        self._event_loss_lock = threading.Lock()
        self._event_loss_pid = os.getpid()
        self._dropped_event_count = 0
        self._worker_hook: RqWorkerHook | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def connect_signals(self, loop: asyncio.AbstractEventLoop | None = None) -> None:
        """Install the worker-wrap + callback capture paths.

        Both paths route into the same internal asyncio queue via
        :meth:`_enqueue_event`. We capture the runtime's loop here
        so RQ callbacks (which run on worker threads) can hop back
        via ``call_soon_threadsafe``.
        """
        target_loop = loop
        if target_loop is None:
            try:
                target_loop = asyncio.get_running_loop()
            except RuntimeError:
                target_loop = None
        self._loop = target_loop

        def sink(event: Event) -> None:
            current_loop = self._loop
            if current_loop is None:
                try:
                    current_loop = asyncio.get_running_loop()
                except RuntimeError:
                    logger.debug("z4j rq: no running loop; dropping event")
                    return
            current_loop.call_soon_threadsafe(self._enqueue_event, event)

        # Install both paths. The worker-wrap path is canonical and covers
        # every job the worker handles. The callback sink remains available
        # for explicit per-job use, but applications should not attach those
        # callbacks to jobs already covered by this hook because the two paths
        # produce independent event ids.
        install_callbacks(sink=sink, redaction=self.redaction)
        self._worker_hook = RqWorkerHook(sink=sink, redaction=self.redaction)
        self._worker_hook.install()
        logger.info(
            "z4j rq: capture installed (worker-wrap + per-job callbacks)",
        )

    def disconnect_signals(self) -> None:
        """Tear down both capture paths. Idempotent."""
        if self._worker_hook is not None:
            self._worker_hook.uninstall()
            self._worker_hook = None
        uninstall_callbacks()
        self._loop = None

    @property
    def dropped_event_count(self) -> int:
        """Cumulative queue overflow loss for this adapter instance; no broker I/O."""
        self._reset_inherited_loss_counter()
        with self._event_loss_lock:
            return self._dropped_event_count

    def _reset_inherited_loss_counter(self) -> None:
        # post_fork can reuse the adapter object. Never acquire a lock held
        # by a vanished parent thread or attribute its drops to the child.
        pid = os.getpid()
        if self._event_loss_pid != pid:
            self._event_loss_lock = threading.Lock()
            self._dropped_event_count = 0
            self._event_loss_pid = pid

    def _record_event_drop(self) -> None:
        self._reset_inherited_loss_counter()
        with self._event_loss_lock:
            self._dropped_event_count = min(self._dropped_event_count + 1, 2**53 - 1)

    def _enqueue_event(self, event: Event) -> None:
        """Push an Event onto the internal queue, dropping oldest when full."""
        for _attempt in range(3):
            try:
                self._event_queue.put_nowait(event)
                return
            except asyncio.QueueFull:
                try:
                    dropped = self._event_queue.get_nowait()
                    self._record_event_drop()
                    logger.warning(
                        "z4j rq: event queue full, dropped event kind=%s",
                        getattr(dropped, "kind", "?"),
                    )
                except asyncio.QueueEmpty:
                    pass
        self._record_event_drop()
        logger.error(
            "z4j rq: failed to enqueue event after retries kind=%s",
            getattr(event, "kind", "?"),
        )

    # ------------------------------------------------------------------
    # QueueEngineAdapter - discovery
    # ------------------------------------------------------------------

    async def discover_tasks(
        self,
        hints: DiscoveryHints | None = None,
    ) -> list[TaskDefinition]:
        """Return no definitions: RQ task names come from job events.

        RQ keeps a job's function name only inside its encoded payload,
        so discovery reads no jobs (see :mod:`z4j_rq.discovery`).
        """
        return discover_runtime(self.rq_app)

    async def subscribe_registry_changes(
        self,
    ) -> AsyncIterator[TaskRegistryDelta]:
        """Yield registry deltas as the task surface changes.

        v1: there is no signal-driven registry watcher in RQ - RQ
        does not fire any event when a new function gets enqueued
        for the first time. We block forever so the agent's task-
        group cancels us on shutdown without producing spurious
        deltas.

        Phase-1.1: hook the optional dev-mode filesystem watcher
        (already implemented in `z4j-bare`) to rescan ``app_paths``
        on save.
        """
        # Asyncio idiom for "park until cancelled". The agent's
        # task-group cancellation propagates here cleanly.
        return
        yield  # pragma: no cover  (makes this a generator)

    # ------------------------------------------------------------------
    # QueueEngineAdapter - observation
    # ------------------------------------------------------------------

    async def subscribe_events(self) -> AsyncIterator[Event]:
        """Drain the internal event queue."""
        while True:
            event = await self._event_queue.get()
            yield event

    async def list_queues(self) -> list[Queue]:
        # v1: queue listing is synthesized on the brain from
        # task.received events. RQ exposes no separate queue
        # metadata stream beyond ``Queue.all()``.
        return []

    async def list_workers(self) -> list[Worker]:
        # v1: worker listing surfaces via the heartbeat health dict
        # below (worker hostnames + last-heartbeat ts from the
        # Redis ``rq:workers`` set). The brain renders the worker
        # list from event aggregation.
        return []

    async def reconcile_task(self, task_id: str) -> CommandResult:
        """Query the RQ Job store for authoritative state.

        Called by the brain's ReconciliationWorker. Every RQ job is a
        Redis hash; this reads its plain ``status`` and ``ended_at``
        fields and, for a failure, the compressed failure text from the
        hash or the job's newest result entry. Nothing that RQ decodes
        with the job serializer is read, so no job data is decoded here.
        """
        state_map = {
            "queued": "pending",
            "deferred": "pending",
            "scheduled": "pending",
            "started": "started",
            "finished": "success",
            "failed": "failure",
            "stopped": "failure",
            "canceled": "failure",
        }
        try:
            from rq.job import Job  # type: ignore[import-not-found]
        except ImportError:
            return CommandResult(
                status="success",
                result={
                    "task_id": task_id,
                    "engine_state": "unknown",
                    "finished_at": None,
                    "exception": "rq package not importable",
                },
            )
        connection = getattr(self.rq_app, "connection", None)
        if connection is None and hasattr(self.rq_app, "ping"):
            connection = self.rq_app
        if connection is None:
            return CommandResult(
                status="success",
                result={
                    "task_id": task_id,
                    "engine_state": "unknown",
                    "finished_at": None,
                    "exception": "no connection available",
                },
            )
        key = Job.key_for(task_id)
        try:
            if any(
                int(connection.hstrlen(key, field) or 0) > _SHORT_FIELD_MAX_BYTES
                for field in ("status", "ended_at")
            ):
                # Not a value RQ writes: answer unknown without reading it.
                raw_status, raw_ended_at = None, None
            else:
                raw_status, raw_ended_at = connection.hmget(key, "status", "ended_at")
            missing = raw_status is None and not connection.exists(key)
        except Exception:
            missing = True
        if missing:
            # RQ prunes finished jobs after a TTL; a missing Job is
            # canonical "unknown" - brain leaves its own state alone.
            return CommandResult(
                status="success",
                result={
                    "task_id": task_id,
                    "engine_state": "unknown",
                    "finished_at": None,
                    "exception": None,
                },
            )
        raw_text = (_as_text(raw_status) or "").lower()
        raw_status_name = raw_text.rsplit(".", 1)[-1]  # "JobStatus.FAILED" in some RQ versions
        engine_state = state_map.get(raw_status_name, "unknown")
        finished_at = _parse_ended_at(raw_ended_at)
        exc_info: str | None = None
        if engine_state == "failure":
            with contextlib.suppress(Exception):
                exc_info = _read_failure_text(connection, key, task_id)
        return CommandResult(
            status="success",
            result={
                "task_id": task_id,
                "engine_state": engine_state,
                "finished_at": finished_at,
                "exception": exc_info,
            },
        )

    async def get_task(self, task_id: str) -> Task | None:
        try:
            from rq.job import Job  # type: ignore[import-not-found]
        except ImportError:
            return None
        connection = getattr(self.rq_app, "connection", None)
        if connection is None and hasattr(self.rq_app, "ping"):
            connection = self.rq_app
        if connection is None:
            return None
        # Existence only: fetching the job would decode its stored fields.
        try:
            exists = bool(connection.exists(Job.key_for(task_id)))
        except Exception as exc:
            raise NotFoundError(f"task {task_id!r} not found") from exc
        if not exists:
            raise NotFoundError(f"task {task_id!r} not found")
        # The brain owns the authoritative Task state - adapter
        # returns None to indicate "task exists, brain has the data".
        return None

    def get_health(self) -> dict[str, Any]:
        """Return broker connectivity + queue depths for the heartbeat.

        Best-effort and synchronous (called from the heartbeat loop).
        Failures degrade to ``broker_connected=False`` rather than
        raising - heartbeats must never crash the agent.
        """
        health: dict[str, Any] = {
            "broker_type": "redis",  # RQ is Redis-only by engine design
            "broker_connected": False,
            "queue_depths": {},
        }
        connection = getattr(self.rq_app, "connection", None)
        if connection is None and hasattr(self.rq_app, "ping"):
            connection = self.rq_app
        if connection is None:
            return health

        try:
            connection.ping()
            health["broker_connected"] = True
        except Exception as exc:
            health["broker_error"] = str(exc)[:200]
            return health

        try:
            from rq import Queue  # type: ignore[import-not-found]
        except ImportError:
            return health

        try:
            for q in Queue.all(connection=connection):
                with contextlib.suppress(Exception):
                    health["queue_depths"][q.name] = int(q.count)
        except Exception as exc:
            health["queue_enum_error"] = str(exc)[:200]

        return health

    # ------------------------------------------------------------------
    # QueueEngineAdapter - data-plane actions
    #
    # Implemented: retry, cancel, purge, bulk_retry, requeue_dead_letter.
    # Honest absences below: rate_limit, restart_worker, and pool ops.
    # ------------------------------------------------------------------

    async def submit_task(
        self,
        name: str,
        *,
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
        queue: str | None = None,
        eta: float | None = None,
        priority: int | None = None,
    ) -> CommandResult:
        """Enqueue immediately or schedule via an RQ queue.

        ``name`` is RQ's import path string ("module.path.func").
        """
        if priority is not None:
            return CommandResult(
                status="failed",
                error=(
                    "RQ does not support portable per-job priority; "
                    "route priority classes to separate queues"
                ),
            )

        def _submit() -> Any:
            queue_name = queue or "default"
            q = None
            queue_for_name = getattr(self.rq_app, "queue_for_name", None)
            if callable(queue_for_name):
                q = queue_for_name(queue_name)
            else:
                from rq import Queue

                connection = getattr(self.rq_app, "connection", self.rq_app)
                q = Queue(name=queue_name, connection=connection)
            if eta is not None:
                from datetime import UTC, datetime

                job = q.enqueue_at(
                    datetime.fromtimestamp(eta, tz=UTC),
                    name,
                    args=tuple(args),
                    kwargs=dict(kwargs or {}),
                )
            else:
                job = q.enqueue(name, *args, **(kwargs or {}))
            return getattr(job, "id", None)

        try:
            # Publishing may block on the broker. Keep it off the agent's loop
            # and its heartbeat executor, just like the other broker actions.
            new_id = await offload(_submit, timeout=_SUBMIT_TIMEOUT)
        except OffloadTimeoutError:
            return indeterminate_timeout_result(
                "rq.submit_task",
                _SUBMIT_TIMEOUT,
                hint="the task may still be enqueued",
            )
        except Exception as exc:
            return CommandResult(status="failed", error=str(exc))
        return CommandResult(
            status="success",
            result={"task_id": new_id, "engine": self.name},
        )

    async def retry_task(
        self,
        task_id: str,
        *,
        task_name: str | None = None,
        override_args: tuple[Any, ...] | None = None,
        override_kwargs: dict[str, Any] | None = None,
        eta: float | None = None,
        priority: object = None,
    ) -> CommandResult:
        # Brain-supplied task_name replaces job.func_name
        # (which would lazy-load pickle from the broker). The action
        # itself fails closed if task_name is empty - the dispatcher
        # already populates it from the original task observation,
        # so an empty value here means the brain never saw the task.
        return await retry_task_action(
            self.rq_app,
            task_id=task_id,
            task_name=task_name,
            override_args=override_args,
            override_kwargs=override_kwargs,
            eta=eta,
            priority=priority,
        )

    async def cancel_task(self, task_id: str) -> CommandResult:
        return await cancel_task_action(self.rq_app, task_id=task_id)

    async def purge_queue(
        self,
        queue_name: str,
        *,
        confirm_token: str | None = None,
        force: bool = False,
    ) -> CommandResult:
        return await purge_queue_action(
            self.rq_app,
            queue_name=queue_name,
            confirm_token=confirm_token,
            force=force,
        )

    async def bulk_retry(
        self,
        filter: dict[str, Any],  # noqa: A002
        *,
        max: int = 1000,  # noqa: A002
    ) -> CommandResult:
        return await bulk_retry_action(
            self.rq_app,
            filter=filter,
            max=max,
        )

    async def requeue_dead_letter(
        self,
        task_id: str,
        *,
        task_name: str | None = None,
        override_args: tuple[Any, ...] | None = None,
        override_kwargs: dict[str, Any] | None = None,
    ) -> CommandResult:
        return await requeue_dead_letter_action(
            self.rq_app,
            task_id=task_id,
            task_name=task_name,
            override_args=override_args,
            override_kwargs=override_kwargs,
        )

    async def list_dead_letters(
        self,
        queue: str | None = None,
        *,
        limit: int = 100,
        cursor: str | None = None,
    ) -> DeadLetterPage:
        """Page the ``FailedJobRegistry`` (see :func:`list_dead_letters_action`)."""
        return await list_dead_letters_action(
            self.rq_app,
            queue=queue,
            limit=limit,
            cursor=cursor,
            redaction=self.redaction,
            engine_name=self.name,
        )

    # Honest absences below - these stay as loud failures because
    # the engine literally cannot perform them. capabilities() omits
    # them so the dashboard hides the buttons, but if anything ever
    # bypasses the capability gate the failure message is the
    # engine-constraint explanation.

    async def rate_limit(
        self,
        task_name: str,
        rate: str,
        *,
        worker_name: str | None = None,
    ) -> CommandResult:
        return CommandResult(
            status="failed",
            error=(
                "rate_limit is not supported by the RQ engine - RQ has no "
                "per-task rate-limit primitive. This is an honest engine "
                "constraint, not a missing feature."
            ),
        )

    async def restart_worker(self, worker_id: str) -> CommandResult:
        return CommandResult(
            status="failed",
            error=(
                "restart_worker is not supported by the RQ engine - RQ "
                "workers expose no remote-control channel. Restart the "
                "worker process out-of-band (systemd, k8s, etc.)."
            ),
        )

    # ------------------------------------------------------------------
    # QueueEngineAdapter - capabilities
    # ------------------------------------------------------------------

    def capabilities(self) -> set[str]:
        """Return the capabilities the adapter currently implements.

        This drives dashboard button-gating; lying here corrupts the
        UX and gets us dunked on (multi-engine plan §3 N5).
        """
        return set(DEFAULT_CAPABILITIES)


__all__ = ["RqEngineAdapter"]
