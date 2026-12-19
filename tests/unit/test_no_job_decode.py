"""The RQ adapter never decodes stored job data in the agent.

Each stored field that RQ decodes with the job serializer (the call,
meta, a legacy result, a result entry's return value) is planted with a
value that records whether it was decoded. Discovery, reconciliation
and ``get_task`` must give their answers without it ever running.

The jobs are read through real ``rq.job.Job`` code over a small
in-memory stand-in for the Redis client, so these tests need ``rq``
but no Redis server.
"""

from __future__ import annotations

import base64
import pickle
import zlib
from typing import Any

import pytest
from z4j_core.errors import NotFoundError
from z4j_rq.engine import RqEngineAdapter

pytestmark = pytest.mark.asyncio

DECODED: list[str] = []


def _record_decode(label: str) -> tuple[str, None, tuple[()], dict[str, Any]]:
    DECODED.append(label)
    return ("planted.task", None, (), {})


class _Planted:
    def __init__(self, label: str) -> None:
        self.label = label

    def __reduce__(self) -> tuple[Any, tuple[str]]:
        return (_record_decode, (self.label,))


def _planted(label: str) -> bytes:
    return pickle.dumps(_Planted(label))


@pytest.fixture(autouse=True)
def _clear_decoded() -> None:
    DECODED.clear()


class _Redis:
    """Just enough of a Redis client for RQ's own job reads."""

    def __init__(self) -> None:
        self.hashes: dict[bytes, dict[bytes, bytes]] = {}
        self.streams: dict[bytes, list[tuple[bytes, dict[bytes, bytes]]]] = {}
        self.field_reads: list[tuple[bytes, bytes]] = []

    @staticmethod
    def _k(key: Any) -> bytes:
        return key if isinstance(key, bytes) else str(key).encode()

    def ping(self) -> bool:
        return True

    def hgetall(self, key: Any) -> dict[bytes, bytes]:
        return dict(self.hashes.get(self._k(key), {}))

    def hget(self, key: Any, field: Any) -> bytes | None:
        self.field_reads.append((self._k(key), self._k(field)))
        return self.hashes.get(self._k(key), {}).get(self._k(field))

    def hstrlen(self, key: Any, field: Any) -> int:
        return len(self.hashes.get(self._k(key), {}).get(self._k(field), b""))

    def hmget(self, key: Any, *fields: Any) -> list[bytes | None]:
        if len(fields) == 1 and isinstance(fields[0], list | tuple):
            fields = tuple(fields[0])
        stored = self.hashes.get(self._k(key), {})
        self.field_reads.extend((self._k(key), self._k(f)) for f in fields)
        return [stored.get(self._k(f)) for f in fields]

    def exists(self, *keys: Any) -> int:
        return sum(1 for k in keys if self._k(k) in self.hashes)

    def xrevrange(
        self, key: Any, newest: Any = "+", oldest: Any = "-", count: int | None = None
    ) -> list[Any]:
        entries = list(reversed(self.streams.get(self._k(key), [])))
        return entries[:count] if count else entries


class _App:
    def __init__(self, connection: _Redis) -> None:
        self.connection = connection
        self.name = "default"
        self.get_jobs_calls = 0
        self.jobs: list[Any] = []
        # The app is also its only queue, so a discovery that walks queues
        # reaches the planted job.
        self.queues = [self]

    def get_jobs(self, start: int, end: int) -> list[Any]:
        self.get_jobs_calls += 1
        return self.jobs[start : end + 1]


def _plant_job(redis: _Redis, job_id: str, *, status: str, **extra: bytes) -> None:
    fields = {
        b"data": _planted(f"{job_id}:data"),
        b"meta": _planted(f"{job_id}:meta"),
        b"result": _planted(f"{job_id}:result"),
        b"status": status.encode(),
        b"origin": b"default",
        b"created_at": b"2026-12-18T04:00:00.000000Z",
        b"ended_at": b"2026-12-18T04:18:50.123456Z",
    }
    fields.update({k.encode(): v for k, v in extra.items()})
    redis.hashes[f"rq:job:{job_id}".encode()] = fields


def _plant_result(redis: _Redis, job_id: str, *, kind: int, exc_text: str | None = None) -> None:
    entry = {
        b"type": str(kind).encode(),
        b"return_value": base64.b64encode(_planted(f"{job_id}:return_value")),
    }
    if exc_text is not None:
        entry[b"exc_string"] = base64.b64encode(zlib.compress(exc_text.encode()))
    redis.streams.setdefault(f"rq:results:{job_id}".encode(), []).append((b"1-0", entry))


async def test_discovery_reads_no_jobs() -> None:
    from rq.job import Job

    redis = _Redis()
    redis.hashes[b"rq:job:seen"] = {
        b"data": _planted("seen:data"),
        b"status": b"queued",
        b"origin": b"default",
        b"created_at": b"2026-12-18T04:00:00.000000Z",
    }
    app = _App(redis)
    app.jobs = [Job.fetch("seen", connection=redis)]

    adapter = RqEngineAdapter(rq_app=app)
    assert await adapter.discover_tasks() == []
    assert app.get_jobs_calls == 0
    assert DECODED == []


async def test_reconcile_failure_reads_text_from_job_hash_only() -> None:
    redis = _Redis()
    _plant_job(redis, "f1", status="failed", exc_info=zlib.compress(b"ValueError: boom"))
    adapter = RqEngineAdapter(rq_app=_App(redis))

    outcome = await adapter.reconcile_task("f1")

    assert outcome.status == "success"
    assert outcome.result == {
        "task_id": "f1",
        "engine_state": "failure",
        "finished_at": "2026-12-18T04:18:50.123456+00:00",
        "exception": "ValueError: boom",
    }
    assert DECODED == []


async def test_reconcile_failure_reads_text_from_result_entry() -> None:
    redis = _Redis()
    _plant_job(redis, "f2", status="failed")
    _plant_result(redis, "f2", kind=2, exc_text="Traceback: RuntimeError: late")
    adapter = RqEngineAdapter(rq_app=_App(redis))

    outcome = await adapter.reconcile_task("f2")

    assert outcome.result["engine_state"] == "failure"
    assert outcome.result["exception"] == "Traceback: RuntimeError: late"
    assert DECODED == []


async def test_reconcile_success_never_reads_the_return_value() -> None:
    redis = _Redis()
    _plant_job(redis, "s1", status="finished")
    _plant_result(redis, "s1", kind=1)
    adapter = RqEngineAdapter(rq_app=_App(redis))

    outcome = await adapter.reconcile_task("s1")

    assert outcome.result == {
        "task_id": "s1",
        "engine_state": "success",
        "finished_at": "2026-12-18T04:18:50.123456+00:00",
        "exception": None,
    }
    assert DECODED == []


async def test_reconcile_missing_job_is_unknown() -> None:
    adapter = RqEngineAdapter(rq_app=_App(_Redis()))
    outcome = await adapter.reconcile_task("gone")
    assert outcome.result["engine_state"] == "unknown"
    assert outcome.result["exception"] is None


async def test_reconcile_failure_text_is_bounded() -> None:
    redis = _Redis()
    _plant_job(redis, "big", status="failed", exc_info=zlib.compress(b"x" * 10_000_000))
    adapter = RqEngineAdapter(rq_app=_App(redis))

    outcome = await adapter.reconcile_task("big")

    assert outcome.result["exception"] == "x" * 2000
    assert DECODED == []


async def test_get_task_checks_existence_without_decoding() -> None:
    redis = _Redis()
    _plant_job(redis, "e1", status="started")
    adapter = RqEngineAdapter(rq_app=_App(redis))

    assert await adapter.get_task("e1") is None
    with pytest.raises(NotFoundError):
        await adapter.get_task("absent")
    assert DECODED == []


async def test_reconcile_inflates_failure_text_only_up_to_its_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import z4j_rq.engine as engine

    limits: list[int] = []
    real = engine.zlib.decompressobj

    class _Spy:
        def __init__(self) -> None:
            self._inflater = real()

        def decompress(self, data: bytes, max_length: int = 0) -> bytes:
            limits.append(max_length)
            return self._inflater.decompress(data, max_length)

    redis = _Redis()
    _plant_job(redis, "bomb", status="failed", exc_info=zlib.compress(b"x" * 50_000_000))
    monkeypatch.setattr(engine.zlib, "decompressobj", _Spy)

    outcome = await RqEngineAdapter(rq_app=_App(redis)).reconcile_task("bomb")

    assert outcome.result["exception"] == "x" * 2000
    assert limits
    assert all(0 < limit <= 16384 for limit in limits)


async def test_an_oversized_stored_failure_text_is_not_read() -> None:
    redis = _Redis()
    _plant_job(redis, "wide", status="failed", exc_info=b"y" * ((1 << 20) + 1))
    _plant_result(redis, "wide", kind=2, exc_text="RuntimeError: from the result entry")

    outcome = await RqEngineAdapter(rq_app=_App(redis)).reconcile_task("wide")

    assert outcome.result["exception"] == "RuntimeError: from the result entry"
    assert (b"rq:job:wide", b"exc_info") not in redis.field_reads
    assert DECODED == []


@pytest.mark.parametrize("field", ["status", "ended_at"])
async def test_an_oversized_status_or_end_time_is_not_read(field: str) -> None:
    redis = _Redis()
    _plant_job(redis, "odd", status="finished")
    redis.hashes[b"rq:job:odd"][field.encode()] = b"z" * 100

    outcome = await RqEngineAdapter(rq_app=_App(redis)).reconcile_task("odd")

    assert outcome.result["engine_state"] == "unknown"
    assert outcome.result["exception"] is None
    assert not any(key == b"rq:job:odd" for key, _ in redis.field_reads)
    assert DECODED == []
