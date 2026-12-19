# Changelog

## 1.13.1 (2026-12-18)

- Security: task discovery, reconciliation and the task lookup no longer
  decode stored RQ job data.
  - Task discovery reads no stored jobs and returns no definitions. RQ task
    names reach z4j from job events, which is how the dashboard already lists
    them: a task appears once a job of it is enqueued or runs under an
    instrumented worker. Nothing to change.
  - Reconciliation reads only a job's status, end time and failure text, the
    text capped in size, and the task lookup only checks that the job exists.
  - The dashboard shows the same RQ data as before: arguments, results and
    failures come from job events. Reconciliation reads the stored failure
    text only up to a size cap, and on RQ 2.x it now reports the job's state,
    where it used to answer `unknown`.

## 1.13.0 (2026-10-19)

- Security: RQ's call-string description no longer carries secrets passed as keyword arguments or inside dict arguments. The description is parsed without being evaluated, matching keys are redacted, and a call string that does not parse ships as `func(...)`; the event path still never reads `job.args` or `job.kwargs`.
- Align package version and sibling dependency floors with the coordinated 1.13.0 release.

## 1.12.1 (2026-10-05)

* The requirement is `rq>=1.10.1` with no upper bound. No code change.

## 1.12.0 (2026-10-03)

* Advertise `list_dead_letters`. The `dlq.list` command pages each queue's
  `FailedJobRegistry` newest first with an offset cursor and never
  deserialises a job payload, so pickled job data is not touched. Every
  task id in the page is one `requeue_dead_letter` accepts.

## 1.11.0 (2026-09-10)

* Add `z4j_rq.worker.Worker`, selected with RQ's `--worker-class` option, to
  keep per-job environment assignments inside the forked child. This removes
  the stock worker's retained native job-ID allocations on the tested glibc
  stack without recycling the parent. Preserve upstream execution, timeouts,
  retries, callbacks, shutdown and RQ 1.x/2.x process isolation. Installation
  does not silently replace stock/custom workers; the fix targets POSIX fork
  workers and keeps the existing RQ 1.10.1 compatibility floor.

* Keep task submission off the agent event loop on the dedicated broker pool.
  A publish that exceeds the bounded wait is explicitly indeterminate because
  the broker operation can still complete; it is never automatically retried.

* Align runtime version metadata and sibling dependency floors with the coordinated 1.11.0 release.

## 1.10.0 (2026-08-28)

* Carried with the coordinated fleet release. No behaviour changed.

## 1.9.1 (2026-08-27)

* The dead-letter requeue is now reachable. This adapter's implementation was
  already complete and is safe for a structural reason: `FailedJobRegistry` is
  RQ's dead-letter concept, and `registry.requeue` consumes the entry and
  preserves its original routing rather than publishing a copy. What was missing
  was a brain endpoint that issued the command, so nothing could trigger it.
* Otherwise carried with the coordinated fleet release.

## 1.9.0 (2026-08-25)

* Purge action correction carried with the fleet release.
* Correct the RQ dependency floor to 1.10.1. RQ 1.10.0 cannot import on Python 3.12 and later.

## 1.8.0 (2026-07-23)

* The adapter now attests its safe by-reference retry contract to the exact agent session and requires the coordinated 1.8.0 bare/core runtime.
* Retry now re-runs the original failed job BY REFERENCE (`FailedJobRegistry.requeue`) rather than reconstructing arguments the brain stores redacted; the explicit operator-override path is retained and still requires a brain-supplied task name.
* Destructive actions offload their broker I/O, with a consecutive-timeout circuit breaker on bulk retry so a hung Redis can no longer freeze the agent's receive loop.
* Part of the coordinated 1.8.0 fleet release (unified fleet version, green lint/format/import-boundary gate).

## 1.7.0 (2026-07-07)

* Retry with an `eta` now schedules the job for the requested time instead of enqueuing it immediately.
* Declares its `z4j-bare` dependency (the console script imports it).
* Python 3.11 is now the minimum supported version (3.10 dropped).
* Part of the coordinated 1.7.0 fleet release (unified fleet version, green lint/format/import-boundary gate).

## 1.4.0 (2026-05-02)

Initial 1.4.0 release: RQ engine adapter. Redis-backed; Django and Flask both first-class.
