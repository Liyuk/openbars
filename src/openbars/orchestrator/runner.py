"""Orchestrator contract and the local (single-machine) implementation."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Protocol
from zoneinfo import ZoneInfo

from openbars.config.schema import RetryConfig
from openbars.orchestrator.jobs import Job, JobState
from openbars.orchestrator.lock import SchedulerLock
from openbars.orchestrator.nodes import CollectorNode, JobResult
from openbars.quota.policy import BackoffPolicy, QuotaPolicy
from openbars.quota.retry import RetryState
from openbars.storage.state import SqlStateStore

NEW_YORK = ZoneInfo("America/New_York")
DATA_NOT_READY = "data_not_ready"
# Failures that say nothing about provider health: they never feed the circuit breaker.
NON_CIRCUIT_CODES = frozenset({DATA_NOT_READY, "quota_exhausted", "post_process_failed"})
DEFAULT_LEASE_TTL = timedelta(seconds=60)


@dataclass(frozen=True)
class RunReport:
    done: int
    failed: int
    dead: int
    requests: int
    claimed: int = 0
    waiting: int = 0  # jobs left pending/failed (retry_at in the future or circuit open)
    open_circuits: tuple[str, ...] = ()


class Orchestrator(Protocol):
    def submit(self, jobs: Iterable[Job]) -> int: ...

    def run(self, *, until_idle: bool = True, max_jobs: int | None = None) -> RunReport: ...


def next_data_ready_time(now: datetime) -> datetime:
    """The next 00:15 America/New_York strictly after ``now`` (UTC)."""
    local = now.astimezone(NEW_YORK)
    candidate = local.replace(hour=0, minute=15, second=0, microsecond=0)
    if candidate <= local:
        candidate = (candidate + timedelta(days=1)).replace(hour=0, minute=15)
    return candidate.astimezone(UTC)


def data_ready_window_start(session_end: date) -> datetime:
    """00:15 America/New_York on the day after ``session_end`` (as UTC).

    That is the first slot at which a grouped-daily session is normally published, and
    therefore the start of the same-night ``data_not_ready`` retry window for it.
    """
    local = datetime(
        session_end.year, session_end.month, session_end.day, 0, 15, tzinfo=NEW_YORK
    ) + timedelta(days=1)
    return local.astimezone(UTC)


class LocalOrchestrator:
    """Claims jobs from the state store and runs them on a local node.

    * one :class:`RetryState` per provider: backoff, attempt budget and a circuit breaker
      (kept in process; after a restart jobs simply stay ``failed`` with their ``retry_at``);
    * a provider whose circuit is open is excluded from claiming, other providers go on;
    * ``run`` holds the scheduler lock (re-entrant, so callers may wrap plan + run in it).
    """

    def __init__(
        self,
        store: SqlStateStore,
        nodes: CollectorNode | Sequence[CollectorNode],
        *,
        policies: Mapping[str, QuotaPolicy] | None = None,
        workers: int = 1,
        lease_ttl: timedelta = DEFAULT_LEASE_TTL,
        lock_path: str | Path | None = None,
        clock: Callable[[], datetime] | None = None,
        sleep: Callable[[float], None] | None = None,
        redact: Callable[[str], str] | None = None,
        retry: RetryConfig | None = None,
        wait_for_data_not_ready: bool | None = None,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be at least 1")
        retry = retry or RetryConfig()
        if wait_for_data_not_ready is not None:
            retry = replace(retry, wait_for_data_not_ready=wait_for_data_not_ready)
        if retry.data_not_ready_interval < timedelta(0) or retry.data_not_ready_max_wait < timedelta(0):
            raise ValueError("data_not_ready retry durations must not be negative")
        if retry.data_not_ready_max_retries < 0:
            raise ValueError("data_not_ready_max_retries must not be negative")
        self.store = store
        self.nodes = [nodes] if hasattr(nodes, "execute") else list(nodes)  # type: ignore[arg-type]
        self.policies = dict(policies or {})
        self.workers = workers
        self.lease_ttl = lease_ttl
        self.lock = SchedulerLock(lock_path) if lock_path is not None else None
        self._clock = clock or (lambda: datetime.now(UTC))
        self._sleep = sleep or time.sleep
        self._redact = redact or (lambda text: text)
        self.retry = retry
        self._retry: dict[str, RetryState] = {}
        self._mutex = threading.Lock()
        self._stop = threading.Event()

    # -- lock ------------------------------------------------------------------------
    def __enter__(self) -> "LocalOrchestrator":
        if self.lock is not None:
            self.lock.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        if self.lock is not None:
            self.lock.release()

    def stop(self) -> None:
        self._stop.set()

    # -- retry bookkeeping -------------------------------------------------------------
    def _policy(self, provider: str) -> BackoffPolicy:
        quota = self.policies.get(provider)
        return quota.backoff if quota is not None else BackoffPolicy()

    def retry_state(self, provider: str) -> RetryState:
        with self._mutex:
            if provider not in self._retry:
                self._retry[provider] = RetryState(self._policy(provider))
            return self._retry[provider]

    def open_circuits(self, now: datetime | None = None) -> dict[str, datetime]:
        now = now or self._clock()
        with self._mutex:
            return {
                name: state.circuit_open_until
                for name, state in self._retry.items()
                if state.circuit_open_until is not None and not state.allow(now)
            }

    # -- Orchestrator ------------------------------------------------------------------
    def submit(self, jobs: Iterable[Job]) -> int:
        """Insert new jobs as given (normally pending); returns how many were new."""
        return self.store.submit_jobs(jobs)

    def _node_for(self, job: Job) -> CollectorNode | None:
        for node in self.nodes:
            if job.node is not None and node.name != job.node:
                continue
            if job.market in node.markets():
                return node
        return self.nodes[0] if self.nodes and job.node is None else None

    def run(
        self, *, until_idle: bool = True, max_jobs: int | None = None, poll_seconds: float = 1.0
    ) -> RunReport:
        counters = {"done": 0, "failed": 0, "dead": 0, "requests": 0, "claimed": 0}
        with self:
            self._run_loop(counters, until_idle, max_jobs, poll_seconds)
        now = self._clock()
        waiting = self.store.count_jobs()
        return RunReport(
            done=counters["done"],
            failed=counters["failed"],
            dead=counters["dead"],
            requests=counters["requests"],
            claimed=counters["claimed"],
            waiting=waiting[JobState.PENDING] + waiting[JobState.FAILED],
            open_circuits=tuple(sorted(self.open_circuits(now))),
        )

    def _reap(self) -> None:
        self.store.reap_expired_leases(
            now=self._clock(), ttl=self.lease_ttl, max_attempts=self._max_attempts()
        )

    def _max_attempts(self) -> int:
        return max((self._policy(p).max_attempts for p in self.policies), default=BackoffPolicy().max_attempts)

    def _run_loop(
        self, counters: dict[str, int], until_idle: bool, max_jobs: int | None, poll_seconds: float
    ) -> None:
        self._reap()
        wait_deadline = self._clock() + self.retry.data_not_ready_max_wait
        in_flight: dict[Future[None], str] = {}
        pool = ThreadPoolExecutor(max_workers=self.workers) if self.workers > 1 else None
        try:
            while not self._stop.is_set():
                # Fill the worker slots.
                claimed_any = False
                while len(in_flight) < self.workers and (
                    max_jobs is None or counters["claimed"] < max_jobs
                ):
                    now = self._clock()
                    job = self.store.claim_job(now=now, exclude_providers=self._blocked(now))
                    if job is None:
                        break
                    claimed_any = True
                    counters["claimed"] += 1
                    if pool is None:
                        self._process(job, counters)
                    else:
                        in_flight[pool.submit(self._process, job, counters)] = job.job_id
                if in_flight:
                    finished, _ = wait(list(in_flight), return_when=FIRST_COMPLETED)
                    for future in finished:
                        in_flight.pop(future)
                        future.result()
                    continue
                if max_jobs is not None and counters["claimed"] >= max_jobs:
                    return
                if claimed_any:
                    continue
                # Nothing claimable right now. Rows still leased/running belong to a lost
                # worker (we hold the scheduler lock): wait out their TTL, then re-queue.
                if self._has_active_leases():
                    self._sleep(min(self.lease_ttl.total_seconds() / 4, 0.25) or 0.01)
                    self._reap()
                    continue
                if until_idle:
                    if self._wait_for_data_not_ready(wait_deadline):
                        continue
                    return
                self._sleep(poll_seconds)
        finally:
            if pool is not None:
                pool.shutdown(wait=True)

    def _wait_for_data_not_ready(self, wait_deadline: datetime) -> bool:
        """Sleep until the earliest same-night ``data_not_ready`` retry, if within the window.

        ``run --until-idle`` otherwise returns as soon as nothing is claimable at that
        instant, which would leave a ``DELAYED`` grouped-daily session waiting for the next
        external schedule. The wait is bounded from run start by
        ``retry.data_not_ready_max_wait``; sleeping uses the injected ``_sleep`` (in chunks)
        so a fake clock makes tests instant and ``stop()`` stays responsive.
        """
        if not self.retry.wait_for_data_not_ready:
            return False
        now = self._clock()
        if now >= wait_deadline:
            return False
        try:
            jobs = self.store.list_jobs(state=JobState.FAILED)
        except Exception:  # noqa: BLE001 - a custom store without list_jobs simply does not wait
            return False
        last_codes: dict[str, str | None] = {}
        try:
            for fetch in self.store.list_fetches():
                if fetch.job_id and fetch.status in {"error", "partial"}:
                    last_codes[fetch.job_id] = fetch.error_code
        except Exception:  # noqa: BLE001 - fetch_log is only a fallback hint
            last_codes = {}
        candidates = [
            job.retry_at
            for job in jobs
            if job.retry_at is not None
            and job.retry_at > now
            and job.retry_at <= wait_deadline
            and (
                DATA_NOT_READY in (job.last_error or "")
                or last_codes.get(job.job_id) == DATA_NOT_READY
            )
        ]
        if not candidates:
            return False
        target = min(candidates)
        while not self._stop.is_set():
            now = self._clock()
            if now >= target:
                return True
            self._sleep(min((target - now).total_seconds(), 60.0))
        return False

    def _has_active_leases(self) -> bool:
        counts = self.store.count_jobs()
        return counts[JobState.LEASED] + counts[JobState.RUNNING] > 0

    def _blocked(self, now: datetime) -> list[str]:
        with self._mutex:
            return [name for name, state in self._retry.items() if not state.allow(now)]

    # -- one job -----------------------------------------------------------------------
    def _process(self, job: Job, counters: dict[str, int]) -> None:
        now = self._clock()
        if not self.store.start_job(job.job_id, now=now):
            return  # lease lost before we started
        node = self._node_for(job)
        if node is None:
            result = JobResult(
                job.job_id, False, error=f"no collector node serves market {job.market.value}",
                error_code="no_node", retryable=False,
            )  # fmt: skip
        else:
            try:
                result = node.execute(job)
            except Exception as exc:  # noqa: BLE001 - nodes should not raise, but never crash the run
                result = JobResult(
                    job.job_id, False, error=f"node error ({type(exc).__name__})",
                    error_code="node_error", retryable=True,
                )  # fmt: skip
        with self._mutex:
            counters["requests"] += result.requests_made
        outcome = self._finish(job, result)
        with self._mutex:
            counters[outcome] += 1

    def _same_night_window(self, job: Job) -> tuple[datetime, datetime]:
        """``(start, end)`` of the same-night retry window for ``job`` (UTC).

        The window opens when the session is normally published (00:15 ET after
        ``job.window.end``) and lasts ``data_not_ready_max_wait``, capped at
        ``interval * data_not_ready_max_retries`` so the number of retries is implied by
        the window itself. That keeps the cap stateless: a restarted process derives the
        same window from the job row instead of from in-memory counters.
        """
        start = data_ready_window_start(job.window.end)
        budget = self.retry.data_not_ready_interval * self.retry.data_not_ready_max_retries
        return start, start + min(self.retry.data_not_ready_max_wait, budget)

    def _next_data_not_ready_retry(self, job: Job, now: datetime) -> datetime:
        """Next same-night retry inside the window, else the next 00:15 ET slot.

        Stateless on purpose: retrying every ``data_not_ready_interval`` while
        ``now + interval`` still fits the window yields exactly
        ``data_not_ready_max_retries`` retries per night, whether or not the process was
        restarted in between.
        """
        interval = self.retry.data_not_ready_interval
        start, end = self._same_night_window(job)
        candidate = now + interval
        if interval > timedelta(0) and start <= now and candidate <= end:
            return candidate
        return max(next_data_ready_time(now), start)

    def _finish(self, job: Job, result: JobResult) -> str:
        now = self._clock()
        state = self.retry_state(job.provider)
        if result.ok:
            with self._mutex:
                state.record_success()
            self.store.finish_job(job.job_id, JobState.DONE, now=now, attempts=job.attempts)
            return "done"

        attempts = job.attempts + 1
        message = self._redact(result.error or result.error_code or "job failed")[:1000]
        policy = self._policy(job.provider)
        hint = result.retry_at

        if result.error_code == DATA_NOT_READY and result.retryable:
            # Not ready yet says nothing about provider health and must not consume the
            # generic attempt budget (which would turn a same-night retry into DEAD).
            if hint is None:
                retry_at = self._next_data_not_ready_retry(job, now)
            else:
                retry_at = hint
            message = self._redact(
                f"{DATA_NOT_READY}: {result.error or result.error_code or 'not ready'}"
            )[:1000]
            self.store.finish_job(
                job.job_id, JobState.FAILED, now=now, attempts=job.attempts,
                retry_at=retry_at, last_error=message,
            )  # fmt: skip
            return "failed"

        with self._mutex:
            if result.error_code in NON_CIRCUIT_CODES:
                decision = None
            else:
                state.attempts = job.attempts  # per-job attempt budget lives in the job row
                decision = state.record_failure(now, retryable=result.retryable, retry_at=hint)

        if not result.retryable or attempts >= policy.max_attempts:
            self.store.finish_job(
                job.job_id, JobState.DEAD, now=now, attempts=attempts, last_error=message
            )
            return "dead"
        if decision is None:
            retry_at = hint or now + timedelta(seconds=policy.base_seconds)
        else:
            retry_at = decision.retry_at
            if retry_at is None:  # circuit opened: wait for it to cool
                retry_at = state.circuit_open_until
            if hint is not None and retry_at is not None and hint > retry_at:
                retry_at = hint
        self.store.finish_job(
            job.job_id, JobState.FAILED, now=now, attempts=attempts, retry_at=retry_at, last_error=message
        )
        return "failed"
