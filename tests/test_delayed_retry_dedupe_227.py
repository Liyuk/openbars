"""Issue #227: DELAYED grouped daily is not ready; retry same night; plan/write/count once."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
from fakes import FakeProvider, MemoryRawStore, always_fail, fail_first

from openbars.config.schema import RetryConfig, Selection
from openbars.core.errors import ProviderError
from openbars.core.models import DateRange, Interval, Market, RawBar
from openbars.core.series import CanonicalDailyRow
from openbars.orchestrator.finalize import ReconcilingSink, parquet_canonical_writer
from openbars.orchestrator.jobs import WHOLE_MARKET, Job, JobKind, JobState, make_job_id
from openbars.orchestrator.nodes import LocalNode
from openbars.orchestrator.planner import DefaultPlanner, RawStoreCoverage
from openbars.orchestrator.runner import (
    LocalOrchestrator,
    data_ready_window_start,
    next_data_ready_time,
)
from openbars.providers.base import BatchShape, FetchRequest
from openbars.providers.us.massive import MassiveProvider
from openbars.quota.policy import BackoffPolicy
from openbars.reconcile.reconciler import MemoryReconciler
from openbars.status.run_status import RunStatusRecorder
from openbars.storage.state import SqliteStateStore

pytestmark = pytest.mark.usefixtures("no_network")

NOW = datetime(2026, 10, 15, 12, 0, tzinfo=UTC)
DAY = date(2026, 3, 3)
# The 2026-10-15 US session is normally published at 00:15 ET on 2026-10-16, which is
# 04:15 UTC (EDT) and therefore the start of its same-night retry window.
SESSION = date(2026, 10, 15)
WINDOW_START = datetime(2026, 10, 16, 4, 15, tzinfo=UTC)
NOT_READY = ProviderError("data_not_ready", "not ready yet", retryable=True)
TIMEOUT = ProviderError("timeout", "slow upstream", retryable=True)


def massive() -> FakeProvider:
    return FakeProvider(
        "massive", batch=BatchShape.WHOLE_MARKET_PER_DAY,
        rolling_window=timedelta(days=730), max_symbols=10**6, feed="eod",
    )  # fmt: skip


def make_job(provider: str = "fake", day: date = DAY, kind: JobKind = JobKind.BACKFILL) -> Job:
    window = DateRange(day, day)
    instruments = WHOLE_MARKET if provider == "massive" else ("TEST1",)
    return Job(
        make_job_id(kind, provider, Market.US, Interval.D1, instruments, window),
        kind, provider, Market.US, Interval.D1, instruments, window,
    )  # fmt: skip


def make_env(tmp_path, clock, provider, store=None, **runner_kw):
    store = store if store is not None else SqliteStateStore(tmp_path / "state.db")
    node = LocalNode({provider.id: provider}, store=store, raw=MemoryRawStore(), clock=clock)
    runner = LocalOrchestrator(
        store, node, policies={provider.id: provider.quota_policy()},
        clock=clock, sleep=clock.sleep, **runner_kw,
    )  # fmt: skip
    return runner, store


def test_grouped_delayed_is_data_not_ready():
    import json
    import httpx

    body = json.dumps({
        "status": "DELAYED", "adjusted": True, "results": [],
        "request_id": "synthetic-request-227",
    })
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, text=body)

    provider = MassiveProvider(
        api_key="test-key-" + "synthetic",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        env={}, clock=lambda: datetime(2024, 1, 10, 15, 0, tzinfo=UTC),
    )
    request = FetchRequest(Market.US, Interval.D1, (), DateRange(date(2024, 1, 2), date(2024, 1, 2)))
    with pytest.raises(ProviderError) as err:
        provider.fetch_bars(request)
    assert err.value.code == "data_not_ready" and err.value.retryable
    assert len(calls) == 1


def test_ok_with_no_rows_uses_the_generic_attempt_budget_and_goes_dead(tmp_path, clock):
    """An ``OK`` grouped-daily answer without rows is an empty result, not "not ready"."""
    import json

    import httpx

    clock.now = WINDOW_START
    body = json.dumps({
        "status": "OK", "adjusted": True, "results": [], "resultsCount": 0,
        "request_id": "synthetic-request-227",
    })
    provider = MassiveProvider(
        api_key="test-key-" + "synthetic",
        client=httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, text=body))),
        env={}, clock=clock,
    )
    max_attempts = provider.quota_policy().backoff.max_attempts
    runner, store = make_env(tmp_path, clock, provider, wait_for_data_not_ready=False)
    job = make_job(provider="massive", day=SESSION)
    runner.submit([job])

    # Each failure consumes one attempt, exactly like any other retryable provider error.
    for attempt in range(1, max_attempts + 1):
        runner.run(max_jobs=1)
        row = store.load_job(job.job_id)
        assert row.attempts == attempt
        assert row.last_error == f"no bars returned for XNYS session {SESSION.isoformat()}"
        expected = JobState.DEAD if attempt == max_attempts else JobState.FAILED
        assert row.state is expected
        if row.retry_at is not None:
            clock.now = row.retry_at
    assert store.load_job(job.job_id).state is JobState.DEAD


@pytest.mark.parametrize(
    ("session", "window_start"),
    [
        # Friday before the 2026-11-01 fall-back: 00:15 ET on the next calendar day is EDT.
        (date(2026, 10, 30), datetime(2026, 10, 31, 4, 15, tzinfo=UTC)),
        # Monday just after it: 00:15 ET is EST again, one hour later in UTC.
        (date(2026, 11, 2), datetime(2026, 11, 3, 5, 15, tzinfo=UTC)),
        # Friday before the 2026-03-08 spring-forward, and the Monday just after it.
        (date(2026, 3, 6), datetime(2026, 3, 7, 5, 15, tzinfo=UTC)),
        (date(2026, 3, 9), datetime(2026, 3, 10, 4, 15, tzinfo=UTC)),
        # Thursday before the 2026-07-03 observed Independence Day holiday: no session
        # on the Friday, but the window still opens on the next calendar day.
        (date(2026, 7, 2), datetime(2026, 7, 3, 4, 15, tzinfo=UTC)),
    ],
)
def test_window_start_is_0015_new_york_the_next_calendar_day(session, window_start):
    assert data_ready_window_start(session) == window_start
    local = window_start.astimezone(ZoneInfo("America/New_York"))
    assert (local.hour, local.minute) == (0, 15)
    assert local.date() == session + timedelta(days=1)


def test_multi_day_job_window_derives_from_its_last_session(tmp_path, clock):
    provider = FakeProvider("fake")
    runner, _ = make_env(tmp_path, clock, provider)
    window = DateRange(date(2026, 10, 26), date(2026, 10, 30))
    job = Job(
        make_job_id(JobKind.BACKFILL, "fake", Market.US, Interval.D1, ("TEST1",), window),
        JobKind.BACKFILL, "fake", Market.US, Interval.D1, ("TEST1",), window,
    )
    start, end = runner._same_night_window(job)
    assert start == data_ready_window_start(window.end)
    # Last session of the range is Friday 2026-10-30 (EDT), so 00:15 ET == 04:15 UTC.
    assert start == datetime(2026, 10, 31, 4, 15, tzinfo=UTC)
    # 45-minute interval x 4 retries: a 3-hour span, below the 3.5-hour hard cap.
    assert end - start == timedelta(hours=3)


def test_same_night_retry_cap_then_next_window_and_never_dead(tmp_path, clock):
    clock.now = WINDOW_START
    provider = FakeProvider(
        "fake", behavior=always_fail(NOT_READY),
        backoff=BackoffPolicy(base_seconds=1, max_seconds=1, max_attempts=1),
    )  # fmt: skip
    runner, store = make_env(tmp_path, clock, provider, wait_for_data_not_ready=False)
    job = make_job(day=SESSION)
    runner.submit([job])

    # Defaults: 45-minute interval, at most 4 retries, 3.5-hour max wait -> four retries
    # inside the window that opens at 00:15 ET, then the next 00:15 ET slot.
    for step in range(1, 5):
        assert runner.run().failed == 1
        failed = store.load_job(job.job_id)
        assert failed.state is JobState.FAILED  # never DEAD, max_attempts is 1
        assert failed.attempts == 0  # data_not_ready does not consume the attempt budget
        assert failed.retry_at == WINDOW_START + timedelta(minutes=45 * step)
        clock.now = failed.retry_at

    assert runner.run().failed == 1
    failed = store.load_job(job.job_id)
    assert failed.state is JobState.FAILED
    assert failed.retry_at == next_data_ready_time(clock.now)  # 00:15 ET the next night


def test_same_night_cap_survives_a_restart(tmp_path, clock):
    """The cap is derived from the job row, so a new process cannot reset it."""
    clock.now = WINDOW_START
    provider = FakeProvider(
        "fake", behavior=always_fail(NOT_READY),
        backoff=BackoffPolicy(base_seconds=1, max_seconds=1, max_attempts=1),
    )  # fmt: skip
    runner, store = make_env(tmp_path, clock, provider, wait_for_data_not_ready=False)
    job = make_job(day=SESSION)
    runner.submit([job])

    for step in (1, 2):
        assert runner.run().failed == 1
        failed = store.load_job(job.job_id)
        assert failed.retry_at == WINDOW_START + timedelta(minutes=45 * step)
        clock.now = failed.retry_at

    # "Restart": a fresh orchestrator over the same state store, with no in-memory counters.
    restarted, _ = make_env(
        tmp_path, clock, provider, store=store, wait_for_data_not_ready=False,
    )  # fmt: skip
    for step in (3, 4):
        assert restarted.run().failed == 1
        failed = store.load_job(job.job_id)
        assert failed.retry_at == WINDOW_START + timedelta(minutes=45 * step)
        clock.now = failed.retry_at

    # The cap still holds: the fifth failure waits for the next 00:15 ET instead of
    # starting a fresh same-night budget after the restart.
    assert restarted.run().failed == 1
    assert store.load_job(job.job_id).retry_at == next_data_ready_time(clock.now)


def test_data_not_ready_does_not_exhaust_the_generic_attempt_budget(tmp_path, clock):
    clock.now = WINDOW_START

    def behavior(request, call_no):
        raise NOT_READY if call_no <= 3 else TIMEOUT

    provider = FakeProvider(
        "fake", behavior=behavior,
        backoff=BackoffPolicy(base_seconds=1, max_seconds=1, max_attempts=3),
    )  # fmt: skip
    runner, store = make_env(tmp_path, clock, provider, wait_for_data_not_ready=False)
    job = make_job(day=SESSION)
    runner.submit([job])

    for _ in range(3):
        runner.run(max_jobs=1)
        failed = store.load_job(job.job_id)
        assert failed.state is JobState.FAILED and failed.attempts == 0
        clock.now = failed.retry_at

    # One ordinary retryable error counts as the first generic attempt, not the fourth.
    runner.run(max_jobs=1)
    failed = store.load_job(job.job_id)
    assert failed.state is JobState.FAILED
    assert failed.attempts == 1
    assert failed.last_error == "slow upstream"


def test_run_waits_for_the_same_night_retry_and_then_completes(tmp_path, clock):
    clock.now = WINDOW_START
    provider = FakeProvider("fake", behavior=fail_first(2, NOT_READY))
    retry = RetryConfig(
        data_not_ready_interval=timedelta(seconds=30),
        data_not_ready_max_retries=3,
        data_not_ready_max_wait=timedelta(minutes=5),
    )
    runner, store = make_env(tmp_path, clock, provider, retry=retry)
    job = make_job(day=SESSION)
    runner.submit([job])

    report = runner.run(until_idle=True)
    assert (report.done, report.failed, report.claimed) == (1, 2, 3)
    assert store.load_job(job.job_id).state is JobState.DONE
    assert clock.sleeps and all(0 < delay <= 60 for delay in clock.sleeps)
    assert clock.now == WINDOW_START + timedelta(seconds=60)


def test_retry_config_is_loaded_from_the_existing_schema():
    from openbars.config.loader import parse_settings

    settings = parse_settings({
        "retry": {
            "data_not_ready_interval_minutes": 10,
            "data_not_ready_max_retries": 2,
            "data_not_ready_max_wait_minutes": 25,
            "wait_for_data_not_ready": False,
        },
    })
    assert settings.retry.data_not_ready_interval == timedelta(minutes=10)
    assert settings.retry.data_not_ready_max_retries == 2
    assert settings.retry.data_not_ready_max_wait == timedelta(minutes=25)
    assert settings.retry.wait_for_data_not_ready is False


def test_retry_section_rejects_undocumented_keys():
    from openbars.config.loader import parse_settings
    from openbars.core.errors import ConfigError

    for section in (
        {"data_not_ready_interval": 600},
        {"data_not_ready_retry_minutes": 10},
        {"wait_for_not_ready": False},
    ):
        with pytest.raises(ConfigError):
            parse_settings({"retry": section})


def test_planner_skips_a_backfill_already_covered_by_a_retrying_job(tmp_path):
    store = SqliteStateStore(tmp_path / "state.db")
    already = make_job(provider="massive", day=DAY, kind=JobKind.DAILY)
    store.submit_job(already)
    store.finish_job(
        already.job_id, JobState.FAILED, now=NOW, attempts=1,
        retry_at=NOW + timedelta(hours=1), last_error="data_not_ready: not yet",
    )  # fmt: skip
    coverage = RawStoreCoverage(MemoryRawStore(), state=store)
    plan = DefaultPlanner().plan(
        Selection(frozenset({Market.US}), history_start=date(2026, 3, 2),
                  history_end=date(2026, 3, 9)),
        coverage, now=datetime(2026, 3, 10, 15, 0, tzinfo=UTC),
        universe=("TEST1", "ZZZA"), providers={"massive": massive()},
    )  # fmt: skip
    assert DAY not in {job.window.start for job in plan.jobs}
    assert plan.already_queued == 1


def test_identical_canonical_rewrite_adds_no_part_or_revision(tmp_path, clock):
    from openbars.storage.parquet_duckdb import open_backend

    backend = open_backend(tmp_path / "data")
    provider = massive()
    request = FetchRequest(Market.US, Interval.D1, (), DateRange(DAY, DAY), feed="eod")
    bars = provider.fetch_bars(request).bars
    sink = ReconcilingSink(
        MemoryReconciler(), parquet_canonical_writer(backend.canonical),
        raw=backend.raw, other_providers=(),
    )  # fmt: skip
    job = make_job(provider="massive", day=DAY, kind=JobKind.DAILY)

    sink.after_fetch(job, bars)
    before = backend.canonical.scan_rows(None, Interval.D1, DateRange(DAY, DAY), market=Market.US)
    parts_before = sorted((backend.root / "canonical").rglob("part-*.parquet"))
    sink.after_fetch(job, bars)
    after = backend.canonical.scan_rows(None, Interval.D1, DateRange(DAY, DAY), market=Market.US)
    parts_after = sorted((backend.root / "canonical").rglob("part-*.parquet"))

    assert len(before) == len(after) == 2
    assert {r.instrument_id: r.revision for r in before} == {r.instrument_id: r.revision for r in after}
    assert parts_after == parts_before


def test_status_rows_count_unique_instruments_per_session():
    recorder = RunStatusRecorder(started_at=NOW)

    def raw(symbol: str, instrument_id: str) -> RawBar:
        return RawBar(
            provider="massive", symbol_as_returned=symbol, instrument_id=instrument_id,
            fetch_id="f-1", interval=Interval.D1, ts_start=datetime(2026, 3, 3, tzinfo=UTC),
            open=Decimal(10), high=Decimal(11), low=Decimal(9), close=Decimal(10),
            volume=Decimal(1000), feed="eod", session_date=DAY,
        )  # fmt: skip

    def daily(instrument_id: str) -> CanonicalDailyRow:
        return CanonicalDailyRow(
            instrument_id=instrument_id, session_date=DAY, policy_version="research-daily-v2",
            selected_source_bar_id=None, provider="massive", feed="eod", adjustment="split",
            revision=1, open=Decimal(10), high=Decimal(11), low=Decimal(9), close=Decimal(10),
            volume=Decimal(1000), selection_reason="primary_source", quality_status="complete",
            capabilities=(), source_fingerprint="fp", generated_at=NOW,
        )  # fmt: skip

    first, second = raw("TEST1", "us:eq:xnys:TEST1"), raw("ZZZA", "us:eq:xnys:ZZZA")
    recorder.record_raw_bars(Market.US, Interval.D1, [first, first, second])
    recorder.record_canonical_rows(
        [daily("us:eq:xnys:TEST1"), daily("us:eq:xnys:TEST1"), daily("us:eq:xnys:ZZZA")],
        market=Market.US,
    )
    document = recorder.document(finished_at=NOW, jobs={"succeeded": 1})
    (session,) = document["sessions"]
    assert session["rows"] == {"raw": 2, "canonical": 2}
