"""Post-fetch hook: raw bars -> reconciler -> canonical rows.

The raw layer is always written first by the node. A ``CanonicalSink`` then looks at the
sessions the fetched bars touch, gathers what other providers already stored for them, and
lets the existing :class:`~openbars.reconcile.reconciler.MemoryReconciler` pick canonical
rows. Bars whose instrument is not resolved yet are reconciled under their symbol.

Crypto jobs (``Market.CRYPTO``) never go through that US reconciler: ``CryptoReconcilingSink``
resolves each bar to its ``crypto:spot:<venue>:<BASE>-<QUOTE>`` instrument and reconciles per
instrument with ``crypto-daily-v1`` (``reconcile_crypto``).

A-share jobs (``Market.CN``) are not reconciled either: ``CnCanonicalSink`` projects the single
source (BaoStock) into ``cn-daily-v1`` canonical rows on the stored ``RAW`` basis. Suspended
sessions (``tradestatus`` 0) are dropped from canonical (a calendar hole; the raw layer keeps the
placeholder), limit-up / limit-down closes get ``LIMIT_UP`` / ``LIMIT_DOWN`` flags
(``normalize.cn_quality``), and the provider's adjust factors, when it has any, are ingested into
the factor table so ``QFQ`` / ``HFQ`` can be derived at read time.

Hong Kong jobs (``Market.HK``) go through ``HkCanonicalSink``: yfinance is the primary
``hk-daily-v1`` source, AKShare raw already on disk is used only to corroborate, and rows
are stored ``RAW``. They never go through the US XNYS reconciler.

``DispatchingSink`` picks the sink by ``job.market`` so callers keep passing one sink object.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, fields, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo
from typing import Any, Protocol

from openbars.core.models import DateRange, Interval, Market, QualityFlag, RawBar, Session
from openbars.core.series import SELECTION_PRIMARY_SOURCE, CanonicalDailyRow
from openbars.normalize.cn_ingest import ensure_cn_instruments, ingest_job_adjust_factors
from openbars.normalize.hk_ingest import ensure_hk_instruments
from openbars.normalize.cn_quality import flags_for_cn_series, is_suspended
from openbars.orchestrator.jobs import Job
from openbars.normalize.instruments import InstrumentMaster
from openbars.reconcile.crypto import POLICY_VERSION_CN_DAILY_V1
from openbars.raw.store import RawStore
from openbars.reconcile.projection import SourceObservation
from openbars.reconcile.reconciler import MemoryReconciler
from openbars.storage.rows import hourly_adjustment, raw_ingested_at

CanonicalWriter = Callable[[Sequence[CanonicalDailyRow], Market], object]
# Rewriting the same source content must not create a new revision/part. These fields describe
# how the row arrived, or the revision of identical content, not what the row says.
_CANONICAL_LINEAGE = frozenset({"generated_at", "source_fetch_id", "revision"})


def _same_canonical_content(previous: Any, incoming: Any) -> bool:
    # ``previous`` is a stored CanonicalBarRow and ``incoming`` a CanonicalDailyRow: compare
    # the content fields they share, ignoring storage-only columns and lineage/revision.
    incoming_names = {item.name for item in fields(incoming)}
    return all(
        getattr(previous, item.name) == getattr(incoming, item.name)
        for item in fields(previous)
        if item.name not in _CANONICAL_LINEAGE and item.name in incoming_names
    )


def _freshness_wins(rows: Sequence[Any], canonical: Any, market: Market) -> tuple[list[Any], list[dict[str, Any]]]:
    """Apply final-over-provisional at the shared sink boundary and describe every decision."""
    if not rows:
        return [], []
    if canonical is None:
        return list(rows), []
    intervals = {Interval(getattr(r, "interval", Interval.D1)) for r in rows}
    if len(intervals) != 1:
        raise ValueError("a canonical sink batch must contain one interval")
    interval = next(iter(intervals))
    events: list[dict[str, Any]] = []
    output: dict[tuple[Any, ...], Any] = {}
    grouped: dict[tuple[Any, ...], Any] = {}
    for row in rows:
        moment = row.ts_start if interval is Interval.H1 else row.session_date
        grouped[(row.instrument_id, moment, row.policy_version)] = row
    for (iid, moment, policy), incoming in grouped.items():
        day = incoming.session_date
        current = canonical.scan_rows(
            [iid], interval, DateRange(day, day), market=market, policy_version=policy,
        )
        previous = next((r for r in current if (r.ts_start if interval is Interval.H1 else r.session_date) == moment), None)
        key = (iid, moment, policy)
        if previous is not None and previous.freshness == "final" and incoming.freshness == "provisional":
            events.append({"key": key, "reason": "rejected_provisional_over_final", "revision": previous.revision,
                           "ohlcv_differs": any(getattr(previous, c) != getattr(incoming, c) for c in ("open", "high", "low", "close", "volume"))})
            continue
        if previous is not None:
            if _same_canonical_content(previous, incoming):
                continue  # identical content: the stored row (and its revision) already wins
            incoming = replace(incoming, revision=max(incoming.revision, previous.revision + 1))
            differs = any(getattr(previous, c) != getattr(incoming, c) for c in ("open", "high", "low", "close", "volume"))
            reason = "provisional_to_final" if previous.freshness == "provisional" and incoming.freshness == "final" else "same_tier_rewrite"
            events.append({"key": key, "reason": reason, "revision": incoming.revision,
                           "ohlcv_differs": differs})
        output[key] = incoming
    return list(output.values()), events


def _record_audit(sink: Any, events: list[dict[str, Any]], market: Market, interval: Interval) -> None:
    if events and sink.audit_store is not None:
        sink.audit_store.append_canonical_audit(events, market=market, interval=interval)
    sink.audit_records.extend(events)


class CanonicalSink(Protocol):
    def after_fetch(self, job: Job, bars: Sequence[RawBar]) -> None: ...


def _session_date(bar: RawBar) -> date:
    if bar.session_date is not None:
        return bar.session_date
    extra = bar.extra.get("session_date")
    if isinstance(extra, date) and not isinstance(extra, datetime):
        return extra
    return bar.ts_start.astimezone(UTC).date()


def stamp_available_at(rows: Sequence[Any], now: datetime | None = None) -> list[Any]:
    """Fill a missing canonical ``available_at`` (#154) with the write time.

    A row selected from a bar fetched in this run has no stored ``ingested_at`` in memory. The
    node writes raw before it calls the sink, so the write time is never earlier than the raw
    row's ``ingested_at`` (conservative: no look-ahead). Rows that already carry one keep it.
    """
    stamp = now or datetime.now(UTC)
    return [r if getattr(r, "available_at", None) is not None else replace(r, available_at=stamp) for r in rows]


def _freshness_for_raw(bar: RawBar) -> str:
    explicit = bar.extra.get("freshness")
    if explicit in {"provisional", "final"}:
        return explicit
    market_value = bar.extra.get("market") or (bar.instrument_id or "").split(":", 1)[0]
    market = str(getattr(market_value, "value", market_value))
    timezones = {
        "us": "America/New_York", "cn": "Asia/Shanghai", "hk": "Asia/Hong_Kong",
        "crypto": "UTC",
    }
    timezone = ZoneInfo(timezones.get(market, "UTC"))
    session_day = _session_date(bar)
    if market == "cn":
        from openbars.calendars.cn import trading_session

        session = trading_session(session_day)
        ready_at = session.closes_at + timedelta(minutes=30) if session else datetime.combine(
            session_day, datetime.min.time(), tzinfo=timezone
        )
    elif market == "hk":
        from openbars.calendars.hk import HKCalendar

        bounds = HKCalendar().session_bounds(session_day)
        ready_at = bounds[-1][1] + timedelta(minutes=30) if bounds else datetime.combine(
            session_day, datetime.min.time(), tzinfo=timezone
        )
    elif market == "crypto":
        from openbars.calendars.crypto import CryptoCalendar

        ready_at = CryptoCalendar().trading_session(session_day).closes_at + timedelta(minutes=30)
    else:
        ready_at = datetime.combine(session_day + timedelta(days=1), datetime.min.time(), tzinfo=timezone)
    seen_at = raw_ingested_at(bar) or datetime.now(UTC)
    return "final" if seen_at >= ready_at.astimezone(UTC) else "provisional"


def observation_from_raw(bar: RawBar) -> SourceObservation | None:
    """Map a raw daily bar to a reconciler observation (None when it has no volume)."""
    if bar.volume is None:
        return None
    if bar.series is not None:
        feed = bar.series.feed
    else:
        feed = (bar.feed or "default").split(":")[-1]
    adjustment = hourly_adjustment(bar)
    freshness = _freshness_for_raw(bar)
    symbol = bar.symbol_as_returned
    return SourceObservation(
        instrument_id=bar.instrument_id or None,
        symbol=symbol,
        session_date=_session_date(bar),
        open=bar.open,
        high=bar.high,
        low=bar.low,
        close=bar.close,
        volume=Decimal(bar.volume),
        provider=bar.provider,
        feed=feed,
        adjustment=adjustment,
        series=bar.series,
        available_at=raw_ingested_at(bar),
        fetch_id=bar.fetch_id,
        freshness=freshness,
    )


@dataclass
class ReconcilingSink:
    """Reconcile the sessions touched by a fetch and hand canonical rows to ``writer``.

    ``other_providers`` are scanned in ``raw`` for the same sessions so the reconciler sees
    every source that has the bar; the fetched bars themselves are used as is.
    """

    reconciler: MemoryReconciler
    writer: CanonicalWriter
    raw: RawStore | None = None
    other_providers: Sequence[str] = ()
    canonical: Any = None
    audit_records: list[dict[str, Any]] = field(default_factory=list)
    audit_store: Any = None

    def after_fetch(self, job: Job, bars: Sequence[RawBar]) -> None:
        if Interval(job.interval) is Interval.H1 and Market(job.market) is Market.US:
            from openbars.reconcile.hourly import HOURLY_POLICY, reconcile_hourly

            if not bars:
                return
            days = [_session_date(b) for b in bars]
            window = DateRange(min(days), max(days))
            extra = []
            if self.raw is not None:
                for provider in self.other_providers:
                    extra.extend(self.raw.scan(provider, Market.US, Interval.H1, window))
            all_bars = (*bars, *extra)
            ids: dict[tuple[str, date], set[str]] = defaultdict(set)
            for bar in all_bars:
                if bar.instrument_id:
                    ids[(bar.symbol_as_returned, _session_date(bar))].add(bar.instrument_id)
            normalized = []
            for bar in all_bars:
                candidates = ids[(bar.symbol_as_returned, _session_date(bar))]
                instrument_id = bar.instrument_id
                if not instrument_id and len(candidates) == 1:
                    instrument_id = next(iter(candidates))
                normalized.append(replace(bar, instrument_id=instrument_id))
            symbols = {b.symbol_as_returned for b in normalized[:len(bars)]
                       if b.instrument_id and b.instrument_id != b.symbol_as_returned}
            if self.canonical is not None and symbols:
                existing = self.canonical.scan_rows(
                    sorted(symbols), Interval.H1, window, market=Market.US,
                    policy_version=HOURLY_POLICY.policy_version,
                )
                symbol_hours = {(row.instrument_id, row.ts_start) for row in existing}
                # An hour first persisted under its symbol keeps that identity until rebuilt.
                normalized = [replace(b, instrument_id=None)
                              if (b.symbol_as_returned, b.ts_start) in symbol_hours else b
                              for b in normalized]
            touched = {(b.instrument_id or b.symbol_as_returned, b.ts_start)
                       for b in normalized[:len(bars)]}
            rows = reconcile_hourly(b for b in normalized
                                    if (b.instrument_id or b.symbol_as_returned, b.ts_start) in touched)
            if rows:
                rows, events = _freshness_wins(rows, self.canonical, Market.US)
                if rows:
                    self.writer(rows, Market.US)
                _record_audit(self, events, Market.US, Interval.H1)
            return
        if Interval(job.interval) is not Interval.D1:
            return
        if Market(job.market) in (Market.CRYPTO, Market.CN, Market.HK):
            return  # XNYS reconciler: other markets stay raw-only unless their own sink handles them
        mine = [o for o in (observation_from_raw(b) for b in bars) if o is not None]
        if not mine:
            return
        by_key: dict[str, list[SourceObservation]] = defaultdict(list)
        for obs in mine:
            by_key[obs.key].append(obs)
        days = [o.session_date for o in mine]
        window = DateRange(min(days), max(days))
        extra = self._others(job, window)
        rows: list[CanonicalDailyRow] = []
        existing_by_key = {}
        rejected_events: list[dict[str, Any]] = []
        if self.canonical is not None:
            ids = sorted({key for key in by_key if key.startswith("us:")})
            if ids:
                existing = self.canonical.scan_rows(
                    ids, Interval.D1, window, market=Market(job.market),
                    policy_version=self.reconciler.policy.policy_version,
                )
                existing_by_key = {(r.instrument_id, r.session_date): r for r in existing}
        for key, observations in sorted(by_key.items()):
            observations = observations + extra.get(key, [])
            # Freshness is an independent arbitration tier: once any final observation
            # exists for a cell, provisional observations cannot win its source policy.
            final_days = {o.session_date for o in observations if o.freshness == "final"}
            observations = [
                o for o in observations
                if o.session_date not in final_days or o.freshness == "final"
            ]
            first = min(o.session_date for o in observations)
            last = max(o.session_date for o in observations)
            first, last = max(first, window.start), min(last, window.end)
            result = self.reconciler.reconcile_range(key, first, last, observations)
            for candidate in result.canonical:
                previous = existing_by_key.get((candidate.instrument_id, candidate.session_date))
                if previous is not None and previous.freshness == "final" and candidate.freshness == "provisional":
                    rejected_events.append({
                        "key": (candidate.instrument_id, candidate.session_date, candidate.policy_version),
                        "reason": "rejected_provisional_over_final", "revision": previous.revision,
                        "ohlcv_differs": any(getattr(previous, c) != getattr(candidate, c)
                                             for c in ("open", "high", "low", "close", "volume")),
                    })
                    continue
                if previous is not None:
                    if _same_canonical_content(previous, candidate):
                        continue  # identical re-write: no second part and no bumped revision
                    candidate = replace(candidate, revision=max(candidate.revision, previous.revision + 1))
                rows.append(candidate)
        if rows:
            rows, events = _freshness_wins(rows, self.canonical, Market(job.market))
            if rows:
                self.writer(rows, Market(job.market))
            rejected_events.extend(events)
        _record_audit(self, rejected_events, Market(job.market), Interval.D1)

    def _others(self, job: Job, window: DateRange) -> dict[str, list[SourceObservation]]:
        out: dict[str, list[SourceObservation]] = defaultdict(list)
        if self.raw is None:
            return out
        for provider in self.other_providers:
            if provider == job.provider:
                continue
            for bar in self.raw.scan(provider, Market(job.market), Interval.D1, window):
                obs = observation_from_raw(bar)
                if obs is not None:
                    out[obs.key].append(obs)
        return out


@dataclass
class CryptoReconcilingSink:
    """Resolve crypto bars to pair instruments and reconcile each with ``crypto-daily-v1``.

    * ``instrument_id`` missing on a bar: ``master.resolve(symbol, on=session_date,
      provider=bar.provider, market=CRYPTO)``. Unresolved bars stay raw-only.
    * Observations are grouped per ``instrument_id`` (one venue each) and handed to
      ``reconcile_crypto``; cross-venue observations are rejected there, so a Coinbase bar never
      fills or corroborates a Binance instrument.
    * ``other_providers`` are scanned in ``raw`` for the same window (e.g. a second feed of the
      same venue); they are resolved the same way and only used for instruments in this fetch.
    """

    master: InstrumentMaster
    writer: CanonicalWriter
    raw: RawStore | None = None
    other_providers: Sequence[str] = ()
    canonical: Any = None
    audit_records: list[dict[str, Any]] = field(default_factory=list)
    audit_store: Any = None

    def after_fetch(self, job: Job, bars: Sequence[RawBar]) -> None:
        from openbars.reconcile.crypto import reconcile_crypto

        if Interval(job.interval) is not Interval.D1 or Market(job.market) is not Market.CRYPTO:
            return
        mine = self._observations(bars)
        if not mine:
            return
        by_key: dict[str, list[SourceObservation]] = defaultdict(list)
        for obs in mine:
            by_key[obs.key].append(obs)
        days = [o.session_date for o in mine]
        window = DateRange(min(days), max(days))
        extra = self._others(job, window)
        rows: list[CanonicalDailyRow] = []
        for key, observations in sorted(by_key.items()):
            observations = observations + extra.get(key, [])
            final_days = {o.session_date for o in observations if o.freshness == "final"}
            observations = [o for o in observations
                            if o.session_date not in final_days or o.freshness == "final"]
            first = max(min(o.session_date for o in observations), window.start)
            last = min(max(o.session_date for o in observations), window.end)
            result = reconcile_crypto(key, first, last, observations)
            rows.extend(result.result.canonical)
        if rows:
            rows, events = _freshness_wins(rows, self.canonical, Market.CRYPTO)
            if rows:
                self.writer(rows, Market.CRYPTO)
            _record_audit(self, events, Market.CRYPTO, Interval.D1)

    def _observations(self, bars: Sequence[RawBar]) -> list[SourceObservation]:
        out: list[SourceObservation] = []
        cache: dict[tuple[str, str, date], str | None] = {}
        for bar in bars:
            obs = observation_from_raw(bar)
            if obs is None:
                continue
            if obs.instrument_id is None:
                ck = (bar.provider, bar.symbol_as_returned, obs.session_date)
                if ck not in cache:
                    cache[ck] = self.master.resolve(
                        bar.symbol_as_returned, on=obs.session_date,
                        provider=bar.provider, market=Market.CRYPTO,
                    )  # fmt: skip
                if cache[ck] is None:
                    continue  # unresolved: raw only
                obs = replace(obs, instrument_id=cache[ck])
            out.append(obs)
        return out

    def _others(self, job: Job, window: DateRange) -> dict[str, list[SourceObservation]]:
        out: dict[str, list[SourceObservation]] = defaultdict(list)
        if self.raw is None:
            return out
        for provider in self.other_providers:
            if provider == job.provider:
                continue
            bars = list(self.raw.scan(provider, Market.CRYPTO, Interval.D1, window))
            for obs in self._observations(bars):
                out[obs.key].append(obs)
        return out


CnWriter = Callable[[Sequence[Any]], object]  # takes ``CanonicalBarRow`` rows (``upsert_rows``)


@dataclass
class CnCanonicalSink:
    """Raw A-share daily bars -> ``cn-daily-v1`` canonical rows (single source, stored RAW).

    * **Identity**: ``bar.instrument_id``, else ``master`` resolution, else the deterministic
      generation-1 id (``ensure_cn_instruments`` registers it first). A symbol that is not a
      recognised CN spelling stays raw-only.
    * **Suspensions** (``tradestatus`` 0) are dropped: no placeholder bar in canonical (the raw
      row stays; ``cn_quality.missing_sessions`` treats the session as not missing). A trading
      day with volume 0 that is *not* suspended is kept.
    * **Flags**: ``LIMIT_UP`` / ``LIMIT_DOWN`` from ``cn_quality`` (reference = ``extra["preclose"]``,
      else the previous raw close; IPO windows from the instrument's ``listed_on`` when known).
    * Rows are ``RAW``, ``policy_version="cn-daily-v1"``, regular session, ``selection_reason``
      ``primary_source``. They never go through the US XNYS reconciler.
    * **Adjust factors**: with a ``factor_store`` (``upsert_adjust_factors``) and a provider that has
      ``fetch_adjust_factors``, each symbol's factors are fetched and stored after the canonical
      write, so QFQ / HFQ work after a run. The window comes from
      ``cn_ingest.adjust_factor_fetch_window``: full history (listing date / ``1990-01-01``) the
      first time, then from the latest stored ``effective_from``; ``factor_start`` overrides the
      start. A listed-but-never-adjusted stock gets a seed factor of 1 (see
      ``ingest_job_adjust_factors``). A factor failure never fails the job (the bars are already
      written); it is recorded in ``factor_errors`` as ``(symbol, error code)``. No
      ``CorporateAction`` rows are invented.
    """

    master: InstrumentMaster
    writer: CnWriter
    providers: Mapping[str, Any] = field(default_factory=dict)
    factor_store: Any = None
    factor_start: date | None = None
    factor_errors: list[tuple[str, str]] = field(default_factory=list)
    canonical: Any = None
    audit_records: list[dict[str, Any]] = field(default_factory=list)
    audit_store: Any = None

    def after_fetch(self, job: Job, bars: Sequence[RawBar]) -> None:
        if Interval(job.interval) is not Interval.D1 or Market(job.market) is not Market.CN:
            return
        ids = self._resolve(job, bars)
        by_id: dict[str, list[RawBar]] = defaultdict(list)
        for bar in bars:
            iid = bar.instrument_id or ids.get(bar.symbol_as_returned)
            if iid is not None:
                by_id[iid].append(bar)
        rows = []
        for iid, group in sorted(by_id.items()):
            group.sort(key=lambda b: (_session_date(b), b.ts_start))
            flags = flags_for_cn_series(group, listed_on=self._listed_on(iid))
            rows += [self._row(iid, b, f) for b, f in zip(group, flags, strict=True) if not is_suspended(b)]
        if rows:
            rows, events = _freshness_wins(rows, self.canonical, Market.CN)
            if rows:
                self.writer(stamp_available_at(rows))
            _record_audit(self, events, Market.CN, Interval.D1)
        self._ingest_factors(job, by_id)

    def _resolve(self, job: Job, bars: Sequence[RawBar]) -> dict[str, str]:
        out: dict[str, str] = {}
        first: dict[str, date] = {}
        for bar in bars:
            if not bar.instrument_id:
                day = _session_date(bar)
                first[bar.symbol_as_returned] = min(day, first.get(bar.symbol_as_returned, day))
        for symbol, day in first.items():
            try:
                out.update(ensure_cn_instruments(self.master, [symbol], as_of=day, provider=job.provider))
            except ValueError:
                continue  # not a recognised CN symbol: raw only
        return out

    def _listed_on(self, instrument_id: str) -> date | None:
        get = getattr(self.master, "get", None)
        inst = get(instrument_id) if get is not None else None
        return None if inst is None else inst.listed_on

    @staticmethod
    def _row(instrument_id: str, bar: RawBar, flags: QualityFlag) -> Any:
        from openbars.storage.rows import CanonicalBarRow, flags_to_names, quality_status_for

        source = f"{bar.provider}:{bar.series.feed if bar.series is not None else bar.feed or ''}"
        return CanonicalBarRow(
            instrument_id=instrument_id,
            market=Market.CN,
            interval=Interval.D1,
            ts_start=bar.ts_start,
            session_date=_session_date(bar),
            session=Session.REGULAR,
            provider=bar.provider,
            open=bar.open,
            high=bar.high,
            low=bar.low,
            close=bar.close,
            volume=bar.volume,
            price_source=source,
            reconcile_rule=SELECTION_PRIMARY_SOURCE,
            policy_version=POLICY_VERSION_CN_DAILY_V1,
            feed=(bar.series.feed if bar.series is not None else bar.feed) or "",
            adjustment="raw",
            flags=flags_to_names(flags),
            selection_reason=SELECTION_PRIMARY_SOURCE,
            quality_status=quality_status_for(flags),  # limit / suspended marks stay "complete"
            volume_source=source,
            sources_seen=(bar.provider,),
            available_at=raw_ingested_at(bar),
            freshness=_freshness_for_raw(bar),
            source_fetch_id=bar.fetch_id,
        )

    def _ingest_factors(self, job: Job, by_id: Mapping[str, Sequence[RawBar]]) -> None:
        provider = self.providers.get(job.provider)
        fetch = getattr(provider, "fetch_adjust_factors", None)
        if self.factor_store is None or fetch is None:
            return
        ingest_job_adjust_factors(
            fetch, self.factor_store, job.window, by_id,
            listed_on=self._listed_on, factor_start=self.factor_start, errors=self.factor_errors,
        )  # fmt: skip


@dataclass
class HkCanonicalSink:
    """Raw HK daily bars -> ``hk-daily-v1`` canonical rows (yfinance primary, AKShare corroboration).

    Instrument ids come from the bar, then ``ensure_hk_instruments``. An unrecognised
    spelling stays raw-only. Already-stored raw from other providers (AKShare) is scanned
    for the same window and passed to ``reconcile_hk``; it is never planned by the
    orchestrator and is not used as a gap fill. Rows are stored ``RAW``.
    """

    master: InstrumentMaster
    writer: CanonicalWriter
    raw: RawStore | None = None
    other_providers: Sequence[str] = ()
    canonical: Any = None
    audit_records: list[dict[str, Any]] = field(default_factory=list)
    audit_store: Any = None

    def after_fetch(self, job: Job, bars: Sequence[RawBar]) -> None:
        from openbars.reconcile.hk import reconcile_hk

        if Interval(job.interval) is not Interval.D1 or Market(job.market) is not Market.HK:
            return
        ids = self._resolve(job, bars)
        mine = self._observations(bars, ids)
        if not mine:
            return
        by_key: dict[str, list[SourceObservation]] = defaultdict(list)
        for obs in mine:
            by_key[obs.key].append(obs)
        days = [o.session_date for o in mine]
        window = DateRange(min(days), max(days))
        extra = self._others(job, window, ids)
        rows: list[CanonicalDailyRow] = []
        for key, observations in sorted(by_key.items()):
            observations = observations + extra.get(key, [])
            final_days = {o.session_date for o in observations if o.freshness == "final"}
            observations = [o for o in observations
                            if o.session_date not in final_days or o.freshness == "final"]
            first = max(min(o.session_date for o in observations), window.start)
            last = min(max(o.session_date for o in observations), window.end)
            result = reconcile_hk(key, first, last, observations)
            rows.extend(result.result.canonical)
        if rows:
            rows, events = _freshness_wins(rows, self.canonical, Market.HK)
            if rows:
                self.writer(rows, Market.HK)
            _record_audit(self, events, Market.HK, Interval.D1)

    def _resolve(self, job: Job, bars: Sequence[RawBar]) -> dict[str, str]:
        out: dict[str, str] = {}
        first: dict[str, date] = {}
        for bar in bars:
            if bar.instrument_id:
                out[bar.symbol_as_returned] = bar.instrument_id
                continue
            day = _session_date(bar)
            first[bar.symbol_as_returned] = min(day, first.get(bar.symbol_as_returned, day))
        for symbol, day in first.items():
            try:
                out.update(
                    ensure_hk_instruments(self.master, [symbol], as_of=day, provider=job.provider)
                )
            except ValueError:
                continue
        return out

    def _observations(
        self, bars: Sequence[RawBar], ids: Mapping[str, str]
    ) -> list[SourceObservation]:
        out: list[SourceObservation] = []
        for bar in bars:
            obs = observation_from_raw(bar)
            if obs is None:
                continue
            iid = obs.instrument_id or ids.get(bar.symbol_as_returned)
            if iid is None:
                continue
            if obs.instrument_id != iid:
                obs = replace(obs, instrument_id=iid)
            out.append(obs)
        return out

    def _others(
        self, job: Job, window: DateRange, ids: Mapping[str, str]
    ) -> dict[str, list[SourceObservation]]:
        out: dict[str, list[SourceObservation]] = defaultdict(list)
        if self.raw is None:
            return out
        for provider in self.other_providers:
            if provider == job.provider:
                continue
            bars = list(self.raw.scan(provider, Market.HK, Interval.D1, window))
            more = dict(ids)
            for bar in bars:
                if bar.instrument_id or bar.symbol_as_returned in more:
                    continue
                try:
                    more.update(
                        ensure_hk_instruments(
                            self.master,
                            [bar.symbol_as_returned],
                            as_of=_session_date(bar),
                            provider=provider,
                        )
                    )
                except ValueError:
                    continue
            for obs in self._observations(bars, more):
                out[obs.key].append(obs)
        return out


@dataclass
class DispatchingSink:
    """One sink for every market: ``job.market`` selects the us / crypto / cn / hk sink.

    A market without a sink is raw-only, never mis-reconciled.
    """

    us: CanonicalSink | None = None
    crypto: CanonicalSink | None = None
    cn: CanonicalSink | None = None
    hk: CanonicalSink | None = None

    def after_fetch(self, job: Job, bars: Sequence[RawBar]) -> None:
        market = Market(job.market)
        sink = {
            Market.US: self.us,
            Market.CRYPTO: self.crypto,
            Market.CN: self.cn,
            Market.HK: self.hk,
        }.get(market)
        if sink is not None:
            sink.after_fetch(job, bars)


def parquet_canonical_writer(canonical_store: object) -> CanonicalWriter:
    """Writer for ``ParquetCanonicalStore``: maps canonical daily rows to storage rows."""

    def write(rows: Sequence[CanonicalDailyRow], market: Market) -> int:
        from openbars.core.models import Session
        from openbars.storage.rows import CanonicalBarRow

        mapped = [
            r if isinstance(r, CanonicalBarRow) else CanonicalBarRow(
                instrument_id=r.instrument_id,
                market=market,
                interval=Interval.D1,
                ts_start=datetime(r.session_date.year, r.session_date.month, r.session_date.day, tzinfo=UTC),
                session_date=r.session_date,
                session=Session.REGULAR,
                provider=r.provider,
                open=r.open,
                high=r.high,
                low=r.low,
                close=r.close,
                price_source=f"{r.provider}:{r.feed}",
                reconcile_rule=r.selection_reason,
                policy_version=r.policy_version,
                feed=r.feed,
                adjustment=r.adjustment,
                revision=r.revision,
                volume=r.volume,
                selection_reason=r.selection_reason,
                quality_status=r.quality_status,
                capabilities=r.capabilities,
                source_fingerprint=r.source_fingerprint,
                volume_source=f"{r.provider}:{r.feed}",
                sources_seen=(r.provider,),
                generated_at=r.generated_at,
                currency=r.currency,
                available_at=r.available_at,
                freshness=r.freshness,
                source_fetch_id=r.source_fetch_id,
            )
            for r in rows
        ]
        return canonical_store.upsert_rows(stamp_available_at(mapped))  # type: ignore[attr-defined]

    return write

