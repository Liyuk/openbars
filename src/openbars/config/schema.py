"""Typed configuration objects."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Mapping

from openbars.core.models import Adjustment, HourlyAlignment, Interval, Market

DEFAULT_DATA_NOT_READY_INTERVAL = timedelta(minutes=45)
DEFAULT_DATA_NOT_READY_MAX_RETRIES = 4
# Hard upper bound for a same-night window; the effective span is capped at
# ``interval * max_retries``, so the defaults give a 3-hour window from 00:15 ET.
DEFAULT_DATA_NOT_READY_MAX_WAIT = timedelta(hours=3, minutes=30)


@dataclass(frozen=True)
class RetryConfig:
    """Same-night retry rules for provider data that is not ready yet (issue #227).

    ``data_not_ready`` means the provider answered successfully but the requested session
    is not published yet. It never consumes the generic per-job attempt budget. The retry
    window for a session opens at 00:15 America/New_York after its session date and lasts
    ``data_not_ready_max_wait``, capped at ``interval * data_not_ready_max_retries``; the
    runner retries at ``data_not_ready_interval`` while that still fits the window and
    otherwise waits for the next 00:15 window.
    """

    data_not_ready_interval: timedelta = DEFAULT_DATA_NOT_READY_INTERVAL
    data_not_ready_max_retries: int = DEFAULT_DATA_NOT_READY_MAX_RETRIES
    data_not_ready_max_wait: timedelta = DEFAULT_DATA_NOT_READY_MAX_WAIT
    wait_for_data_not_ready: bool = True

    @property
    def data_not_ready_interval_seconds(self) -> float:
        return self.data_not_ready_interval.total_seconds()

    @property
    def data_not_ready_max_wait_seconds(self) -> float:
        return self.data_not_ready_max_wait.total_seconds()


@dataclass(frozen=True)
class Selection:
    """What the user wants: markets x intervals over a history range."""

    markets: frozenset[Market]
    intervals: frozenset[Interval] = frozenset({Interval.D1})
    history_start: date | None = None  # None = provider max
    history_end: date | None = None


@dataclass(frozen=True)
class ProviderConfig:
    name: str
    enabled: bool = True
    role: str = "primary"  # primary | fallback | audit
    options: Mapping[str, object] = field(default_factory=dict)  # secrets resolved from env
    quota_overrides: Mapping[str, float] = field(default_factory=dict)
    # ``quota: {override: true}`` -- allow raising (not just tightening) the listed limits.
    quota_override: bool = False
    # option -> names of the ``${ENV_VAR}`` it referenced in config.yaml (for error messages).
    env_refs: Mapping[str, tuple[str, ...]] = field(default_factory=dict)


@dataclass(frozen=True)
class NodeConfig:
    name: str
    kind: str = "local"  # local | remote
    url: str | None = None
    markets: frozenset[Market] = frozenset()


RETAINABLE_LAYERS = ("raw",)  # canonical / ref are never pruned by retention (#127)


@dataclass(frozen=True)
class RetentionRule:
    """Keep the most recent ``keep_years`` calendar years (UTC year of ``now``) of a layer.

    ``provider`` / ``market`` / ``interval`` narrow the rule; ``None`` matches all.
    """

    layer: str
    keep_years: int
    provider: str | None = None
    market: str | None = None
    interval: str | None = None

    def matches(self, dims: Mapping[str, str]) -> bool:
        return all(
            want is None or dims.get(dim) == want
            for dim, want in (("provider", self.provider), ("market", self.market), ("interval", self.interval))
        )

    def describe(self) -> str:
        scope = ", ".join(f"{k}={v}" for k, v in (("provider", self.provider), ("market", self.market), ("interval", self.interval)) if v)
        return f"{self.layer} keep {self.keep_years} year(s)" + (f" [{scope}]" if scope else "")


@dataclass(frozen=True)
class WebhookConfig:
    """One ``notify.webhooks`` entry. ``secret`` is resolved from ``secret_env`` and never printed."""

    url: str
    secret_env: str | None = None
    secret: str | None = None  # resolved value; never logged, never written to disk
    timeout_seconds: float = 10.0
    max_attempts: int = 3
    backoff_seconds: float = 2.0
    max_backoff_seconds: float = 30.0

@dataclass(frozen=True)
class NotifyConfig:
    """``notify:`` section: completion webhooks and the overall delivery budget."""

    webhooks: tuple[WebhookConfig, ...] = ()
    total_timeout_seconds: float = 60.0


def webhook_url_hash(url: str) -> str:
    """Stable, non-reversible identifier for a webhook URL (first 12 hex of SHA-256)."""
    return hashlib.sha256(url.encode("utf-8")).hexdigest()[:12]


@dataclass(frozen=True)
class Settings:
    selection: Selection
    providers: Mapping[str, ProviderConfig]
    storage_backend: str = "parquet_duckdb"
    storage_path: str = "./data"
    postgres_dsn: str | None = None
    postgres_mode: str = "native"
    postgres_write: bool = False
    postgres_schema: str | None = None
    postgres_quota: str = "sqlite"  # sqlite | postgres
    default_adjustment: Adjustment = Adjustment.SPLIT
    us_hourly_alignment: HourlyAlignment = HourlyAlignment.SESSION_OPEN
    include_extended_hours: bool = False
    nodes: tuple[NodeConfig, ...] = (NodeConfig(name="local"),)
    # ``storage.retention`` rules (#127); empty = retention off (nothing is ever pruned).
    retention: tuple[RetentionRule, ...] = ()
    # Explicit symbols per market (InstrumentMaster-based universes come later).
    universe: Mapping[Market, tuple[str, ...]] = field(default_factory=dict)
    reconcile: Mapping[str, object] = field(default_factory=dict)  # raw ``reconcile:`` section
    schedule: Mapping[str, object] = field(default_factory=dict)  # raw ``schedule:`` section
    retry: RetryConfig = field(default_factory=RetryConfig)  # ``retry:`` section (#227)
    # Path of the dotenv file that was actually loaded, if any, and how it was chosen.
    env_file: str | None = None
    env_file_source: str | None = None  # --env-file | OPENBARS_ENV_FILE | config.env_file | ./.env
    notify: NotifyConfig = field(default_factory=NotifyConfig)  # ``notify:`` section

    def secret_values(self, min_length: int = 8) -> tuple[str, ...]:
        """Resolved credential values (for output scrubbing only; never log them)."""
        values = {
            v
            for p in self.providers.values()
            for k, v in p.options.items()
            if isinstance(v, str) and len(v) >= min_length and is_secret_key(k)
        }
        if isinstance(self.postgres_dsn, str) and len(self.postgres_dsn) >= min_length:
            values.add(self.postgres_dsn)
        for hook in self.notify.webhooks:
            if isinstance(hook.secret, str) and len(hook.secret) >= min_length:
                values.add(hook.secret)
        return tuple(sorted(values))


_SECRET_KEY_PARTS = ("key", "secret", "token", "password", "dsn")


def is_secret_key(name: str) -> bool:
    lowered = name.lower()
    return any(part in lowered for part in _SECRET_KEY_PARTS)
