"""`openbars` CLI: ``init``, ``plan`` (dry run), ``run``, ``status``, ``verify``, ``config``, ``shadow``, ``serve``,
and storage maintenance (``usage``, ``compact``, ``retention``, ``backup``; see ``cli/storage.py``).

``plan`` never writes jobs unless ``--submit`` is given; ``run`` plans, submits and executes
until the queue is idle. Everything printed passes through a scrubber that masks configured
credential values. ``plan`` / ``run`` serve every market in ``markets`` (us, crypto, cn, hk); ``verify``
is a read-only report over the stored bars of every configured market, each on its own calendar
and ``policy_version``.
"""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from openbars import __version__
from openbars.cli.wiring import (
    ProviderFactory,
    build_providers,
    check_ready,
    data_dir,
    effective_policies,
    ingest_crypto_listings,
    make_sink,
    skipped_providers,
)
from openbars.config.display import format_settings
from openbars.config.loader import load_settings
from openbars.config.schema import Settings
from openbars.core.errors import ConfigError
from openbars.orchestrator.jobs import JobState
from openbars.orchestrator.lock import SchedulerLock, SchedulerLocked, scheduler_lock_path
from openbars.orchestrator.planner import Budget, DefaultPlanner, Plan, RawStoreCoverage
from openbars.orchestrator.runner import DEFAULT_LEASE_TTL, LocalOrchestrator
from openbars.storage.compat_write import AmbiguousInstrumentError
from openbars.storage.errors import StorageError
from openbars.storage.state import SqliteStateStore

COMMANDS = ("init", "plan", "run", "backfill", "verify", "status", "config", "shadow", "serve",
            "usage", "compact", "retention", "backup", "jobs")
EXIT_OK, EXIT_ERROR, EXIT_USAGE, EXIT_BUDGET = 0, 1, 2, 3
LIST_LIMIT = 50
DEFAULT_CONFIG = "./config.yaml"


class _Out:
    """stdout/stderr writer that masks credential values."""

    def __init__(self, secrets: tuple[str, ...] = ()) -> None:
        self.secrets = secrets

    def _scrub(self, text: str) -> str:
        for secret in self.secrets:
            text = text.replace(secret, "***")
        return text

    def line(self, text: str = "") -> None:
        print(self._scrub(text))

    def err(self, text: str) -> None:
        print(self._scrub(text), file=sys.stderr)


def _fmt_duration(delta: timedelta) -> str:
    seconds = int(delta.total_seconds())
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m"
    return f"{seconds / 3600:.1f}h"


def _iso_date(text: str) -> date:
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a YYYY-MM-DD date: {text!r}") from None


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="openbars",
        description="OpenBars (pre-alpha): free, multi-market, multi-source OHLCV bars reconciled into one canonical dataset (daily 1d, hourly 1h)",
    )
    parser.add_argument("--version", action="version", version=f"openbars {__version__}")
    parser.add_argument("--config", default=None, help="config file (default: ./config.yaml when present, otherwise OPENBARS_HOME/config/config.yaml)")
    parser.add_argument("--data", default=None, help="storage directory (overrides storage.path)")
    parser.add_argument(
        "--env-file",
        default=None,
        help="dotenv file with provider keys (overrides OPENBARS_ENV_FILE and config env_file)",
    )
    sub = parser.add_subparsers(dest="command")

    def common(p: argparse.ArgumentParser) -> None:
        # Accept the global options after the subcommand too, without overriding them.
        p.add_argument("--config", default=argparse.SUPPRESS, help=argparse.SUPPRESS)
        p.add_argument("--data", default=argparse.SUPPRESS, help=argparse.SUPPRESS)
        p.add_argument("--env-file", default=argparse.SUPPRESS, help=argparse.SUPPRESS)

    init = sub.add_parser("init", help="interactive setup wizard (never overwrites existing files)")
    init.add_argument("directory", nargs="?", default=".", help="target directory (default .)")
    init.add_argument("--yes", "-y", action="store_true", help="copy the templates without prompting")

    verify = sub.add_parser("verify", help="coverage and cross-source agreement report over stored bars, per configured market (us, crypto, cn, hk)")
    common(verify)
    verify.add_argument("--start", type=_iso_date, default=None, help="first session (default: history.start or oldest stored)")
    verify.add_argument("--end", type=_iso_date, default=None, help="last session (default: latest ready session of each market)")
    verify.add_argument("--recent", type=int, default=20, help="also report the last N sessions (0 = off, default 20)")
    verify.add_argument("--json", default=None, metavar="PATH", help="also write the report as JSON under the data dir (several markets: {\"markets\": {name: report}})")

    plan = sub.add_parser("plan", help="show daily and hourly jobs and the request budget (dry run)")
    common(plan)
    plan.add_argument("--submit", action="store_true", help="write the planned jobs to the state db")
    plan.add_argument("--accept-budget", action="store_true", help="accept a large non-daily request budget")

    for name, help_text in (
        ("run", "plan, submit and execute jobs until idle"),
        ("backfill", "alias of run"),
    ):
        run = sub.add_parser(name, help=help_text)
        common(run)
        run.add_argument("--max-jobs", type=int, default=None, help="stop after claiming N jobs")
        run.add_argument("--workers", type=int, default=1, help="worker threads (default 1)")
        run.add_argument("--accept-budget", action="store_true", help="accept a large non-daily request budget")
        run.add_argument(
            "--no-wait-data-not-ready", "--no-wait", dest="no_wait_data_not_ready",
            action="store_true",
            help=(
                "do not wait for same-night data_not_ready retries (run --until-idle "
                "returns and releases the scheduler lock immediately)"
            ),
        )
        run.add_argument("--lease-ttl", type=float, default=DEFAULT_LEASE_TTL.total_seconds(), help=argparse.SUPPRESS)

    status = sub.add_parser("status", help="job counts, dead jobs and raw coverage per interval")
    common(status)
    status.add_argument(
        "--json",
        action="store_true",
        help="print the run completion status document (_status/latest.json) and exit",
    )

    show = sub.add_parser("config", help="print the effective settings; secret values are redacted")
    common(show)

    export_pg = sub.add_parser("export-postgres", help="export canonical Parquet bars to the generic reference PostgreSQL table (optional extra, reference implementation)")
    export_pg.add_argument("--source", required=True, help="canonical Parquet directory")
    export_pg.add_argument("--dsn", required=True, help="target PostgreSQL DSN")
    export_pg.add_argument("--table", default="openbars_bars",
                           help="existing target table name (default: openbars_bars; the generic reference layout only)")
    window = export_pg.add_mutually_exclusive_group()
    window.add_argument("--since", type=_iso_date, help="first session date, inclusive")
    window.add_argument("--days", type=int, help="calendar days ending on latest source session (inclusive)")
    export_pg.add_argument("--apply", action="store_true", help="write rows; default is dry-run")

    shadow = sub.add_parser(
        "shadow",
        help="read-only compare of local canonical bars to a research-daily-v2 HTTP API",
    )
    common(shadow)
    shadow.add_argument("--symbols-file", required=True, help="text file of symbols, one per line (required; no default universe)")
    shadow.add_argument("--start", type=_iso_date, required=True, help="first session (inclusive)")
    shadow.add_argument("--end", type=_iso_date, required=True, help="last session (inclusive)")
    shadow.add_argument("--output", required=True, help="directory for the redacted report (json + txt); not a repo path")
    shadow.add_argument("--backend-url", default="http://127.0.0.1:8000", help="read-only backend base URL")
    shadow.add_argument("--policy-version", default="research-daily-v2", help="backend policy version")
    shadow.add_argument("--fetch", action="store_true", help="fetch the listed symbols through QuotaGate before comparing")

    # Keep serve registration out of this module so market worktrees can rebase with less conflict.
    from openbars.cli.serve import register as register_serve

    register_serve(sub, common)
    from openbars.cli.storage import register as register_storage

    register_storage(sub, common)
    from openbars.cli.jobs import register as register_jobs

    register_jobs(sub, common)
    return parser


def main(
    argv: list[str] | None = None,
    *,
    provider_factory: ProviderFactory | None = None,
    clock: Callable[[], datetime] | None = None,
    env: Mapping[str, str] | None = None,
) -> int:
    """CLI entry point. ``provider_factory``/``clock``/``env`` are injection points for tests."""
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "serve":
        # Reject a non-loopback --host before loading config, so the command fails closed
        # unless the caller opted in with --allow-non-loopback.
        from openbars.cli.serve import check_bind_host

        message = check_bind_host(
            getattr(args, "host", "127.0.0.1"),
            allow_non_loopback=bool(getattr(args, "allow_non_loopback", False)),
        )
        if message:
            print(f"error: {message}", file=sys.stderr)
            return EXIT_USAGE
    if args.command is None:
        parser.print_help()
        return EXIT_OK
    if args.command == "export-postgres":
        if args.days is not None and args.days < 1:
            print("error: --days must be at least 1", file=sys.stderr)
            return EXIT_USAGE
        try:
            from openbars.export_postgres import run as run_export
        except ImportError:
            print("error: export-postgres requires the optional dependency; install with `pip install 'openbars[postgres-export]'`.", file=sys.stderr)
            return EXIT_USAGE
        return run_export(args, _Out())
    if args.command == "init":
        from openbars.cli.init import init_project

        if args.config is not None:
            print("error: init takes a directory argument; --config is not used", file=sys.stderr)
            return EXIT_USAGE
        return init_project(args.directory, _Out(), exit_usage=EXIT_USAGE, yes=args.yes)

    out = _Out()
    try:
        process_env = os.environ if env is None else env
        explicit_config = args.config is not None
        home_config = False
        if explicit_config:
            config_path = args.config
        elif Path(DEFAULT_CONFIG).is_file():
            config_path = DEFAULT_CONFIG
        elif getattr(args, "env_file", None) is None:
            configured_home = process_env.get("OPENBARS_HOME")
            if configured_home is None:
                openbars_home = Path(process_env.get("HOME", str(Path.home()))) / ".openbars"
            elif configured_home == "~":
                openbars_home = Path(process_env.get("HOME", str(Path.home())))
            elif configured_home.startswith("~/"):
                openbars_home = Path(process_env.get("HOME", str(Path.home()))) / configured_home[2:]
            else:
                openbars_home = Path(configured_home)
            config_path = openbars_home / "config" / "config.yaml"
            home_config = True
        else:
            config_path = DEFAULT_CONFIG
        default_storage_path = str(openbars_home / "data") if home_config else "./data"
        settings = load_settings(
            config_path,
            env=env,
            env_file=getattr(args, "env_file", None),
            default_storage_path=default_storage_path,
        )
        args.config = str(config_path)
        out = _Out(settings.secret_values())
        factory = provider_factory or build_providers
        now = clock or (lambda: datetime.now(UTC))
        if args.command == "config":
            return _show_config(args, settings, out)
        if args.command == "shadow":
            return _shadow(args, settings, out, factory, now)
        if args.command == "status":
            return _status(args, settings, out)
        if args.command == "verify":
            return _verify(args, settings, out, now)
        if args.command == "plan":
            return _plan(args, settings, out, factory, now)
        if args.command == "serve":
            from openbars.cli.serve import run_serve

            return run_serve(args, settings, out)
        if args.command == "jobs":
            from openbars.cli.jobs import run_jobs

            return run_jobs(args, settings, out, now)
        if args.command in ("usage", "compact", "retention", "backup"):
            from openbars.cli.storage import run_storage

            return run_storage(args, settings, out, now)
        return _run(args, settings, out, factory, now)
    except ConfigError as exc:
        out.err(f"error: {exc}")
        return EXIT_USAGE
    except AmbiguousInstrumentError as exc:
        out.err(f"error: {exc.format_report()}")
        return EXIT_ERROR
    except StorageError as exc:
        out.err(f"error: {exc}")
        return EXIT_ERROR
    except SchedulerLocked as exc:
        out.err(f"error: {exc}")
        return EXIT_ERROR
    except ImportError as exc:
        out.err(f"error: {exc}")
        return EXIT_USAGE


# --- shared -------------------------------------------------------------------------------


def _open_backend(settings: Settings, path: Path, *, write: bool | None = None) -> Any:
    from openbars.storage.factory import open_configured_backend

    return open_configured_backend(settings, data_dir=path, write=write)


def _job_state(backend: Any, db: Path):
    """Prefer the backend's own state store (Postgres native lives in PG; others in SQLite)."""
    state = getattr(backend, "state", None)
    return state if state is not None else SqliteStateStore(db)


def _crypto_master(settings: Settings, backend: Any) -> Any:
    """The pair master for planning: only when crypto is selected and it already holds pairs
    (otherwise the planner keeps its symbol heuristic). Read-only."""
    from openbars.core.models import Market

    if Market.CRYPTO not in settings.selection.markets:
        return None
    master = backend.instruments
    listing = getattr(master, "mappings", None)
    if not callable(listing):
        return None
    return master if any(m.instrument_id.startswith("crypto:") for m in listing()) else None


def _ingest_pairs(settings: Settings, providers: Mapping[str, Any], backend: Any, now: datetime,
                  notes: list[str], out: _Out) -> None:  # fmt: skip
    """Write paths only (``run``, ``plan --submit``): list + ingest crypto pairs before planning."""
    summary = ingest_crypto_listings(
        backend, providers, as_of=now.date(), notes=notes, markets=settings.selection.markets
    )
    if summary:
        out.line(summary)


def _make_plan(settings: Settings, providers: Mapping[str, Any], backend: Any, now: datetime,
               master: Any = None) -> Plan:  # fmt: skip
    planner = DefaultPlanner(
        policies=effective_policies(settings, providers), instruments=master,
        hourly_alignment=settings.us_hourly_alignment,
        include_extended_hours=settings.include_extended_hours,
    )
    return planner.plan(
        settings.selection,
        RawStoreCoverage(backend.raw, state=backend.state),
        now=now,
        universe=settings.universe,
        providers=providers,
    )


def _print_plan(out: _Out, plan: Plan, state: SqliteStateStore | None, extra_notes: list[str]) -> int:
    new = len(plan) if state is None else sum(1 for job in plan.jobs if state.load_job(job.job_id) is None)
    already = len(plan) - new + plan.already_queued
    out.line(f"plan: {len(plan) + plan.already_queued} jobs ({new} new, {already} already queued)")
    out.line("freshness tiers are separate from coverage: provisional != final; coverage is not a completeness guarantee")
    for (provider, kind), count in plan.counts().items():
        out.line(f"  {provider:<10} {kind:<9} {count}")
    for interval in sorted({job.interval.value for job in plan.jobs}):
        out.line(f"  interval {interval}: {sum(job.interval.value == interval for job in plan.jobs)} jobs")
    out.line("budget (estimated requests, lower-bound duration from quota):")
    if not plan.budget.providers:
        out.line("  none")
    for name, b in plan.budget.providers.items():
        out.line(f"  {name:<10} {b.requests} requests in {b.jobs} jobs, >= {_fmt_duration(b.min_duration)}")
    if plan.budget.providers:
        out.line(f"  total      {plan.budget.total_requests} requests, >= {_fmt_duration(plan.budget.min_duration)}")
    for note in [*extra_notes, *(n.message for n in plan.notes)]:
        out.line(f"note: {note}")
    return new


def _budget_blocked(budget: Budget, accepted: bool, out: _Out) -> bool:
    if budget.requires_acceptance() and not accepted:
        out.err(
            "error: non-daily intervals need a large request budget "
            f"(>= {_fmt_duration(budget.min_duration)}); re-run with --accept-budget to proceed"
        )
        return True
    return False


# --- plan ---------------------------------------------------------------------------------


def _plan(args: argparse.Namespace, settings: Settings, out: _Out, factory: ProviderFactory,
          clock: Callable[[], datetime]) -> int:  # fmt: skip
    root = data_dir(settings, args.data)
    providers = factory(settings, None)
    notes = skipped_providers(settings, providers)
    check_ready(settings, providers, strict=False)
    # Dry-run stays read-only even if config has write: true; --submit / run honor the flag.
    backend = _open_backend(settings, root, write=False if not args.submit else None)
    db = root / "state.db"
    if not args.submit:  # dry run: read-only apart from creating empty storage folders
        # Parquet: if no state file exists yet, treat every job as new. Postgres already has a store.
        state = (
            _job_state(backend, db)
            if db.exists() or settings.storage_backend == "postgres"
            else None
        )
        plan = _make_plan(settings, providers, backend, clock(), _crypto_master(settings, backend))
        _print_plan(out, plan, state, notes)
        out.line("dry run: nothing written (use --submit to queue these jobs)")
        return EXIT_OK
    state = _job_state(backend, db)
    with SchedulerLock(scheduler_lock_path(db)):  # singleton: do not plan under a running scheduler
        now = clock()
        _ingest_pairs(settings, providers, backend, now, notes, out)
        plan = _make_plan(settings, providers, backend, now, _crypto_master(settings, backend))
        _print_plan(out, plan, state, notes)
        if _budget_blocked(plan.budget, args.accept_budget, out):
            return EXIT_BUDGET
        out.line(f"submitted {state.submit_jobs(plan.jobs)} new jobs")
    return EXIT_OK


# --- run ----------------------------------------------------------------------------------


def _run(args: argparse.Namespace, settings: Settings, out: _Out, factory: ProviderFactory,
         clock: Callable[[], datetime]) -> int:  # fmt: skip
    from openbars.orchestrator.nodes import DEFAULT_FEEDS, LocalNode
    from openbars.quota.postgres import open_configured_quota_gate
    from openbars.status.run_status import RunStatusRecorder

    started_at = clock()
    recorder = RunStatusRecorder(
        started_at=started_at, storage_backend=settings.storage_backend, command=args.command
    )
    root = data_dir(settings, args.data)
    plan: Plan | None = None
    report: Any = None
    attempts_before: dict[str, int] = {}
    state: Any = None
    aborted: str | None = None
    # Start the guarded region here: provider construction, check_ready, backend / state /
    # quota initialisation and planning can all fail before a job ever runs. Every one of
    # those paths still writes the completion document (and sends its webhooks); the
    # exception is re-raised afterwards, so ``run`` keeps exactly its previous exit code.
    try:
        # The gate needs the providers' policies; build once without it to read them.
        probe = factory(settings, None)
        check_ready(settings, probe, strict=True)  # before anything is written
        root.mkdir(parents=True, exist_ok=True)
        backend = _open_backend(settings, root)
        state = _job_state(backend, root / "state.db")
        policies = effective_policies(settings, probe)
        gate = open_configured_quota_gate(settings, data_dir=root, policies=policies)
        providers = factory(settings, gate)
        notes = skipped_providers(settings, providers)

        from openbars.core.models import Interval, Market

        if Market.US in settings.selection.markets and Interval.H1 in settings.selection.intervals:
            out.line("note: US 1h bars are stored raw; hourly canonical reconciliation is not available yet")

        node = LocalNode(
            providers,
            store=state,
            raw=backend.raw,
            sink=make_sink(backend, providers, tally=recorder),
            gate=gate,
            feeds={**DEFAULT_FEEDS, **{n: str(c.options["feed"]) for n, c in settings.providers.items() if c.options.get("feed")}},
            hourly_alignment=settings.us_hourly_alignment.value,
            include_extended_hours=settings.include_extended_hours,
            clock=clock,
            redact=out._scrub,
            tally=recorder,
        )
        orch = LocalOrchestrator(
            state,
            node,
            policies=policies,
            workers=max(1, args.workers),
            lease_ttl=timedelta(seconds=args.lease_ttl),
            lock_path=scheduler_lock_path(root / "state.db"),
            clock=clock,
            redact=out._scrub,
            retry=settings.retry,
            wait_for_data_not_ready=(
                settings.retry.wait_for_data_not_ready
                and not getattr(args, "no_wait_data_not_ready", False)
            ),
        )
        with orch:
            now = clock()
            _ingest_pairs(settings, providers, backend, now, notes, out)
            plan = _make_plan(settings, providers, backend, now, _crypto_master(settings, backend))
            _print_plan(out, plan, state, notes)
            attempts_before = _job_attempts(state, plan)
            if _budget_blocked(plan.budget, args.accept_budget, out):
                return EXIT_BUDGET
            added = orch.submit(plan.jobs)
            out.line(f"submitted {added} new jobs")
            report = orch.run(until_idle=True, max_jobs=args.max_jobs)
        out.line(
            f"run: claimed {report.claimed}, done {report.done}, failed {report.failed}, "
            f"dead {report.dead}, requests {report.requests}; waiting {report.waiting}"
        )
        if report.open_circuits:
            out.line(f"circuit open: {', '.join(report.open_circuits)}")
        if report.dead:
            seen: set[str] = set()
            for job in state.list_jobs():
                err = job.last_error or ""
                if job.state is not JobState.DEAD or "pass a numeric instrument_id" not in err or err in seen:
                    continue
                seen.add(err)
                out.err(f"error: {err}")
        return EXIT_OK
    except BaseException as exc:  # noqa: BLE001 - re-raised; only the status write is added
        aborted = type(exc).__name__
        raise
    finally:
        _write_run_status(
            settings=settings, root=root, out=out, recorder=recorder, plan=plan,
            report=report, state=state, attempts_before=attempts_before, clock=clock,
            aborted=aborted,
        )  # fmt: skip


def _job_attempts(state: Any, plan: Plan) -> dict[str, int]:
    """Attempt counter of every planned job before this run executes (to spot new failures)."""
    out: dict[str, int] = {}
    for job in plan.jobs:
        row = state.load_job(job.job_id)
        out[job.job_id] = 0 if row is None else int(getattr(row, "attempts", 0) or 0)
    return out


def _write_run_status(*, settings: Settings, root: Path, out: _Out, recorder: Any, plan: Plan | None,
                      report: Any, state: Any, attempts_before: Mapping[str, int],
                      clock: Callable[[], datetime], aborted: str | None = None) -> None:  # fmt: skip
    """Write the completion status file and deliver webhooks; never changes ``run``'s exit code."""
    from openbars.status.run_status import signature_payload, write_run_status
    from openbars.status.webhook import deliver_all, describe_results

    try:
        planned = 0 if plan is None else len(plan.jobs)
        jobs = {"planned": planned, "succeeded": 0, "failed": 0, "skipped": planned}
        if report is not None:
            jobs["succeeded"] = int(report.done)
            jobs["failed"] = int(report.failed) + int(report.dead)
            jobs["skipped"] = max(0, planned - int(report.claimed))
        if plan is not None and state is not None:
            for job in plan.jobs:
                row = state.load_job(job.job_id)
                if row is None or row.state not in (JobState.DEAD, JobState.FAILED):
                    continue
                if int(getattr(row, "attempts", 0) or 0) <= attempts_before.get(job.job_id, 0):
                    continue  # already failed in an earlier run; not this run's outcome
                recorder.mark_job_failed(job.market, job.interval, job.window.end, job.provider)
        error = None if jobs["failed"] == 0 else f"{jobs['failed']} job(s) did not complete"
        document = recorder.document(finished_at=clock(), jobs=jobs, error=error)
        if aborted is not None:  # the run raised before it could finish
            document["outcome"] = "failed"
            document["error"] = f"run aborted ({aborted})"
        _body, paths = write_run_status(root, document)
        out.line(
            f"status: {document['outcome']} (run {document['run_id']}); "
            f"wrote {paths[0].relative_to(root).as_posix()} and {paths[1].relative_to(root).as_posix()}"
        )
    except Exception as exc:  # noqa: BLE001 - a status file must never fail a run
        out.err(f"warning: could not write run status ({type(exc).__name__}); data is unaffected")
        return

    if not settings.notify.webhooks:
        return
    try:
        results = deliver_all(
            signature_payload(document),
            settings.notify.webhooks,
            total_timeout_seconds=settings.notify.total_timeout_seconds,
            redact=out._scrub,
        )
        document["notifications"] = [result.as_dict() for result in results]
        from openbars.status.run_status import write_status_copies

        write_status_copies(root, document)
        for line in describe_results(results):
            out.line(line)
    except Exception as exc:  # noqa: BLE001 - notification problems never fail a run
        out.err(f"warning: run status notification failed ({type(exc).__name__}); data is unaffected")


# --- status -------------------------------------------------------------------------------


def _status(args: argparse.Namespace, settings: Settings, out: _Out) -> int:
    if getattr(args, "json", False):
        return _status_json(args, settings, out)
    root = data_dir(settings, args.data)
    db = root / "state.db"
    if settings.storage_backend == "postgres":
        backend = _open_backend(settings, root, write=False)
        state = _job_state(backend, db)
    elif not db.exists():
        state = None
        out.line(f"no state database at {db} (nothing planned yet)")
        out.line("configured providers: " + (", ".join(sorted(settings.providers)) or "(none)"))
    else:
        state = SqliteStateStore(db)

    out.line("raw coverage (observed bar dates; not a completeness guarantee):")
    out.line("freshness: provisional != final; available_at is separate from quality flags")
    if settings.storage_backend == "postgres":
        raw = backend.raw  # read-only; one bounded aggregate per provider/market/interval (#146)
    else:
        from types import SimpleNamespace
        from openbars.storage.parquet_duckdb import ParquetRawStore, check_parquet_versions

        raw = ParquetRawStore(SimpleNamespace(root=root, check_versions=check_parquet_versions))
    summary = getattr(raw, "coverage_summary", None)
    if summary is None:
        out.line("  coverage summary not available for this backend")
    else:
        from openbars.storage.errors import CoverageTimeout

        for provider in sorted(settings.providers):
            for market in sorted(settings.selection.markets, key=lambda item: item.value):
                for interval in sorted(settings.selection.intervals, key=lambda item: item.value):
                    try:
                        first, last, sessions, rows = summary(provider, market, interval)
                    except CoverageTimeout as exc:
                        out.line(f"  {provider} {market.value}/{interval.value}: unavailable ({exc})")
                        continue
                    coverage = f"{first}..{last} ({rows} bars, {sessions} sessions)" if rows else "none"
                    out.line(f"  {provider} {market.value}/{interval.value}: {coverage}")
    if state is None:
        return EXIT_OK
    counts = state.count_jobs()
    total = sum(counts.values())
    out.line(f"jobs: {total} total")
    out.line("  " + "  ".join(f"{s.value}={counts[s]}" for s in JobState))
    jobs = state.list_jobs()
    by_provider: dict[str, dict[str, int]] = {}
    for job in jobs:
        by_provider.setdefault(job.provider, {}).setdefault(job.state.value, 0)
        by_provider[job.provider][job.state.value] += 1
    for provider in sorted(by_provider):
        detail = " ".join(f"{k}={v}" for k, v in sorted(by_provider[provider].items()))
        out.line(f"  {provider}: {detail}")

    def show(title: str, selected: list[Any]) -> None:
        if not selected:
            return
        out.line(f"{title} ({len(selected)}):")
        for job in selected[:LIST_LIMIT]:
            extra = f" retry_at={job.retry_at.isoformat()}" if job.state is JobState.FAILED and job.retry_at else ""
            out.line(
                f"  {job.job_id} {job.provider} {job.market.value}/{job.interval.value} "
                f"{job.window.start}..{job.window.end} attempts={job.attempts}{extra} "
                f"error={job.last_error or '-'}"
            )
        if len(selected) > LIST_LIMIT:
            out.line(f"  ... {len(selected) - LIST_LIMIT} more")

    show("dead jobs", [j for j in jobs if j.state is JobState.DEAD])
    show("failed jobs waiting for retry", [j for j in jobs if j.state is JobState.FAILED])
    in_progress = [c for c in state.list_checkpoints() if c.cursor is not None]
    out.line(f"checkpoints: {len(in_progress)} in progress")
    for cp in in_progress[:LIST_LIMIT]:
        out.line(f"  {cp.job_id} cursor={cp.cursor}")
    out.line("circuits: tracked in the running process only (none persisted)")
    return EXIT_OK


def _status_json(args: argparse.Namespace, settings: Settings, out: _Out) -> int:
    """``status --json``: the last run completion document, exactly as written (#219)."""
    from openbars.status.run_status import latest_status_path

    root = data_dir(settings, args.data)
    path = latest_status_path(root)
    if not path.is_file():
        out.err(f"error: no run status at {path}; run `openbars run` first")
        return EXIT_ERROR
    out.line(path.read_text(encoding="utf-8").rstrip("\n"))
    return EXIT_OK


# --- config --------------------------------------------------------------------------------


def _show_config(args: argparse.Namespace, settings: Settings, out: _Out) -> int:
    out.line(format_settings(settings, config_path=args.config).rstrip())
    return EXIT_OK


def _shadow(args: argparse.Namespace, settings: Settings, out: _Out, factory: ProviderFactory,
            clock) -> int:  # fmt: skip
    from openbars.cli.shadow import read_symbols_file, run_shadow
    from openbars.core.models import DateRange

    if args.end < args.start:
        out.err("error: --end is before --start")
        return EXIT_USAGE
    try:
        symbols = read_symbols_file(args.symbols_file)
        code, _report, lines = run_shadow(
            settings=settings,
            symbols=symbols,
            window=DateRange(args.start, args.end),
            output=Path(args.output),
            backend_url=args.backend_url,
            policy_version=args.policy_version,
            fetch=bool(args.fetch),
            data=args.data,
            factory=factory,
            clock=clock,
        )
    except ConfigError as exc:
        out.err(f"error: {exc}")
        return EXIT_USAGE
    for line in lines:
        out.line(line)
    return code




# --- verify -------------------------------------------------------------------------------



def _verify(args: argparse.Namespace, settings: Settings, out: _Out, clock: Callable[[], datetime]) -> int:
    import json

    from openbars.calendars import CALENDAR_NAMES, calendar_for_market
    from openbars.core.models import DateRange, Market
    from openbars.orchestrator.planner import latest_ready_session
    from openbars.orchestrator.verify import (
        Tolerances,
        build_aliases,
        format_report,
        load_canonical,
        load_raw_bars,
        market_notes,
        stored_session_range,
        verify,
    )
    from openbars.reconcile.crypto import policy_version_for_market

    markets = [m for m in Market if m in settings.selection.markets]
    if not markets:
        out.err("error: verify needs at least one market in markets (us, crypto, cn, hk)")
        return EXIT_USAGE
    if args.recent < 0:
        out.err("error: --recent must be >= 0")
        return EXIT_USAGE
    root = data_dir(settings, args.data)
    if not root.is_dir():
        out.err(f"error: no data directory at {root}; run `openbars run` first")
        return EXIT_ERROR
    json_path = None
    if args.json:
        json_path = (root / args.json).resolve()  # relative paths live under the data dir
        if not json_path.is_relative_to(root.resolve()):
            out.err("error: --json must point inside the data directory")
            return EXIT_USAGE

    tolerances = Tolerances.from_settings(settings)
    backend = _open_backend(settings, root, write=False)
    sel = settings.selection
    now = clock()
    blocks: list[tuple[Market, list[str], dict[str, Any]]] = []
    skipped: dict[str, str] = {}
    for market in markets:
        calendar = calendar_for_market(market)
        policy = policy_version_for_market(market)
        ready = latest_ready_session(now, market)
        bounds = [d for d in (sel.history_end, ready) if d is not None]
        end = args.end or (min(bounds) if bounds else None)
        start = args.start or sel.history_start
        probe = DateRange(start or date(1970, 1, 1), end or now.date())
        stored = stored_session_range(backend, market, probe)
        if stored is None:
            skipped[market.value] = "no stored bars for the requested window"
            continue
        window = DateRange(start or stored.start, end or stored.end)
        if window.end < window.start:
            out.err(f"error: empty window {window.start}..{window.end}")
            return EXIT_USAGE

        raw = load_raw_bars(backend, market, window)
        canonical = load_canonical(backend, market, window)
        notes = list(market_notes(market))
        symbols = settings.universe.get(market, ())
        if symbols:
            universe = list(symbols)
        else:
            master = backend.instruments.instruments()
            universe = [i.instrument_id for i in master if i.market is market]
            if not universe:
                universe = sorted({b.key for b in raw} | {c.key for c in canonical})
                notes.append("no universe configured or registered: using every symbol found in the store")
        aliases = build_aliases(
            backend.instruments, [*universe, *(b.key for b in raw), *(c.key for c in canonical)],
            on=window.end, market=market,
        )  # fmt: skip
        report = verify(
            raw, canonical, calendar=calendar, window=window, universe=universe,
            tolerances=tolerances, aliases=aliases, recent_sessions=args.recent or None,
            policy_version=policy,
        )  # fmt: skip
        header = f"== market {market.value}: calendar {CALENDAR_NAMES[market]}, policy {policy} =="
        lines = [header, *format_report(report)]
        visible_canonical = [row for row in canonical if row.policy_version == policy]
        latest_day = max((row.session_date for row in visible_canonical), default=None)
        latest_rows = [row for row in visible_canonical if row.session_date == latest_day]
        tier_counts: dict[str, int] = {}
        for row in latest_rows:
            tier_counts[row.freshness] = tier_counts.get(row.freshness, 0) + 1
        available = [row.available_at for row in latest_rows if row.available_at is not None]
        freshness_summary = {
            "session": latest_day.isoformat() if latest_day else None,
            "tiers": dict(sorted(tier_counts.items())),
            "available_at": max(available).isoformat() if available else None,
        }
        lines.append(
            "freshness: " + (
                f"latest visible session {freshness_summary['session']}; "
                f"tiers {', '.join(f'{k}={v}' for k, v in freshness_summary['tiers'].items()) or 'unknown'}; "
                f"available_at {freshness_summary['available_at'] or 'unknown'}"
                if latest_day else "no canonical rows (unknown)"
            )
        )
        lines.append("coverage: observed cells only; not a completeness guarantee; provisional != final")
        lines.extend(f"note: {n}" for n in notes)
        payload = report.to_dict()
        payload["market"] = market.value
        payload["calendar"] = CALENDAR_NAMES[market]
        payload["notes"] = [*payload["notes"], *notes]
        payload["freshness"] = freshness_summary
        blocks.append((market, lines, payload))

    if not blocks:
        out.err(f"error: no stored bars in {root} for the requested window; run `openbars run` first")
        return EXIT_ERROR
    for _, lines, _payload in blocks:
        for line in lines:
            out.line(line)
    for name, reason in skipped.items():
        out.line(f"note: market {name}: {reason}; skipped (run `openbars run` first)")
    if json_path is not None:
        json_path.parent.mkdir(parents=True, exist_ok=True)
        if len(markets) == 1:
            document: dict[str, Any] = blocks[0][2]  # single market: the plain report object
        else:
            document = {"markets": {m.value: payload for m, _lines, payload in blocks}}
            if skipped:
                document["skipped"] = skipped
        json_path.write_text(out._scrub(json.dumps(document, indent=2, sort_keys=True)) + "\n", encoding="utf-8")
        out.line(f"wrote {json_path}")
    return EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main())
