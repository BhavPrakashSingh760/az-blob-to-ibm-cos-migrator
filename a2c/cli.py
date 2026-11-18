"""Command-line interface."""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from typing import List, Optional

from .azure_source import AzureSource
from .config import load_config, normalize_prefixes
from .cos_destination import CosDestination
from .engine import MigrationEngine
from .errors import ConfigError, MigrationError, PreflightError
from .logging_setup import register_secrets, setup_logging
from .reports import build_summary, human, write_destination_listing, write_dry_run_reports, write_reports
from .retry import Cancelled
from .state import StateStore

log = logging.getLogger("a2c")

EXIT_OK, EXIT_INCOMPLETE, EXIT_CONFIG, EXIT_PREFLIGHT, EXIT_INTERRUPTED = 0, 1, 2, 3, 130


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        prog="azure_to_ibm_cos.py",
        description="COPY blobs from Azure Blob Storage to IBM COS (source is never modified).")
    p.add_argument("--config", required=True, help="Path to config.yaml")
    g = p.add_mutually_exclusive_group(required=True)
    g.add_argument("--dry-run", action="store_true", help="Discover blobs and compare with destination; upload nothing")
    g.add_argument("--execute", action="store_true", help="Copy all blobs not yet migrated (resumes automatically)")
    g.add_argument("--retry-failed", action="store_true", help="Retry only blobs that previously failed")
    g.add_argument("--verify-only", action="store_true", help="Verify destination objects against source; upload nothing")
    g.add_argument("--list-destination", action="store_true",
                   help="List the objects in the IBM COS bucket (read-only; needs no Azure login or checkpoint)")
    p.add_argument("--overwrite", action="store_true",
                   help="Allow replacing existing destination objects that differ (overrides config)")
    p.add_argument("--workers", type=int, help="Override transfer.workers")
    p.add_argument("--prefix", action="append", metavar="FOLDER",
                   help="Only process this folder/prefix (repeatable). Replaces azure.prefixes from the config. "
                        "'live/db1' = folder live/db1/ ; 'live/db1_*' = raw name prefix")
    return p.parse_args(argv)


def _install_signal_handlers(stop: threading.Event) -> None:
    def handler(signum, _frame):
        if stop.is_set():
            log.error("Second interrupt received; exiting immediately")
            raise SystemExit(EXIT_INTERRUPTED)
        log.warning("Signal %s received: finishing in-flight work and stopping (Ctrl+C again to force)", signum)
        stop.set()

    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)


def _print_summary(summary: dict) -> None:
    rows = [
        ("Total source blobs", summary["total_source_blobs"]),
        ("Total source data size", summary["total_source_size_human"]),
        ("Successfully copied", summary["successfully_copied"]),
        ("Already migrated / skipped", summary["already_migrated_skipped"]),
        ("Failed transfers", summary["failed_transfers"]),
        ("Checksum verification failures", summary["checksum_verification_failures"]),
        ("Missing destination objects", summary["missing_destination_objects"]),
        ("Not attempted / pending", summary["pending_not_attempted"]),
        ("Total transferred data", summary["total_transferred_human"]),
        ("Total migration duration (s)", summary["total_migration_duration_seconds"]),
        ("Completion (blobs)", f"{summary['completion_percent_blobs']}%"),
        ("Completion (bytes)", f"{summary['completion_percent_bytes']}%"),
    ]
    print("\n==================== MIGRATION SUMMARY ====================", file=sys.stderr)
    for k, v in rows:
        print(f"  {k:<34} {v}", file=sys.stderr)
    print("===========================================================", file=sys.stderr)


def _list_destination(cfg, args) -> int:
    """Read-only: list what is in the COS bucket (under cos.key_prefix; narrowed only by --prefix)."""
    folders = normalize_prefixes(args.prefix) if args.prefix else []
    stop = threading.Event()
    _install_signal_handlers(stop)
    try:
        dest = CosDestination(cfg.cos, cfg.transfer, stop)
        dest.check_bucket()
        objects = dest.list_objects(folders or None)
    except PreflightError as exc:
        print(f"\nPREFLIGHT FAILED: {exc}", file=sys.stderr)
        return EXIT_PREFLIGHT
    except Cancelled:
        return EXIT_INTERRUPTED
    paths = write_destination_listing(objects, cfg.cos.bucket, cfg.output.directory)
    total = sum(o["size"] for o in objects)
    scope = ", ".join(folders) if folders else "whole bucket"
    print(f"\nBucket '{cfg.cos.bucket}' ({scope}): {len(objects)} object(s), {human(total)}", file=sys.stderr)
    for o in objects[:50]:
        print(f"  {o['size']:>14,}  {o['last_modified']}  {o['key']}", file=sys.stderr)
    if len(objects) > 50:
        print(f"  ... {len(objects) - 50} more; see the full list in the report", file=sys.stderr)
    print(f"Reports: {paths['csv']} , {paths['json']}", file=sys.stderr)
    return EXIT_OK


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    if args.overwrite:
        cfg.transfer.overwrite = True
    if args.workers:
        cfg.transfer.workers = max(1, args.workers)
    if args.prefix:
        cfg.azure.prefixes = normalize_prefixes(args.prefix)
        if not cfg.azure.prefixes:
            print("--prefix values were empty; refusing to fall back to the whole container", file=sys.stderr)
            return EXIT_CONFIG

    register_secrets([cfg.cos.api_key, cfg.cos.service_instance_id])
    log_path = setup_logging(cfg.output.directory, cfg.output.log_level)
    if args.list_destination:
        return _list_destination(cfg, args)
    mode = ("dry-run" if args.dry_run else "execute" if args.execute
            else "retry-failed" if args.retry_failed else "verify-only")
    log.info("Starting mode=%s overwrite=%s workers=%d folders=%s log=%s", mode, cfg.transfer.overwrite,
             cfg.transfer.workers, cfg.azure.prefixes or "ALL", log_path)

    stop = threading.Event()
    _install_signal_handlers(stop)
    state = StateStore(cfg.state_db)
    source = dest = None
    run_id = None
    run_finished = False
    reports_written = False
    started = time.monotonic()
    try:
        # ---- preflight -------------------------------------------------------
        tenant = AzureSource.check_az_login(cfg.azure.subscription_id)
        source = AzureSource(cfg.azure, cfg.transfer, stop, tenant_id=tenant)
        source.check_account_resource()
        source.check_container_access()
        dest = CosDestination(cfg.cos, cfg.transfer, stop)
        dest.check_bucket()

        engine = MigrationEngine(cfg, source, dest, state, stop)
        discovery = engine.discover()

        if args.dry_run:
            items = engine.dry_run()
            paths = write_dry_run_reports(items, discovery, cfg.output.directory)
            counts: dict = {}
            for i in items:
                counts[i.action] = counts.get(i.action, 0) + 1
            print(f"\nDRY RUN: {discovery.total_blobs} blobs, {human(discovery.total_bytes)}", file=sys.stderr)
            for k, v in sorted(counts.items()):
                print(f"  {k:<32} {v}", file=sys.stderr)
            print(f"Reports: {paths['csv']} , {paths['json']}\nNothing was uploaded.", file=sys.stderr)
            return EXIT_OK

        run_id = state.start_run(mode)
        if mode == "verify-only":
            engine.verify_only(engine.all_names())
        else:
            dest.abort_stale_uploads({state.get(n)["dest_key"] for n in engine.all_names()})
            if mode == "retry-failed":
                names = engine.retryable_names()
                log.info("Retrying %d previously failed blob(s)", len(names))
            else:
                engine.revalidate_done()
                names = engine.pending_names()
            engine.run(names)

        state.finish_run(run_id, time.monotonic() - started)  # before the summary so it includes this run
        run_finished = True
        summary = build_summary(state, set(engine.all_names()), mode)
        paths = write_reports(state, cfg.output.directory, set(engine.all_names()), mode)
        reports_written = True
        _print_summary(summary)
        print(f"Reports written to {cfg.output.directory}", file=sys.stderr)
        if stop.is_set():
            return EXIT_INTERRUPTED
        bad = (summary["failed_transfers"] + summary["checksum_verification_failures"]
               + summary["missing_destination_objects"] + summary["pending_not_attempted"])
        return EXIT_OK if bad == 0 else EXIT_INCOMPLETE

    except PreflightError as exc:
        log.error("Preflight failed: %s", exc)
        print(f"\nPREFLIGHT FAILED: {exc}", file=sys.stderr)
        return EXIT_PREFLIGHT
    except Cancelled:
        log.warning("Interrupted; state saved. Re-run --execute to resume.")
        return EXIT_INTERRUPTED
    except MigrationError as exc:
        log.error("Migration error: %s", exc)
        return EXIT_INCOMPLETE
    finally:
        if run_id is not None:
            if not run_finished:
                state.finish_run(run_id, time.monotonic() - started)
            if not reports_written:  # interrupted/errored run: still leave current reports on disk
                try:
                    write_reports(state, cfg.output.directory, None, mode)
                except Exception:  # noqa: BLE001
                    log.exception("Could not write final reports")
        if source is not None:
            source.close()
        state.close()


if __name__ == "__main__":
    sys.exit(main())
