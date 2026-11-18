"""Migration engine: discovery, dry-run, execute, retry-failed and verify-only."""

from __future__ import annotations

import hashlib
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .azure_source import AzureSource, is_transient_azure
from .config import MIB, Config
from .cos_destination import META_SOURCE_ETAG, CosDestination, is_transient_cos
from .errors import (DestinationExistsError, IntegrityError, SourceChangedError, TransientError)
from .logging_setup import log_event
from .retry import Cancelled, retry_call
from .state import (COPIED, DONE_STATUSES, FAILED, IN_PROGRESS, MISSING, PENDING, RETRYABLE_STATUSES,
                    SKIPPED, V_FAILED, V_MISSING, V_NONE, V_OK, VERIFY_FAILED, BlobInfo, StateStore)

log = logging.getLogger(__name__)

BLOB_LEVEL_RETRIES = 2  # outer safety net; every SDK call already retries internally


def _transient(exc: BaseException) -> bool:
    return is_transient_azure(exc) or is_transient_cos(exc)


@dataclass
class DryRunItem:
    name: str
    dest_key: str
    source_size: int
    dest_size: Optional[int]
    action: str  # would_upload | exists_same_size_will_verify | exists_size_mismatch | already_migrated


@dataclass
class DiscoverySummary:
    names: List[str] = field(default_factory=list)
    total_blobs: int = 0
    total_bytes: int = 0
    by_type: Dict[str, int] = field(default_factory=dict)


class MigrationEngine:
    def __init__(self, cfg: Config, source: AzureSource, dest: CosDestination,
                 state: StateStore, stop: threading.Event):
        self.cfg, self.source, self.dest, self.state, self.stop = cfg, source, dest, state, stop
        self.discovered: DiscoverySummary = DiscoverySummary()

    # ------------------------------------------------------------------ keys
    def dest_key(self, blob_name: str) -> str:
        return f"{self.cfg.cos.key_prefix}{blob_name}"

    # ------------------------------------------------------------- discovery
    def discover(self) -> DiscoverySummary:
        log.info("Discovering blobs in %s/%s (folders=%s) ...", self.cfg.azure.storage_account,
                 self.cfg.azure.container, self.cfg.azure.prefixes or "ALL")
        blobs: List[BlobInfo] = []
        summary = DiscoverySummary()
        for b in self.source.list_blobs():
            if self.stop.is_set():
                raise Cancelled()
            blobs.append(b)
            summary.total_bytes += b.size
            summary.by_type[b.blob_type] = summary.by_type.get(b.blob_type, 0) + 1
            if len(blobs) % 5000 == 0:
                log.info("  ... %d blobs discovered", len(blobs))
        keys = [self.dest_key(b.name) for b in blobs]
        if len(set(keys)) != len(keys):
            raise TransientError("Duplicate destination keys detected after applying key_prefix")
        self.state.upsert_discovered(blobs, self.dest_key)
        summary.names = [b.name for b in blobs]
        summary.total_blobs = len(blobs)
        self.discovered = summary
        log.info("Discovered %d blobs, %.2f MiB total (types: %s)", summary.total_blobs,
                 summary.total_bytes / MIB, summary.by_type)
        for pfx, n in getattr(self.source, "prefix_counts", {}).items():
            log.info("  folder %-60s %d blob(s)", pfx, n)
        return summary

    # --------------------------------------------------------------- dry-run
    def dry_run(self) -> List[DryRunItem]:
        """Report what would happen. Reads from Azure listing and HEADs COS; writes nothing anywhere."""
        items: List[DryRunItem] = []
        rows = {r["name"]: r for r in self.state.all_rows()}

        def _one(name: str) -> DryRunItem:
            row = rows[name]
            head = self.dest.head(row["dest_key"])
            if head is None:
                action = "would_upload"
            elif head.size != row["source_size"]:
                action = "exists_size_mismatch"
            elif row["status"] in DONE_STATUSES:
                action = "already_migrated"
            else:
                action = "exists_same_size_will_verify"
            return DryRunItem(name, row["dest_key"], row["source_size"], head.size if head else None, action)

        with ThreadPoolExecutor(max_workers=self.cfg.transfer.workers * 2) as pool:
            futs = [pool.submit(_one, n) for n in self.discovered.names]
            for f in as_completed(futs):
                items.append(f.result())
                if self.stop.is_set():
                    raise Cancelled()
        items.sort(key=lambda i: i.name)
        return items

    # --------------------------------------------------------------- execute
    def run(self, names: List[str]) -> None:
        """Copy the given blobs with the configured concurrency."""
        total = len(names)
        log.info("Starting transfer of %d blob(s) with %d worker(s)", total, self.cfg.transfer.workers)
        done = 0
        with ThreadPoolExecutor(max_workers=self.cfg.transfer.workers, thread_name_prefix="blob") as pool:
            futs = {pool.submit(self._worker, n, False): n for n in names}
            try:
                for f in as_completed(futs):
                    done += 1
                    f.result()  # _worker never raises except for programming errors
                    if done % 25 == 0 or done == total:
                        log.info("Progress: %d/%d blobs processed", done, total)
            except BaseException:
                self.stop.set()
                raise

    def verify_only(self, names: List[str]) -> None:
        log.info("Verifying %d blob(s) (no uploads will be performed)", len(names))
        with ThreadPoolExecutor(max_workers=self.cfg.transfer.workers, thread_name_prefix="verify") as pool:
            for f in as_completed([pool.submit(self._worker, n, True) for n in names]):
                f.result()

    # -------------------------------------------------------------- per blob
    def _worker(self, name: str, verify_only: bool) -> None:
        if self.stop.is_set():
            return
        started = time.monotonic()
        row = self.state.get(name)
        key = row["dest_key"]
        prior_status = row["status"]
        if not verify_only:
            self.state.update(name, status=IN_PROGRESS, error=None)

        def on_retry(_n: int, _exc: BaseException) -> None:
            self.state.increment_retry(name)

        try:
            if verify_only:
                outcome = self._verify_one(name, prior_status, on_retry)
            else:
                outcome = retry_call(
                    lambda: self._copy_one(name, on_retry),
                    is_retryable=_transient, max_retries=min(BLOB_LEVEL_RETRIES, self.cfg.transfer.max_retries),
                    base=self.cfg.transfer.backoff_base_seconds, cap=self.cfg.transfer.backoff_max_seconds,
                    stop=self.stop, on_retry=on_retry, describe=f"blob {name}")
            fields = dict(outcome)
            fields.setdefault("error", None)
            status = fields["status"]
        except Cancelled:
            if not verify_only:
                self.state.update(name, status=PENDING, error="interrupted; will resume on next run",
                                  duration_seconds=time.monotonic() - started)
            log.warning("Interrupted while processing %s; left pending", name)
            return
        except IntegrityError as exc:
            fields = dict(status=VERIFY_FAILED, verification=V_FAILED, error=str(exc)[:1000])
            status = VERIFY_FAILED
        except (SourceChangedError, DestinationExistsError) as exc:
            fields = dict(status=FAILED, error=str(exc)[:1000])
            status = FAILED
        except Exception as exc:  # noqa: BLE001 - one bad blob must never stop the migration
            log.exception("Unexpected error for %s", name)
            fields = dict(status=FAILED, error=f"{type(exc).__name__}: {str(exc)[:900]}")
            status = FAILED

        duration = time.monotonic() - started
        fields["duration_seconds"] = round(duration, 3)
        self.state.update(name, **fields)
        final = self.state.get(name)
        lvl = logging.INFO if status in DONE_STATUSES else logging.ERROR
        log_event(log, lvl, f"blob {status}: {name}",
                  blob=name, dest_key=key, source_size=final["source_size"], dest_size=final["dest_size"],
                  status=status, verification=final["verification"], retry_count=final["retry_count"],
                  duration_s=round(duration, 3), error=final["error"])

    # ---- hashing helpers --------------------------------------------------
    def _hash_source(self, name: str, on_retry) -> str:
        row = self.state.get(name)
        reader = self.source.open_reader(name, row["etag"], row["source_size"], on_retry)
        h = hashlib.sha256()
        while reader.remaining > 0:
            if self.stop.is_set():
                raise Cancelled()
            h.update(reader.read(8 * MIB))
        return h.hexdigest()

    def _source_sha(self, name: str, on_retry) -> str:
        row = self.state.get(name)
        return row["sha256_source"] or self._hash_source(name, on_retry)

    # ---- verify-only ------------------------------------------------------
    def _verify_one(self, name: str, prior_status: str, on_retry) -> dict:
        row = self.state.get(name)
        head = self.dest.head(row["dest_key"])
        if head is None:
            return dict(status=MISSING, verification=V_MISSING, dest_size=None,
                        error="destination object missing")
        if head.size != row["source_size"]:
            return dict(status=VERIFY_FAILED, verification=V_FAILED, dest_size=head.size,
                        error=f"size mismatch: source={row['source_size']} dest={head.size}")
        src_sha = self._source_sha(name, on_retry)
        dst_sha = self.dest.sha256_of_object(row["dest_key"], head.size, on_retry)
        if src_sha != dst_sha:
            return dict(status=VERIFY_FAILED, verification=V_FAILED, dest_size=head.size,
                        sha256_source=src_sha, sha256_dest=dst_sha, dest_etag=head.etag,
                        error="SHA-256 mismatch between source and destination")
        # Preserve COPIED if we copied it; otherwise it is a verified pre-existing object.
        keep = COPIED if prior_status == COPIED else SKIPPED
        return dict(status=keep, verification=V_OK, dest_size=head.size, sha256_source=src_sha,
                    sha256_dest=dst_sha, dest_etag=head.etag)

    # ---- copy ---------------------------------------------------------------
    def _copy_one(self, name: str, on_retry) -> dict:
        row = self.state.get(name)
        key, size = row["dest_key"], row["source_size"]
        info = self._info_from_row(row)
        overwrite = self.cfg.transfer.overwrite

        head = self.dest.head(key)
        if head is not None:
            own_corrupt = (row["verification"] == V_FAILED
                           and head.metadata.get(META_SOURCE_ETAG) == info.etag)
            if head.size == size:
                src_sha = self._source_sha(name, on_retry)
                dst_sha = self.dest.sha256_of_object(key, head.size, on_retry)
                if src_sha == dst_sha:
                    log.info("Skip (identical, SHA-256 verified): %s", name)
                    return dict(status=SKIPPED, verification=V_OK, dest_size=head.size,
                                sha256_source=src_sha, sha256_dest=dst_sha, dest_etag=head.etag)
                reason = "same size but different content"
            else:
                reason = f"different size (dest={head.size}, source={size})"
            if not (overwrite or own_corrupt):
                raise DestinationExistsError(
                    f"Destination object exists with {reason}; overwrite is disabled "
                    f"(set transfer.overwrite: true to replace it)")
            log.warning("Replacing destination object %s (%s; %s)", key, reason,
                        "overwrite enabled" if overwrite else "previous unverified copy by this tool")

        reader = self.source.open_reader(name, info.etag, size, on_retry)
        up = self.dest.upload_stream(key, info, info.http_headers, reader, on_retry)

        if info.content_md5 and info.content_md5 != up.md5:
            raise IntegrityError(
                f"Source bytes MD5 {up.md5} != Azure Content-MD5 {info.content_md5}; refusing to accept")

        # Independent verification: never trust the upload response alone.
        head2 = self.dest.head(key)
        if head2 is None:
            return dict(status=MISSING, verification=V_MISSING, error="object missing after upload",
                        sha256_source=up.sha256)
        if head2.size != size:
            raise IntegrityError(f"Destination size {head2.size} != source size {size}")
        dst_sha = self.dest.sha256_of_object(key, head2.size, on_retry)
        if dst_sha != up.sha256:
            raise IntegrityError(f"SHA-256 mismatch after upload: source={up.sha256} dest={dst_sha}")
        return dict(status=COPIED, verification=V_OK, dest_size=head2.size, sha256_source=up.sha256,
                    sha256_dest=dst_sha, md5_hex=up.md5, dest_etag=head2.etag, bytes_transferred=size)

    @staticmethod
    def _info_from_row(row) -> BlobInfo:
        import json
        return BlobInfo(
            name=row["name"], size=row["source_size"], content_type=row["content_type"],
            last_modified=row["last_modified"], etag=row["etag"], blob_type=row["blob_type"],
            metadata=json.loads(row["metadata_json"] or "{}"), content_md5=row["source_md5"],
            http_headers=json.loads(row["headers_json"] or "{}"))

    def revalidate_done(self) -> int:
        """Cheap HEAD check of blobs the checkpoint says are done: if the destination object vanished
        or its size changed, send the blob back to pending so it is copied again."""
        current = set(self.discovered.names)
        done = [n for n in self.state.names_by_status(DONE_STATUSES) if n in current]
        reset = 0

        def _chk(n: str) -> bool:
            row = self.state.get(n)
            head = self.dest.head(row["dest_key"])
            return head is None or head.size != row["source_size"]

        with ThreadPoolExecutor(max_workers=self.cfg.transfer.workers * 2) as pool:
            for n, bad in zip(done, pool.map(_chk, done)):
                if bad:
                    self.state.update(n, status=PENDING, verification=V_NONE, error=None)
                    log.warning("Previously migrated object missing/changed at destination; re-queued: %s", n)
                    reset += 1
        return reset

    # --------------------------------------------------------------- selection
    def pending_names(self) -> List[str]:
        current = set(self.discovered.names)
        return [n for n in self.state.names_by_status([PENDING, IN_PROGRESS]) if n in current]

    def retryable_names(self) -> List[str]:
        return self.state.reset_for_retry(RETRYABLE_STATUSES, set(self.discovered.names))

    def all_names(self) -> List[str]:
        return list(self.discovered.names)
