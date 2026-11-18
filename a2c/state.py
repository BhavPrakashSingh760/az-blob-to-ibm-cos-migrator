"""SQLite checkpoint store: per-blob migration state, safe for resume and concurrent workers."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

# Blob statuses
PENDING = "pending"
IN_PROGRESS = "in_progress"
COPIED = "copied"            # uploaded AND verified
SKIPPED = "skipped"          # already present at destination and verified
FAILED = "failed"            # transfer error (retryable)
VERIFY_FAILED = "verify_failed"  # uploaded but integrity check failed (retryable)
MISSING = "missing"          # verify-only: expected destination object absent

# Verification statuses
V_NONE = "not_verified"
V_OK = "verified"
V_FAILED = "failed"
V_MISSING = "missing"

DONE_STATUSES = (COPIED, SKIPPED)
RETRYABLE_STATUSES = (FAILED, VERIFY_FAILED, MISSING)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS blobs (
    name TEXT PRIMARY KEY,
    dest_key TEXT NOT NULL,
    source_size INTEGER NOT NULL,
    content_type TEXT,
    last_modified TEXT,
    etag TEXT,
    blob_type TEXT,
    metadata_json TEXT,
    headers_json TEXT,
    source_md5 TEXT,
    dest_size INTEGER,
    dest_etag TEXT,
    sha256_source TEXT,
    sha256_dest TEXT,
    md5_hex TEXT,
    bytes_transferred INTEGER DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    verification TEXT NOT NULL DEFAULT 'not_verified',
    retry_count INTEGER NOT NULL DEFAULT 0,
    duration_seconds REAL DEFAULT 0,
    error TEXT,
    updated_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_blobs_status ON blobs(status);
CREATE TABLE IF NOT EXISTS runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT, finished_at TEXT, mode TEXT, duration_seconds REAL
);
"""


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


@dataclass
class BlobInfo:
    """Source blob facts captured at discovery time."""
    name: str
    size: int
    content_type: Optional[str]
    last_modified: str
    etag: str
    blob_type: str
    metadata: Dict[str, str]
    content_md5: Optional[str]  # hex, from Azure properties when available
    http_headers: Dict[str, str] = field(default_factory=dict)  # cache_control, content_encoding, ...


class StateStore:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._db = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=NORMAL")
        self._db.executescript(_SCHEMA)

    def close(self) -> None:
        with self._lock:
            self._db.close()

    # ---- discovery -------------------------------------------------------
    def upsert_discovered(self, blobs: Iterable[BlobInfo], dest_key_fn) -> None:
        """Record discovered blobs. If a blob changed at the source since last run,
        any earlier 'done' state is invalidated so it is re-evaluated."""
        with self._lock:
            self._db.execute("BEGIN")
            try:
                for b in blobs:
                    row = self._db.execute(
                        "SELECT etag, source_size, status FROM blobs WHERE name=?", (b.name,)
                    ).fetchone()
                    meta = json.dumps(b.metadata, sort_keys=True)
                    hdrs = json.dumps(b.http_headers, sort_keys=True)
                    if row is None:
                        self._db.execute(
                            "INSERT INTO blobs(name,dest_key,source_size,content_type,last_modified,etag,"
                            "blob_type,metadata_json,headers_json,source_md5,updated_at) "
                            "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                            (b.name, dest_key_fn(b.name), b.size, b.content_type, b.last_modified,
                             b.etag, b.blob_type, meta, hdrs, b.content_md5, _now()),
                        )
                        continue
                    changed = row["etag"] != b.etag or row["source_size"] != b.size
                    # A crash mid-transfer leaves in_progress behind: treat as pending again.
                    reset = changed or row["status"] == IN_PROGRESS
                    self._db.execute(
                        "UPDATE blobs SET dest_key=?, source_size=?, content_type=?, last_modified=?, etag=?,"
                        "blob_type=?, metadata_json=?, headers_json=?, source_md5=?, updated_at=?"
                        + (", status='pending', verification='not_verified', sha256_source=NULL,"
                           " sha256_dest=NULL, md5_hex=NULL, dest_size=NULL, dest_etag=NULL, error=NULL"
                           if reset else "")
                        + " WHERE name=?",
                        (dest_key_fn(b.name), b.size, b.content_type, b.last_modified, b.etag,
                         b.blob_type, meta, hdrs, b.content_md5, _now(), b.name),
                    )
                self._db.execute("COMMIT")
            except BaseException:
                self._db.execute("ROLLBACK")
                raise

    # ---- per-blob updates ------------------------------------------------
    def update(self, name: str, **fields: Any) -> None:
        if not fields:
            return
        fields["updated_at"] = _now()
        cols = ", ".join(f"{k}=?" for k in fields)
        with self._lock:
            self._db.execute(f"UPDATE blobs SET {cols} WHERE name=?", (*fields.values(), name))

    def increment_retry(self, name: str) -> None:
        with self._lock:
            self._db.execute("UPDATE blobs SET retry_count=retry_count+1 WHERE name=?", (name,))

    # ---- queries ---------------------------------------------------------
    def get(self, name: str) -> Optional[sqlite3.Row]:
        with self._lock:
            return self._db.execute("SELECT * FROM blobs WHERE name=?", (name,)).fetchone()

    def names_by_status(self, statuses: Iterable[str]) -> List[str]:
        sts = list(statuses)
        q = ",".join("?" * len(sts))
        with self._lock:
            rows = self._db.execute(
                f"SELECT name FROM blobs WHERE status IN ({q}) ORDER BY source_size DESC, name", sts
            ).fetchall()
        return [r["name"] for r in rows]

    def all_rows(self) -> List[sqlite3.Row]:
        with self._lock:
            return self._db.execute("SELECT * FROM blobs ORDER BY name").fetchall()

    def reset_for_retry(self, statuses: Iterable[str], only: Optional[set] = None) -> List[str]:
        names = [n for n in self.names_by_status(statuses) if only is None or n in only]
        with self._lock:
            for n in names:
                self._db.execute(
                    "UPDATE blobs SET status='pending', error=NULL, updated_at=? WHERE name=?",
                    (_now(), n),
                )
        return names

    # ---- runs ------------------------------------------------------------
    def start_run(self, mode: str) -> int:
        with self._lock:
            cur = self._db.execute("INSERT INTO runs(started_at, mode) VALUES(?,?)", (_now(), mode))
            return int(cur.lastrowid)

    def finish_run(self, run_id: int, duration: float) -> None:
        with self._lock:
            self._db.execute("UPDATE runs SET finished_at=?, duration_seconds=? WHERE id=?",
                             (_now(), duration, run_id))

    def total_run_duration(self) -> float:
        with self._lock:
            row = self._db.execute("SELECT COALESCE(SUM(duration_seconds),0) AS d FROM runs").fetchone()
        return float(row["d"])
