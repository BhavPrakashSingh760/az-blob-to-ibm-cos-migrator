"""CSV + JSON reports generated from the checkpoint database."""

from __future__ import annotations

import csv
import json
import time
from pathlib import Path
from typing import Dict, List, Optional

from .state import (COPIED, FAILED, MISSING, PENDING, SKIPPED, V_FAILED, V_MISSING, VERIFY_FAILED,
                    StateStore)

BLOB_COLUMNS = ["blob_name", "dest_key", "source_size", "destination_size", "status", "verification",
                "checksum_sha256_source", "checksum_sha256_dest", "duration_seconds", "retry_count",
                "bytes_transferred", "content_type", "last_modified", "source_etag", "error"]


def human(n: float) -> str:
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(n) < 1024 or unit == "TiB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.2f} {unit}"
        n /= 1024
    return str(n)


def build_summary(state: StateStore, names: Optional[List[str]] = None, mode: str = "") -> Dict:
    rows = [r for r in state.all_rows() if names is None or r["name"] in names]
    by = lambda st: [r for r in rows if r["status"] == st]  # noqa: E731
    copied, skipped = by(COPIED), by(SKIPPED)
    failed, vfail, missing = by(FAILED), by(VERIFY_FAILED), by(MISSING)
    pending = by(PENDING) + by("in_progress")
    total_bytes = sum(r["source_size"] for r in rows)
    done_bytes = sum(r["source_size"] for r in copied + skipped)
    total = len(rows)
    return {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "mode": mode,
        "total_source_blobs": total,
        "total_source_bytes": total_bytes,
        "total_source_size_human": human(total_bytes),
        "successfully_copied": len(copied),
        "already_migrated_skipped": len(skipped),
        "failed_transfers": len(failed),
        "checksum_verification_failures": len(vfail),
        "missing_destination_objects": len(missing),
        "pending_not_attempted": len(pending),
        "total_transferred_bytes": sum(r["bytes_transferred"] or 0 for r in copied),
        "total_transferred_human": human(sum(r["bytes_transferred"] or 0 for r in copied)),
        "total_migration_duration_seconds": round(state.total_run_duration(), 2),
        "completion_percent_blobs": round(100.0 * (len(copied) + len(skipped)) / total, 2) if total else 100.0,
        "completion_percent_bytes": round(100.0 * done_bytes / total_bytes, 2) if total_bytes else 100.0,
        "failed_blob_names": [r["name"] for r in failed],
        "verification_failed_blob_names": [r["name"] for r in vfail],
        "missing_blob_names": [r["name"] for r in missing],
    }


def _blob_row(r) -> Dict:
    return {
        "blob_name": r["name"], "dest_key": r["dest_key"], "source_size": r["source_size"],
        "destination_size": r["dest_size"] if r["dest_size"] is not None else "",
        "status": r["status"], "verification": r["verification"],
        "checksum_sha256_source": r["sha256_source"] or "", "checksum_sha256_dest": r["sha256_dest"] or "",
        "duration_seconds": r["duration_seconds"] or 0, "retry_count": r["retry_count"],
        "bytes_transferred": r["bytes_transferred"] or 0, "content_type": r["content_type"] or "",
        "last_modified": r["last_modified"] or "", "source_etag": r["etag"] or "", "error": r["error"] or "",
    }


def write_reports(state: StateStore, out_dir: str, names: Optional[List[str]] = None,
                  mode: str = "") -> Dict[str, Path]:
    d = Path(out_dir)
    d.mkdir(parents=True, exist_ok=True)
    summary = build_summary(state, names, mode)
    rows = [r for r in state.all_rows() if names is None or r["name"] in names]
    blobs = [_blob_row(r) for r in rows]

    paths = {
        "summary_json": d / "summary.json", "summary_csv": d / "summary.csv",
        "blobs_json": d / "blobs.json", "blobs_csv": d / "blobs.csv",
        "failed_csv": d / "failed_blobs.csv",
    }
    paths["summary_json"].write_text(json.dumps({"summary": summary, "blobs": blobs}, indent=2), encoding="utf-8")
    paths["blobs_json"].write_text(json.dumps(blobs, indent=2), encoding="utf-8")
    with open(paths["summary_csv"], "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["Metric", "Value"])
        for k, v in summary.items():
            if isinstance(v, list):
                v = ";".join(v)
            w.writerow([k, v])
    for key, subset in (("blobs_csv", blobs),
                        ("failed_csv", [b for b in blobs if b["status"] in (FAILED, VERIFY_FAILED, MISSING)])):
        with open(paths[key], "w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=BLOB_COLUMNS)
            w.writeheader()
            w.writerows(subset)
    return paths


def write_dry_run_reports(items, discovery, out_dir: str) -> Dict[str, Path]:
    d = Path(out_dir)
    d.mkdir(parents=True, exist_ok=True)
    counts: Dict[str, int] = {}
    for i in items:
        counts[i.action] = counts.get(i.action, 0) + 1
    summary = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "mode": "dry-run",
        "total_source_blobs": discovery.total_blobs,
        "total_source_bytes": discovery.total_bytes,
        "total_source_size_human": human(discovery.total_bytes),
        "blob_types": discovery.by_type,
        "actions": counts,
    }
    rows = [{"blob_name": i.name, "dest_key": i.dest_key, "source_size": i.source_size,
             "destination_size": "" if i.dest_size is None else i.dest_size, "action": i.action} for i in items]
    p = {"json": d / "dry_run.json", "csv": d / "dry_run.csv"}
    p["json"].write_text(json.dumps({"summary": summary, "blobs": rows}, indent=2), encoding="utf-8")
    with open(p["csv"], "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()) if rows else ["blob_name"])
        w.writeheader()
        w.writerows(rows)
    return p


def write_destination_listing(objects: List[Dict], bucket: str, out_dir: str) -> Dict[str, Path]:
    d = Path(out_dir)
    d.mkdir(parents=True, exist_ok=True)
    total = sum(o["size"] for o in objects)
    summary = {"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "mode": "list-destination",
               "bucket": bucket, "total_objects": len(objects), "total_bytes": total,
               "total_size_human": human(total)}
    p = {"json": d / "destination_objects.json", "csv": d / "destination_objects.csv"}
    p["json"].write_text(json.dumps({"summary": summary, "objects": objects}, indent=2), encoding="utf-8")
    with open(p["csv"], "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["key", "size", "last_modified", "etag", "storage_class"])
        w.writeheader()
        w.writerows(objects)
    return p

