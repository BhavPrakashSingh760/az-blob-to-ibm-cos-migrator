"""Engine tests using in-memory fakes for Azure and COS (no network, no credentials)."""

import hashlib
import os
import threading
import time

import pytest

from a2c.config import MIB, AzureConfig, Config, CosConfig, OutputConfig, TransferConfig
from a2c.cos_destination import (META_SOURCE_ETAG, ObjectHead, UploadResult, choose_part_size,
                                 decode_metadata, encode_metadata, is_transient_cos)
from a2c.engine import MigrationEngine
from a2c.errors import ConfigError, IntegrityError, TransientError
from a2c.logging_setup import redact, register_secrets
from a2c.reports import build_summary, write_dry_run_reports, write_reports
from a2c.retry import Cancelled, retry_call
from a2c.state import BlobInfo, StateStore


# ----------------------------------------------------------------------- fakes
class FakeReader:
    def __init__(self, data: bytes, fail_reads: int = 0):
        self.data, self.pos, self.fail = data, 0, fail_reads

    @property
    def remaining(self):
        return len(self.data) - self.pos

    def read(self, n):
        n = min(n, self.remaining)
        out = self.data[self.pos:self.pos + n]
        self.pos += n
        return out


class FakeSource:
    def __init__(self, blobs):
        self.blobs = blobs  # name -> (bytes, BlobInfo)
        self.writes = 0

    def list_blobs(self):
        for _, (_, info) in sorted(self.blobs.items()):
            yield info

    def open_reader(self, name, etag, size, on_retry=None):
        data = self.blobs[name][0]
        assert self.blobs[name][1].etag == etag
        return FakeReader(data)


class FakeDest:
    def __init__(self):
        self.objects = {}  # key -> (bytes, metadata)
        self.corrupt_on_upload = False
        self.puts = 0
        self.fail_puts = 0

    def head(self, key):
        if key not in self.objects:
            return None
        data, meta = self.objects[key]
        return ObjectHead(len(data), hashlib.md5(data).hexdigest(), dict(meta))

    def sha256_of_object(self, key, size, on_retry=None):
        return hashlib.sha256(self.objects[key][0]).hexdigest()

    def upload_stream(self, key, info, headers, reader, on_retry=None, on_upload_id=None):
        if self.fail_puts:
            self.fail_puts -= 1
            raise TransientError("boom")
        data = reader.read(info.size) if info.size else b""
        self.puts += 1
        stored = data[:-1] + b"X" if (self.corrupt_on_upload and data) else data
        self.objects[key] = (stored, {META_SOURCE_ETAG: info.etag})
        return UploadResult(len(data), hashlib.sha256(data).hexdigest(), hashlib.md5(data).hexdigest(), "e", 1)

    def abort_stale_uploads(self, keys):
        return 0


def mk_blob(name, data, etag="e1", md5=None):
    return BlobInfo(name, len(data), "text/plain", "2024-01-01T00:00:00+00:00", etag, "BlockBlob",
                    {"k": "v"}, md5, {})


def mk_engine(tmp_path, blobs, dest=None, overwrite=False, workers=2):
    cfg = Config(
        azure=AzureConfig("sub", "rg", "acct", "cont"),
        cos=CosConfig("https://x", "bkt", "k" * 10, "i" * 10, key_prefix=""),
        transfer=TransferConfig(workers=workers, max_retries=1, backoff_base_seconds=0.001,
                                backoff_max_seconds=0.002, overwrite=overwrite),
        output=OutputConfig(str(tmp_path)))
    src = FakeSource({n: (d, mk_blob(n, d)) for n, d in blobs.items()})
    dest = dest or FakeDest()
    state = StateStore(tmp_path / "state.db")
    eng = MigrationEngine(cfg, src, dest, state, threading.Event())
    eng.discover()
    return eng, src, dest, state


DATA = {"a/b/one.txt": b"hello", "two.bin": os.urandom(1000), "empty": b""}


# ----------------------------------------------------------------------- tests
def test_full_copy_and_summary(tmp_path):
    eng, _, dest, state = mk_engine(tmp_path, DATA)
    eng.run(eng.pending_names())
    for n, d in DATA.items():
        assert dest.objects[n][0] == d
        r = state.get(n)
        assert r["status"] == "copied" and r["verification"] == "verified"
        assert r["sha256_source"] == hashlib.sha256(d).hexdigest() == r["sha256_dest"]
    s = build_summary(state)
    assert s["successfully_copied"] == 3 and s["completion_percent_blobs"] == 100.0
    paths = write_reports(state, str(tmp_path))
    assert all(p.exists() for p in paths.values())


def test_rerun_skips_already_migrated(tmp_path):
    eng, _, dest, state = mk_engine(tmp_path, DATA)
    eng.run(eng.pending_names())
    puts = dest.puts
    eng2 = MigrationEngine(eng.cfg, eng.source, dest, state, threading.Event())
    eng2.discover()
    assert eng2.revalidate_done() == 0
    assert eng2.pending_names() == []
    assert dest.puts == puts


def test_existing_identical_object_is_skipped_not_uploaded(tmp_path):
    dest = FakeDest()
    dest.objects["two.bin"] = (DATA["two.bin"], {})
    eng, _, dest, state = mk_engine(tmp_path, DATA, dest)
    eng.run(eng.pending_names())
    assert state.get("two.bin")["status"] == "skipped"
    assert state.get("two.bin")["verification"] == "verified"
    assert dest.puts == 2


def test_existing_different_object_not_overwritten_by_default(tmp_path):
    dest = FakeDest()
    dest.objects["two.bin"] = (b"someone else's data", {})
    eng, _, dest, state = mk_engine(tmp_path, DATA, dest)
    eng.run(eng.pending_names())
    assert state.get("two.bin")["status"] == "failed"
    assert "overwrite is disabled" in state.get("two.bin")["error"]
    assert dest.objects["two.bin"][0] == b"someone else's data"


def test_overwrite_mode_replaces(tmp_path):
    dest = FakeDest()
    dest.objects["two.bin"] = (b"old", {})
    eng, _, dest, state = mk_engine(tmp_path, DATA, dest, overwrite=True)
    eng.run(eng.pending_names())
    assert dest.objects["two.bin"][0] == DATA["two.bin"]
    assert state.get("two.bin")["status"] == "copied"


def test_corrupted_upload_marked_verify_failed_then_retry_fixes(tmp_path):
    dest = FakeDest()
    dest.corrupt_on_upload = True
    eng, _, dest, state = mk_engine(tmp_path, {"two.bin": DATA["two.bin"]}, dest)
    eng.run(eng.pending_names())
    r = state.get("two.bin")
    assert r["status"] == "verify_failed" and r["verification"] == "failed"
    assert build_summary(state)["checksum_verification_failures"] == 1
    # retry (our own corrupt object may be replaced even without overwrite)
    dest.corrupt_on_upload = False
    names = eng.retryable_names()
    assert names == ["two.bin"]
    eng.run(names)
    assert state.get("two.bin")["status"] == "copied"
    assert dest.objects["two.bin"][0] == DATA["two.bin"]


def test_transient_failure_retried_at_blob_level(tmp_path):
    dest = FakeDest()
    dest.fail_puts = 1
    eng, _, dest, state = mk_engine(tmp_path, {"two.bin": DATA["two.bin"]}, dest)
    eng.run(eng.pending_names())
    r = state.get("two.bin")
    assert r["status"] == "copied" and r["retry_count"] == 1


def test_persistent_failure_recorded_and_retryable(tmp_path):
    dest = FakeDest()
    dest.fail_puts = 99
    eng, _, dest, state = mk_engine(tmp_path, {"two.bin": DATA["two.bin"]}, dest)
    eng.run(eng.pending_names())
    assert state.get("two.bin")["status"] == "failed"
    assert "failed_blobs" in str(write_reports(state, str(tmp_path))["failed_csv"])
    dest.fail_puts = 0
    eng.run(eng.retryable_names())
    assert state.get("two.bin")["status"] == "copied"


def test_md5_mismatch_with_azure_content_md5_rejected(tmp_path):
    eng, src, dest, state = mk_engine(tmp_path, {"two.bin": DATA["two.bin"]})
    state.update("two.bin", source_md5="0" * 32)
    eng.run(eng.pending_names())
    assert state.get("two.bin")["status"] == "verify_failed"


def test_verify_only_detects_missing_and_corrupt(tmp_path):
    eng, _, dest, state = mk_engine(tmp_path, DATA)
    eng.run(eng.pending_names())
    del dest.objects["two.bin"]
    dest.objects["a/b/one.txt"] = (b"hellX", {})
    eng.verify_only(eng.all_names())
    assert state.get("two.bin")["status"] == "missing"
    assert state.get("a/b/one.txt")["status"] == "verify_failed"
    assert state.get("empty")["status"] == "copied"
    s = build_summary(state)
    assert s["missing_destination_objects"] == 1 and s["checksum_verification_failures"] == 1


def test_verify_only_never_uploads(tmp_path):
    eng, _, dest, state = mk_engine(tmp_path, DATA)
    eng.verify_only(eng.all_names())
    assert dest.puts == 0 and dest.objects == {}


def test_dry_run_writes_nothing(tmp_path):
    dest = FakeDest()
    dest.objects["two.bin"] = (DATA["two.bin"], {})
    eng, _, dest, _ = mk_engine(tmp_path, DATA, dest)
    items = eng.dry_run()
    actions = {i.name: i.action for i in items}
    assert actions["two.bin"] == "exists_same_size_will_verify"
    assert actions["empty"] == "would_upload"
    assert dest.puts == 0
    assert write_dry_run_reports(items, eng.discovered, str(tmp_path))["csv"].exists()


def test_source_change_invalidates_checkpoint(tmp_path):
    eng, src, dest, state = mk_engine(tmp_path, {"f": b"v1"})
    eng.run(eng.pending_names())
    assert state.get("f")["status"] == "copied"
    src.blobs["f"] = (b"v2-longer", mk_blob("f", b"v2-longer", etag="e2"))
    eng.discover()
    assert state.get("f")["status"] == "pending"


def test_interrupted_in_progress_is_resumed(tmp_path):
    eng, _, dest, state = mk_engine(tmp_path, {"f": b"abc"})
    state.update("f", status="in_progress")
    eng.discover()
    assert eng.pending_names() == ["f"]


def test_graceful_stop_leaves_pending(tmp_path):
    eng, _, dest, state = mk_engine(tmp_path, DATA)
    eng.stop.set()
    eng.run(eng.pending_names())
    assert dest.puts == 0
    assert {r["status"] for r in state.all_rows()} == {"pending"}


# --------------------------------------------------------------------- helpers
def test_retry_call_backoff_and_cancel():
    calls = {"n": 0}

    def fn():
        calls["n"] += 1
        if calls["n"] < 3:
            raise TransientError("x")
        return "ok"

    ev = threading.Event()
    assert retry_call(fn, is_retryable=lambda e: isinstance(e, TransientError), max_retries=5,
                      base=0.001, cap=0.002, stop=ev) == "ok"
    with pytest.raises(TransientError):
        retry_call(lambda: (_ for _ in ()).throw(TransientError("x")),
                   is_retryable=lambda e: True, max_retries=1, base=0.001, cap=0.002, stop=ev)
    ev.set()
    with pytest.raises(Cancelled):
        retry_call(fn, is_retryable=lambda e: True, max_retries=1, base=0.001, cap=0.002, stop=ev)


def test_part_size_respects_10000_part_limit():
    assert choose_part_size(10 * MIB, 16 * MIB) == 16 * MIB
    size = 5 * 1024 ** 4  # 5 TiB
    ps = choose_part_size(size, 16 * MIB)
    assert ps % MIB == 0 and size / ps <= 10_000


def test_metadata_roundtrip_non_ascii():
    meta = {"Name": "Zoë", "plain": "abc"}
    enc = encode_metadata(meta)
    assert all(ord(c) < 128 for v in enc.values() for c in v)
    assert decode_metadata(enc) == {"name": "Zoë", "plain": "abc"}


def test_secret_redaction():
    register_secrets(["SuperSecretKey123"])
    assert "SuperSecretKey123" not in redact("calling with SuperSecretKey123 now")
    assert "abc123" not in redact("api_key=abc123 other")


def test_config_refuses_literal_secret(tmp_path, monkeypatch):
    from a2c.config import load_config
    p = tmp_path / "c.yaml"
    p.write_text("azure: {subscription_id: s, storage_account: a, container: c}\n"
                 "cos: {endpoint_url: 'https://e', bucket: b, api_key: literal, service_instance_id_env: X}\n")
    with pytest.raises(ConfigError, match="must not be set"):
        load_config(str(p))
    p.write_text("azure: {subscription_id: s, storage_account: a, container: c}\n"
                 "cos: {endpoint_url: 'https://e', bucket: b}\n")
    monkeypatch.delenv("IBM_COS_API_KEY", raising=False)
    with pytest.raises(ConfigError, match="not found"):
        load_config(str(p))
    monkeypatch.setenv("IBM_COS_API_KEY", "k-123456")
    monkeypatch.setenv("IBM_COS_SERVICE_INSTANCE_ID", "crn-123456")
    cfg = load_config(str(p))
    assert cfg.cos.api_key == "k-123456" and "k-123456" not in repr(cfg)
