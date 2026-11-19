"""Tests for the real multipart upload path and the resilient Azure reader, using fake clients."""

import base64
import hashlib
import os
import threading

import pytest
from ibm_botocore.exceptions import ClientError, ConnectionClosedError

from a2c.azure_source import ResilientBlobReader
from a2c.config import MIB, CosConfig, TransferConfig
from a2c.cos_destination import CosDestination, is_transient_cos
from a2c.errors import IntegrityError, TransientError
from a2c.retry import Cancelled
from a2c.state import BlobInfo


class FakeS3:
    def __init__(self):
        self.parts, self.objects, self.aborted, self.completed = {}, {}, [], []
        self.put_calls = self.upload_part_calls = 0
        self.fail_part_once = set()
        self.bad_etag = False
        self.lock = threading.Lock()

    def put_object(self, Bucket, Key, Body, ContentMD5, **kw):
        assert base64.b64decode(ContentMD5) == hashlib.md5(Body).digest()
        self.put_calls += 1
        self.objects[Key] = Body
        return {"ETag": f'"{hashlib.md5(Body).hexdigest()}"'}

    def create_multipart_upload(self, Bucket, Key, **kw):
        assert kw["Metadata"]["a2c-source-etag"]
        return {"UploadId": "U1"}

    def upload_part(self, Bucket, Key, UploadId, PartNumber, Body, ContentMD5):
        with self.lock:
            self.upload_part_calls += 1
            if PartNumber in self.fail_part_once:
                self.fail_part_once.discard(PartNumber)
                raise ConnectionClosedError(endpoint_url="x")
        assert base64.b64decode(ContentMD5) == hashlib.md5(Body).digest()
        self.parts[PartNumber] = Body
        etag = "deadbeef" if self.bad_etag else hashlib.md5(Body).hexdigest()
        return {"ETag": f'"{etag}"'}

    def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):
        nums = [p["PartNumber"] for p in MultipartUpload["Parts"]]
        assert nums == sorted(nums) == list(range(1, len(nums) + 1))
        self.objects[Key] = b"".join(self.parts[n] for n in nums)
        self.completed.append(Key)
        return {"ETag": '"composite-%d"' % len(nums)}

    def abort_multipart_upload(self, Bucket, Key, UploadId):
        self.aborted.append(Key)


class ListReader:
    def __init__(self, data):
        self.data, self.pos = data, 0

    @property
    def remaining(self):
        return len(self.data) - self.pos

    def read(self, n):
        out = self.data[self.pos:self.pos + n]
        self.pos += len(out)
        return out


def mk_dest(fake, part_mb=5, conc=2):
    d = CosDestination.__new__(CosDestination)
    d.cfg = CosConfig("https://x", "bkt", "k" * 10, "i" * 10)
    d.transfer = TransferConfig(part_size_mb=part_mb, part_concurrency=conc, max_retries=2,
                                backoff_base_seconds=0.001, backoff_max_seconds=0.002)
    d.stop = threading.Event()
    d._client = fake
    return d


def info(data):
    return BlobInfo("n", len(data), "application/x-test", "t", "etag1", "BlockBlob", {"m": "v"}, None, {})


def test_small_blob_uses_put_object():
    f = FakeS3()
    data = os.urandom(1000)
    r = mk_dest(f).upload_stream("k", info(data), {}, ListReader(data))
    assert f.put_calls == 1 and f.objects["k"] == data
    assert r.sha256 == hashlib.sha256(data).hexdigest()


def test_large_blob_multipart_integrity_and_order():
    f = FakeS3()
    data = os.urandom(12 * MIB + 123)
    r = mk_dest(f).upload_stream("k", info(data), {}, ListReader(data))
    assert f.objects["k"] == data and r.parts == 3
    assert r.sha256 == hashlib.sha256(data).hexdigest() and r.md5 == hashlib.md5(data).hexdigest()
    assert not f.aborted


def test_multipart_part_retry_on_transient_error():
    f = FakeS3()
    f.fail_part_once = {2}
    data = os.urandom(11 * MIB)
    mk_dest(f).upload_stream("k", info(data), {}, ListReader(data))
    assert f.objects["k"] == data and f.upload_part_calls == 4  # 3 parts + 1 retry


def test_multipart_bad_part_etag_aborts_upload():
    f = FakeS3()
    f.bad_etag = True
    data = os.urandom(11 * MIB)
    with pytest.raises(IntegrityError):
        mk_dest(f).upload_stream("k", info(data), {}, ListReader(data))
    assert f.aborted == ["k"] and not f.completed


def test_multipart_cancel_aborts_upload():
    f = FakeS3()
    d = mk_dest(f)
    orig_create = f.create_multipart_upload

    def create_then_stop(**kw):  # Ctrl+C arrives right after the multipart upload is created
        r = orig_create(**kw)
        d.stop.set()
        return r

    f.create_multipart_upload = create_then_stop
    data = os.urandom(11 * MIB)
    with pytest.raises(Cancelled):
        d.upload_stream("k", info(data), {}, ListReader(data))
    assert f.aborted == ["k"] and not f.completed


def test_transient_classification():
    assert is_transient_cos(ConnectionClosedError(endpoint_url="x"))
    assert is_transient_cos(ClientError({"Error": {"Code": "SlowDown"}, "ResponseMetadata": {"HTTPStatusCode": 503}}, "Op"))
    assert not is_transient_cos(ClientError({"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}}, "Op"))


# ---------------------------------------------------------------- Azure reader
class FlakyStream:
    def __init__(self, data, fail_after):
        self.data, self.pos, self.fail_after = data, 0, fail_after

    def read(self, n):
        if self.fail_after is not None and self.pos >= self.fail_after:
            raise ConnectionError("reset")
        end = min(self.pos + n, len(self.data))
        if self.fail_after is not None:
            end = min(end, self.fail_after)
        out = self.data[self.pos:end]
        self.pos = end
        return out


def test_resilient_reader_resumes_at_offset_without_corruption():
    data = os.urandom(5000)
    opens = []

    def open_stream(offset):
        opens.append(offset)
        # first stream dies after 1234 bytes; later streams are healthy
        s = FlakyStream(data[offset:], 1234 if len(opens) == 1 else None)
        return s

    r = ResilientBlobReader(open_stream, len(data), max_retries=3, backoff_base=0.001, backoff_max=0.002,
                            stop=threading.Event())
    out = r.read(2000) + r.read(10_000)
    assert out == data and r.remaining == 0
    assert opens == [0, 1234]


def test_resilient_reader_gives_up_after_max_retries():
    r = ResilientBlobReader(lambda off: FlakyStream(b"x" * 100, 0), 100, max_retries=1,
                            backoff_base=0.001, backoff_max=0.002, stop=threading.Event())
    with pytest.raises(ConnectionError):
        r.read(10)


def test_resilient_reader_detects_early_eof():
    class Empty:
        def read(self, n):
            return b""
    r = ResilientBlobReader(lambda off: Empty(), 100, max_retries=0, backoff_base=0.001,
                            backoff_max=0.002, stop=threading.Event())
    with pytest.raises(TransientError):
        r.read(10)


def test_list_objects_paginates_and_applies_key_prefix():
    import datetime

    class ListS3:
        def __init__(self):
            self.calls = []

        def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None, **kw):
            self.calls.append((Prefix, ContinuationToken))
            ts = datetime.datetime(2026, 11, 18, 9, 0, 0)
            if ContinuationToken is None:
                return {"Contents": [{"Key": Prefix + "b", "Size": 2, "ETag": '"e2"', "LastModified": ts}],
                        "IsTruncated": True, "NextContinuationToken": "T1"}
            return {"Contents": [{"Key": Prefix + "a", "Size": 1, "ETag": '"e1"', "LastModified": ts,
                                  "StorageClass": "STANDARD"}], "IsTruncated": False}

    f = ListS3()
    d = mk_dest(f)
    d.cfg.key_prefix = "root/"
    objs = d.list_objects(["live/"])
    assert [o["key"] for o in objs] == ["root/live/a", "root/live/b"]  # sorted, key_prefix + folder applied
    assert [o["size"] for o in objs] == [1, 2]
    assert objs[0]["etag"] == "e1" and objs[0]["last_modified"] == "2026-11-18T09:00:00Z"
    assert f.calls == [("root/live/", None), ("root/live/", "T1")]


def _download_env(tmp_path, monkeypatch, objects, sha_override=None):
    import hashlib as _h
    from types import SimpleNamespace
    from a2c import cli
    from a2c.state import StateStore

    class DL:
        def __init__(self, *a, **k):
            pass

        def check_bucket(self):
            pass

        def list_objects(self, prefixes=None):
            return sorted((dict(key=k, size=len(v), etag="", last_modified="", storage_class="")
                           for k, v in objects.items() if any(k.startswith("p/" + x) for x in prefixes)),
                          key=lambda o: o["key"])

        def sha256_of_object(self, key, size, on_retry=None, sink=None):
            data = objects[key]
            if sink:
                sink(data)
            return sha_override or _h.sha256(data).hexdigest()

    monkeypatch.setattr(cli, "CosDestination", DL)
    cfg = SimpleNamespace(cos=SimpleNamespace(key_prefix="p/", bucket="b"), state_db=tmp_path / "s.db",
                          transfer=SimpleNamespace(workers=2))
    return cli, cfg, StateStore(cfg.state_db)


def test_download_folder_verifies_and_never_overwrites(tmp_path, monkeypatch):
    from types import SimpleNamespace
    objs = {"p/a/x.gz": b"hello", "p/a/y.gz": b"", "p/b/z.gz": b"zzz"}
    cli, cfg, st = _download_env(tmp_path, monkeypatch, objs)
    st.close()
    out = tmp_path / "out"
    args = SimpleNamespace(download=["a/"], to=str(out), overwrite=False)
    assert cli._download(cfg, args) == 0
    assert (out / "a" / "x.gz").read_bytes() == b"hello" and (out / "a" / "y.gz").read_bytes() == b""
    assert not (out / "b").exists() and not list(out.rglob("*.part"))
    (out / "a" / "x.gz").write_bytes(b"mine")
    assert cli._download(cfg, args) == 0  # existing files are skipped, not replaced
    assert (out / "a" / "x.gz").read_bytes() == b"mine"


def test_download_sha_mismatch_with_checkpoint_removes_partial(tmp_path, monkeypatch):
    from types import SimpleNamespace
    objs = {"p/a/x.gz": b"hello"}
    cli, cfg, st = _download_env(tmp_path, monkeypatch, objs)
    st.upsert_discovered([BlobInfo("a/x.gz", 5, None, "t", "e", "BlockBlob", {}, None, {})], lambda n: "p/" + n)
    st.update("a/x.gz", status="copied", verification="verified", sha256_source="0" * 64)
    st.close()
    out = tmp_path / "out"
    args = SimpleNamespace(download=["a/x.gz"], to=str(out), overwrite=False)
    assert cli._download(cfg, args) == 1
    assert not (out / "a" / "x.gz").exists() and not list(out.rglob("*.part"))
