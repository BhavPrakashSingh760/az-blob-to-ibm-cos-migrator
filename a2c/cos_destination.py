"""IBM Cloud Object Storage destination (S3 API via ibm-cos-sdk, IAM API-key auth)."""

from __future__ import annotations

import base64
import hashlib
import logging
import math
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable, Dict, List, Optional
from urllib.parse import quote, unquote

import ibm_boto3
from ibm_botocore.client import Config as BotoConfig
from ibm_botocore.exceptions import (
    ClientError,
    ConnectionClosedError,
    ConnectTimeoutError,
    EndpointConnectionError,
    HTTPClientError,
    IncompleteReadError,
    ReadTimeoutError,
    ResponseStreamingError,
)
from ibm_botocore.exceptions import ConnectionError as BotoConnectionError

from .azure_source import ResilientBlobReader
from .config import MAX_PARTS, MIB, CosConfig, TransferConfig
from .errors import IntegrityError, PreflightError, TransientError
from .retry import Cancelled, retry_call
from .state import BlobInfo

log = logging.getLogger(__name__)

# Metadata keys the tool itself writes to destination objects.
META_SOURCE_ETAG = "a2c-source-etag"
META_ENCODED_KEYS = "a2c-urlencoded-keys"

_TRANSIENT_CODES = {
    "SlowDown", "RequestTimeout", "RequestTimeTooSkewed", "InternalError", "ServiceUnavailable",
    "Throttling", "ThrottlingException", "RequestLimitExceeded", "BandwidthLimitExceeded",
    "ExpiredToken", "IncompleteBody",
}
_TRANSIENT_STATUS = {408, 429, 500, 502, 503, 504}


def is_transient_cos(exc: BaseException) -> bool:
    if isinstance(exc, (EndpointConnectionError, ConnectionClosedError, ConnectTimeoutError,
                        ReadTimeoutError, IncompleteReadError, ResponseStreamingError,
                        HTTPClientError, BotoConnectionError, ConnectionError, TimeoutError,
                        TransientError)):
        return True
    if isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code", "")
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        return code in _TRANSIENT_CODES or status in _TRANSIENT_STATUS
    return False


def _b64_md5(data: bytes) -> str:
    return base64.b64encode(hashlib.md5(data).digest()).decode()  # noqa: S324 - integrity, not security


def choose_part_size(size: int, configured: int) -> int:
    """Smallest MiB-aligned part size >= configured that keeps the part count <= 10,000."""
    needed = math.ceil(size / MAX_PARTS)
    needed = math.ceil(needed / MIB) * MIB
    return max(configured, needed)


def encode_metadata(meta: Dict[str, str]) -> Dict[str, str]:
    """S3 user metadata must be ASCII. Percent-encode non-ASCII values and record which keys."""
    out: Dict[str, str] = {}
    encoded: List[str] = []
    for k, v in meta.items():
        key = k.lower()
        if all(ord(c) < 128 and c.isprintable() for c in v):
            out[key] = v
        else:
            out[key] = quote(v, safe="")
            encoded.append(key)
    if encoded:
        out[META_ENCODED_KEYS] = ",".join(encoded)
    return out


def decode_metadata(meta: Dict[str, str]) -> Dict[str, str]:
    encoded = set(filter(None, (meta.get(META_ENCODED_KEYS) or "").split(",")))
    return {k: (unquote(v) if k in encoded else v) for k, v in meta.items() if k != META_ENCODED_KEYS}


@dataclass
class UploadResult:
    size: int
    sha256: str
    md5: str
    dest_etag: str
    parts: int


@dataclass
class ObjectHead:
    size: int
    etag: str
    metadata: Dict[str, str]


class CosDestination:
    def __init__(self, cfg: CosConfig, transfer: TransferConfig, stop: threading.Event):
        self.cfg, self.transfer, self.stop = cfg, transfer, stop
        self._client = ibm_boto3.client(
            "s3",
            ibm_api_key_id=cfg.api_key,
            ibm_service_instance_id=cfg.service_instance_id,
            ibm_auth_endpoint=cfg.auth_endpoint,
            config=BotoConfig(
                signature_version="oauth",
                retries={"max_attempts": 0},  # retries are handled by retry_call (single policy)
                connect_timeout=15, read_timeout=120,
                max_pool_connections=max(10, transfer.workers * (transfer.part_concurrency + 2)),
            ),
            endpoint_url=cfg.endpoint_url,
        )

    # ---- helpers ---------------------------------------------------------
    def _call(self, fn: Callable[[], object], describe: str, on_retry=None):
        return retry_call(
            fn, is_retryable=is_transient_cos, max_retries=self.transfer.max_retries,
            base=self.transfer.backoff_base_seconds, cap=self.transfer.backoff_max_seconds,
            stop=self.stop, on_retry=on_retry, describe=describe)

    # ---- preflight -------------------------------------------------------
    def check_bucket(self) -> None:
        try:
            self._call(lambda: self._client.head_bucket(Bucket=self.cfg.bucket), "head_bucket")
            # Prove read/list access too (also validates the IAM token + instance id).
            self._call(lambda: self._client.list_objects_v2(Bucket=self.cfg.bucket, MaxKeys=1), "list_objects")
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if status == 404 or code in ("NoSuchBucket", "404"):
                raise PreflightError(f"Destination bucket '{self.cfg.bucket}' does not exist at "
                                     f"{self.cfg.endpoint_url} (check bucket name and endpoint region)") from exc
            if status in (401, 403) or code in ("AccessDenied", "InvalidAccessKeyId", "InvalidToken"):
                raise PreflightError("IBM COS rejected the credentials or the bucket is not accessible "
                                     f"(HTTP {status}, {code}). Check API key, service instance ID and "
                                     "IAM role (Writer or higher).") from exc
            raise PreflightError(f"IBM COS bucket check failed: HTTP {status} {code}") from exc
        except Exception as exc:  # noqa: BLE001
            raise PreflightError(f"IBM COS bucket check failed: {type(exc).__name__}: {exc}") from exc
        log.info("IBM COS bucket '%s' accessible at %s", self.cfg.bucket, self.cfg.endpoint_url)

    def list_objects(self, prefixes: Optional[List[str]] = None) -> List[Dict]:
        """Read-only listing of the bucket (under key_prefix and any given folder prefixes).

        Returns dicts with key, size, etag, last_modified, storage_class. Uses only ListObjectsV2.
        """
        found: Dict[str, Dict] = {}
        for folder in (prefixes or [""]):
            kwargs = {"Bucket": self.cfg.bucket, "Prefix": f"{self.cfg.key_prefix}{folder}"}
            while True:
                r = self._call(lambda: self._client.list_objects_v2(**kwargs), "list_objects")
                for o in r.get("Contents", []):
                    found[o["Key"]] = {
                        "key": o["Key"], "size": int(o["Size"]), "etag": str(o.get("ETag", "")).strip('"'),
                        "last_modified": o["LastModified"].strftime("%Y-%m-%dT%H:%M:%SZ")
                        if hasattr(o.get("LastModified"), "strftime") else str(o.get("LastModified", "")),
                        "storage_class": o.get("StorageClass", ""),
                    }
                if not r.get("IsTruncated"):
                    break
                kwargs["ContinuationToken"] = r["NextContinuationToken"]
        return sorted(found.values(), key=lambda x: x["key"])

    # ---- object queries --------------------------------------------------
    def head(self, key: str) -> Optional[ObjectHead]:
        def _do():
            try:
                r = self._client.head_object(Bucket=self.cfg.bucket, Key=key)
            except ClientError as exc:
                if exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 404 or \
                        exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
                    return None
                raise
            return ObjectHead(size=int(r["ContentLength"]), etag=str(r.get("ETag", "")).strip('"'),
                              metadata=dict(r.get("Metadata") or {}))
        return self._call(_do, f"head {key}")

    def sha256_of_object(self, key: str, size: int, on_retry=None, sink=None) -> str:
        """Stream the destination object back and hash it. Resumes with Range GETs on errors.
        If sink is given, each chunk is passed to it exactly once, in order (used by downloads)."""
        h = hashlib.sha256()
        pos = 0

        def _open(offset: int):
            kw = {"Bucket": self.cfg.bucket, "Key": key}
            if offset:
                kw["Range"] = f"bytes={offset}-"
            return self._client.get_object(**kw)["Body"]

        class _Body:
            def __init__(s):
                s.stream = None

            def read(s, n: int) -> bytes:
                if s.stream is None:
                    s.stream = _open(pos)
                try:
                    return s.stream.read(n)
                except BaseException:
                    s.stream = None
                    raise

        body = _Body()
        if size == 0:
            _open(0).close()
            return h.hexdigest()
        while pos < size:
            chunk = self._call(lambda: body.read(min(8 * MIB, size - pos)), f"read-back {key}", on_retry)
            if not chunk:
                raise TransientError(f"Destination stream ended early at {pos}/{size} for {key}")
            h.update(chunk)
            if sink is not None:
                sink(chunk)
            pos += len(chunk)
        return h.hexdigest()

    # ---- upload ----------------------------------------------------------
    def _put_args(self, key: str, info: BlobInfo, headers: Dict[str, str]) -> dict:
        meta = encode_metadata(info.metadata)
        meta[META_SOURCE_ETAG] = info.etag
        args = {"Bucket": self.cfg.bucket, "Key": key, "Metadata": meta,
                "ContentType": info.content_type or "application/octet-stream"}
        mapping = {"cache_control": "CacheControl", "content_disposition": "ContentDisposition",
                   "content_encoding": "ContentEncoding", "content_language": "ContentLanguage"}
        for src, dst in mapping.items():
            if headers.get(src):
                args[dst] = headers[src]
        return args

    def upload_stream(self, key: str, info: BlobInfo, headers: Dict[str, str],
                      reader: ResilientBlobReader, on_retry=None,
                      on_upload_id: Optional[Callable[[Optional[str]], None]] = None) -> UploadResult:
        """Stream reader -> COS. Hashes while streaming. Never writes to disk."""
        size = info.size
        part_size = choose_part_size(size, self.transfer.part_size)
        sha, md5 = hashlib.sha256(), hashlib.md5()  # noqa: S324
        base_args = self._put_args(key, info, headers)

        if size <= part_size:
            data = reader.read(size) if size else b""
            if len(data) != size:
                raise TransientError(f"Short read from source for {info.name}: {len(data)}/{size}")
            sha.update(data)
            md5.update(data)
            resp = self._call(
                lambda: self._client.put_object(Body=data, ContentMD5=_b64_md5(data), **base_args),
                f"put_object {key}", on_retry)
            etag = str(resp.get("ETag", "")).strip('"')
            if etag and etag != md5.hexdigest():
                raise IntegrityError(f"PutObject ETag {etag} != local MD5 {md5.hexdigest()} for {key}")
            return UploadResult(size, sha.hexdigest(), md5.hexdigest(), etag or md5.hexdigest(), 1)

        # ---- multipart: bounded in-flight parts => bounded memory --------
        mp = self._call(lambda: self._client.create_multipart_upload(**base_args),
                        f"create_multipart {key}", on_retry)
        upload_id = mp["UploadId"]
        if on_upload_id:
            on_upload_id(upload_id)
        slots = threading.BoundedSemaphore(self.transfer.part_concurrency)
        parts: Dict[int, str] = {}
        part_md5s: Dict[int, bytes] = {}
        futures: List[Future] = []
        failure: List[BaseException] = []
        pool = ThreadPoolExecutor(max_workers=self.transfer.part_concurrency,
                                  thread_name_prefix="part")

        def _upload_part(num: int, data: bytes, md5_digest: bytes) -> None:
            try:
                b64 = base64.b64encode(md5_digest).decode()
                r = self._call(
                    lambda: self._client.upload_part(
                        Bucket=self.cfg.bucket, Key=key, UploadId=upload_id,
                        PartNumber=num, Body=data, ContentMD5=b64),
                    f"upload_part {num} {key}", on_retry)
                etag = str(r.get("ETag", "")).strip('"')
                if etag and etag != md5_digest.hex():
                    raise IntegrityError(f"Part {num} ETag {etag} != local MD5 {md5_digest.hex()}")
                parts[num] = etag or md5_digest.hex()
            except BaseException as exc:  # noqa: BLE001
                failure.append(exc)
            finally:
                slots.release()

        try:
            num = 0
            while reader.remaining > 0:
                if failure or self.stop.is_set():
                    break
                while not slots.acquire(timeout=0.5):
                    if failure or self.stop.is_set():
                        break
                if failure or self.stop.is_set():
                    break
                num += 1
                data = reader.read(part_size)
                sha.update(data)
                md5.update(data)
                d = hashlib.md5(data).digest()  # noqa: S324
                part_md5s[num] = d
                futures.append(pool.submit(_upload_part, num, data, d))
                del data
            pool.shutdown(wait=True)
            if self.stop.is_set() and not failure:
                raise Cancelled()
            if failure:
                raise failure[0]
            if len(parts) != num:
                raise TransientError(f"Only {len(parts)}/{num} parts uploaded for {key}")
            complete = self._call(
                lambda: self._client.complete_multipart_upload(
                    Bucket=self.cfg.bucket, Key=key, UploadId=upload_id,
                    MultipartUpload={"Parts": [{"ETag": parts[i], "PartNumber": i} for i in sorted(parts)]}),
                f"complete_multipart {key}", on_retry)
            if on_upload_id:
                on_upload_id(None)
            composite = hashlib.md5(b"".join(part_md5s[i] for i in sorted(part_md5s))).hexdigest()  # noqa: S324
            return UploadResult(size, sha.hexdigest(), md5.hexdigest(),
                                str(complete.get("ETag", "")).strip('"') or f"{composite}-{num}", num)
        except BaseException:
            for f in futures:  # Future.cancel() works on every supported Python (shutdown(cancel_futures=) is 3.9+)
                f.cancel()
            pool.shutdown(wait=True)
            self.abort_upload(key, upload_id)
            if on_upload_id:
                on_upload_id(None)
            raise

    def abort_upload(self, key: str, upload_id: str) -> None:
        try:
            self._client.abort_multipart_upload(Bucket=self.cfg.bucket, Key=key, UploadId=upload_id)
            log.info("Aborted multipart upload for %s", key)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") != "NoSuchUpload":
                log.warning("Could not abort multipart upload for %s: %s", key, exc)
        except Exception as exc:  # noqa: BLE001
            log.warning("Could not abort multipart upload for %s: %s", key, exc)

    def abort_stale_uploads(self, managed_keys: set) -> int:
        """Abort leftover incomplete multipart uploads (from a crash) for keys this tool manages.
        Uploads for any other key in the bucket are left untouched."""
        aborted = 0
        kwargs = {"Bucket": self.cfg.bucket}
        if self.cfg.key_prefix:
            kwargs["Prefix"] = self.cfg.key_prefix
        while True:
            r = self._call(lambda: self._client.list_multipart_uploads(**kwargs), "list_multipart_uploads")
            for u in r.get("Uploads", []):
                if u["Key"] in managed_keys:
                    self.abort_upload(u["Key"], u["UploadId"])
                    aborted += 1
            if not r.get("IsTruncated"):
                break
            kwargs["KeyMarker"] = r.get("NextKeyMarker")
            kwargs["UploadIdMarker"] = r.get("NextUploadIdMarker")
        if aborted:
            log.info("Aborted %d stale multipart upload(s) from a previous run", aborted)
        return aborted
