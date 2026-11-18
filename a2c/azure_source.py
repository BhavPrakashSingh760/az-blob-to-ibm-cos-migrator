"""Azure Blob Storage source (READ-ONLY). Authenticates through the existing `az login` session."""

from __future__ import annotations

import json
import logging
import shutil
import subprocess
import threading
from typing import Callable, Iterator, Optional

from azure.core import MatchConditions
from azure.core.exceptions import (
    HttpResponseError,
    IncompleteReadError,
    ResourceModifiedError,
    ResourceNotFoundError,
    ServiceRequestError,
    ServiceResponseError,
)
from azure.identity import AzureCliCredential
from azure.storage.blob import BlobServiceClient

from .config import AzureConfig, TransferConfig
from .errors import PreflightError, SourceChangedError, TransientError
from .logging_setup import register_secrets
from .retry import retry_call
from .state import BlobInfo

log = logging.getLogger(__name__)

_TRANSIENT_STATUS = {408, 429, 500, 502, 503, 504}


def is_transient_azure(exc: BaseException) -> bool:
    if isinstance(exc, (ServiceRequestError, ServiceResponseError, IncompleteReadError,
                        ConnectionError, TimeoutError, TransientError)):
        return True
    if isinstance(exc, HttpResponseError):
        return getattr(exc, "status_code", None) in _TRANSIENT_STATUS
    return False


def _run_az(args: list[str]) -> str:
    try:
        proc = subprocess.run(["az", *args], capture_output=True, text=True, timeout=60)
    except subprocess.TimeoutExpired as exc:
        raise PreflightError(f"`az {' '.join(args[:2])}` timed out") from exc
    if proc.returncode != 0:
        raise PreflightError(f"`az {' '.join(args[:2])}` failed: {proc.stderr.strip()[:300]}")
    return proc.stdout


class ResilientBlobReader:
    """Sequential reader over a blob download, pinned to an ETag.

    On a transient failure the download is re-opened at the current offset (with the same
    ETag condition), so a network blip does not restart the blob and the byte stream stays
    contiguous for hashing/uploading. Never decompresses: bytes are exactly as stored.
    """

    def __init__(self, open_stream: Callable[[int], object], size: int, *,
                 max_retries: int, backoff_base: float, backoff_max: float, stop: threading.Event,
                 on_retry: Optional[Callable[[int, BaseException], None]] = None):
        self._open = open_stream
        self._size = size
        self._pos = 0
        self._stream = None
        self._max_retries, self._base, self._cap = max_retries, backoff_base, backoff_max
        self._stop = stop
        self._on_retry = on_retry

    def _read_some(self, n: int) -> bytes:
        if self._stream is None:
            self._stream = self._open(self._pos)
        try:
            return self._stream.read(n)
        except BaseException:
            self._stream = None  # force re-open at self._pos on retry
            raise

    def read(self, n: int) -> bytes:
        """Return exactly n bytes, or fewer only at end of blob."""
        n = min(n, self._size - self._pos)
        chunks: list[bytes] = []
        got = 0
        while got < n:
            data = retry_call(
                lambda: self._read_some(n - got),
                is_retryable=is_transient_azure, max_retries=self._max_retries,
                base=self._base, cap=self._cap, stop=self._stop, on_retry=self._on_retry,
                describe="azure read",
            )
            if not data:
                raise TransientError(
                    f"Azure stream ended early at offset {self._pos} of {self._size}")
            chunks.append(data)
            got += len(data)
            self._pos += len(data)
        return chunks[0] if len(chunks) == 1 else b"".join(chunks)

    @property
    def remaining(self) -> int:
        return self._size - self._pos


class AzureSource:
    def __init__(self, cfg: AzureConfig, transfer: TransferConfig, stop: threading.Event,
                 tenant_id: Optional[str] = None):
        self.cfg, self.transfer, self.stop = cfg, transfer, stop
        self._credential = None
        if cfg.auth_mode == "account_key_via_cli":
            # Key stays in memory only; redacted from all logs. Used for read operations only.
            key = _run_az(["storage", "account", "keys", "list", "--account-name", cfg.storage_account,
                           "--resource-group", cfg.resource_group, "--subscription", cfg.subscription_id,
                           "--query", "[0].value", "-o", "tsv"]).strip()
            if not key:
                raise PreflightError("Could not obtain a storage account key via `az`")
            register_secrets([key])
            log.warning("Using storage account key fetched via az CLI (auth_mode=account_key_via_cli); "
                        "switch to azure_ad once 'Storage Blob Data Reader' is granted")
            self._service = BlobServiceClient(cfg.account_url, credential=key)
        else:
            self._credential = AzureCliCredential(tenant_id=tenant_id) if tenant_id else AzureCliCredential()
            self._service = BlobServiceClient(cfg.account_url, credential=self._credential)
        self._container = self._service.get_container_client(cfg.container)

    # ---- preflight -------------------------------------------------------
    @staticmethod
    def check_az_login(expected_subscription: str) -> str:
        """Verify az is installed, a session is active and the right subscription is selected.
        Returns the tenant id. Does NOT change the selected subscription."""
        if shutil.which("az") is None:
            raise PreflightError("Azure CLI ('az') not found on PATH")
        try:
            acct = json.loads(_run_az(["account", "show", "--output", "json"]))
        except json.JSONDecodeError as exc:
            raise PreflightError("Unexpected output from `az account show`") from exc
        if acct.get("state") not in (None, "Enabled"):
            raise PreflightError(f"Azure subscription state is {acct.get('state')}")
        current = acct.get("id")
        if current != expected_subscription:
            raise PreflightError(
                f"Active subscription is {current}, expected {expected_subscription}. "
                f"Run: az account set --subscription {expected_subscription}")
        log.info("Azure login OK (user=%s, subscription=%s)",
                 (acct.get("user") or {}).get("name", "?"), current)
        return acct.get("tenantId")

    def check_account_resource(self) -> None:
        """Best-effort ARM check that the account is in the stated resource group (warn only)."""
        if not self.cfg.resource_group:
            return
        try:
            out = _run_az(["storage", "account", "show", "--name", self.cfg.storage_account,
                           "--resource-group", self.cfg.resource_group,
                           "--subscription", self.cfg.subscription_id, "--query", "name", "-o", "tsv"])
            log.info("Storage account resource verified: %s", out.strip())
        except PreflightError as exc:
            log.warning("Could not verify storage account via ARM (data-plane access may still work): %s", exc)

    def check_container_access(self) -> None:
        try:
            self._container.get_container_properties()
            next(iter(self._container.list_blobs(results_per_page=1)), None)
        except ResourceNotFoundError as exc:
            raise PreflightError(f"Container '{self.cfg.container}' not found") from exc
        except HttpResponseError as exc:
            if exc.status_code in (401, 403):
                raise PreflightError(
                    "Access denied to source container. The az identity needs the 'Storage Blob Data "
                    "Reader' role on the storage account/container (or set azure.auth_mode: "
                    "account_key_via_cli).") from exc
            raise PreflightError(f"Cannot access source container: {exc.message}") from exc
        except Exception as exc:  # noqa: BLE001
            raise PreflightError(f"Cannot access source container: {type(exc).__name__}: {exc}") from exc
        log.info("Source container '%s' accessible", self.cfg.container)

    # ---- discovery -------------------------------------------------------
    def list_blobs(self) -> Iterator[BlobInfo]:
        """Flat listing of blobs under the configured prefixes (whole container if none), with
        metadata. Read-only. A blob matching several prefixes is yielded once."""
        self.prefix_counts = {}
        seen: set = set()
        for prefix in (self.cfg.prefixes or [None]):
            self.prefix_counts[prefix or "(entire container)"] = 0
            for b in self._container.list_blobs(name_starts_with=prefix, include=["metadata"]):
                if b.name in seen:
                    continue
                seen.add(b.name)
                self.prefix_counts[prefix or "(entire container)"] += 1
                yield self._to_info(b)

    @staticmethod
    def _to_info(b) -> BlobInfo:
        cs = b.content_settings
        md5 = bytes(cs.content_md5).hex() if cs is not None and cs.content_md5 else None
        headers = {}
        if cs is not None:
            for attr in ("cache_control", "content_disposition", "content_encoding", "content_language"):
                v = getattr(cs, attr, None)
                if v:
                    headers[attr] = v
        return BlobInfo(
            name=b.name,
            size=int(b.size or 0),
            content_type=getattr(cs, "content_type", None) if cs is not None else None,
            last_modified=b.last_modified.isoformat() if b.last_modified else "",
            etag=str(b.etag).strip('"') if b.etag else "",
            blob_type=str(getattr(b.blob_type, "value", b.blob_type) or ""),
            metadata=dict(b.metadata or {}),
            content_md5=md5,
            http_headers=headers,
        )

    # ---- reading ---------------------------------------------------------
    def open_reader(self, info_name: str, etag: str, size: int,
                    on_retry: Optional[Callable[[int, BaseException], None]] = None) -> ResilientBlobReader:
        def _open(offset: int):
            try:
                kwargs = dict(
                    blob=info_name, etag=f'"{etag}"', match_condition=MatchConditions.IfNotModified,
                    max_concurrency=1, decompress=False,
                )
                if offset:
                    kwargs.update(offset=offset, length=size - offset)
                return self._container.download_blob(**kwargs)
            except ResourceModifiedError as exc:
                raise SourceChangedError(f"Source blob '{info_name}' changed during copy") from exc
            except HttpResponseError as exc:
                if exc.status_code == 412:
                    raise SourceChangedError(f"Source blob '{info_name}' changed during copy") from exc
                raise

        return ResilientBlobReader(
            _open, size, max_retries=self.transfer.max_retries,
            backoff_base=self.transfer.backoff_base_seconds,
            backoff_max=self.transfer.backoff_max_seconds, stop=self.stop, on_retry=on_retry)

    def close(self) -> None:
        self._service.close()
        if self._credential is not None:
            self._credential.close()
