"""Configuration loading. Secrets come from env vars or a key file, never from YAML literals."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from .errors import ConfigError

MIB = 1024 * 1024
# S3 / COS multipart limits: parts 5 MiB..5 GiB, at most 10,000 parts.
MIN_PART_SIZE = 5 * MIB
MAX_PARTS = 10_000

DEFAULT_IAM_ENDPOINT = "https://iam.cloud.ibm.com/identity/token"


@dataclass
class AzureConfig:
    subscription_id: str
    resource_group: str
    storage_account: str
    container: str
    # Folders (virtual directories) to copy; empty = whole container. See normalize_prefixes().
    prefixes: List[str] = field(default_factory=list)
    # "azure_ad" (default; needs the 'Storage Blob Data Reader' role) or
    # "account_key_via_cli" (fetches the account key at runtime via `az`, kept in memory only)
    auth_mode: str = "azure_ad"

    @property
    def account_url(self) -> str:
        return f"https://{self.storage_account}.blob.core.windows.net"


@dataclass
class CosConfig:
    endpoint_url: str
    bucket: str
    api_key: str = field(repr=False)
    service_instance_id: str = field(repr=False)
    auth_endpoint: str = DEFAULT_IAM_ENDPOINT
    key_prefix: str = ""  # optional prefix prepended to every destination key


@dataclass
class TransferConfig:
    workers: int = 4
    part_size_mb: int = 16
    part_concurrency: int = 2  # in-flight multipart uploads per large blob
    max_retries: int = 5
    backoff_base_seconds: float = 1.0
    backoff_max_seconds: float = 60.0
    overwrite: bool = False

    @property
    def part_size(self) -> int:
        return self.part_size_mb * MIB


@dataclass
class OutputConfig:
    directory: str = "./migration_output"
    log_level: str = "INFO"


@dataclass
class Config:
    azure: AzureConfig
    cos: CosConfig
    transfer: TransferConfig
    output: OutputConfig

    @property
    def state_db(self) -> Path:
        return Path(self.output.directory) / "state.db"


def _as_list(value: Any) -> List[str]:
    if value in (None, ""):
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, (list, tuple)):
        return [str(v) for v in value]
    raise ConfigError("'azure.prefixes' must be a list of strings")


def normalize_prefixes(values: List[str]) -> List[str]:
    """Turn user-supplied folders into blob-name prefixes.

    'live/db1'   -> 'live/db1/'  (folder: will NOT match 'live/db1-temp/...')
    'live/db1/'  -> 'live/db1/'
    'live/db1_*' -> 'live/db1_'  (trailing '*' = raw name prefix, for files or partial names)
    '/' or ''    -> ignored (use no prefixes to copy everything)
    """
    out: List[str] = []
    for v in values:
        v = v.strip().lstrip("/")
        if not v:
            continue
        v = v[:-1] if v.endswith("*") else (v if v.endswith("/") else v + "/")
        if v and v not in out:
            out.append(v)
    return out


def _require(section: Dict[str, Any], key: str, where: str) -> Any:
    value = section.get(key)
    if value in (None, ""):
        raise ConfigError(f"Missing required config value '{where}.{key}'")
    return value


def _secret(section: Dict[str, Any], name: str, where: str, env_default: str) -> str:
    """Resolve a secret from <name>_env (env var name) or <name>_file (path). Literals are refused."""
    if section.get(name):
        raise ConfigError(
            f"'{where}.{name}' must not be set in the config file; use '{name}_env' or '{name}_file'."
        )
    env_name = section.get(f"{name}_env") or env_default
    value = os.environ.get(env_name)
    if value:
        return value.strip()
    file_path = section.get(f"{name}_file")
    if file_path:
        p = Path(os.path.expanduser(file_path))
        if not p.is_file():
            raise ConfigError(f"'{where}.{name}_file' not found: {p}")
        return p.read_text(encoding="utf-8").strip()
    raise ConfigError(
        f"Secret '{where}.{name}' not found: set environment variable {env_name} "
        f"or '{name}_file' in the config."
    )


def load_config(path: str) -> Config:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw = yaml.safe_load(fh) or {}
    except OSError as exc:
        raise ConfigError(f"Cannot read config file {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise ConfigError(f"Invalid YAML in {path}: {exc}") from exc

    a = raw.get("azure") or {}
    c = raw.get("cos") or {}
    t = raw.get("transfer") or {}
    o = raw.get("output") or {}

    azure = AzureConfig(
        subscription_id=_require(a, "subscription_id", "azure"),
        resource_group=a.get("resource_group", ""),
        storage_account=_require(a, "storage_account", "azure"),
        container=_require(a, "container", "azure"),
        prefixes=normalize_prefixes(_as_list(a.get("prefixes")) + _as_list(a.get("prefix"))),
        auth_mode=a.get("auth_mode", "azure_ad"),
    )
    if azure.auth_mode not in ("azure_ad", "account_key_via_cli"):
        raise ConfigError("'azure.auth_mode' must be 'azure_ad' or 'account_key_via_cli'")
    if azure.auth_mode == "account_key_via_cli" and not azure.resource_group:
        raise ConfigError("'azure.resource_group' is required when auth_mode is account_key_via_cli")
    endpoint = str(_require(c, "endpoint_url", "cos"))
    if not endpoint.startswith("https://"):
        raise ConfigError("'cos.endpoint_url' must start with https://")
    cos = CosConfig(
        endpoint_url=endpoint.rstrip("/"),
        bucket=_require(c, "bucket", "cos"),
        api_key=_secret(c, "api_key", "cos", "IBM_COS_API_KEY"),
        service_instance_id=_secret(c, "service_instance_id", "cos", "IBM_COS_SERVICE_INSTANCE_ID"),
        auth_endpoint=c.get("auth_endpoint") or DEFAULT_IAM_ENDPOINT,
        key_prefix=c.get("key_prefix", "") or "",
    )
    transfer = TransferConfig(
        **{k: v for k, v in t.items() if k in TransferConfig.__dataclass_fields__}
    )
    output = OutputConfig(**{k: v for k, v in o.items() if k in OutputConfig.__dataclass_fields__})

    if transfer.workers < 1 or transfer.part_concurrency < 1:
        raise ConfigError("transfer.workers and transfer.part_concurrency must be >= 1")
    if transfer.part_size < MIN_PART_SIZE:
        raise ConfigError("transfer.part_size_mb must be >= 5")
    if transfer.max_retries < 0:
        raise ConfigError("transfer.max_retries must be >= 0")
    return Config(azure=azure, cos=cos, transfer=transfer, output=output)
