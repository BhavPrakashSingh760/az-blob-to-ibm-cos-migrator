"""Structured (JSON-lines) file logging + console logging, with secret redaction."""

from __future__ import annotations

import json
import logging
import re
import sys
from pathlib import Path
from typing import Iterable

_REDACT_PATTERNS = [
    re.compile(r"(?i)(api[_-]?key|apikey|authorization|bearer|password|secret|token|sig|x-amz-security-token)"
               r"(\s*[=:]\s*|\s+)([^\s,;&\"']+)"),
]
_EXTRA_SECRETS: list[str] = []


def register_secrets(values: Iterable[str]) -> None:
    """Literal secret values that must never appear in any log line."""
    for v in values:
        if v and len(v) >= 6 and v not in _EXTRA_SECRETS:
            _EXTRA_SECRETS.append(v)


def redact(text: str) -> str:
    for secret in _EXTRA_SECRETS:
        text = text.replace(secret, "***")
    for pat in _REDACT_PATTERNS:
        text = pat.sub(lambda m: f"{m.group(1)}{m.group(2)}***", text)
    return text


class RedactingFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = redact(record.getMessage())
        record.args = ()
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S") + f".{int(record.msecs):03d}Z",
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        extra = getattr(record, "fields", None)
        if extra:
            payload.update(extra)
        if record.exc_info:
            payload["exc"] = redact(self.formatException(record.exc_info))
        return json.dumps(payload, default=str)


def setup_logging(output_dir: str, level: str = "INFO") -> Path:
    Path(output_dir).mkdir(parents=True, exist_ok=True)
    log_path = Path(output_dir) / "migration.log.jsonl"
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    for h in list(root.handlers):
        root.removeHandler(h)

    fh = logging.FileHandler(log_path, encoding="utf-8")
    fh.setFormatter(JsonFormatter())
    fh.addFilter(RedactingFilter())
    ch = logging.StreamHandler(sys.stderr)
    ch.setFormatter(logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S"))
    ch.addFilter(RedactingFilter())
    root.addHandler(fh)
    root.addHandler(ch)

    # Azure/IBM SDK HTTP wire logging can leak headers; keep it quiet.
    for noisy in ("azure", "ibm_botocore", "ibm_boto3", "ibm_s3transfer", "urllib3", "msal"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    return log_path


def log_event(logger: logging.Logger, level: int, msg: str, **fields) -> None:
    logger.log(level, msg, extra={"fields": fields})
