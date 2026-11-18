"""Retry with exponential backoff + full jitter, interruptible via a stop event."""

from __future__ import annotations

import logging
import random
import threading
from typing import Callable, Tuple, Type, TypeVar

T = TypeVar("T")
log = logging.getLogger(__name__)


class Cancelled(Exception):
    """Raised when a graceful shutdown was requested."""


def backoff_delay(attempt: int, base: float, cap: float) -> float:
    return random.uniform(0, min(cap, base * (2 ** attempt)))


def retry_call(
    fn: Callable[[], T],
    *,
    is_retryable: Callable[[BaseException], bool],
    max_retries: int,
    base: float,
    cap: float,
    stop: threading.Event,
    on_retry: Callable[[int, BaseException], None] | None = None,
    describe: str = "operation",
) -> T:
    """Run fn(); on a retryable error sleep (exp. backoff) and retry up to max_retries times."""
    attempt = 0
    while True:
        if stop.is_set():
            raise Cancelled()
        try:
            return fn()
        except Cancelled:
            raise
        except BaseException as exc:  # noqa: BLE001 - classification delegated to is_retryable
            if not isinstance(exc, Exception) or not is_retryable(exc) or attempt >= max_retries:
                raise
            delay = backoff_delay(attempt, base, cap)
            attempt += 1
            log.warning("%s failed (%s: %s); retry %d/%d in %.1fs",
                        describe, type(exc).__name__, str(exc)[:200], attempt, max_retries, delay)
            if on_retry:
                on_retry(attempt, exc)
            if stop.wait(delay):
                raise Cancelled()
