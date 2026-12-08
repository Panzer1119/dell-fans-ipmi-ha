"""Temporary startup/refresh timing diagnostics (monotonic clock).

Enable with ``logger: logs: custom_components.dell_idrac_fan_control: debug``.
Only phase names, hosts, URL paths, HTTP status codes and exception *type
names* are logged; never credentials, headers or response bodies.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Iterator
from contextlib import contextmanager

_LOGGER = logging.getLogger(__name__)


@contextmanager
def log_duration(
    target: str,
    phase: str,
    *,
    level: int = logging.DEBUG,
    logger: logging.Logger = _LOGGER,
) -> Iterator[dict[str, str]]:
    """Log ``phase`` duration for ``target`` on success, failure or cancel.

    The yielded dict may be filled with extra short ``key: value`` details
    (for example the HTTP status) that are appended to the log line.
    """
    detail: dict[str, str] = {}
    outcome = "ok"
    start = time.monotonic()
    try:
        yield detail
    except asyncio.CancelledError:
        outcome = "CANCELLED"
        raise
    except BaseException as exc:
        outcome = f"FAILED ({type(exc).__name__})"
        raise
    finally:
        elapsed = time.monotonic() - start
        extra = "".join(f" {k}={v}" for k, v in detail.items())
        logger.log(level, "[%s] %s: %s in %.3fs%s", target, phase, outcome, elapsed, extra)
