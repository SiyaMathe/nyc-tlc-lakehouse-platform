"""Retries with exponential backoff and full jitter.

Full jitter (sleep = uniform(0, min(cap, base * 2**attempt))) spreads retries from many
workers so a recovering upstream is not hit by a synchronised thundering herd.
"""

from __future__ import annotations

import functools
import logging
import random
import time
from collections.abc import Callable
from typing import ParamSpec, TypeVar

P = ParamSpec("P")
T = TypeVar("T")
log = logging.getLogger(__name__)


def backoff_delays(attempts: int, base: float, cap: float, rng: random.Random) -> list[float]:
    """Delays before each retry (attempts - 1 of them)."""
    return [rng.uniform(0, min(cap, base * 2**i)) for i in range(attempts - 1)]


def retry(
    *,
    attempts: int = 4,
    base: float = 1.0,
    cap: float = 30.0,
    retry_on: tuple[type[BaseException], ...] = (OSError,),
    sleep: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
) -> Callable[[Callable[P, T]], Callable[P, T]]:
    if attempts < 1:
        raise ValueError("attempts must be >= 1")

    def decorator(func: Callable[P, T]) -> Callable[P, T]:
        @functools.wraps(func)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            delays = backoff_delays(attempts, base, cap, rng or random.Random())
            for attempt in range(attempts):
                try:
                    return func(*args, **kwargs)
                except retry_on as exc:
                    if attempt == attempts - 1:
                        raise
                    delay = delays[attempt]
                    log.warning(
                        "%s failed (%s); retry %d/%d in %.1fs",
                        func.__name__,
                        exc,
                        attempt + 1,
                        attempts - 1,
                        delay,
                    )
                    sleep(delay)
            raise AssertionError("unreachable")

        return wrapper

    return decorator
