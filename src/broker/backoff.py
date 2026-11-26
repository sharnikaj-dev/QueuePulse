"""Exponential backoff calculation for retry scheduling."""

from __future__ import annotations

import random
from datetime import datetime, timedelta


def calculate_backoff(
    attempt: int,
    base_delay_seconds: float,
    max_delay_seconds: float = 300.0,
    jitter_ratio: float = 0.0,
    rng: random.Random | None = None,
) -> float:
    """Compute retry delay using ``base_delay * (2 ** attempt)``.

    Args:
        attempt: Zero-based retry attempt index (0 for the first retry after
            initial failure, 1 for the second retry, etc.).
        base_delay_seconds: Base delay in seconds.
        max_delay_seconds: Upper bound for computed delay.
        jitter_ratio: Optional jitter fraction in ``[0.0, 1.0]``. When > 0,
            applies uniform jitter within ``[-jitter_ratio, +jitter_ratio]``
            around the capped delay, clamped to ``[0.0, max_delay_seconds]``.
        rng: Optional random number generator for deterministic tests.

    Returns:
        Delay in seconds before the next retry attempt becomes due.
    """
    if attempt < 0:
        raise ValueError("attempt must be >= 0")
    if base_delay_seconds < 0:
        raise ValueError("base_delay_seconds must be >= 0")
    if max_delay_seconds < 0:
        raise ValueError("max_delay_seconds must be >= 0")
    if not 0.0 <= jitter_ratio <= 1.0:
        raise ValueError("jitter_ratio must be between 0.0 and 1.0")

    if base_delay_seconds == 0.0 or max_delay_seconds == 0.0:
        return 0.0

    # Guard against floating-point overflow for large attempt counts.
    exponent = min(attempt, 60)
    raw_delay = base_delay_seconds * (2**exponent)
    capped_delay = min(raw_delay, max_delay_seconds)

    if jitter_ratio == 0.0:
        return float(capped_delay)

    generator = rng or random.SystemRandom()
    jitter_factor = 1.0 + generator.uniform(-jitter_ratio, jitter_ratio)
    return float(max(0.0, min(capped_delay * jitter_factor, max_delay_seconds)))


def next_retry_at(
    now: datetime,
    attempt: int,
    base_delay_seconds: float,
    max_delay_seconds: float = 300.0,
    jitter_ratio: float = 0.0,
    rng: random.Random | None = None,
) -> datetime:
    """Return the UTC timestamp when the next retry attempt becomes eligible."""
    delay = calculate_backoff(
        attempt=attempt,
        base_delay_seconds=base_delay_seconds,
        max_delay_seconds=max_delay_seconds,
        jitter_ratio=jitter_ratio,
        rng=rng,
    )
    return now + timedelta(seconds=delay)
