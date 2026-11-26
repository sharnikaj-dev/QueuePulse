"""Sample task handlers demonstrating retries, timeouts, and DLQ behavior."""

from __future__ import annotations

import hashlib
import time
from typing import Any

from src.handlers.registry import TaskContext, TaskRegistry
from src.models.job import NonRetryableError


def send_webhook(payload: dict[str, Any], ctx: TaskContext) -> dict[str, Any]:
    """Simulate outbound webhook delivery with configurable failure modes.

    Supported ``payload["mode"]`` values:
        - ``"succeed"`` (default): Succeeds after a short simulated network delay.
        - ``"flaky"``: Raises transient ``ConnectionError`` until
          ``ctx.attempt >= payload.get("fail_until_attempt", 2)``.
        - ``"permanent_500"``: Always fails with a 500 error (exhausts retries -> DLQ).
        - ``"bad_request"``: Raises ``NonRetryableError`` (immediate DLQ).
        - ``"slow"``: Sleeps for ``delay_seconds`` to test timeout handling.
    """
    url = payload.get("url")
    if not isinstance(url, str) or not url.startswith(("http://", "https://")):
        raise NonRetryableError(f"Invalid webhook URL: {url!r}")

    mode = str(payload.get("mode", "succeed"))
    simulated_latency = float(payload.get("latency_seconds", 0.08))

    if mode == "slow":
        sleep_for = float(payload.get("delay_seconds", 5.0))
        ctx.cancel_event.wait(sleep_for)
        return {
            "delivered": True,
            "url": url,
            "status_code": 200,
            "attempt": ctx.attempt,
        }

    ctx.cancel_event.wait(simulated_latency)

    if mode == "bad_request":
        raise NonRetryableError(
            f"HTTP 400 Bad Request from {url}: invalid webhook signature"
        )

    if mode == "permanent_500":
        raise RuntimeError(f"HTTP 500 Internal Server Error from {url}")

    if mode == "flaky":
        fail_until = int(payload.get("fail_until_attempt", 2))
        if ctx.attempt < fail_until:
            raise ConnectionError(
                f"HTTP 503 Service Unavailable from {url} "
                f"(attempt {ctx.attempt + 1})"
            )

    return {
        "delivered": True,
        "url": url,
        "status_code": 200,
        "attempt": ctx.attempt,
        "event_id": payload.get("event_id"),
    }


def generate_report(payload: dict[str, Any], ctx: TaskContext) -> dict[str, Any]:
    """Simulate asynchronous analytics/compliance report generation."""
    report_type = payload.get("report_type")
    if not isinstance(report_type, str) or not report_type.strip():
        raise NonRetryableError("Missing required field: report_type")

    work_seconds = float(payload.get("work_seconds", 0.15))
    ctx.cancel_event.wait(work_seconds)

    row_count = int(payload.get("row_count", 1_250))
    digest_input = f"{ctx.job_id}:{report_type}:{row_count}".encode("utf-8")
    checksum = hashlib.sha256(digest_input).hexdigest()[:12]

    return {
        "report_id": f"rpt_{checksum}",
        "report_type": report_type,
        "format": str(payload.get("format", "csv")),
        "rows_processed": row_count,
        "generated_at_epoch": round(time.time(), 3),
        "worker_id": ctx.worker_id,
    }


def build_sample_registry() -> TaskRegistry:
    """Create a TaskRegistry pre-populated with QueuePulse sample handlers."""
    registry = TaskRegistry()
    registry.register("webhook.deliver", send_webhook, timeout_seconds=2.0)
    registry.register("report.generate", generate_report, timeout_seconds=5.0)
    return registry
