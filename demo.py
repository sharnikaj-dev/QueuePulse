#!/usr/bin/env python3
"""QueuePulse Phase-1 CLI Demo.

Enqueues a mix of reliable, flaky (transient failure), permanent failure,
non-retryable, and slow (timeout) jobs, demonstrates idempotency key rejection,
runs a multi-threaded WorkerRunner, and prints live queue and DLQ metrics.
"""

from __future__ import annotations

import argparse
import logging
import os
import tempfile
import time
from pathlib import Path

from src.broker import JobBroker, SQLiteAdapter
from src.handlers import build_sample_registry
from src.models import (
    DuplicateIdempotencyKeyError,
    JobStatus,
    RetryPolicy,
)
from src.worker import WorkerRunner


def _render_metrics_line(broker: JobBroker, runner: WorkerRunner, elapsed: float) -> str:
    metrics = broker.get_metrics()
    counts = metrics.counts_by_status
    stats = runner.get_stats()
    return (
        f"[t={elapsed:5.1f}s] "
        f"PENDING={counts[JobStatus.PENDING.value]:<2d} "
        f"RUNNING={counts[JobStatus.RUNNING.value]:<2d} "
        f"RETRYING={counts[JobStatus.RETRYING.value]:<2d} "
        f"COMPLETED={counts[JobStatus.COMPLETED.value]:<2d} "
        f"DEAD_LETTER={counts[JobStatus.DEAD_LETTER.value]:<2d} | "
        f"DLQ={metrics.dlq_count} | "
        f"claims={stats.jobs_claimed} retries={stats.jobs_retried} "
        f"timeouts={stats.jobs_timed_out}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="QueuePulse Phase-1 Engine Demo")
    parser.add_argument(
        "--db",
        default=None,
        help="Path to SQLite DB file (defaults to a temporary file).",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=3,
        help="Number of concurrent worker threads (default: 3).",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug worker logs.",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.WARNING,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    temp_dir: tempfile.TemporaryDirectory[str] | None = None
    if args.db:
        db_path = Path(args.db)
        if db_path.exists():
            db_path.unlink()
    else:
        temp_dir = tempfile.TemporaryDirectory(prefix="queuepulse_demo_")
        db_path = Path(temp_dir.name) / "queuepulse_demo.db"

    print("=" * 78)
    print("QueuePulse Phase-1 Demo | Fault-Tolerant Python Job Engine")
    print(f"Database : {db_path}")
    print(f"Workers  : {args.workers} threads")
    print("=" * 78)

    adapter = SQLiteAdapter(db_path)
    broker = JobBroker(
        adapter,
        default_idempotency_window_seconds=60.0,
        default_lease_seconds=10.0,
    )
    broker.initialize()
    registry = build_sample_registry()

    try:
        # 1. Demonstrate idempotency key deduplication within window
        print("\n[1] Enqueuing jobs & testing idempotency key rejection...")
        report_job = broker.enqueue(
            "report.generate",
            {"report_type": "monthly_revenue", "row_count": 4800, "work_seconds": 0.12},
            priority=5,
            idempotency_key="report:2026-11:monthly_revenue",
        )
        print(f"  + Enqueued {report_job.task_name} (id={report_job.id[:8]}..)")

        try:
            broker.enqueue(
                "report.generate",
                {"report_type": "monthly_revenue"},
                idempotency_key="report:2026-11:monthly_revenue",
            )
        except DuplicateIdempotencyKeyError as exc:
            print(f"  x Rejected duplicate submission: {exc}")

        # 2. Enqueue another normal report job
        audit_job = broker.enqueue(
            "report.generate",
            {"report_type": "soc2_audit_trail", "row_count": 920, "work_seconds": 0.1},
            priority=1,
        )
        print(f"  + Enqueued {audit_job.task_name} (id={audit_job.id[:8]}..)")

        # 3. Flaky webhook: fails 2 times with 503, succeeds on 3rd attempt (attempt=2)
        flaky_policy = RetryPolicy(max_retries=3, base_delay_seconds=0.35, max_delay_seconds=5.0)
        flaky_job = broker.enqueue(
            "webhook.deliver",
            {
                "url": "https://hooks.example.internal/orders",
                "mode": "flaky",
                "fail_until_attempt": 2,
                "event_id": "evt_flaky_01",
            },
            retry_policy=flaky_policy,
        )
        print(
            f"  + Enqueued flaky webhook (id={flaky_job.id[:8]}.., "
            f"max_retries={flaky_policy.max_retries}, base_delay={flaky_policy.base_delay_seconds}s)"
        )

        # 4. Permanent outage webhook: exhausts retries via exponential backoff -> DLQ
        perm_policy = RetryPolicy(max_retries=2, base_delay_seconds=0.3, max_delay_seconds=5.0)
        perm_job = broker.enqueue(
            "webhook.deliver",
            {
                "url": "https://dead-endpoint.example.internal/events",
                "mode": "permanent_500",
                "event_id": "evt_perm_500",
            },
            retry_policy=perm_policy,
        )
        print(
            f"  + Enqueued permanent-500 webhook (id={perm_job.id[:8]}.., "
            f"max_retries={perm_policy.max_retries})"
        )

        # 5. Non-retryable 400 webhook: bypasses retries directly to DLQ
        bad_req_job = broker.enqueue(
            "webhook.deliver",
            {
                "url": "https://hooks.example.internal/billing",
                "mode": "bad_request",
                "event_id": "evt_bad_400",
            },
            retry_policy=RetryPolicy(max_retries=3, base_delay_seconds=0.5),
        )
        print(f"  + Enqueued bad-request webhook (id={bad_req_job.id[:8]}..)")

        # 6. Slow webhook that exceeds timeout_seconds=0.25s -> retries once -> DLQ
        slow_job = broker.enqueue(
            "webhook.deliver",
            {
                "url": "https://slow.example.internal/sync",
                "mode": "slow",
                "delay_seconds": 1.5,
            },
            retry_policy=RetryPolicy(max_retries=1, base_delay_seconds=0.2),
            timeout_seconds=0.25,
        )
        print(
            f"  + Enqueued slow webhook (id={slow_job.id[:8]}.., timeout=0.25s, max_retries=1)"
        )

        # 3. Start multi-threaded WorkerRunner and monitor live metrics
        print("\n[2] Starting multi-threaded WorkerRunner (press Ctrl+C for SIGINT shutdown)...")
        runner = WorkerRunner(
            broker,
            registry,
            concurrency=args.workers,
            poll_interval_seconds=0.08,
            lease_seconds=10.0,
            lease_reap_interval_seconds=2.0,
        )
        runner.start(install_signal_handlers=True)

        start_time = time.monotonic()
        try:
            while runner.is_running:
                metrics = broker.get_metrics()
                print("  " + _render_metrics_line(broker, runner, time.monotonic() - start_time))
                active = (
                    metrics.counts_by_status[JobStatus.PENDING.value]
                    + metrics.counts_by_status[JobStatus.RUNNING.value]
                    + metrics.counts_by_status[JobStatus.RETRYING.value]
                )
                if active == 0:
                    break
                time.sleep(0.25)
        except KeyboardInterrupt:
            print("\n  ! SIGINT caught — draining in-flight jobs...")
        finally:
            runner.stop(timeout=5.0)

        # 4. Final inspection: metrics, flaky job transition history, and DLQ records
        print("\n[3] Final Queue & Worker Summary")
        final_metrics = broker.get_metrics()
        final_stats = runner.get_stats()
        print(f"  Counts by status : {final_metrics.counts_by_status}")
        print(f"  DLQ depth        : {final_metrics.dlq_count}")
        print(f"  Worker stats     : {final_stats.to_dict()}")

        print(f"\n[4] State Transition Audit Trail for Flaky Webhook ({flaky_job.id[:8]}..):")
        for ev in broker.get_job_events(flaky_job.id):
            prev = ev.from_status.value if ev.from_status else "NONE"
            worker = ev.worker_id or "-"
            print(f"  #{ev.id:<2d} {prev:11s} -> {ev.to_status.value:11s} [{worker}] {ev.detail}")

        print("\n[5] Dead-Letter Queue (DLQ) Records:")
        dlq_records = broker.list_dlq()
        if not dlq_records:
            print("  (empty)")
        for rec in dlq_records:
            print(
                f"  - dlq_id={rec.id[:8]}.. job_id={rec.job_id[:8]}.. "
                f"task={rec.task_name} attempts={rec.attempts}/{rec.max_retries} "
                f"error={rec.error_type}: {rec.error_message}"
            )

        print("\nDemo complete.")
        return 0
    finally:
        adapter.close()
        if temp_dir is not None:
            temp_dir.cleanup()
        elif not args.db and os.path.exists(db_path):
            os.remove(db_path)


if __name__ == "__main__":
    raise SystemExit(main())
