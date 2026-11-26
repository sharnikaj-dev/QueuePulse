"""Unit tests for JobBroker: idempotency, priority, retries, DLQ, and leases."""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from src.broker.database import SQLiteAdapter
from src.broker.queue import JobBroker
from src.models.job import (
    DuplicateIdempotencyKeyError,
    InvalidTransitionError,
    JobStatus,
    QueuePulseError,
    RetryPolicy,
)


class FakeClock:
    def __init__(self, start: datetime) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> datetime:
        self.now = self.now + timedelta(seconds=seconds)
        return self.now


class BrokerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock(datetime(2026, 11, 26, 12, 0, 0, tzinfo=timezone.utc))
        self.adapter = SQLiteAdapter(":memory:")
        self.broker = JobBroker(
            self.adapter,
            default_idempotency_window_seconds=60.0,
            default_lease_seconds=30.0,
            clock=self.clock,
        )
        self.broker.initialize()

    def tearDown(self) -> None:
        self.adapter.close()

    def test_idempotency_key_rejects_within_window_and_allows_after_expiry(self) -> None:
        job1 = self.broker.enqueue(
            "webhook.deliver",
            {"url": "https://example.com"},
            idempotency_key="order-99",
            idempotency_window_seconds=30.0,
        )
        with self.assertRaises(DuplicateIdempotencyKeyError) as ctx:
            self.broker.enqueue(
                "webhook.deliver",
                {"url": "https://example.com"},
                idempotency_key="order-99",
                idempotency_window_seconds=30.0,
            )
        self.assertEqual(ctx.exception.existing_job_id, job1.id)

        # Advance past idempotency window; submission is allowed again.
        self.clock.advance(31.0)
        job2 = self.broker.enqueue(
            "webhook.deliver",
            {"url": "https://example.com"},
            idempotency_key="order-99",
            idempotency_window_seconds=30.0,
        )
        self.assertNotEqual(job1.id, job2.id)

    def test_priority_and_scheduled_ordering(self) -> None:
        future = self.broker.enqueue("task.a", delay_seconds=10.0, priority=100)
        low = self.broker.enqueue("task.b", priority=1)
        high = self.broker.enqueue("task.c", priority=10)

        claimed_1 = self.broker.claim_next_job("w-1")
        self.assertIsNotNone(claimed_1)
        assert claimed_1 is not None
        self.assertEqual(claimed_1.id, high.id)

        claimed_2 = self.broker.claim_next_job("w-1")
        self.assertIsNotNone(claimed_2)
        assert claimed_2 is not None
        self.assertEqual(claimed_2.id, low.id)

        # Future job is not due yet.
        self.assertIsNone(self.broker.claim_next_job("w-1"))

        # Advance clock so delayed job becomes due.
        self.clock.advance(10.0)
        claimed_3 = self.broker.claim_next_job("w-1")
        self.assertIsNotNone(claimed_3)
        assert claimed_3 is not None
        self.assertEqual(claimed_3.id, future.id)

    def test_exponential_backoff_retries_then_dead_letter_and_replay(self) -> None:
        policy = RetryPolicy(max_retries=2, base_delay_seconds=5.0, max_delay_seconds=60.0)
        job = self.broker.enqueue("webhook.deliver", {"url": "https://fail"}, retry_policy=policy)

        # Attempt 0 fails -> RETRYING in 5s (5 * 2^0)
        claimed = self.broker.claim_next_job("w-1")
        assert claimed is not None
        failed_0 = self.broker.fail_job(claimed.id, "w-1", "503", error_type="ConnectionError")
        self.assertEqual(failed_0.status, JobStatus.RETRYING)
        self.assertEqual(failed_0.attempts, 1)
        self.assertEqual(failed_0.scheduled_at, self.clock.now + timedelta(seconds=5.0))

        # Not claimable before scheduled_at
        self.clock.advance(4.0)
        self.assertIsNone(self.broker.claim_next_job("w-1"))

        # Claimable at t+5s -> fails again -> RETRYING in 10s (5 * 2^1)
        self.clock.advance(1.0)
        claimed_1 = self.broker.claim_next_job("w-1")
        assert claimed_1 is not None
        failed_1 = self.broker.fail_job(claimed_1.id, "w-1", "503", error_type="ConnectionError")
        self.assertEqual(failed_1.status, JobStatus.RETRYING)
        self.assertEqual(failed_1.attempts, 2)
        self.assertEqual(failed_1.scheduled_at, self.clock.now + timedelta(seconds=10.0))

        # Claimable at t+10s -> fails 3rd time -> attempts == max_retries (2) -> DEAD_LETTER
        self.clock.advance(10.0)
        claimed_2 = self.broker.claim_next_job("w-1")
        assert claimed_2 is not None
        dead = self.broker.fail_job(claimed_2.id, "w-1", "500", error_type="RuntimeError")
        self.assertEqual(dead.status, JobStatus.DEAD_LETTER)

        dlq = self.broker.list_dlq()
        self.assertEqual(len(dlq), 1)
        self.assertEqual(dlq[0].job_id, job.id)
        self.assertEqual(dlq[0].error_type, "RuntimeError")

        # Replay from DLQ -> PENDING with attempts reset
        replayed = self.broker.replay_dlq_job(dlq[0].id)
        self.assertEqual(replayed.status, JobStatus.PENDING)
        self.assertEqual(replayed.attempts, 0)
        self.assertEqual(self.broker.list_dlq(), [])

    def test_non_retryable_skips_retries_to_dlq(self) -> None:
        job = self.broker.enqueue(
            "webhook.deliver",
            {"url": "bad"},
            retry_policy=RetryPolicy(max_retries=5, base_delay_seconds=2.0),
        )
        claimed = self.broker.claim_next_job("w-1")
        assert claimed is not None

        dead = self.broker.fail_job(
            claimed.id,
            "w-1",
            "400 Bad Request",
            error_type="NonRetryableError",
            non_retryable=True,
        )
        self.assertEqual(dead.status, JobStatus.DEAD_LETTER)
        self.assertEqual(dead.attempts, 0)
        self.assertEqual(len(self.broker.list_dlq()), 1)

    def test_worker_lock_ownership_and_stale_lease_recovery(self) -> None:
        job = self.broker.enqueue(
            "report.generate",
            {"report_type": "daily"},
            retry_policy=RetryPolicy(max_retries=2, base_delay_seconds=1.0),
        )
        claimed = self.broker.claim_next_job("w-1", lease_seconds=5.0)
        assert claimed is not None

        # Another worker cannot complete w-1's locked job.
        with self.assertRaises(QueuePulseError):
            self.broker.complete_job(job.id, "w-2")

        # Cannot complete a PENDING job directly.
        pending = self.broker.enqueue("report.generate", {"report_type": "weekly"})
        with self.assertRaises(InvalidTransitionError):
            self.broker.complete_job(pending.id, "w-1")

        # Advance past lease expiration; reaper recovers job to RETRYING.
        self.clock.advance(6.0)
        recovered = self.broker.recover_stale_jobs()
        self.assertEqual(len(recovered), 1)
        self.assertEqual(recovered[0].id, job.id)
        self.assertEqual(recovered[0].status, JobStatus.RETRYING)
        self.assertEqual(recovered[0].last_error_type, "WorkerLeaseExpiredError")

    def test_metrics_and_events_audit_trail(self) -> None:
        j1 = self.broker.enqueue("report.generate", {"report_type": "a"})
        j2 = self.broker.enqueue("report.generate", {"report_type": "b"})

        c1 = self.broker.claim_next_job("w-1")
        assert c1 is not None
        self.broker.complete_job(c1.id, "w-1", result={"ok": True})

        metrics = self.broker.get_metrics()
        self.assertEqual(metrics.total_jobs, 2)
        self.assertEqual(metrics.counts_by_status[JobStatus.COMPLETED.value], 1)
        self.assertEqual(metrics.counts_by_status[JobStatus.PENDING.value], 1)
        self.assertEqual(metrics.due_now_count, 1)

        events = self.broker.get_job_events(j1.id)
        self.assertEqual(
            [e.to_status for e in events],
            [JobStatus.PENDING, JobStatus.RUNNING, JobStatus.COMPLETED],
        )
        self.assertIsNotNone(j2)


if __name__ == "__main__":
    unittest.main()
