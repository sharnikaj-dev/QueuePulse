"""Unit tests for the explicit JobStatus state machine and backoff math."""

from __future__ import annotations

import random
import unittest
from datetime import datetime, timezone

from src.broker.backoff import calculate_backoff, next_retry_at
from src.models.job import (
    InvalidTransitionError,
    JobStatus,
    RetryPolicy,
    validate_transition,
)


class StateMachineTests(unittest.TestCase):
    def test_valid_transitions_succeed(self) -> None:
        valid_pairs = [
            (JobStatus.PENDING, JobStatus.RUNNING),
            (JobStatus.RUNNING, JobStatus.COMPLETED),
            (JobStatus.RUNNING, JobStatus.RETRYING),
            (JobStatus.RUNNING, JobStatus.DEAD_LETTER),
            (JobStatus.RETRYING, JobStatus.RUNNING),
            (JobStatus.RETRYING, JobStatus.DEAD_LETTER),
            (JobStatus.DEAD_LETTER, JobStatus.PENDING),
        ]
        for current, target in valid_pairs:
            validate_transition(current, target, job_id="job-123")

    def test_invalid_transitions_raise(self) -> None:
        invalid_pairs = [
            (JobStatus.PENDING, JobStatus.COMPLETED),
            (JobStatus.PENDING, JobStatus.RETRYING),
            (JobStatus.COMPLETED, JobStatus.RUNNING),
            (JobStatus.COMPLETED, JobStatus.PENDING),
            (JobStatus.DEAD_LETTER, JobStatus.RUNNING),
            (JobStatus.RETRYING, JobStatus.COMPLETED),
        ]
        for current, target in invalid_pairs:
            with self.subTest(current=current, target=target):
                with self.assertRaises(InvalidTransitionError):
                    validate_transition(current, target, job_id="job-123")


class BackoffTests(unittest.TestCase):
    def test_exponential_backoff_formula(self) -> None:
        # base_delay * 2^attempt
        self.assertEqual(calculate_backoff(0, base_delay_seconds=2.0), 2.0)
        self.assertEqual(calculate_backoff(1, base_delay_seconds=2.0), 4.0)
        self.assertEqual(calculate_backoff(2, base_delay_seconds=2.0), 8.0)
        self.assertEqual(calculate_backoff(3, base_delay_seconds=2.0), 16.0)

    def test_max_delay_cap_and_overflow_guard(self) -> None:
        self.assertEqual(
            calculate_backoff(10, base_delay_seconds=1.0, max_delay_seconds=30.0),
            30.0,
        )
        self.assertEqual(
            calculate_backoff(500, base_delay_seconds=1.0, max_delay_seconds=120.0),
            120.0,
        )

    def test_jitter_stays_within_bounds(self) -> None:
        rng = random.Random(42)
        for _ in range(50):
            delay = calculate_backoff(
                2,
                base_delay_seconds=2.0,
                max_delay_seconds=100.0,
                jitter_ratio=0.25,
                rng=rng,
            )
            self.assertGreaterEqual(delay, 6.0)
            self.assertLessEqual(delay, 10.0)

    def test_next_retry_at_advances_timestamp(self) -> None:
        now = datetime(2026, 11, 26, 12, 0, 0, tzinfo=timezone.utc)
        due = next_retry_at(now, attempt=2, base_delay_seconds=3.0)
        self.assertEqual(due, datetime(2026, 11, 26, 12, 0, 12, tzinfo=timezone.utc))

    def test_retry_policy_validation(self) -> None:
        with self.assertRaises(ValueError):
            RetryPolicy(max_retries=-1)
        with self.assertRaises(ValueError):
            RetryPolicy(jitter_ratio=1.5)


if __name__ == "__main__":
    unittest.main()
