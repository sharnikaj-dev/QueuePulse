"""Integration tests for multi-threaded WorkerRunner execution, timeouts, and shutdown."""

from __future__ import annotations

import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any

from src.broker.database import SQLiteAdapter
from src.broker.queue import JobBroker
from src.handlers.registry import TaskContext, TaskRegistry
from src.handlers.sample_tasks import build_sample_registry
from src.models.job import JobStatus, RetryPolicy
from src.worker.runner import WorkerRunner


class WorkerRunnerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "worker_test.db"
        self.adapter = SQLiteAdapter(self.db_path)
        self.broker = JobBroker(self.adapter)
        self.broker.initialize()

    def tearDown(self) -> None:
        self.adapter.close()
        self.tmp.cleanup()

    def test_flaky_retry_and_permanent_failure_end_to_end(self) -> None:
        registry = build_sample_registry()
        flaky = self.broker.enqueue(
            "webhook.deliver",
            {
                "url": "https://hooks.example.internal/ok",
                "mode": "flaky",
                "fail_until_attempt": 2,
                "latency_seconds": 0.01,
            },
            retry_policy=RetryPolicy(max_retries=3, base_delay_seconds=0.05),
        )
        perm = self.broker.enqueue(
            "webhook.deliver",
            {
                "url": "https://hooks.example.internal/dead",
                "mode": "permanent_500",
                "latency_seconds": 0.01,
            },
            retry_policy=RetryPolicy(max_retries=1, base_delay_seconds=0.05),
        )

        runner = WorkerRunner(
            self.broker,
            registry,
            concurrency=2,
            poll_interval_seconds=0.03,
            lease_reap_interval_seconds=1.0,
        )
        runner.start(install_signal_handlers=False)
        try:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                f_job = self.broker.get_job(flaky.id)
                p_job = self.broker.get_job(perm.id)
                if f_job.status.is_terminal and p_job.status.is_terminal:
                    break
                time.sleep(0.05)
        finally:
            runner.stop(timeout=3.0)

        f_final = self.broker.get_job(flaky.id)
        p_final = self.broker.get_job(perm.id)
        self.assertEqual(f_final.status, JobStatus.COMPLETED)
        self.assertEqual(f_final.attempts, 2)
        self.assertEqual(p_final.status, JobStatus.DEAD_LETTER)
        self.assertEqual(len(self.broker.list_dlq()), 1)

    def test_task_timeout_transitions_to_dlq(self) -> None:
        registry = build_sample_registry()
        slow = self.broker.enqueue(
            "webhook.deliver",
            {
                "url": "https://slow.example.internal",
                "mode": "slow",
                "delay_seconds": 2.0,
            },
            retry_policy=RetryPolicy(max_retries=0, base_delay_seconds=0.05),
            timeout_seconds=0.1,
        )

        runner = WorkerRunner(self.broker, registry, concurrency=1)
        processed = runner.run_once("w-sync")
        self.assertTrue(processed)

        final = self.broker.get_job(slow.id)
        self.assertEqual(final.status, JobStatus.DEAD_LETTER)
        self.assertEqual(final.last_error_type, "JobTimeoutError")
        self.assertEqual(runner.get_stats().jobs_timed_out, 1)

    def test_missing_handler_routes_directly_to_dlq(self) -> None:
        registry = TaskRegistry()
        missing = self.broker.enqueue(
            "unregistered.task",
            {"hello": "world"},
            retry_policy=RetryPolicy(max_retries=3),
        )

        runner = WorkerRunner(self.broker, registry, concurrency=1)
        self.assertTrue(runner.run_once())

        final = self.broker.get_job(missing.id)
        self.assertEqual(final.status, JobStatus.DEAD_LETTER)
        self.assertEqual(final.last_error_type, "HandlerNotFoundError")

    def test_graceful_shutdown_waits_for_in_flight_job(self) -> None:
        registry = TaskRegistry()
        started = threading.Event()

        def long_task(payload: dict[str, Any], ctx: TaskContext) -> dict[str, Any]:
            _ = payload, ctx
            started.set()
            time.sleep(0.25)
            return {"finished": True}

        registry.register("long.task", long_task, timeout_seconds=5.0)
        job = self.broker.enqueue("long.task", {})

        runner = WorkerRunner(
            self.broker,
            registry,
            concurrency=1,
            poll_interval_seconds=0.02,
            shutdown_timeout_seconds=3.0,
        )
        runner.start(install_signal_handlers=False)
        self.assertTrue(started.wait(timeout=2.0))

        # Request stop while job is running; runner should let it complete.
        runner.stop(timeout=3.0)
        final = self.broker.get_job(job.id)
        self.assertEqual(final.status, JobStatus.COMPLETED)
        self.assertEqual(final.result, {"finished": True})


if __name__ == "__main__":
    unittest.main()
