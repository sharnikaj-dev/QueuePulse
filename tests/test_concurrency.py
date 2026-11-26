"""Concurrency tests verifying atomic job claiming across competing threads."""

from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path

from src.broker.database import SQLiteAdapter
from src.broker.queue import JobBroker


class ConcurrencyClaimTests(unittest.TestCase):
    def test_concurrent_workers_never_claim_same_job(self) -> None:
        total_jobs = 60
        num_workers = 8

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "concurrency.db"
            adapter = SQLiteAdapter(db_path)
            broker = JobBroker(adapter)
            broker.initialize()

            try:
                expected_ids = {
                    broker.enqueue("report.generate", {"seq": idx}).id
                    for idx in range(total_jobs)
                }

                claimed_lock = threading.Lock()
                claimed_by_worker: list[tuple[str, str]] = []
                barrier = threading.Barrier(num_workers)

                def worker_claim_loop(worker_idx: int) -> None:
                    worker_id = f"concurrent-worker-{worker_idx}"
                    barrier.wait()
                    while True:
                        job = broker.claim_next_job(worker_id)
                        if job is None:
                            break
                        with claimed_lock:
                            claimed_by_worker.append((worker_id, job.id))
                        broker.complete_job(job.id, worker_id, result={"seq": job.payload["seq"]})

                threads = [
                    threading.Thread(target=worker_claim_loop, args=(i,))
                    for i in range(num_workers)
                ]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=15.0)

                claimed_ids = [job_id for _, job_id in claimed_by_worker]
                # Every job claimed once and only once (no duplicates, no misses).
                self.assertEqual(len(claimed_ids), total_jobs)
                self.assertEqual(len(set(claimed_ids)), total_jobs)
                self.assertEqual(set(claimed_ids), expected_ids)
            finally:
                adapter.close()


if __name__ == "__main__":
    unittest.main()
