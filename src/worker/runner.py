"""Multi-threaded worker runner with timeout enforcement and SIGINT shutdown."""

from __future__ import annotations

import logging
import signal
import threading
from dataclasses import dataclass
from types import FrameType
from typing import Any, Callable

from src.broker.queue import JobBroker
from src.handlers.registry import RegisteredTask, TaskContext, TaskRegistry
from src.models.job import (
    HandlerNotFoundError,
    Job,
    JobStatus,
    JobTimeoutError,
    NonRetryableError,
)

logger = logging.getLogger("queuepulse.worker")


@dataclass(slots=True)
class WorkerStats:
    """Thread-safe counters for worker execution telemetry."""

    jobs_claimed: int = 0
    jobs_completed: int = 0
    jobs_retried: int = 0
    jobs_dead_lettered: int = 0
    jobs_timed_out: int = 0
    stale_leases_recovered: int = 0

    def to_dict(self) -> dict[str, int]:
        return {
            "jobs_claimed": self.jobs_claimed,
            "jobs_completed": self.jobs_completed,
            "jobs_retried": self.jobs_retried,
            "jobs_dead_lettered": self.jobs_dead_lettered,
            "jobs_timed_out": self.jobs_timed_out,
            "stale_leases_recovered": self.stale_leases_recovered,
        }


class WorkerRunner:
    """Multi-threaded job polling and execution engine."""

    def __init__(
        self,
        broker: JobBroker,
        registry: TaskRegistry,
        *,
        concurrency: int = 4,
        poll_interval_seconds: float = 0.2,
        lease_seconds: float = 60.0,
        lease_reap_interval_seconds: float = 5.0,
        shutdown_timeout_seconds: float = 10.0,
        worker_prefix: str = "worker",
        on_job_finished: Callable[[Job], None] | None = None,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        if poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be > 0")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        if lease_reap_interval_seconds <= 0:
            raise ValueError("lease_reap_interval_seconds must be > 0")
        if shutdown_timeout_seconds < 0:
            raise ValueError("shutdown_timeout_seconds must be >= 0")

        self._broker = broker
        self._registry = registry
        self._concurrency = concurrency
        self._poll_interval = poll_interval_seconds
        self._lease_seconds = lease_seconds
        self._lease_reap_interval = lease_reap_interval_seconds
        self._shutdown_timeout = shutdown_timeout_seconds
        self._worker_prefix = worker_prefix
        self._on_job_finished = on_job_finished

        self._stop_event = threading.Event()
        self._active_cancel_events_lock = threading.Lock()
        self._active_cancel_events: set[threading.Event] = set()

        self._stats_lock = threading.Lock()
        self._stats = WorkerStats()

        self._threads: list[threading.Thread] = []
        self._started = False
        self._lifecycle_lock = threading.Lock()
        self._prev_sigint: Any = None
        self._prev_sigterm: Any = None
        self._signals_installed = False

    @property
    def is_running(self) -> bool:
        """Return True while the worker pool is active and not stopping."""
        return self._started and not self._stop_event.is_set()

    def get_stats(self) -> WorkerStats:
        """Return a consistent snapshot of worker statistics."""
        with self._stats_lock:
            return WorkerStats(
                jobs_claimed=self._stats.jobs_claimed,
                jobs_completed=self._stats.jobs_completed,
                jobs_retried=self._stats.jobs_retried,
                jobs_dead_lettered=self._stats.jobs_dead_lettered,
                jobs_timed_out=self._stats.jobs_timed_out,
                stale_leases_recovered=self._stats.stale_leases_recovered,
            )

    def start(self, *, install_signal_handlers: bool = True) -> None:
        """Spawn worker and lease-reaper threads."""
        with self._lifecycle_lock:
            if self._started:
                raise RuntimeError("WorkerRunner is already started")

            self._stop_event.clear()
            self._threads.clear()

            if install_signal_handlers:
                self._install_signal_handlers()

            for idx in range(1, self._concurrency + 1):
                worker_id = f"{self._worker_prefix}-{idx}"
                thread = threading.Thread(
                    target=self._worker_loop,
                    args=(worker_id,),
                    name=f"queuepulse-{worker_id}",
                    daemon=False,
                )
                thread.start()
                self._threads.append(thread)

            reaper_thread = threading.Thread(
                target=self._reaper_loop,
                name="queuepulse-lease-reaper",
                daemon=False,
            )
            reaper_thread.start()
            self._threads.append(reaper_thread)
            self._started = True

        logger.info(
            "WorkerRunner started with concurrency=%d poll_interval=%.2fs",
            self._concurrency,
            self._poll_interval,
        )

    def stop(self, timeout: float | None = None) -> None:
        """Request graceful shutdown and wait for in-flight jobs to finish."""
        effective_timeout = (
            self._shutdown_timeout if timeout is None else timeout
        )
        with self._lifecycle_lock:
            if not self._started:
                return
            self._stop_event.set()
            threads = list(self._threads)

        logger.info(
            "Graceful shutdown initiated; waiting up to %.1fs for %d threads",
            effective_timeout,
            len(threads),
        )

        # Wait for workers to finish any in-flight job naturally.
        deadline = threading.Event()
        _ = deadline
        remaining = effective_timeout
        for thread in threads:
            if thread.is_alive():
                thread.join(timeout=max(0.0, remaining))
                # Note: threads share the overall shutdown budget gently;
                # if any thread is still alive after timeout, signal cancel.
                if thread.is_alive():
                    remaining = 0.0

        still_alive = [t for t in threads if t.is_alive()]
        if still_alive:
            logger.warning(
                "%d worker thread(s) still busy after shutdown timeout; "
                "signaling active task cancellation",
                len(still_alive),
            )
            with self._active_cancel_events_lock:
                for ev in self._active_cancel_events:
                    ev.set()
            for thread in still_alive:
                thread.join(timeout=1.0)

        with self._lifecycle_lock:
            self._restore_signal_handlers()
            self._threads.clear()
            self._started = False

        logger.info("WorkerRunner stopped cleanly")

    def run_until_stopped(self, *, install_signal_handlers: bool = True) -> None:
        """Start workers and block until SIGINT/stop() completes."""
        self.start(install_signal_handlers=install_signal_handlers)
        try:
            while not self._stop_event.wait(timeout=0.5):
                pass
        except KeyboardInterrupt:
            logger.info("KeyboardInterrupt received; shutting down")
            self._stop_event.set()
        finally:
            self.stop()

    def run_once(self, worker_id: str = "worker-sync") -> bool:
        """Claim and execute at most one due job synchronously.

        Returns True if a job was claimed and processed, False if the queue had
        no due jobs.
        """
        job = self._broker.claim_next_job(
            worker_id=worker_id, lease_seconds=self._lease_seconds
        )
        if job is None:
            return False

        with self._stats_lock:
            self._stats.jobs_claimed += 1

        self._execute_claimed_job(job, worker_id)
        return True

    def _worker_loop(self, worker_id: str) -> None:
        logger.debug("Worker thread %s online", worker_id)
        while not self._stop_event.is_set():
            try:
                job = self._broker.claim_next_job(
                    worker_id=worker_id, lease_seconds=self._lease_seconds
                )
            except Exception:
                logger.exception("Worker %s failed while polling broker", worker_id)
                self._stop_event.wait(timeout=self._poll_interval)
                continue

            if job is None:
                self._stop_event.wait(timeout=self._poll_interval)
                continue

            with self._stats_lock:
                self._stats.jobs_claimed += 1

            self._execute_claimed_job(job, worker_id)

        logger.debug("Worker thread %s exiting", worker_id)

    def _reaper_loop(self) -> None:
        while not self._stop_event.wait(timeout=self._lease_reap_interval):
            try:
                recovered = self._broker.recover_stale_jobs()
                if recovered:
                    with self._stats_lock:
                        self._stats.stale_leases_recovered += len(recovered)
                    logger.warning(
                        "Recovered %d stale job(s) with expired worker leases",
                        len(recovered),
                    )
            except Exception:
                logger.exception("Lease reaper failed")

    def _execute_claimed_job(self, job: Job, worker_id: str) -> None:
        try:
            registered = self._registry.get(job.task_name)
        except HandlerNotFoundError as exc:
            updated = self._broker.fail_job(
                job.id,
                worker_id,
                str(exc),
                error_type="HandlerNotFoundError",
                non_retryable=True,
            )
            self._record_outcome(updated)
            return

        effective_timeout = job.timeout_seconds
        if registered.default_timeout_seconds is not None:
            effective_timeout = min(
                job.timeout_seconds, registered.default_timeout_seconds
            )

        cancel_event = threading.Event()
        ctx = TaskContext(
            job_id=job.id,
            task_name=job.task_name,
            attempt=job.attempts,
            max_retries=job.max_retries,
            worker_id=worker_id,
            cancel_event=cancel_event,
        )

        with self._active_cancel_events_lock:
            self._active_cancel_events.add(cancel_event)

        try:
            result = self._invoke_with_timeout(
                registered=registered,
                payload=job.payload,
                ctx=ctx,
                timeout_seconds=effective_timeout,
            )
            updated = self._broker.complete_job(job.id, worker_id, result=result)
            self._record_outcome(updated)
        except NonRetryableError as exc:
            logger.warning(
                "Job %s (%s) raised NonRetryableError: %s",
                job.id,
                job.task_name,
                exc,
            )
            updated = self._broker.fail_job(
                job.id,
                worker_id,
                str(exc),
                error_type=type(exc).__name__,
                non_retryable=True,
            )
            self._record_outcome(updated)
        except JobTimeoutError as exc:
            with self._stats_lock:
                self._stats.jobs_timed_out += 1
            logger.warning("Job %s (%s) timed out: %s", job.id, job.task_name, exc)
            updated = self._broker.fail_job(
                job.id,
                worker_id,
                str(exc),
                error_type="JobTimeoutError",
                non_retryable=False,
            )
            self._record_outcome(updated)
        except Exception as exc:
            logger.info(
                "Job %s (%s) failed on attempt %d: %s: %s",
                job.id,
                job.task_name,
                job.attempts + 1,
                type(exc).__name__,
                exc,
            )
            updated = self._broker.fail_job(
                job.id,
                worker_id,
                str(exc) or type(exc).__name__,
                error_type=type(exc).__name__,
                non_retryable=False,
            )
            self._record_outcome(updated)
        finally:
            with self._active_cancel_events_lock:
                self._active_cancel_events.discard(cancel_event)

    def _invoke_with_timeout(
        self,
        *,
        registered: RegisteredTask,
        payload: dict[str, Any],
        ctx: TaskContext,
        timeout_seconds: float,
    ) -> dict[str, Any] | None:
        done = threading.Event()
        outcome: dict[str, Any] = {}

        def target() -> None:
            try:
                outcome["result"] = registered.invoke(payload, ctx)
            except BaseException as exc:
                outcome["error"] = exc
            finally:
                done.set()

        exec_thread = threading.Thread(
            target=target,
            name=f"queuepulse-exec-{ctx.job_id[:8]}",
            daemon=True,
        )
        exec_thread.start()

        finished = done.wait(timeout=timeout_seconds)
        if not finished:
            ctx.cancel_event.set()
            raise JobTimeoutError(
                f"Task {ctx.task_name!r} exceeded timeout of {timeout_seconds:.2f}s"
            )

        if "error" in outcome:
            err = outcome["error"]
            if isinstance(err, Exception):
                raise err
            raise RuntimeError(f"Task aborted with {type(err).__name__}: {err}")

        result = outcome.get("result")
        if result is not None and not isinstance(result, dict):
            return {"value": result}
        return result

    def _record_outcome(self, job: Job) -> None:
        with self._stats_lock:
            if job.status == JobStatus.COMPLETED:
                self._stats.jobs_completed += 1
            elif job.status == JobStatus.RETRYING:
                self._stats.jobs_retried += 1
            elif job.status == JobStatus.DEAD_LETTER:
                self._stats.jobs_dead_lettered += 1

        if self._on_job_finished is not None:
            try:
                self._on_job_finished(job)
            except Exception:
                logger.exception("on_job_finished callback failed")

    def _install_signal_handlers(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            logger.debug("Skipping signal handler setup outside main thread")
            return

        def _handle_signal(signum: int, frame: FrameType | None) -> None:
            _ = frame
            sig_name = signal.Signals(signum).name
            logger.info("Received %s; initiating graceful worker shutdown", sig_name)
            self._stop_event.set()

        self._prev_sigint = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGINT, _handle_signal)
        if hasattr(signal, "SIGTERM"):
            self._prev_sigterm = signal.getsignal(signal.SIGTERM)
            signal.signal(signal.SIGTERM, _handle_signal)
        self._signals_installed = True

    def _restore_signal_handlers(self) -> None:
        if not self._signals_installed:
            return
        if threading.current_thread() is threading.main_thread():
            if self._prev_sigint is not None:
                signal.signal(signal.SIGINT, self._prev_sigint)
            if self._prev_sigterm is not None and hasattr(signal, "SIGTERM"):
                signal.signal(signal.SIGTERM, self._prev_sigterm)
        self._signals_installed = False
