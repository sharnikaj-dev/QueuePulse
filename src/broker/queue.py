"""Transactional job broker and state machine engine for QueuePulse."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta
from typing import Any, Callable

from src.broker.backoff import calculate_backoff
from src.broker.database import DatabaseAdapter, TransactionSession
from src.models.job import (
    DeadLetterRecord,
    DuplicateIdempotencyKeyError,
    InvalidTransitionError,
    Job,
    JobEvent,
    JobNotFoundError,
    JobStatus,
    QueueMetrics,
    QueuePulseError,
    RetryPolicy,
    utc_now,
    validate_transition,
)


class JobBroker:
    """Persistent, fault-tolerant job queue broker backed by SQLite or MySQL."""

    def __init__(
        self,
        adapter: DatabaseAdapter,
        *,
        default_idempotency_window_seconds: float = 3600.0,
        default_lease_seconds: float = 60.0,
        default_retry_policy: RetryPolicy | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if default_idempotency_window_seconds < 0:
            raise ValueError("default_idempotency_window_seconds must be >= 0")
        if default_lease_seconds <= 0:
            raise ValueError("default_lease_seconds must be > 0")

        self._adapter = adapter
        self._default_idempotency_window_seconds = default_idempotency_window_seconds
        self._default_lease_seconds = default_lease_seconds
        self._default_retry_policy = default_retry_policy or RetryPolicy()
        self._clock = clock or utc_now

    def initialize(self) -> None:
        """Initialize database tables and indexes."""
        self._adapter.initialize_schema()

    def enqueue(
        self,
        task_name: str,
        payload: dict[str, Any] | None = None,
        *,
        priority: int = 0,
        delay_seconds: float = 0.0,
        scheduled_at: datetime | None = None,
        idempotency_key: str | None = None,
        idempotency_window_seconds: float | None = None,
        retry_policy: RetryPolicy | None = None,
        timeout_seconds: float = 30.0,
    ) -> Job:
        """Validate and persist a new job in the ``PENDING`` state."""
        if not task_name or not task_name.strip():
            raise ValueError("task_name must be a non-empty string")
        if delay_seconds < 0:
            raise ValueError("delay_seconds must be >= 0")
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be > 0")

        now = self._clock()
        policy = retry_policy or self._default_retry_policy
        target_schedule = scheduled_at or (now + timedelta(seconds=delay_seconds))
        idem_window = (
            self._default_idempotency_window_seconds
            if idempotency_window_seconds is None
            else idempotency_window_seconds
        )
        if idem_window < 0:
            raise ValueError("idempotency_window_seconds must be >= 0")

        job_id = str(uuid.uuid4())
        normalized_payload = dict(payload or {})
        payload_json = json.dumps(normalized_payload, separators=(",", ":"), sort_keys=True)

        now_str = self._adapter.format_dt(now)
        schedule_str = self._adapter.format_dt(target_schedule)

        with self._adapter.transaction(immediate=True) as tx:
            if idempotency_key is not None:
                existing = tx.fetch_one(
                    "SELECT job_id, expires_at FROM idempotency_keys WHERE idempotency_key = ?",
                    (idempotency_key,),
                )
                if existing is not None:
                    expires_at = self._adapter.parse_dt(existing["expires_at"])
                    if expires_at is not None and expires_at > now:
                        raise DuplicateIdempotencyKeyError(
                            idempotency_key=idempotency_key,
                            existing_job_id=str(existing["job_id"]),
                        )
                    tx.execute(
                        "DELETE FROM idempotency_keys WHERE idempotency_key = ?",
                        (idempotency_key,),
                    )

            tx.execute(
                """
                INSERT INTO jobs (
                    id, task_name, payload_json, status, priority, idempotency_key,
                    attempts, max_retries, base_delay_seconds, max_delay_seconds,
                    timeout_seconds, scheduled_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    task_name,
                    payload_json,
                    JobStatus.PENDING.value,
                    priority,
                    idempotency_key,
                    0,
                    policy.max_retries,
                    policy.base_delay_seconds,
                    policy.max_delay_seconds,
                    timeout_seconds,
                    schedule_str,
                    now_str,
                    now_str,
                ),
            )

            if idempotency_key is not None and idem_window > 0:
                expires_str = self._adapter.format_dt(
                    now + timedelta(seconds=idem_window)
                )
                tx.execute(
                    """
                    INSERT INTO idempotency_keys (
                        idempotency_key, job_id, expires_at, created_at
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (idempotency_key, job_id, expires_str, now_str),
                )

            self._record_event(
                tx,
                job_id=job_id,
                from_status=None,
                to_status=JobStatus.PENDING,
                worker_id=None,
                detail=f"Enqueued task={task_name}",
                created_at=now,
            )

            row = tx.fetch_one("SELECT * FROM jobs WHERE id = ?", (job_id,))
            assert row is not None
            return self._row_to_job(row)

    def claim_next_job(
        self, worker_id: str, lease_seconds: float | None = None
    ) -> Job | None:
        """Atomically claim the highest-priority due job for ``worker_id``.

        Uses ``SELECT ... FOR UPDATE SKIP LOCKED`` on MySQL and ``BEGIN IMMEDIATE``
        write-lock serialization on SQLite so concurrent workers never claim
        the same job.
        """
        if not worker_id or not worker_id.strip():
            raise ValueError("worker_id must be a non-empty string")
        effective_lease = (
            self._default_lease_seconds if lease_seconds is None else lease_seconds
        )
        if effective_lease <= 0:
            raise ValueError("lease_seconds must be > 0")

        now = self._clock()
        now_str = self._adapter.format_dt(now)
        lease_expires_str = self._adapter.format_dt(
            now + timedelta(seconds=effective_lease)
        )

        lock_clause = (
            " FOR UPDATE SKIP LOCKED" if self._adapter.supports_for_update_skip_locked else ""
        )
        select_sql = f"""
            SELECT * FROM jobs
            WHERE status IN (?, ?) AND scheduled_at <= ?
            ORDER BY priority DESC, scheduled_at ASC, created_at ASC
            LIMIT 1{lock_clause}
        """

        with self._adapter.transaction(immediate=True) as tx:
            row = tx.fetch_one(
                select_sql,
                (JobStatus.PENDING.value, JobStatus.RETRYING.value, now_str),
            )
            if row is None:
                return None

            current_status = JobStatus(row["status"])
            job_id = str(row["id"])
            validate_transition(current_status, JobStatus.RUNNING, job_id=job_id)

            updated = tx.execute(
                """
                UPDATE jobs
                SET status = ?,
                    locked_by = ?,
                    locked_at = ?,
                    lease_expires_at = ?,
                    started_at = COALESCE(started_at, ?),
                    updated_at = ?
                WHERE id = ? AND status = ?
                """,
                (
                    JobStatus.RUNNING.value,
                    worker_id,
                    now_str,
                    lease_expires_str,
                    now_str,
                    now_str,
                    job_id,
                    current_status.value,
                ),
            )
            if updated != 1:
                return None

            self._record_event(
                tx,
                job_id=job_id,
                from_status=current_status,
                to_status=JobStatus.RUNNING,
                worker_id=worker_id,
                detail=f"Claimed with lease={effective_lease:.1f}s (attempt={row['attempts']})",
                created_at=now,
            )

            claimed_row = tx.fetch_one("SELECT * FROM jobs WHERE id = ?", (job_id,))
            assert claimed_row is not None
            return self._row_to_job(claimed_row)

    def complete_job(
        self,
        job_id: str,
        worker_id: str,
        result: dict[str, Any] | None = None,
    ) -> Job:
        """Transition a ``RUNNING`` job held by ``worker_id`` to ``COMPLETED``."""
        now = self._clock()
        now_str = self._adapter.format_dt(now)
        result_json = (
            json.dumps(result, separators=(",", ":"), sort_keys=True)
            if result is not None
            else None
        )
        for_update = " FOR UPDATE" if self._adapter.supports_for_update_skip_locked else ""

        with self._adapter.transaction(immediate=True) as tx:
            row = tx.fetch_one(
                f"SELECT * FROM jobs WHERE id = ?{for_update}", (job_id,)
            )
            if row is None:
                raise JobNotFoundError(f"Job {job_id} not found")

            current_status = JobStatus(row["status"])
            validate_transition(current_status, JobStatus.COMPLETED, job_id=job_id)

            if row["locked_by"] != worker_id:
                raise QueuePulseError(
                    f"Job {job_id} lock held by {row['locked_by']!r}, not {worker_id!r}"
                )

            tx.execute(
                """
                UPDATE jobs
                SET status = ?,
                    completed_at = ?,
                    updated_at = ?,
                    locked_by = NULL,
                    locked_at = NULL,
                    lease_expires_at = NULL,
                    result_json = ?
                WHERE id = ?
                """,
                (JobStatus.COMPLETED.value, now_str, now_str, result_json, job_id),
            )

            self._record_event(
                tx,
                job_id=job_id,
                from_status=current_status,
                to_status=JobStatus.COMPLETED,
                worker_id=worker_id,
                detail="Completed successfully",
                created_at=now,
            )

            updated_row = tx.fetch_one("SELECT * FROM jobs WHERE id = ?", (job_id,))
            assert updated_row is not None
            return self._row_to_job(updated_row)

    def fail_job(
        self,
        job_id: str,
        worker_id: str,
        error_message: str,
        *,
        error_type: str = "Exception",
        non_retryable: bool = False,
    ) -> Job:
        """Handle a job execution failure via exponential backoff retry or DLQ routing."""
        now = self._clock()
        for_update = " FOR UPDATE" if self._adapter.supports_for_update_skip_locked else ""

        with self._adapter.transaction(immediate=True) as tx:
            row = tx.fetch_one(
                f"SELECT * FROM jobs WHERE id = ?{for_update}", (job_id,)
            )
            if row is None:
                raise JobNotFoundError(f"Job {job_id} not found")

            current_status = JobStatus(row["status"])
            if current_status != JobStatus.RUNNING:
                raise InvalidTransitionError(
                    current=current_status,
                    target=JobStatus.RETRYING,
                    job_id=job_id,
                )

            if row["locked_by"] != worker_id:
                raise QueuePulseError(
                    f"Job {job_id} lock held by {row['locked_by']!r}, not {worker_id!r}"
                )

            return self._apply_failure_transition(
                tx,
                row=row,
                now=now,
                worker_id=worker_id,
                error_message=error_message,
                error_type=error_type,
                non_retryable=non_retryable,
            )

    def recover_stale_jobs(self) -> list[Job]:
        """Re-schedule or dead-letter ``RUNNING`` jobs whose worker lease expired."""
        now = self._clock()
        now_str = self._adapter.format_dt(now)
        for_update = " FOR UPDATE" if self._adapter.supports_for_update_skip_locked else ""
        recovered: list[Job] = []

        with self._adapter.transaction(immediate=True) as tx:
            rows = tx.fetch_all(
                f"""
                SELECT * FROM jobs
                WHERE status = ? AND lease_expires_at IS NOT NULL AND lease_expires_at < ?
                ORDER BY lease_expires_at ASC{for_update}
                """,
                (JobStatus.RUNNING.value, now_str),
            )
            for row in rows:
                updated_job = self._apply_failure_transition(
                    tx,
                    row=row,
                    now=now,
                    worker_id=str(row["locked_by"]) if row["locked_by"] else None,
                    error_message=(
                        f"Worker lease expired for locked_by={row['locked_by']!r}"
                    ),
                    error_type="WorkerLeaseExpiredError",
                    non_retryable=False,
                )
                recovered.append(updated_job)

        return recovered

    def replay_dlq_job(self, dlq_id: str) -> Job:
        """Move a dead-lettered job back to ``PENDING`` for manual replay."""
        now = self._clock()
        now_str = self._adapter.format_dt(now)
        for_update = " FOR UPDATE" if self._adapter.supports_for_update_skip_locked else ""

        with self._adapter.transaction(immediate=True) as tx:
            dlq_row = tx.fetch_one(
                f"SELECT * FROM dead_letter_queue WHERE id = ?{for_update}", (dlq_id,)
            )
            if dlq_row is None:
                raise JobNotFoundError(f"DLQ record {dlq_id} not found")

            job_id = str(dlq_row["job_id"])
            job_row = tx.fetch_one(
                f"SELECT * FROM jobs WHERE id = ?{for_update}", (job_id,)
            )
            if job_row is None:
                raise JobNotFoundError(f"Job {job_id} not found")

            current_status = JobStatus(job_row["status"])
            validate_transition(current_status, JobStatus.PENDING, job_id=job_id)

            tx.execute(
                """
                UPDATE jobs
                SET status = ?,
                    attempts = 0,
                    scheduled_at = ?,
                    updated_at = ?,
                    locked_by = NULL,
                    locked_at = NULL,
                    lease_expires_at = NULL,
                    last_error = NULL,
                    last_error_type = NULL
                WHERE id = ?
                """,
                (JobStatus.PENDING.value, now_str, now_str, job_id),
            )
            tx.execute(
                "UPDATE dead_letter_queue SET replayed_at = ? WHERE id = ?",
                (now_str, dlq_id),
            )
            self._record_event(
                tx,
                job_id=job_id,
                from_status=current_status,
                to_status=JobStatus.PENDING,
                worker_id=None,
                detail=f"Replayed from DLQ record {dlq_id}",
                created_at=now,
            )

            updated_row = tx.fetch_one("SELECT * FROM jobs WHERE id = ?", (job_id,))
            assert updated_row is not None
            return self._row_to_job(updated_row)

    def get_job(self, job_id: str) -> Job:
        """Fetch a single job by ID."""
        with self._adapter.transaction(immediate=False) as tx:
            row = tx.fetch_one("SELECT * FROM jobs WHERE id = ?", (job_id,))
            if row is None:
                raise JobNotFoundError(f"Job {job_id} not found")
            return self._row_to_job(row)

    def list_jobs(
        self,
        *,
        status: JobStatus | None = None,
        task_name: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[Job]:
        """List jobs with optional status/task filters (Phase-2 REST API ready)."""
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("status = ?")
            params.append(status.value)
        if task_name is not None:
            clauses.append("task_name = ?")
            params.append(task_name)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"""
            SELECT * FROM jobs
            {where_sql}
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?
        """
        params.extend([limit, offset])

        with self._adapter.transaction(immediate=False) as tx:
            rows = tx.fetch_all(sql, params)
            return [self._row_to_job(row) for row in rows]

    def get_job_events(self, job_id: str) -> list[JobEvent]:
        """Return the chronological state transition audit log for a job."""
        with self._adapter.transaction(immediate=False) as tx:
            rows = tx.fetch_all(
                "SELECT * FROM job_events WHERE job_id = ? ORDER BY id ASC",
                (job_id,),
            )
            return [self._row_to_event(row) for row in rows]

    def list_dlq(
        self,
        *,
        include_replayed: bool = False,
        limit: int = 50,
        offset: int = 0,
    ) -> list[DeadLetterRecord]:
        """List entries in the Dead-Letter Queue."""
        where_sql = "" if include_replayed else "WHERE replayed_at IS NULL"
        sql = f"""
            SELECT * FROM dead_letter_queue
            {where_sql}
            ORDER BY failed_at DESC
            LIMIT ? OFFSET ?
        """
        with self._adapter.transaction(immediate=False) as tx:
            rows = tx.fetch_all(sql, (limit, offset))
            return [self._row_to_dlq(row) for row in rows]

    def get_metrics(self) -> QueueMetrics:
        """Return a consistent snapshot of queue depths and DLQ counts."""
        now = self._clock()
        now_str = self._adapter.format_dt(now)
        counts = {status.value: 0 for status in JobStatus}

        with self._adapter.transaction(immediate=False) as tx:
            grouped = tx.fetch_all(
                "SELECT status, COUNT(*) AS cnt FROM jobs GROUP BY status"
            )
            for row in grouped:
                counts[str(row["status"])] = int(row["cnt"])

            due_row = tx.fetch_one(
                """
                SELECT COUNT(*) AS cnt FROM jobs
                WHERE status IN (?, ?) AND scheduled_at <= ?
                """,
                (JobStatus.PENDING.value, JobStatus.RETRYING.value, now_str),
            )
            due_now_count = int(due_row["cnt"]) if due_row else 0

            dlq_row = tx.fetch_one(
                "SELECT COUNT(*) AS cnt FROM dead_letter_queue WHERE replayed_at IS NULL"
            )
            dlq_count = int(dlq_row["cnt"]) if dlq_row else 0

            oldest_row = tx.fetch_one(
                """
                SELECT MIN(scheduled_at) AS oldest_due FROM jobs
                WHERE status IN (?, ?) AND scheduled_at <= ?
                """,
                (JobStatus.PENDING.value, JobStatus.RETRYING.value, now_str),
            )

        oldest_age: float | None = None
        if oldest_row and oldest_row["oldest_due"] is not None:
            oldest_dt = self._adapter.parse_dt(oldest_row["oldest_due"])
            if oldest_dt is not None:
                oldest_age = max(0.0, (now - oldest_dt).total_seconds())

        return QueueMetrics(
            counts_by_status=counts,
            total_jobs=sum(counts.values()),
            due_now_count=due_now_count,
            dlq_count=dlq_count,
            oldest_pending_age_seconds=oldest_age,
            captured_at=now,
        )

    def purge_expired_idempotency_keys(self) -> int:
        """Delete expired idempotency key records and return removed count."""
        now_str = self._adapter.format_dt(self._clock())
        with self._adapter.transaction(immediate=True) as tx:
            return tx.execute(
                "DELETE FROM idempotency_keys WHERE expires_at <= ?",
                (now_str,),
            )

    def _apply_failure_transition(
        self,
        tx: TransactionSession,
        *,
        row: dict[str, Any],
        now: datetime,
        worker_id: str | None,
        error_message: str,
        error_type: str,
        non_retryable: bool,
    ) -> Job:
        job_id = str(row["id"])
        current_status = JobStatus(row["status"])
        attempts = int(row["attempts"])
        max_retries = int(row["max_retries"])
        now_str = self._adapter.format_dt(now)

        if not non_retryable and attempts < max_retries:
            validate_transition(current_status, JobStatus.RETRYING, job_id=job_id)
            delay = calculate_backoff(
                attempt=attempts,
                base_delay_seconds=float(row["base_delay_seconds"]),
                max_delay_seconds=float(row["max_delay_seconds"]),
                jitter_ratio=self._default_retry_policy.jitter_ratio,
            )
            next_attempt = attempts + 1
            next_schedule = now + timedelta(seconds=delay)
            next_schedule_str = self._adapter.format_dt(next_schedule)

            tx.execute(
                """
                UPDATE jobs
                SET status = ?,
                    attempts = ?,
                    scheduled_at = ?,
                    updated_at = ?,
                    locked_by = NULL,
                    locked_at = NULL,
                    lease_expires_at = NULL,
                    last_error = ?,
                    last_error_type = ?
                WHERE id = ?
                """,
                (
                    JobStatus.RETRYING.value,
                    next_attempt,
                    next_schedule_str,
                    now_str,
                    error_message,
                    error_type,
                    job_id,
                ),
            )
            self._record_event(
                tx,
                job_id=job_id,
                from_status=current_status,
                to_status=JobStatus.RETRYING,
                worker_id=worker_id,
                detail=(
                    f"Retry {next_attempt}/{max_retries} in {delay:.2f}s: "
                    f"{error_type}: {error_message}"
                ),
                created_at=now,
            )
        else:
            validate_transition(current_status, JobStatus.DEAD_LETTER, job_id=job_id)
            tx.execute(
                """
                UPDATE jobs
                SET status = ?,
                    updated_at = ?,
                    locked_by = NULL,
                    locked_at = NULL,
                    lease_expires_at = NULL,
                    last_error = ?,
                    last_error_type = ?
                WHERE id = ?
                """,
                (
                    JobStatus.DEAD_LETTER.value,
                    now_str,
                    error_message,
                    error_type,
                    job_id,
                ),
            )
            # Replace any prior DLQ snapshot if this job was replayed before failing again.
            tx.execute("DELETE FROM dead_letter_queue WHERE job_id = ?", (job_id,))
            dlq_id = str(uuid.uuid4())
            tx.execute(
                """
                INSERT INTO dead_letter_queue (
                    id, job_id, task_name, payload_json, attempts, max_retries,
                    error_message, error_type, failed_at, replayed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    dlq_id,
                    job_id,
                    str(row["task_name"]),
                    str(row["payload_json"]),
                    attempts,
                    max_retries,
                    error_message,
                    error_type,
                    now_str,
                ),
            )
            reason = "non-retryable error" if non_retryable else "max retries exhausted"
            self._record_event(
                tx,
                job_id=job_id,
                from_status=current_status,
                to_status=JobStatus.DEAD_LETTER,
                worker_id=worker_id,
                detail=f"Moved to DLQ ({reason}): {error_type}: {error_message}",
                created_at=now,
            )

        updated_row = tx.fetch_one("SELECT * FROM jobs WHERE id = ?", (job_id,))
        assert updated_row is not None
        return self._row_to_job(updated_row)

    def _record_event(
        self,
        tx: TransactionSession,
        *,
        job_id: str,
        from_status: JobStatus | None,
        to_status: JobStatus,
        worker_id: str | None,
        detail: str | None,
        created_at: datetime,
    ) -> None:
        tx.execute(
            """
            INSERT INTO job_events (
                job_id, from_status, to_status, worker_id, detail, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                job_id,
                from_status.value if from_status else None,
                to_status.value,
                worker_id,
                detail,
                self._adapter.format_dt(created_at),
            ),
        )

    def _row_to_job(self, row: dict[str, Any]) -> Job:
        result_raw = row["result_json"]
        scheduled_at = self._adapter.parse_dt(row["scheduled_at"])
        created_at = self._adapter.parse_dt(row["created_at"])
        updated_at = self._adapter.parse_dt(row["updated_at"])
        assert scheduled_at is not None
        assert created_at is not None
        assert updated_at is not None

        return Job(
            id=str(row["id"]),
            task_name=str(row["task_name"]),
            payload=json.loads(str(row["payload_json"])),
            status=JobStatus(str(row["status"])),
            priority=int(row["priority"]),
            idempotency_key=(
                str(row["idempotency_key"])
                if row["idempotency_key"] is not None
                else None
            ),
            attempts=int(row["attempts"]),
            max_retries=int(row["max_retries"]),
            base_delay_seconds=float(row["base_delay_seconds"]),
            max_delay_seconds=float(row["max_delay_seconds"]),
            timeout_seconds=float(row["timeout_seconds"]),
            scheduled_at=scheduled_at,
            created_at=created_at,
            updated_at=updated_at,
            started_at=self._adapter.parse_dt(row["started_at"]),
            completed_at=self._adapter.parse_dt(row["completed_at"]),
            locked_by=str(row["locked_by"]) if row["locked_by"] is not None else None,
            locked_at=self._adapter.parse_dt(row["locked_at"]),
            lease_expires_at=self._adapter.parse_dt(row["lease_expires_at"]),
            last_error=str(row["last_error"]) if row["last_error"] is not None else None,
            last_error_type=(
                str(row["last_error_type"])
                if row["last_error_type"] is not None
                else None
            ),
            result=json.loads(str(result_raw)) if result_raw is not None else None,
        )

    def _row_to_dlq(self, row: dict[str, Any]) -> DeadLetterRecord:
        failed_at = self._adapter.parse_dt(row["failed_at"])
        assert failed_at is not None
        return DeadLetterRecord(
            id=str(row["id"]),
            job_id=str(row["job_id"]),
            task_name=str(row["task_name"]),
            payload=json.loads(str(row["payload_json"])),
            attempts=int(row["attempts"]),
            max_retries=int(row["max_retries"]),
            error_message=str(row["error_message"]),
            error_type=str(row["error_type"]),
            failed_at=failed_at,
            replayed_at=self._adapter.parse_dt(row["replayed_at"]),
        )

    def _row_to_event(self, row: dict[str, Any]) -> JobEvent:
        created_at = self._adapter.parse_dt(row["created_at"])
        assert created_at is not None
        from_raw = row["from_status"]
        return JobEvent(
            id=int(row["id"]),
            job_id=str(row["job_id"]),
            from_status=JobStatus(str(from_raw)) if from_raw is not None else None,
            to_status=JobStatus(str(row["to_status"])),
            worker_id=str(row["worker_id"]) if row["worker_id"] is not None else None,
            detail=str(row["detail"]) if row["detail"] is not None else None,
            created_at=created_at,
        )
