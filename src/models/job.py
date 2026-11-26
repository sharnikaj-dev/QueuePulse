"""Domain models, exceptions, and explicit state machine for QueuePulse."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any


class JobStatus(StrEnum):
    """Lifecycle states of a background job."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    RETRYING = "RETRYING"
    DEAD_LETTER = "DEAD_LETTER"

    @property
    def is_terminal(self) -> bool:
        """Return True if the job will not automatically execute again."""
        return self in (JobStatus.COMPLETED, JobStatus.DEAD_LETTER)

    @property
    def is_claimable(self) -> bool:
        """Return True if a worker can claim a job in this state."""
        return self in (JobStatus.PENDING, JobStatus.RETRYING)


# Explicit state transition table. Every mutation of job.status must obey this map.
VALID_TRANSITIONS: dict[JobStatus, frozenset[JobStatus]] = {
    JobStatus.PENDING: frozenset({JobStatus.RUNNING}),
    JobStatus.RUNNING: frozenset(
        {JobStatus.COMPLETED, JobStatus.RETRYING, JobStatus.DEAD_LETTER}
    ),
    JobStatus.RETRYING: frozenset({JobStatus.RUNNING, JobStatus.DEAD_LETTER}),
    JobStatus.COMPLETED: frozenset(),
    JobStatus.DEAD_LETTER: frozenset({JobStatus.PENDING}),  # Manual DLQ replay
}


class QueuePulseError(Exception):
    """Base exception for QueuePulse errors."""


class InvalidTransitionError(QueuePulseError):
    """Raised when an illegal state transition is attempted."""

    def __init__(self, current: JobStatus, target: JobStatus, job_id: str | None = None) -> None:
        self.current = current
        self.target = target
        self.job_id = job_id
        prefix = f"Job {job_id}: " if job_id else ""
        super().__init__(f"{prefix}invalid state transition {current.value} -> {target.value}")


class DuplicateIdempotencyKeyError(QueuePulseError):
    """Raised when a job is submitted with an active idempotency key."""

    def __init__(self, idempotency_key: str, existing_job_id: str) -> None:
        self.idempotency_key = idempotency_key
        self.existing_job_id = existing_job_id
        super().__init__(
            f"Duplicate submission rejected for idempotency_key={idempotency_key!r} "
            f"(existing job_id={existing_job_id})"
        )


class JobNotFoundError(QueuePulseError):
    """Raised when a referenced job or DLQ record does not exist."""


class HandlerNotFoundError(QueuePulseError):
    """Raised when no handler is registered for a job's task_name."""


class JobTimeoutError(QueuePulseError):
    """Raised when a running job exceeds its execution timeout."""


class NonRetryableError(QueuePulseError):
    """Raised by a handler to bypass retries and route directly to the DLQ."""


def validate_transition(
    current: JobStatus, target: JobStatus, job_id: str | None = None
) -> None:
    """Validate that moving from ``current`` to ``target`` is permitted."""
    allowed = VALID_TRANSITIONS.get(current, frozenset())
    if target not in allowed:
        raise InvalidTransitionError(current=current, target=target, job_id=job_id)


def utc_now() -> datetime:
    """Return a timezone-aware UTC timestamp."""
    return datetime.now(timezone.utc)


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Retry and exponential backoff configuration for a job."""

    max_retries: int = 3
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 300.0
    jitter_ratio: float = 0.0

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if self.base_delay_seconds < 0:
            raise ValueError("base_delay_seconds must be >= 0")
        if self.max_delay_seconds < 0:
            raise ValueError("max_delay_seconds must be >= 0")
        if not 0.0 <= self.jitter_ratio <= 1.0:
            raise ValueError("jitter_ratio must be between 0.0 and 1.0")


@dataclass(slots=True)
class Job:
    """Persistent representation of a queued background job."""

    id: str
    task_name: str
    payload: dict[str, Any]
    status: JobStatus
    priority: int = 0
    idempotency_key: str | None = None
    attempts: int = 0
    max_retries: int = 3
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 300.0
    timeout_seconds: float = 30.0
    scheduled_at: datetime = field(default_factory=utc_now)
    created_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)
    started_at: datetime | None = None
    completed_at: datetime | None = None
    locked_by: str | None = None
    locked_at: datetime | None = None
    lease_expires_at: datetime | None = None
    last_error: str | None = None
    last_error_type: str | None = None
    result: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize job for JSON / REST API responses."""
        return {
            "id": self.id,
            "task_name": self.task_name,
            "payload": self.payload,
            "status": self.status.value,
            "priority": self.priority,
            "idempotency_key": self.idempotency_key,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "base_delay_seconds": self.base_delay_seconds,
            "max_delay_seconds": self.max_delay_seconds,
            "timeout_seconds": self.timeout_seconds,
            "scheduled_at": self.scheduled_at.isoformat(),
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "locked_by": self.locked_by,
            "locked_at": self.locked_at.isoformat() if self.locked_at else None,
            "lease_expires_at": (
                self.lease_expires_at.isoformat() if self.lease_expires_at else None
            ),
            "last_error": self.last_error,
            "last_error_type": self.last_error_type,
            "result": self.result,
        }


@dataclass(frozen=True, slots=True)
class DeadLetterRecord:
    """Immutable snapshot of a job moved to the Dead-Letter Queue."""

    id: str
    job_id: str
    task_name: str
    payload: dict[str, Any]
    attempts: int
    max_retries: int
    error_message: str
    error_type: str
    failed_at: datetime
    replayed_at: datetime | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize DLQ record for JSON / REST API responses."""
        return {
            "id": self.id,
            "job_id": self.job_id,
            "task_name": self.task_name,
            "payload": self.payload,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "error_message": self.error_message,
            "error_type": self.error_type,
            "failed_at": self.failed_at.isoformat(),
            "replayed_at": self.replayed_at.isoformat() if self.replayed_at else None,
        }


@dataclass(frozen=True, slots=True)
class JobEvent:
    """Audit event capturing every state transition for observability."""

    id: int
    job_id: str
    from_status: JobStatus | None
    to_status: JobStatus
    worker_id: str | None
    detail: str | None
    created_at: datetime

    def to_dict(self) -> dict[str, Any]:
        """Serialize event for JSON / REST API responses."""
        return {
            "id": self.id,
            "job_id": self.job_id,
            "from_status": self.from_status.value if self.from_status else None,
            "to_status": self.to_status.value,
            "worker_id": self.worker_id,
            "detail": self.detail,
            "created_at": self.created_at.isoformat(),
        }


@dataclass(frozen=True, slots=True)
class QueueMetrics:
    """Point-in-time queue and DLQ health snapshot for monitoring."""

    counts_by_status: dict[str, int]
    total_jobs: int
    due_now_count: int
    dlq_count: int
    oldest_pending_age_seconds: float | None
    captured_at: datetime

    def to_dict(self) -> dict[str, Any]:
        """Serialize metrics for JSON / REST API responses."""
        return {
            "counts_by_status": self.counts_by_status,
            "total_jobs": self.total_jobs,
            "due_now_count": self.due_now_count,
            "dlq_count": self.dlq_count,
            "oldest_pending_age_seconds": self.oldest_pending_age_seconds,
            "captured_at": self.captured_at.isoformat(),
        }
