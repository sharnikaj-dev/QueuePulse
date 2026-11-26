"""Task handler registration and execution context."""

from __future__ import annotations

import inspect
import threading
from dataclasses import dataclass
from typing import Any, Callable

from src.models.job import HandlerNotFoundError


@dataclass(frozen=True, slots=True)
class TaskContext:
    """Runtime execution context passed to task handlers that accept it."""

    job_id: str
    task_name: str
    attempt: int
    max_retries: int
    worker_id: str
    cancel_event: threading.Event


TaskCallable = Callable[..., dict[str, Any] | None]


@dataclass(frozen=True, slots=True)
class RegisteredTask:
    """Metadata and callable for a registered task handler."""

    name: str
    handler: TaskCallable
    accepts_context: bool
    default_timeout_seconds: float | None = None

    def invoke(
        self, payload: dict[str, Any], ctx: TaskContext
    ) -> dict[str, Any] | None:
        """Invoke the handler with ``(payload, ctx)`` or ``(payload)``."""
        if self.accepts_context:
            return self.handler(payload, ctx)
        return self.handler(payload)


def _accepts_context(fn: TaskCallable) -> bool:
    sig = inspect.signature(fn)
    positional = [
        p
        for p in sig.parameters.values()
        if p.kind
        in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.VAR_POSITIONAL,
        )
    ]
    return len(positional) >= 2


class TaskRegistry:
    """Thread-safe registry mapping task names to Python callables."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._tasks: dict[str, RegisteredTask] = {}

    def register(
        self,
        task_name: str,
        handler: TaskCallable,
        *,
        timeout_seconds: float | None = None,
    ) -> TaskCallable:
        """Register a handler callable under ``task_name``."""
        if not task_name or not task_name.strip():
            raise ValueError("task_name must be non-empty")
        if timeout_seconds is not None and timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be > 0")

        entry = RegisteredTask(
            name=task_name,
            handler=handler,
            accepts_context=_accepts_context(handler),
            default_timeout_seconds=timeout_seconds,
        )
        with self._lock:
            self._tasks[task_name] = entry
        return handler

    def task(
        self, task_name: str, *, timeout_seconds: float | None = None
    ) -> Callable[[TaskCallable], TaskCallable]:
        """Decorator to register a function as a named QueuePulse task."""

        def decorator(fn: TaskCallable) -> TaskCallable:
            self.register(task_name, fn, timeout_seconds=timeout_seconds)
            return fn

        return decorator

    def unregister(self, task_name: str) -> None:
        """Remove a task handler from the registry."""
        with self._lock:
            self._tasks.pop(task_name, None)

    def get(self, task_name: str) -> RegisteredTask:
        """Fetch a registered task or raise ``HandlerNotFoundError``."""
        with self._lock:
            entry = self._tasks.get(task_name)
        if entry is None:
            raise HandlerNotFoundError(
                f"No handler registered for task_name={task_name!r}"
            )
        return entry

    def list_tasks(self) -> list[str]:
        """Return sorted list of registered task names."""
        with self._lock:
            return sorted(self._tasks.keys())
