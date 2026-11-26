"""Task registry and built-in sample handlers."""

from src.handlers.registry import RegisteredTask, TaskContext, TaskRegistry
from src.handlers.sample_tasks import (
    build_sample_registry,
    generate_report,
    send_webhook,
)

__all__ = [
    "RegisteredTask",
    "TaskContext",
    "TaskRegistry",
    "build_sample_registry",
    "generate_report",
    "send_webhook",
]
