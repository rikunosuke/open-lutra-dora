"""Shared API endpoint dependencies and exception handlers."""

from app.dependencies.exception_handlers import register_exception_handlers
from app.dependencies.path_validators import require_dir, resolve_safe_path
from app.dependencies.services import (
    MonitorDep,
    RecorderClientDep,
    RecorderDep,
    get_monitor,
    get_recorder,
    get_recorder_client,
    set_monitor,
    set_recorder,
    set_recorder_client,
)

__all__ = [
    "MonitorDep",
    "RecorderClientDep",
    "RecorderDep",
    "get_monitor",
    "get_recorder",
    "get_recorder_client",
    "register_exception_handlers",
    "require_dir",
    "resolve_safe_path",
    "set_monitor",
    "set_recorder",
    "set_recorder_client",
]
