"""Dependency injection for service instances."""

from typing import Annotated

from fastapi import Depends, HTTPException, status

from app.features.recording import RecordingService
from app.features.topics import TopicMonitorService
from app.infra.recorder import RecorderClient

# ---------------------------------------------------------------------------
# Recorder
# ---------------------------------------------------------------------------

_recorder: RecordingService | None = None


def get_recorder() -> RecordingService:
    """DI dependency that returns the recorder instance."""
    if _recorder is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Recorder service not initialized",
        )
    return _recorder


def set_recorder(recorder: RecordingService) -> None:
    """Set the global recorder instance (called at application startup)."""
    global _recorder
    _recorder = recorder


RecorderDep = Annotated[RecordingService, Depends(get_recorder)]

# ---------------------------------------------------------------------------
# TopicMonitorService
# ---------------------------------------------------------------------------

_monitor: TopicMonitorService | None = None


def get_monitor() -> TopicMonitorService:
    """DI dependency that returns the TopicMonitorService instance."""
    if _monitor is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Topic monitor not initialized",
        )
    return _monitor


def set_monitor(monitor: TopicMonitorService) -> None:
    """Set the global monitor instance (called at application startup)."""
    global _monitor
    _monitor = monitor


MonitorDep = Annotated[TopicMonitorService, Depends(get_monitor)]

# ---------------------------------------------------------------------------
# RecorderClient
# ---------------------------------------------------------------------------

_recorder_client: RecorderClient | None = None


def get_recorder_client() -> RecorderClient:
    """DI dependency that returns the connection to the recorder service."""
    if _recorder_client is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Recorder client not initialized",
        )
    return _recorder_client


def set_recorder_client(client: RecorderClient) -> None:
    """Set the global recorder client (called at application startup)."""
    global _recorder_client
    _recorder_client = client


RecorderClientDep = Annotated[RecorderClient, Depends(get_recorder_client)]
