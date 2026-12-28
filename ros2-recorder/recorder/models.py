"""Recording states and errors of the ROS 2 recorder."""

from dataclasses import dataclass


class RecorderError(Exception):
    """A recording could not be started."""


class AlreadyRecordingError(RecorderError):
    """Start was requested while a recording is in progress."""


class NotRecordingError(RecorderError):
    """Stop was requested while no recording is in progress."""


@dataclass(frozen=True)
class ActiveRecording:
    id: str
    # Unix time in seconds.
    started_at: float


@dataclass(frozen=True)
class FinishedRecording:
    id: str
    started_at: float
    ended_at: float
    # Always None: `ros2 bag record` does not report it.
    messages: int | None
    # What is known to be missing or damaged in a saved recording.
    warnings: list[str]
    # Set when the recorder process died on its own.
    error: str | None
