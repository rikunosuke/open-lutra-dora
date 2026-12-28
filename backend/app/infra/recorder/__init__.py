"""Connection to the recorder service (ROS 2 or dora).

See docs/domain/recorder_api.md for the API that both recorders implement.
"""

from app.infra.recorder.client import RecorderClient
from app.infra.recorder.errors import (
    AlreadyRecordingError,
    NotRecordingError,
    RecorderError,
    RecorderUnavailableError,
)
from app.infra.recorder.schemas import (
    ActiveRecording,
    Arrival,
    FinishedRecording,
    RecorderEvent,
    RecorderStatus,
    RecorderTopic,
)

__all__ = [
    "ActiveRecording",
    "AlreadyRecordingError",
    "Arrival",
    "FinishedRecording",
    "NotRecordingError",
    "RecorderClient",
    "RecorderError",
    "RecorderEvent",
    "RecorderStatus",
    "RecorderTopic",
    "RecorderUnavailableError",
]
