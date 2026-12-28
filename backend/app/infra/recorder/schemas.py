"""Data received from the recorder service."""

from pydantic import BaseModel

# Arrival on the recorder's clock in seconds, and the sensor time in
# nanoseconds since the Unix epoch when it was asked for and is known.
Arrival = tuple[float, int | None]


class ActiveRecording(BaseModel):
    id: str
    # Unix time in seconds.
    started_at: float


class FinishedRecording(BaseModel):
    id: str
    started_at: float
    ended_at: float
    messages: int | None
    # What is known to be missing from a saved recording.
    warnings: list[str]
    # Why the recording could not be saved completely.
    error: str | None


class RecorderStatus(BaseModel):
    connected: bool
    connection_error: str | None = None
    recording: ActiveRecording | None
    last_recording: FinishedRecording | None


class RecorderTopic(BaseModel):
    name: str
    # None when the robot does not declare one (dora).
    type: str | None
    qos: str
    error: str | None


class RecorderEvent(RecorderStatus):
    # The recorder's clock; only comparable to the arrivals of the same connection.
    time: float
    topics: list[RecorderTopic]
    messages: dict[str, list[Arrival]]
