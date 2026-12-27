"""Internal domain models for the recording feature.

Kept separate from the Pydantic schemas used for API responses (schemas.py).
"""

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path


@dataclass(frozen=True)
class StartedRecording:
    output_path: Path
    start_time: datetime


@dataclass(frozen=True)
class RecordingResult:
    start_time: datetime
    end_time: datetime
    output_path: Path


@dataclass(frozen=True)
class RecordingState:
    is_recording: bool
    output_path: Path | None = None
    start_time: datetime | None = None
    elapsed_sec: float = 0.0
