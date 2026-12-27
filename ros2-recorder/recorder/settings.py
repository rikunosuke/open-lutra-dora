"""Settings of the ROS 2 recorder."""

import os
from dataclasses import dataclass
from pathlib import Path

import yaml
from pydantic import BaseModel, Field


class RecordingConfig(BaseModel):
    """The part of the recording config (shared with the backend) that this service uses."""

    recording_discovery_timeout: int = 10
    recording_start_delay_sec: float = Field(default=0.0, ge=0.0)
    monitor_qos_depth: int = 30


@dataclass(frozen=True)
class Settings:
    output_dir: Path
    config: RecordingConfig


def load_settings() -> Settings:
    """Read `OUTPUT_DIR` and the YAML file named by `RECORDING_CONFIG`.

    Raises:
        KeyError: When either variable is unset.
        FileNotFoundError: When the YAML file does not exist.
    """
    data = yaml.safe_load(Path(os.environ["RECORDING_CONFIG"]).read_text(encoding="utf-8"))
    return Settings(
        output_dir=Path(os.environ["OUTPUT_DIR"]),
        config=RecordingConfig.model_validate(data or {}),
    )
