"""Tests for the settings."""

from pathlib import Path

import pytest

from recorder.settings import load_settings


@pytest.mark.parametrize(
    ("yaml", "expected"),
    [("", (10, 0.0, 30)), ("robot_name: x\nrecording_discovery_timeout: 3\nmonitor_qos_depth: 5\n", (3, 0.0, 5))],
)
def test_load(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, yaml: str, expected: tuple[int, float, int]) -> None:
    config = tmp_path / "robot.yaml"
    config.write_text(yaml)
    monkeypatch.setenv("RECORDING_CONFIG", str(config))
    monkeypatch.setenv("OUTPUT_DIR", "/data/output")
    settings = load_settings()
    c = settings.config
    assert (c.recording_discovery_timeout, c.recording_start_delay_sec, c.monitor_qos_depth) == expected
    assert settings.output_dir == Path("/data/output")
