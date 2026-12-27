"""Tests for RecordingService."""

import errno
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from app.features.recording import RecordingService
from app.infra.recorder import ActiveRecording, FinishedRecording, NotRecordingError, RecorderError, RecorderStatus
from app.shared.log_manager import LogManager


@pytest.fixture
def recorder(tmp_path: Path) -> AsyncMock:
    """RecorderClient that creates the directory like the real recorder."""
    client = AsyncMock()

    async def start(recording_id: str, _topics: list[str]) -> ActiveRecording:
        (tmp_path / recording_id).mkdir()
        return ActiveRecording(id=recording_id, started_at=1000.0)

    client.start.side_effect = start
    return client


@pytest.fixture
def analyze() -> AsyncMock:
    return AsyncMock()


@pytest.fixture
def log_manager() -> LogManager:
    return LogManager()


@pytest.fixture
def service(tmp_path: Path, recorder: AsyncMock, log_manager: LogManager, analyze: AsyncMock) -> RecordingService:
    settings = SimpleNamespace(
        output_dir=tmp_path, default_topics=["/joint_states"], recording_config="config/myrobot.yaml"
    )
    return RecordingService(settings, recorder, log_manager, analyze)  # type: ignore[arg-type]


def _finished(recording_id: str = "rec", *, warnings: list[str] | None = None, error: str | None = None):
    return FinishedRecording(
        id=recording_id, started_at=1000.0, ended_at=1060.0, messages=5, warnings=warnings or [], error=error
    )


def _status(last: FinishedRecording | None) -> RecorderStatus:
    return RecorderStatus(connected=True, recording=None, last_recording=last)


def _logs(log_manager: LogManager) -> list[tuple[str, str]]:
    return [(log.severity, log.message) for log in log_manager.get_logs()[0]]


class TestStart:
    async def test_records_the_default_topics_and_writes_metadata(
        self, service: RecordingService, recorder: AsyncMock, tmp_path: Path
    ) -> None:
        started = await service.start()

        assert recorder.start.await_args.args == (started.output_path.name, ["/joint_states"])
        assert started.output_path.parent == tmp_path
        assert started.start_time.timestamp() == 1000.0
        assert len(started.output_path.name) == len("20260325_120000")
        meta = json.loads((started.output_path / "recording_meta.json").read_text())
        assert (meta["task_name"], meta["recording_config_name"], meta["metadata"]) == (None, "myrobot", {})

    async def test_task_name_and_metadata(self, service: RecordingService, recorder: AsyncMock) -> None:
        started = await service.start(["/a"], task_name="pick-and-place", metadata={"operator_id": "007"})

        assert recorder.start.await_args.args[1] == ["/a"]
        assert started.output_path.name.startswith("pick-and-place_")
        meta = json.loads((started.output_path / "recording_meta.json").read_text())
        assert (meta["task_name"], meta["tags"], meta["metadata"]) == ("pick-and-place", [], {"operator_id": "007"})

    async def test_without_topics(self, service: RecordingService, recorder: AsyncMock) -> None:
        with pytest.raises(RecorderError, match="No topics"):
            await service.start([])
        recorder.start.assert_not_awaited()

    @pytest.mark.parametrize(
        ("error", "expected"),
        [(OSError(errno.ENOSPC, "No space"), "Disk full"), (OSError("read-only"), "Failed to write")],
    )
    async def test_unwritten_metadata_does_not_stop_the_recording(
        self, service: RecordingService, log_manager: LogManager, error: OSError, expected: str
    ) -> None:
        with patch("app.features.recording.service.write_recording_meta", side_effect=error):
            await service.start()
        severity, message = _logs(log_manager)[-1]
        assert severity == "danger"
        assert expected in message


class TestStop:
    async def test_schedules_the_analysis_once(
        self, service: RecordingService, recorder: AsyncMock, analyze: AsyncMock, tmp_path: Path
    ) -> None:
        (tmp_path / "rec").mkdir()

        async def stop() -> FinishedRecording:
            # The recorder's next event can arrive before its answer does.
            await service.on_status(_status(_finished()))
            return _finished()

        recorder.stop.side_effect = stop

        result = await service.stop()
        await service.on_status(_status(_finished()))

        assert (result.end_time - result.start_time).total_seconds() == 60.0
        assert result.output_path == tmp_path / "rec"
        analyze.assert_awaited_once_with(tmp_path / "rec")

    async def test_missing_data_is_reported(
        self, service: RecordingService, recorder: AsyncMock, log_manager: LogManager
    ) -> None:
        recorder.stop.return_value = _finished(warnings=["2 messages of arm/state were discarded"])
        await service.stop()
        assert ("warning", "rec: 2 messages of arm/state were discarded") in _logs(log_manager)

    async def test_a_failed_stop_does_not_block_later_events(
        self, service: RecordingService, recorder: AsyncMock, analyze: AsyncMock, tmp_path: Path
    ) -> None:
        (tmp_path / "rec").mkdir()
        recorder.stop.side_effect = NotRecordingError("Not currently recording")
        with pytest.raises(NotRecordingError):
            await service.stop()
        await service.on_status(_status(_finished()))
        analyze.assert_awaited_once()


class TestState:
    async def test_not_recording(self, service: RecordingService, recorder: AsyncMock) -> None:
        recorder.get_status.return_value = _status(None)
        assert not (await service.get_state()).is_recording

    async def test_recording(self, service: RecordingService, recorder: AsyncMock, tmp_path: Path) -> None:
        active = ActiveRecording(id="rec", started_at=1000.0)
        recorder.get_status.return_value = RecorderStatus(connected=True, recording=active, last_recording=None)
        with patch("app.features.recording.service.time.time", return_value=1030.0):
            state = await service.get_state()
        assert (state.is_recording, state.output_path, state.elapsed_sec) == (True, tmp_path / "rec", 30.0)


class TestEndWithoutStop:
    """The robot went away, the recorder failed, or the backend was not running."""

    async def test_the_recording_is_analyzed_once(
        self, service: RecordingService, analyze: AsyncMock, tmp_path: Path
    ) -> None:
        (tmp_path / "rec").mkdir()
        await service.on_status(_status(None))
        await service.on_status(_status(_finished()))
        await service.on_status(_status(_finished()))
        analyze.assert_awaited_once_with(tmp_path / "rec")

    async def test_a_failure_is_reported_instead(
        self, service: RecordingService, analyze: AsyncMock, log_manager: LogManager, tmp_path: Path
    ) -> None:
        (tmp_path / "rec").mkdir()
        await service.on_status(_status(_finished(error="exit code=1")))
        analyze.assert_not_awaited()
        assert _logs(log_manager) == [("danger", "Recording failed: exit code=1 -> rec")]

    async def test_an_analyzed_or_deleted_recording_is_left_alone(
        self, service: RecordingService, analyze: AsyncMock, tmp_path: Path
    ) -> None:
        (tmp_path / "rec").mkdir()
        (tmp_path / "rec" / "quality_report.json").touch()
        await service.on_status(_status(_finished()))
        await service.on_status(_status(_finished("deleted")))
        analyze.assert_not_awaited()
