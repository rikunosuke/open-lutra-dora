"""Tests for following the recorder's events."""

import asyncio
from collections.abc import AsyncIterator, Callable
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from app.features.topics import TopicMonitorService
from app.infra.mcap import CorruptedMCAPError
from app.infra.recorder import RecorderEvent, RecorderUnavailableError
from app.recorder_link import follow_recorder
from app.shared.log_manager import LogManager
from tests.features.topics.conftest import make_event

TOPICS: dict[str, str | None] = {"arm/state": None}


class _Recorder:
    """Plays one list of events, or an error, per connection, and then ends the test."""

    def __init__(self, *connections: list[RecorderEvent] | Exception) -> None:
        self._connections = list(connections)
        self.set_subscriptions = AsyncMock()
        self.next_message = AsyncMock(return_value=b"mcap")

    async def events(self) -> AsyncIterator[RecorderEvent]:
        if not self._connections:
            raise asyncio.CancelledError
        connection = self._connections.pop(0)
        if isinstance(connection, Exception):
            raise connection
        for event in connection:
            yield event


@pytest.fixture
def follow() -> Callable[..., object]:
    async def run(recorder: _Recorder, recording: AsyncMock | None = None) -> tuple[TopicMonitorService, list[str]]:
        log_manager = LogManager()
        monitor = TopicMonitorService(["arm/state"], log_manager)
        with patch("app.recorder_link._RETRY_INTERVAL_SEC", 0), pytest.raises(asyncio.CancelledError):
            await follow_recorder(recorder, monitor, recording or AsyncMock(), log_manager)  # type: ignore[arg-type]
        return monitor, [log.message for log in log_manager.get_logs()[0]]

    return run


async def test_events_reach_both_services(follow: Callable) -> None:
    event = make_event(1.0, {"arm/state": "t"}, {"arm/state": [(0.9, None)]})
    recorder, recording = _Recorder([event]), AsyncMock()
    monitor, _ = await follow(recorder, recording)
    recorder.set_subscriptions.assert_awaited_with({"arm/state": None})
    recording.on_status.assert_awaited_once_with(event)
    assert monitor.get_topic_stats()[0].msg_type == "t"


async def test_a_lasting_problem_is_reported_once_and_so_is_its_end(follow: Callable) -> None:
    gone = RecorderUnavailableError("no answer")
    _, logs = await follow(_Recorder(gone, gone, [make_event(1.0, TOPICS)]))
    assert logs.count("no answer") == 1
    assert logs.count("Connected to the robot again") == 1
    assert logs[-1] == "The recorder service ended the connection"


async def test_a_missing_robot_is_reported(follow: Callable) -> None:
    away = make_event(1.0, {}).model_copy(update={"connected": False, "connection_error": "no dataflow"})
    _, logs = await follow(_Recorder([away, away]))
    assert logs.count("Not connected to the robot: no dataflow") == 1


async def test_an_unexpected_error_does_not_end_the_connection_for_good(follow: Callable) -> None:
    recording = AsyncMock()
    recording.on_status.side_effect = [ValueError("boom"), None]
    _, logs = await follow(_Recorder([make_event(1.0, TOPICS)], [make_event(1.0, TOPICS)]), recording)
    assert "Failed to process the recorder's events (ValueError)" in logs
    assert "Connected to the robot again" in logs


@pytest.mark.parametrize(
    ("data", "read", "expected"),
    [
        (b"mcap", {"return_value": SimpleNamespace(msg_type="dora/joint")}, "dora/joint"),
        (b"mcap", {"side_effect": CorruptedMCAPError("bad")}, "unreadable"),
        (None, {}, "unknown"),
    ],
)
async def test_types_are_recognized_from_the_data(
    follow: Callable, data: bytes | None, read: dict[str, object], expected: str
) -> None:
    recorder = _Recorder([make_event(1.0, TOPICS, {"arm/state": [(0.9, None)]})])
    recorder.next_message.return_value = data
    with patch("app.recorder_link.read_live_message", **read):
        monitor, _ = await follow(recorder)
    assert monitor.get_topic_stats()[0].msg_type == expected
